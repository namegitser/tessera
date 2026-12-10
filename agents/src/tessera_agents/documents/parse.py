"""Parse a notice without any LLM (P10 deep dive §5, step 9).

PDF text and words come from pdfplumber. A page with no characters is a scan: it is flagged in
ocr_pages (Tesseract/Textract fills it in; without OCR it stays flagged and confidence is LOW).
Hidden text (near-zero font size or white ink) is a classic prompt-injection carrier: it is kept
apart and forces LOW confidence. Emails: the plain-text body.
"""

import io
from dataclasses import dataclass, field
from email import message_from_bytes, policy


@dataclass
class ParsedDocument:
    text: str
    pages: int = 1
    ocr_pages: list[int] = field(default_factory=list)
    hidden_text: str = ""


def _hidden(char: dict) -> bool:  # type: ignore[type-arg]
    color = char.get("non_stroking_color")
    white = color in ((1,), (1, 1, 1), [1], [1, 1, 1], (0, 0, 0, 0), [0, 0, 0, 0])
    return float(char.get("size", 10)) < 1 or white


def parse(data: bytes) -> ParsedDocument:
    if data[:5] != b"%PDF-":
        msg = message_from_bytes(data, policy=policy.default)
        body = msg.get_body(preferencelist=("plain",))
        return ParsedDocument(body.get_content() if body else "")
    import pdfplumber

    texts, ocr, hidden = [], [], []
    with pdfplumber.open(io.BytesIO(data)) as pdf:
        for number, page in enumerate(pdf.pages, start=1):
            if not page.chars:
                ocr.append(number)
                continue
            hidden += [c["text"] for c in page.chars if _hidden(c)]
            visible = page.filter(lambda obj: obj.get("object_type") != "char" or not _hidden(obj))
            texts.append(visible.extract_text() or "")
        return ParsedDocument("\n".join(texts), len(pdf.pages), ocr, "".join(hidden))
