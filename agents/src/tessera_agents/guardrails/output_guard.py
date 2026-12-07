"""Output guardrail: step 6 of the request pipeline (P13 §4; blueprint §9.9.3).

Every answer, cached or fresh, is scanned before the user sees it:
- personal and confidential data is replaced by [REDACTED:<ENTITY>] and counted;
- a book id OUTSIDE the user's entitlements is not just masked: it should be impossible (tools
  only return entitled rows), so it raises a security event (sev1) as evidence of a leak;
- external images and links are neutralised (markdown-image exfiltration);
- failure policy: if the scanner itself fails, the answer is REFUSED (fail closed), because this
  is the only control on unstructured document text.
"""

import re
from dataclasses import dataclass, field
from typing import Any

from presidio_anonymizer import AnonymizerEngine
from presidio_anonymizer.entities import OperatorConfig

from tessera_agents.guardrails.recognisers import ENTITIES, analyzer
from tessera_core.entitlements import Caller
from tessera_core.queries import BOOKS

THRESHOLD = 0.5
EXTERNAL_IMAGE = re.compile(r"!\[[^\]]*\]\((https?://[^)]+)\)")
EXTERNAL_LINK = re.compile(r"\[([^\]]*)\]\((https?://[^)]+)\)")
REFUSAL = "The answer could not be safety-checked, so it was withheld. Please try again."


class LeakDetected(Exception):  # noqa: N818 (an event, not a programming error)
    pass


@dataclass
class Scanned:
    text: str
    counts: dict[str, int] = field(default_factory=dict)
    action: str = "PASS"  # PASS, REDACT, REFUSE, LEAK


def _strongest(hits: list) -> list:  # type: ignore[type-arg]
    """Drop a hit that overlaps a higher-scored one (spaCy NER also calls INV-004211 a PERSON)."""
    kept: list = []  # type: ignore[type-arg]
    for h in sorted(hits, key=lambda h: (-h.score, h.start)):
        if all(h.end <= k.start or h.start >= k.end for k in kept):
            kept.append(h)
    return sorted(kept, key=lambda h: h.start)


def scan(answer: str, caller: Caller, analyze: Any = None) -> Scanned:
    try:
        hits = (analyze or analyzer()).analyze(
            text=answer,
            language="en",
            entities=ENTITIES,
            score_threshold=THRESHOLD,
        )
    except Exception:  # noqa: BLE001 (any scanner failure fails closed)
        return Scanned(REFUSAL, action="REFUSE")
    hits = _strongest(hits)
    mine = {b for b, f in BOOKS.items() if caller.allows(f, b)}
    hits = [h for h in hits if not (h.entity_type == "FUND_ID" and answer[h.start : h.end] in mine)]
    leaked = [answer[h.start : h.end] for h in hits if h.entity_type == "FUND_ID"]
    if leaked:
        raise LeakDetected(
            f"answer for {caller.sub} names out-of-scope book(s) {sorted(set(leaked))}"
        )
    counts: dict[str, int] = {}
    for h in hits:
        counts[h.entity_type] = counts.get(h.entity_type, 0) + 1
    ops = {e: OperatorConfig("replace", {"new_value": f"[REDACTED:{e}]"}) for e in counts}
    text = answer
    if hits:
        engine = AnonymizerEngine()  # type: ignore[no-untyped-call]
        # analyzer and anonymizer each declare their own RecognizerResult (same fields)
        text = engine.anonymize(text=answer, analyzer_results=hits, operators=ops).text  # type: ignore[arg-type]
    text = EXTERNAL_IMAGE.sub("[external image removed]", text)
    text = EXTERNAL_LINK.sub(r"\1 [external link removed]", text)
    return Scanned(text, counts, "REDACT" if counts or text != answer else "PASS")
