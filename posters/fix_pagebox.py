import sys

from pypdf import PdfReader, PdfWriter

src = sys.argv[1]
r = PdfReader(src)
w = PdfWriter()
W, H = 594 / 25.4 * 72, 841 / 25.4 * 72
for p in r.pages:
    top = float(p.mediabox.top)
    p.mediabox.lower_left = (0, top - H)
    p.mediabox.upper_right = (W, top)
    p.cropbox.lower_left = (0, top - H)
    p.cropbox.upper_right = (W, top)
    w.add_page(p)
w.write(src)
p = PdfReader(src).pages[0]
print(
    "mm:",
    round(float(p.mediabox.width) / 72 * 25.4, 3),
    "x",
    round(float(p.mediabox.height) / 72 * 25.4, 3),
)
imgs = p.images
print("images:", [(i.name, i.image.size) for i in imgs][:12])
print("text sample:", p.extract_text()[:120].replace("\n", " | "))
