# Tessera A1 poster

| File | What it is |
| --- | --- |
| `tessera_poster_A1.html` + `poster.css` + `fonts/` | Source of truth. Self-contained: no network fetches (fonts are bundled, OFL licences in `fonts/`). |
| `tessera_poster_A1.pdf` | Print file: A1 portrait, exactly 594 × 841 mm, one page, vector text and charts. |
| `tessera_poster_A1_preview.png` | 1500 px wide preview. |
| `build_poster.py` | Optional generator that writes the HTML and computes the chart geometry (step chart, waterfall, memory bars, 40-cent drift). **Re-running it overwrites the HTML**, so either edit here and re-run, or edit the HTML by hand and stop using it. |
| `render.cjs` | Headless Chromium render: PDF + preview PNG, plus an overflow check printed as JSON. |
| `fix_pagebox.py` | Trims the PDF page box to exactly 594 × 841 mm (Chromium rounds it to 594.1 × 841.4 mm). |

## Re-render

Use any throwaway folder outside the repo, so nothing touches the repo's lockfiles:

```bash
R=/tmp/poster-render && mkdir -p $R && cd $R
npm init -y >/dev/null && npm i playwright && npx playwright install chromium

# WSL without sudo: Chromium needs libnss3/libnspr4/libasound2. Fetch them locally (no root):
mkdir -p debs libroot && (cd debs && apt-get download libnspr4 libnss3 libasound2) \
  && for d in debs/*.deb; do dpkg-deb -x "$d" libroot; done
export LD_LIBRARY_PATH=$R/libroot/usr/lib/x86_64-linux-gnu:$R/libroot/usr/lib/x86_64-linux-gnu/nss

cd ~/tessera/posters
python3 build_poster.py                       # only if you edit build_poster.py
NODE_PATH=$R/node_modules node render.cjs     # prints {"overflowing":[],"gapAboveFooterPx":..}
uv run --no-project --with pypdf python fix_pagebox.py tessera_poster_A1.pdf   # -> mm: 594.0 x 841.0
```

`gapAboveFooterPx` must stay positive (about 30 px today); negative means the bottom panels run under the footer.
PDF settings: `width 594mm, height 841mm, printBackground, margins 0`. The page is 2245 × 3179 CSS px; 32 px = 24 pt at print size.

## Placeholders to fill before printing

1. **`[Your Name]`**: hero, top right.
2. **`[Programme, year]`**: hero, top right ("· Plaksha University" follows it).
3. **`[your.email@example]`**: hero, top right. Use your own address.
4. **`[Faculty advisor]`**: hero, top right.
5. **Plaksha logo**: the dashed box "Plaksha logo / insert official file". Replace the `<div class="logo-ph">` with `<img src="plaksha_logo.svg">` using the official file from the university. Do not redraw it.
6. **QR: demo**: footer. Replace the `qr-ph` box with a QR image (SVG preferred) for the demo video.
7. **QR: code**: footer. The repo is private: point it at a public mirror or a project page, or remove the box.

## Where the numbers come from

Every figure is taken from the session logs (`claude_explains/S08`–`S16`), `docs/bitemporal-queries.md` and the P03 phase spec:

- Real data (2026-03-16): NSE 3,378 rows, 97 US closes, 10,348 SEC tickers, SOFR 3.70%, USD/INR 92.42, 143/143 seed securities priced (S10, S11).
- 4,650 trades over 20 days; late faults 39 against a 3σ band of 26–67 (S09).
- 1,915 real Kafka events → 690 trade versions, 201 duplicates dropped, 0 trades with two current versions, re-runs insert 0 (S12, S13).
- N-PORT: 208 MB filing, streaming 192 MB, no sibling cleanup 223 MB, whole tree 1,912 MB (S12).
- As-of worked example 1,250 / 1,300 / 1,200 / 1,300; the restatement diff is exactly TR-0102 (S13, docs/bitemporal-queries.md).
- The golden-day NAV, attribution waterfall, 0.00 residual and −24,000 missed-split residual come from P03 §"golden day". The 40-cent quarter (14,281.54 vs 14,281.94) is from P03 and S16. The 40-cent drift line is computed exactly with `Decimal` in `build_poster.py`.
- The golden-day figures belong to the Domain Doc Part 22 test fund (NAV ≈ USD 1.6 m), not to the simulated ~USD 500 m book. The poster says so in the footnote and in the disclaimer.
