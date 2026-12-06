"""Regenerates tessera_poster_A1.html (OVERWRITES it). Chart geometry is computed here.
Edit numbers/text here and re-run, or edit the HTML directly and never re-run this."""

from pathlib import Path

OUT = Path(__file__).resolve().parent / "tessera_poster_A1.html"

TEAL, CORAL, NAVY, AMBER = "#0A9D8B", "#D2553B", "#13294B", "#E8A317"
INK, GREY, GRID = "#14213D", "#5B6576", "#E3E7EE"


def fmt(v, dp=2):
    s = f"{abs(v):,.{dp}f}"
    return ("−" if v < 0 else "") + s


# ---------------------------------------------------------------- chart 1: as-of step chart
def asof_chart():
    W, H = 960, 384
    L, R, T, B = 110, 30, 40, 58
    pw, ph = W - L - R, H - T - B
    # piecewise time axis: 13:45-17:15 UTC on 16 Mar gets 62 %, 17:15 -> 17 Mar 13:30 gets 38 %
    a0, a1, a2 = 13.75, 17.25, 37.5
    split = 0.62

    def x(h):
        if h <= a1:
            return L + (h - a0) / (a1 - a0) * pw * split
        return L + pw * split + (h - a1) / (a2 - a1) * pw * (1 - split)

    y0, y1 = 975, 1340

    def y(q):
        return T + (y1 - q) / (y1 - y0) * ph

    # events (hours since 16 Mar 00:00 UTC, new Q(2026-03-16 | k))
    ev = [
        (14 + 2 / 60, 1250),
        (15 + 5 / 60, 1300),
        (15 + 40 / 60, 1250),
        (16 + 45 / 60, 1200),
        (36.5, 1300),
    ]
    pts = [(a0, 1000)]
    for h, q in ev:
        pts.append((h, pts[-1][1]))
        pts.append((h, q))
    pts.append((a2, 1300))
    path = " ".join(
        f"{'M' if i == 0 else 'L'}{x(h):.1f},{y(q):.1f}" for i, (h, q) in enumerate(pts)
    )

    s = [f'<svg viewBox="0 0 {W} {H}" width="{W}" height="{H}" class="chart">']
    for q in (1000, 1100, 1200, 1300):
        s.append(
            f'<line x1="{L}" x2="{W - R}" y1="{y(q):.1f}" y2="{y(q):.1f}" stroke="{GRID}" stroke-width="2"/>'
        )
        s.append(f'<text x="{L - 16}" y="{y(q) + 9:.1f}" text-anchor="end" class="ax">{q:,}</text>')
    # axis break marker
    xb = L + pw * split
    s.append(
        f'<line x1="{xb}" x2="{xb}" y1="{T}" y2="{T + ph}" stroke="#C9CFD8" stroke-width="2" stroke-dasharray="3 7"/>'
    )
    s.append(
        f'<text x="{xb}" y="{T - 12}" text-anchor="middle" class="ax small">time axis break</text>'
    )
    # k(D)
    xk = x(25.5)
    s.append(
        f'<rect x="{xk - 3}" y="{T - 6}" width="6" height="{ph + 6}" fill="{AMBER}" opacity="0.9" rx="3"/>'
    )
    s.append(
        f'<text x="{xk - 12}" y="{T + 30}" text-anchor="end" class="lab b">NAV cut-off k(D)</text>'
    )
    s.append(
        f'<text x="{xk - 12}" y="{T + 62}" text-anchor="end" class="ax">17 Mar 01:30 UTC</text>'
    )
    # x ticks
    for h, lab in [(14, "14:00"), (15, "15:00"), (16, "16:00"), (17, "17:00")]:
        s.append(
            f'<text x="{x(h):.1f}" y="{T + ph + 40}" text-anchor="middle" class="ax">{lab}</text>'
        )
    s.append(
        f'<text x="{W - R}" y="{T + ph + 40}" text-anchor="end" class="ax">17 Mar 12:30</text>'
    )
    s.append(
        f'<path d="{path}" fill="none" stroke="{NAVY}" stroke-width="5" stroke-linejoin="round"/>'
    )
    # event markers numbered
    prev = 1000
    for i, (h, q) in enumerate(ev, start=1):
        cx = x(h)
        cy = y(q) - 30 if q > prev else y(q) + 30
        prev = q
        col = CORAL if i == 5 else NAVY
        s.append(f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="18" fill="{col}"/>')
        s.append(f'<text x="{cx:.1f}" y="{cy + 8:.1f}" text-anchor="middle" class="num">{i}</text>')
    # query answers
    for h, q, _lab in [
        (15, 1250, "1,250"),
        (15.5, 1300, "1,300"),
        (25.5, 1200, "1,200"),
        (37.5, 1300, "1,300"),
    ]:
        s.append(
            f'<circle cx="{x(h):.1f}" cy="{y(q):.1f}" r="11" fill="#fff" stroke="{TEAL}" stroke-width="6"/>'
        )
    s.append(
        f'<text x="{x(25.5) + 16:.1f}" y="{y(1200) + 40:.1f}" class="lab b" fill="{INK}">1,200 at NAV</text>'
    )
    s.append(
        f'<text x="{x(36.5) - 16:.1f}" y="{y(1300) + 9:.1f}" text-anchor="end" class="lab b">1,300 now</text>'
    )
    s.append(f'<text x="{L - 16}" y="{T - 14}" text-anchor="end" class="ax small">shares</text>')
    s.append("</svg>")
    return "\n".join(s)


# ---------------------------------------------------------------- chart 2: attribution waterfall
WF = [
    ("Stock A price", 5000.00),
    ("Stock A trading", 600.00),
    ("Commission", -20.00),
    ("Stock A dividend", 500.00),
    ("Stock B price (split-adj.)", 500.00),
    ("Stock C local price", 238.10),
    ("Stock C FX (INR)", -142.29),
    ("Loan L1 interest", 156.94),
    ("Borrow fee", -0.33),
    ("Management fee", -66.16),
]


def waterfall():
    W = 960
    LBL, VAL = 400, 150
    rh, gap = 30, 6
    rows = len(WF) + 2
    H = rows * (rh + gap) + 40
    px0, pw = LBL, W - LBL - VAL
    vmax = 7000.0

    def x(v):
        return px0 + v / vmax * pw

    s = [f'<svg viewBox="0 0 {W} {H}" width="{W}" height="{H}" class="chart">']
    for v in (0, 2000, 4000, 6000):
        s.append(
            f'<line x1="{x(v):.1f}" x2="{x(v):.1f}" y1="0" y2="{H - 40}" stroke="{GRID}" stroke-width="2"/>'
        )
        s.append(f'<text x="{x(v):.1f}" y="{H - 10}" text-anchor="middle" class="ax">{v:,}</text>')
    run = 0.0
    yy = 0
    for name, v in WF:
        a, b = run, run + v
        lo, hi = min(a, b), max(a, b)
        w = max(x(hi) - x(lo), 4)
        col = TEAL if v >= 0 else CORAL
        s.append(
            f'<text x="{LBL - 18}" y="{yy + rh / 2 + 9:.1f}" text-anchor="end" class="lab">{name}</text>'
        )
        s.append(
            f'<rect x="{x(lo):.1f}" y="{yy}" width="{w:.1f}" height="{rh}" rx="4" fill="{col}"/>'
        )
        vx = x(hi) + 12
        s.append(
            f'<text x="{vx:.1f}" y="{yy + rh / 2 + 9:.1f}" class="lab b">{"+" if v > 0 else ""}{fmt(v)}</text>'
        )
        run = b
        yy += rh + gap
    # total
    s.append(
        f'<text x="{LBL - 18}" y="{yy + rh / 2 + 9:.1f}" text-anchor="end" class="lab b">Explained = NAV change</text>'
    )
    s.append(
        f'<rect x="{x(0):.1f}" y="{yy}" width="{x(run) - x(0):.1f}" height="{rh}" rx="4" fill="{NAVY}"/>'
    )
    s.append(
        f'<text x="{x(run) + 12:.1f}" y="{yy + rh / 2 + 9:.1f}" class="lab b">{fmt(run)}</text>'
    )
    yy += rh + gap
    s.append(
        f'<text x="{LBL - 18}" y="{yy + rh / 2 + 9:.1f}" text-anchor="end" class="lab b">Residual (the control)</text>'
    )
    s.append(f'<rect x="{x(0) - 3:.1f}" y="{yy}" width="6" height="{rh}" rx="3" fill="{AMBER}"/>')
    s.append(
        f'<text x="{x(0) + 16:.1f}" y="{yy + rh / 2 + 9:.1f}" class="lab b">0.00  ✓  (alert if &gt; USD 100)</text>'
    )
    s.append("</svg>")
    return "\n".join(s), round(run, 2)


# ---------------------------------------------------------------- chart 3: memory bars
def memory():
    W, LBL, VAL = 640, 250, 130
    rh, gap = 44, 16
    data = [
        ("Whole-tree parse", 1912, CORAL),
        ("Streaming, no cleanup", 223, TEAL),
        ("Streaming (shipped)", 192, TEAL),
    ]
    H = len(data) * (rh + gap) + 40
    pw = W - LBL - VAL
    s = [f'<svg viewBox="0 0 {W} {H}" width="{W}" height="{H}" class="chart">']
    for i, (n, v, c) in enumerate(data):
        yy = i * (rh + gap)
        w = v / 2000 * pw
        s.append(
            f'<text x="{LBL - 14}" y="{yy + rh / 2 + 9}" text-anchor="end" class="lab sm">{n}</text>'
        )
        s.append(f'<rect x="{LBL}" y="{yy}" width="{w:.1f}" height="{rh}" rx="4" fill="{c}"/>')
        s.append(
            f'<text x="{LBL + w + 12:.1f}" y="{yy + rh / 2 + 10}" class="lab b">{v:,} MB</text>'
        )
    s.append(
        f'<text x="0" y="{H - 6}" class="ax small">peak RAM · 208 MB filing · 300,000 holdings</text>'
    )
    s.append("</svg>")
    return "\n".join(s)


# ---------------------------------------------------------------- chart 4: 40-cent drift (dark bg)
def drift():
    from decimal import ROUND_HALF_UP, Decimal

    daily = Decimal(500000) * Decimal("0.113") / Decimal(360)
    W, H = 620, 200
    L, R, T, B = 70, 170, 16, 44
    pw, ph = W - L - R, H - T - B

    def x(d):
        return L + d / 91 * pw

    def y(c):
        return T + (45 - c) / 45 * ph

    naive, cum = [], []
    booked = Decimal(0)
    for d in range(0, 92):
        exact = daily * d
        rounded_daily = Decimal(d) * daily.quantize(Decimal("0.01"), ROUND_HALF_UP)
        naive.append(float((exact.quantize(Decimal("0.01"), ROUND_HALF_UP) - rounded_daily) * 100))
        booked = exact.quantize(Decimal("0.01"), ROUND_HALF_UP)
        cum.append(float(abs(booked - exact) * 100))
    assert round(naive[-1]) == 40, naive[-1]
    pn = " ".join(f"{'M' if d == 0 else 'L'}{x(d):.1f},{y(v):.1f}" for d, v in enumerate(naive))
    pc = " ".join(f"{'M' if d == 0 else 'L'}{x(d):.1f},{y(v):.1f}" for d, v in enumerate(cum))
    s = [f'<svg viewBox="0 0 {W} {H}" width="{W}" height="{H}" class="chart dark">']
    for c in (0, 20, 40):
        s.append(
            f'<line x1="{L}" x2="{L + pw}" y1="{y(c):.1f}" y2="{y(c):.1f}" stroke="#2C4470" stroke-width="2"/>'
        )
        s.append(
            f'<text x="{L - 12}" y="{y(c) + 8:.1f}" text-anchor="end" class="ax dk">{c}¢</text>'
        )
    for d in (0, 30, 60, 90):
        s.append(
            f'<text x="{x(d):.1f}" y="{T + ph + 38}" text-anchor="middle" class="ax dk">day {d}</text>'
        )
    s.append(f'<path d="{pn}" fill="none" stroke="#FF8A70" stroke-width="5"/>')
    s.append(f'<path d="{pc}" fill="none" stroke="#3FD6C2" stroke-width="5"/>')
    s.append(
        f'<text x="{L + pw + 12}" y="{y(40) + 8:.1f}" class="lab dk b" fill="#FF8A70">round daily</text>'
    )
    s.append(
        f'<text x="{L + pw + 12}" y="{y(40) + 40:.1f}" class="lab dk sm" fill="#FF8A70">0.40 break</text>'
    )
    s.append(
        f'<text x="{L + pw + 16}" y="{y(0) - 30:.1f}" class="lab dk b" fill="#3FD6C2">cumulative</text>'
    )
    s.append(
        f'<text x="{L + pw + 16}" y="{y(0) + 2:.1f}" class="lab dk sm" fill="#3FD6C2">≤ ½¢, always</text>'
    )
    s.append("</svg>")
    return "\n".join(s)


# ---------------------------------------------------------------- icons (stroke, 64px)
def icon(kind):
    p = {
        "ingest": '<path d="M32 8v30M20 26l12 12 12-12"/><path d="M10 40v10a4 4 0 0 0 4 4h36a4 4 0 0 0 4-4V40"/>',
        "land": '<ellipse cx="32" cy="14" rx="20" ry="7"/><path d="M12 14v36c0 4 9 7 20 7s20-3 20-7V14"/><path d="M12 32c0 4 9 7 20 7s20-3 20-7"/>',
        "time": '<circle cx="32" cy="32" r="22"/><path d="M32 18v14l10 6"/><path d="M6 12l8 2-2 8"/>',
        "calc": '<rect x="14" y="8" width="36" height="48" rx="5"/><rect x="20" y="14" width="24" height="10" rx="2"/><path d="M22 34h4M30 34h4M38 34h4M22 42h4M30 42h4M38 42h4M22 50h4M30 50h12"/>',
        "shield": '<path d="M32 6l20 8v16c0 13-9 22-20 27C21 52 12 43 12 30V14z"/><path d="M23 31l7 7 12-14"/>',
        "approve": '<path d="M10 14h44v26H30l-10 9v-9H10z"/><path d="M24 27l6 6 11-11"/>',
    }[kind]
    return f'<svg viewBox="0 0 64 64" class="icon" fill="none" stroke="currentColor" stroke-width="4" stroke-linecap="round" stroke-linejoin="round">{p}</svg>'


STEPS = [
    (
        "1",
        "INGEST",
        "ingest",
        "Real market data, plus a trade simulator with planted faults.",
        "3,378 NSE rows",
        "Built · P01–P02",
        "built",
    ),
    (
        "2",
        "LAND",
        "land",
        "Raw bytes kept, logged in a manifest, loaded to append-only bronze.",
        "re-run adds 0",
        "Built · P02",
        "built",
    ),
    (
        "3",
        "CONFORM",
        "time",
        "Two clocks per fact: when it happened, when we learned it.",
        "690 versions",
        "Built · P02",
        "built",
    ),
    (
        "4",
        "COMPUTE",
        "calc",
        "Lots, corp actions, accruals, FX, journal, NAV: pure Decimal.",
        "NAV 16.1658",
        "In progress · P03",
        "wip",
    ),
    (
        "5",
        "CONTROL",
        "shield",
        "Journal entries balance; the P&amp;L residual must be 0.",
        "residual 0.00",
        "In progress · P03",
        "wip",
    ),
    (
        "6",
        "APPROVE",
        "approve",
        "An AI agent drafts the review memo; a human signs off.",
        "maker–checker",
        "Roadmap · P10",
        "plan",
    ),
]

TECH = [
    "NSE·Yahoo·FRED·SEC<br>Java 21 → Kafka",
    "SeaweedFS S3<br>Iceberg bronze",
    "Spark 3.5 · SCD2<br>Iceberg silver",
    "Python 3.12<br>Decimal HALF_UP",
    "accounting.*<br>ops_mart gold",
    "LLM agent<br>ops console",
]


def steps_html():
    out = []
    for i, (n, t, ic, txt, chip, status, cls) in enumerate(STEPS):
        out.append(f"""<div class="step {cls}">
  <div class="step-head"><span class="step-n">{n}</span><span class="step-t">{t}</span>{icon(ic)}</div>
  <p>{txt}</p>
  <div class="step-chip">{chip}</div>
  <div class="step-tech">{TECH[i]}</div>
  <div class="status s-{cls}">{status}</div>
</div>""")
        if i < len(STEPS) - 1:
            out.append(
                '<div class="arrow"><svg viewBox="0 0 40 60"><path d="M6 30h24M20 18l12 12-12 12" fill="none" stroke="#9AA5B8" stroke-width="5" stroke-linecap="round" stroke-linejoin="round"/></svg></div>'
            )
    return "\n".join(out)


wf_svg, wf_total = waterfall()
assert wf_total == 6766.26, wf_total

html = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<title>Tessera — A1 poster</title>
<link rel="stylesheet" href="poster.css">
</head><body>
<div class="page">

<!-- ============================== HERO ============================== -->
<header class="hero">
  <div class="hero-left">
    <div class="pill">PORTFOLIO PROJECT · INVESTMENT DATA &amp; AI OPERATIONS</div>
    <h1>Every dollar of NAV,<br>explained <em>to the cent.</em></h1>
    <p class="sub"><b>Tessera</b> is a data platform for a fictional fund. It ingests <b>real market data</b> and <b>simulated trades</b>,
    keeps <b>bitemporal history</b>, and computes positions, accruals, a <b>double-entry journal</b> and <b>NAV</b> in deterministic code.
    AI only classifies, extracts and explains: <b>it never books.</b></p>
    <div class="books">
      <span><b>TSR-USLS</b> US long/short · 97 stocks</span>
      <span><b>TSR-INEQ</b> India equity · 46 NSE stocks</span>
      <span><b>TSR-PCRD</b> private credit · 25 loans</span>
    </div>
  </div>
  <div class="hero-right">
    <div class="who">
      <div class="logo-ph">Plaksha logo<br><small>insert official file</small></div>
      <div class="who-txt">
        <div class="name">[Your Name]</div>
        <div>[Programme, year] · Plaksha University</div>
        <div>[your.email@example]</div>
        <div>Faculty advisor: [Faculty advisor]</div>
      </div>
    </div>
    <div class="laptop">
      <div class="screen">
        <div class="win-bar"><i></i><i></i><i></i><span>nav_review · golden day</span><span class="appr">DRAFT · awaiting sign-off</span></div>
        <div class="navpack">
          <div class="np-row big"><span>NAV per share</span><b>16.0981 → <em>16.1658</em></b></div>
          <div class="np-row"><span>Net assets (USD)</span><b>1,616,575.78</b></div>
          <div class="np-row"><span>Day P&amp;L explained</span><b>+6,766.26 (+0.42%)</b></div>
          <div class="np-row"><span>Attribution residual</span><b class="ok">0.00 ✓</b></div>
          <div class="np-row"><span>Journal Σ debits = Σ credits</span><b class="ok">balanced ✓</b></div>
        </div>
      </div>
      <div class="base"></div>
    </div>
    <div class="mock-note">Mock-up of the planned P10 screen; values from the P03 specs</div>
  </div>
</header>

<!-- ============================== STAT TILES ============================== -->
<section class="tiles">
  <div class="tile t-amber"><div class="big">0.00</div><div class="cap">attribution residual on the golden day</div><div class="q">NAV 1,616,575.78 · 3 routes agree</div></div>
  <div class="tile t-teal"><div class="big">4,650</div><div class="cap">simulated trades over 20 days, deterministic</div><div class="q">late faults 39 (3σ band 26–67)</div></div>
  <div class="tile t-navy"><div class="big">0</div><div class="cap">rows added when a load is re-run</div><div class="q">one bronze row per Kafka offset</div></div>
  <div class="tile t-coral"><div class="big">10×</div><div class="cap">less memory streaming a 208 MB SEC filing</div><div class="q">192 MB vs 1,912 MB peak</div></div>
  <div class="tile t-violet"><div class="big">143/143</div><div class="cap">seed securities priced from real market data</div><div class="q">real closes for 2026-03-16</div></div>
</section>

<!-- ============================== HOW IT WORKS ============================== -->
<section class="card how">
  <h2><span class="kicker">HOW IT WORKS</span> From a vendor file to a signed-off NAV</h2>
  <div class="steps">
{steps_html()}
  </div>
  <div class="ai-band">
    <div class="ai-tag">AI LAYER · ROADMAP P08–P11</div>
    <div class="ai-txt"><b>Classifies, extracts, explains — never books.</b> Code re-checks extracted numbers; agents get read-only tools; humans approve.</div>
  </div>
</section>

<!-- ============================== RESULTS ============================== -->
<section class="results">
  <div class="card panel">
    <h3><span class="badge">1</span> “What did we know, and when?”</h3>
    <p class="lede">Every trade version has a <b>valid time</b> and a <b>knowledge time</b> (Kafka broker clock), so
    Stock A's 16 March position <i>as known at k</i> is reproducible:</p>
    {asof_chart()}
    <ol class="events">
      <li><b>TR-0100</b> NEW +250</li>
      <li><b>TR-0101</b> NEW +50</li>
      <li><b>TR-0101</b> CANCEL</li>
      <li><b>TR-0100</b> AMEND → +200</li>
      <li class="late"><b>TR-0102</b> +100, late</li>
    </ol>
    <div class="callouts">
      <div class="callout"><div class="cbig">1 row</div><div>Restatement diff at the NAV cut-off is <b>exactly the late trade</b> TR-0102: the published NAV stays explainable.</div></div>
      <div class="callout"><div class="cbig">1,915 → 690</div><div>Real Kafka events → trade versions; <b>201 duplicates dropped</b>, 0 trades with two current versions, re-run inserts 0.</div></div>
    </div>
    <div class="foot">Line = Q(16 Mar | k) as k advances; worked example from docs/bitemporal-queries.md.</div>
  </div>

  <div class="card panel">
    <h3><span class="badge">2</span> Every cent of the day's NAV move, explained</h3>
    <p class="lede">Golden day: NAV 1,609,809.52 → <b>1,616,575.78</b>. Attribution splits the change into effects;
    what is left over, the <b>residual</b>, is the control.</p>
    {wf_svg}
    <div class="callouts">
      <div class="callout"><div class="cbig">0.00</div><div>Residual. NAV lines, ledger (opening balances + journal) and attribution: <b>three routes, one number</b>.</div></div>
      <div class="callout warn"><div class="cbig">−24,000</div><div>The residual if Stock B's 2-for-1 split were missed. <b>The control catches it</b> before anyone signs.</div></div>
    </div>
    <div class="foot">USD; hand-checkable test fund (Domain Doc Part 22), asserted by the engine tests.</div>
  </div>
</section>

<!-- ============================== SMALL PANELS ============================== -->
<section class="small">
  <div class="card dark sp">
    <h4><span class="badge am">3</span> The 40-cent quarter</h4>
    <div class="formula">
      <div><span>500,000 × 11.30% ÷ 360</span><b>= 156.944… / day</b></div>
      <div><span>round daily, × 91 days</span><b class="bad">14,281.54</b></div>
      <div><span>book round(Σ) − already booked</span><b class="good">14,281.94</b></div>
    </div>
    {drift()}
    <div class="foot dk">ADR 0007: <b>round HALF_UP once, at the booking point</b>, so bookings sum to the agent's notice.</div>
  </div>

  <div class="card sp">
    <h4><span class="badge">4</span> Stream, don't load</h4>
    <p class="lede sm">An SEC N-PORT filing lists every holding of a fund. Parsing it as a stream keeps peak memory near the file size.</p>
    {memory()}
    <div class="also"><b>Also loaded for 2026-03-16:</b> 3,378 NSE rows · 10,348 SEC tickers · SOFR 3.70% · USD/INR 92.42 · manifest counts = bronze counts.</div>
  </div>

  <div class="card sp">
    <h4><span class="badge">5</span> Built to be trusted</h4>
    <ul class="chips">
      <li><b>Spec-first:</b> tests before code · 112 by end of P02</li>
      <li><b>Hypothesis</b> property tests · <b>mutation</b> checks</li>
      <li><b>Contract CI:</b> breaking change w/o major bump fails</li>
      <li><b>9 ADRs:</b> bitemporal, Decimal money, NAV cut-off</li>
      <li><b>Idempotent</b> per date · bronze append-only</li>
    </ul>
    <div class="mutant"><b>Planted bugs are caught:</b> <span class="mono">abs(qty)</span> on dividends (income on shorts) → 2 specs fail; <span class="mono">known_from=clock</span> → 6 fail.</div>
  </div>
</section>

<!-- ============================== FOOTER ============================== -->
<footer class="footer">
  <div class="qr"><div class="qr-ph">QR: demo</div><span>Watch the demo</span></div>
  <div class="qr"><div class="qr-ph">QR: code</div><span>Read the code</span></div>
  <div class="next">
    <div class="ft-h">NEXT — ROADMAP, NOT YET BUILT <span class="progress"><span class="pd">P00–P02 done</span><span class="pw">P03 in progress</span><span class="pp">P04–P15 planned</span></span></div>
    <div class="nchips">
      <span>P03 golden-day test</span><span>P04 Flink positions</span><span>P05 reconciliation</span>
      <span>P06 Airflow + DQ</span><span>P07 risk (VaR, ES)</span><span>P08–09 ML</span>
      <span>P10 agents + console</span><span>P11 MCP server</span><span>P12–13 SLOs, guardrails</span><span>P14 AWS</span>
    </div>
  </div>
  <div class="stack">
    <div class="ft-h">STACK</div>
    <div>Kafka + Schema Registry (Avro) · Apache Iceberg on SeaweedFS S3 · Spark 3.5 · Python 3.12 (uv) · Java 21 / Spring Boot · Postgres · Docker Compose · GitHub Actions · DVC</div>
  </div>
  <div class="disc">Tessera Capital and its trades are fictional; market data is real public data (NSE, Yahoo Finance, FRED, SEC EDGAR). Not investment advice. Golden-day figures are a hand-checkable test fund, not the simulated book.</div>
</footer>

</div>
</body></html>
"""
OUT.write_text(html, encoding="utf-8")
print("wrote", OUT, len(html))
