# 0013. NAV valuation point: each market at its own close, NAV struck the next morning

Status: Accepted · Date: 2026-12-04 (open question #22)

## Context
Tessera Capital is an India-based fund with a US book (TSR-USLS, NYSE/Nasdaq) and an Indian
book (TSR-INEQ, NSE). The NSE closes at 15:30 IST; the US market closes at 16:00 New York
time, which is 01:30 IST (summer) or 02:30 IST (winter) on the NEXT calendar day. A fund close
"in the Indian evening" therefore cannot include US closing prices for the same date.

The choice decides the knowledge cut-off *k* that every bitemporal query, NAV run, golden-day
fixture, schedule and SLO uses (blueprint §5.9, §7.2, §17.2). The phase documents had picked
incompatible values, so it must be decided once.

## Decision
We will value each market at its own official close for business date D, and strike the fund
NAV for D the next morning. The knowledge cut-off is:

    k(D) = D+1 07:00 Asia/Kolkata = D+1 01:30 UTC   (India has no daylight saving)

Anything known after k(D) about date D is "late" and, if material, causes a restatement of D.
k is a calendar-day rule: it does not depend on whether D+1 is a business day.

## Alternatives considered
- **(A) Lagged US prices**: NAV for D struck in the Indian evening, valuing US positions at the
  US close of D-1. One early cut-off, but every US valuation is a day stale, US P&L would not
  match the US close of the trade date, and every worked example (Stock A closing at 115.00 on
  the golden day) would have to be re-timed.
- **k = D 21:30 UTC** (the timestamp in the P02 worked example). Also after the US close, but
  in winter (EST) it leaves only 30 minutes between the 21:00 UTC close and the cut-off for
  vendor prices to arrive; 07:00 IST leaves 4.5-5.5 hours.

## Consequences
- The golden day keeps "close of D" for both markets; the P02 example still gives 1,200 shares
  as known at k and 1,300 now (TR-0102 arrives 2026-03-17 12:30 UTC, after k).
- Late trades from the generator (08:30 local the next business day: 03:00 UTC for India,
  12:30-13:30 UTC for the US) all arrive after k, as intended.
- NAV is published a few hours later than a same-evening strike.
- Rates and FX published after k (FRED's SOFR for D appears on D+1 US morning; its USD/INR
  series updates weekly) are not available at k: the NAV uses the latest value published by k.
  Phase 03 must state this explicitly.
- Phases 03, 06, 08 and 12 use this k; their documents' other values are superseded.
- Revisit if the fund ever wants an intraday or same-evening NAV.
