"""Identifier changes and exchange listings for seed securities (P01 step 13)."""

from collections.abc import Mapping, Sequence
from dataclasses import replace

from seed_builder.nport import NportHolding

# The SEC's company_tickers_exchange.json names the primary listing exchange; ISO 10383 MICs.
_SEC_EXCHANGE_TO_MIC = {"NYSE": "XNYS", "Nasdaq": "XNAS"}


def apply_isin_changes(
    holdings: Sequence[NportHolding], changes: Mapping[str, str]
) -> list[NportHolding]:
    """Replace ISINs that changed between the filing date and the seed date (old -> new).

    A corporate action (e.g. Kotak Mahindra Bank's 5-for-1 split) can issue a new ISIN; the
    holding's value and weight are unchanged, only the identifier valid on the seed date differs.
    """
    return [replace(h, isin=changes.get(h.isin, h.isin)) for h in holdings]


def composite_ticker(listings: Sequence[Mapping[str, str | None]]) -> str | None:
    """Ticker of OpenFIGI's US composite listing (exchCode "US"), which names no single venue."""
    return next((item.get("ticker") for item in listings if item.get("exchCode") == "US"), None)


def mic_for(sec_exchange: str) -> str | None:
    """MIC of a primary exchange as the SEC names it; None for venues not traded (OTC, CBOE)."""
    return _SEC_EXCHANGE_TO_MIC.get(sec_exchange)
