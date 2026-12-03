"""Reads equity holdings from an SEC N-PORT primary_doc.xml (P01 deep dive §7, "Seed builder")."""

from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from defusedxml.ElementTree import iterparse

# Every element of a primary_doc.xml lives in this namespace (SEC N-PORT XML specification).
_NS = "{http://www.sec.gov/edgar/nport}"


@dataclass(frozen=True)
class NportHolding:
    """One equity line of a filing. value_usd is signed: negative for a short."""

    isin: str
    name: str
    value_usd: Decimal
    country: str

    @property
    def short(self) -> bool:
        return self.value_usd < 0


def parse_equities(path: Path) -> list[NportHolding]:
    """Common-equity holdings (assetCat EC) that carry an ISIN, in file order.

    Streams the file: each <invstOrSec> is read when its end tag arrives and then cleared, so
    memory stays flat however large the filing is.
    """
    holdings: list[NportHolding] = []
    for _event, element in iterparse(str(path), events=("end",)):
        if element.tag != f"{_NS}invstOrSec":
            continue
        isin = element.find(f"{_NS}identifiers/{_NS}isin")
        if element.findtext(f"{_NS}assetCat") == "EC" and isin is not None:
            holdings.append(
                NportHolding(
                    isin=isin.get("value", ""),
                    name=(element.findtext(f"{_NS}name") or "").strip(),
                    # Decimal straight from the text: the value never passes through a float.
                    value_usd=Decimal(element.findtext(f"{_NS}valUSD") or "0"),
                    country=element.findtext(f"{_NS}invCountry") or "",
                )
            )
        element.clear()
    return holdings
