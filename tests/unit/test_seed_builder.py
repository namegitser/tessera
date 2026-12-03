"""Spec for the seed builder (P01 step 13, "Seeding a realistic portfolio"). Written first."""

from decimal import Decimal
from pathlib import Path

from hypothesis import given
from hypothesis import strategies as st
from seed_builder.listing import apply_isin_changes, composite_ticker, mic_for
from seed_builder.nport import NportHolding, parse_equities
from seed_builder.scale import seed_quantities

# Shaped like a real primary_doc.xml (namespace, nesting, signed values for a short).
FILING = """<?xml version="1.0" encoding="UTF-8"?>
<edgarSubmission xmlns="http://www.sec.gov/edgar/nport" xmlns:com="http://www.sec.gov/edgar/common">
  <formData><invstOrSecs>
    <invstOrSec>
      <name>Abbott Laboratories</name><cusip>002824100</cusip>
      <identifiers><isin value="US0028241000"/></identifiers>
      <balance>310437.00000000</balance><units>NS</units><curCd>USD</curCd>
      <valUSD>38894651.73000000</valUSD><payoffProfile>Long</payoffProfile>
      <assetCat>EC</assetCat><invCountry>US</invCountry>
    </invstOrSec>
    <invstOrSec>
      <name>Acushnet Holdings Corp</name><cusip>005098108</cusip>
      <identifiers><isin value="US0050981085"/></identifiers>
      <balance>-357842.00000000</balance><units>NS</units><curCd>USD</curCd>
      <valUSD>-28562948.44000000</valUSD><payoffProfile>Short</payoffProfile>
      <assetCat>EC</assetCat><invCountry>US</invCountry>
    </invstOrSec>
    <invstOrSec>
      <name>State Street Institutional Investment Trust</name><cusip>857492706</cusip>
      <identifiers><isin value="US8574927062"/></identifiers>
      <balance>1000.0</balance><units>NS</units><curCd>USD</curCd>
      <valUSD>1000.00</valUSD><payoffProfile>Long</payoffProfile>
      <assetCat>STIV</assetCat><invCountry>US</invCountry>
    </invstOrSec>
  </invstOrSecs></formData>
</edgarSubmission>
"""


def test_parses_equities_with_signed_values(tmp_path: Path) -> None:
    path = tmp_path / "primary_doc.xml"
    path.write_text(FILING, encoding="utf-8")

    holdings = parse_equities(path)

    # The cash sweep fund (assetCat STIV) is not an equity and is dropped.
    assert [h.isin for h in holdings] == ["US0028241000", "US0050981085"]
    assert holdings[0].value_usd == Decimal("38894651.73000000")
    assert holdings[1].value_usd == Decimal("-28562948.44000000") and holdings[1].short
    assert all(isinstance(h.value_usd, Decimal) for h in holdings)


def test_worked_example_from_the_phase_doc() -> None:
    # w = 180,000,000 / 9,000,000,000 = 0.02; target = 0.02 * 250,000,000 = 5,000,000.00;
    # q = floor(5,000,000.00 / 180.00) = floor(27,777.78) = 27,777 shares.
    q = seed_quantities(
        values={"A": Decimal("180000000"), "B": Decimal("8820000000")},
        prices={"A": Decimal("180.00"), "B": Decimal("50.00")},
        lots={"A": Decimal(1), "B": Decimal(1)},
        book_size=Decimal("250000000"),
    )
    assert q["A"] == Decimal(27777)


def test_a_short_keeps_its_sign() -> None:
    q = seed_quantities(
        values={"L": Decimal("150"), "S": Decimal("-50")},
        prices={"L": Decimal("10.00"), "S": Decimal("20.00")},
        lots={"L": Decimal(1), "S": Decimal(1)},
        book_size=Decimal("1000"),
    )
    # weights 150/100 = 1.5 and -50/100 = -0.5 of a 1,000 book: 1,500 long, -500 short.
    assert q == {"L": Decimal(150), "S": Decimal(-25)}


_money = st.decimals(min_value=Decimal("0.05"), max_value=Decimal("5000"), places=2)
_book = st.dictionaries(
    keys=st.text(alphabet="ABCDEFGH", min_size=1, max_size=3),
    values=st.tuples(
        st.decimals(min_value=Decimal("1000"), max_value=Decimal("1e9"), places=2),  # value
        _money,  # price
        st.sampled_from([Decimal(1), Decimal(25), Decimal(100)]),  # lot
        st.booleans(),  # short?
    ),
    min_size=1,
    max_size=30,
)


@given(book=_book, size=st.decimals(min_value=Decimal("1e6"), max_value=Decimal("5e8"), places=0))
def test_never_exceeds_target_and_misses_by_less_than_a_lot_per_holding(
    book: dict[str, tuple[Decimal, Decimal, Decimal, bool]], size: Decimal
) -> None:
    values = {k: (-v if short else v) for k, (v, _, _, short) in book.items()}
    if sum(values.values()) <= 0:
        return  # a net-short or zero-net filing has no meaningful weights; not a real seed
    prices = {k: p for k, (_, p, _, _) in book.items()}
    lots = {k: lot for k, (_, _, lot, _) in book.items()}

    q = seed_quantities(values, prices, lots, size)

    exposure = sum(q[k] * prices[k] for k in q)
    one_lot_each = sum(lots[k] * prices[k] for k in q)
    assert exposure <= size
    assert size - exposure < one_lot_each
    assert all(q[k] % lots[k] == 0 for k in q)


def test_isin_changes_are_applied() -> None:
    kotak = NportHolding("INE237A01028", "Kotak Mahindra Bank Ltd", Decimal("7462025.49"), "IN")
    other = NportHolding("INE002A01018", "Reliance Industries Ltd", Decimal("100"), "IN")

    changed = apply_isin_changes([kotak, other], {"INE237A01028": "INE237A01036"})

    assert [h.isin for h in changed] == ["INE237A01036", "INE002A01018"]
    assert changed[0].value_usd == kotak.value_usd  # only the identifier changes, never the value


def test_ticker_comes_from_the_composite_listing() -> None:
    # OpenFIGI lists every US venue a stock trades on; only the composite ("US") gives the ticker
    # without claiming a venue. Which exchange is primary comes from the SEC's ticker file.
    listings: list[dict[str, str | None]] = [
        {"ticker": "AAPL", "exchCode": "UQ"},
        {"ticker": "AAPL", "exchCode": "US"},
        {"ticker": "AAPL", "exchCode": "UN"},
    ]
    assert composite_ticker(listings) == "AAPL"
    assert composite_ticker([{"ticker": "X", "exchCode": "LN"}]) is None


def test_sec_exchange_names_map_to_mics() -> None:
    assert mic_for("NYSE") == "XNYS"
    assert mic_for("Nasdaq") == "XNAS"
    assert mic_for("OTC") is None  # not a venue the generator trades on
