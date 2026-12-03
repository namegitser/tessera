"""Spec for the daily-close loaders (P01 step 14 input; blueprint §3.1 sources). Written first."""

import io
import math
import zipfile
from decimal import Decimal

from tick_replayer.closes import parse_bhavcopy, yahoo_close

HEADER = "TradDt,TckrSymb,ISIN,SctySrs,ClsPric,PrvsClsgPric\n"


def _zip(csv_text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        z.writestr("BhavCopy_NSE_CM_0_0_0_20260313_F_0000.csv", csv_text)
    return buffer.getvalue()


def test_bhavcopy_keeps_ordinary_shares_with_exact_closes() -> None:
    rows = parse_bhavcopy(
        _zip(
            HEADER
            + "2026-03-13,KOTAKBANK,INE237A01036,EQ,366.85,375.30\n"
            + "2026-03-13,INDIGRID,INE219X23014,IV,164.99,164.65\n"  # InvIT units, not a share
            + "2026-03-13,76IGT26,INE219X07207,ND,1064.00,1053.20\n"  # a bond
        )
    )
    assert rows == {"INE237A01036": ("KOTAKBANK", Decimal("366.85"))}
    assert str(rows["INE237A01036"][1]) == "366.85"  # straight from the text, no float


def test_yahoo_floats_become_cents() -> None:
    assert yahoo_close(255.75999450683594) == Decimal("255.76")
    assert yahoo_close(250.11999511718750) == Decimal("250.12")
    assert yahoo_close(math.nan) is None  # no trade that day: no price, never a made-up one
