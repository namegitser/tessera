"""Getting risk_mart data into NumPy (phase doc §2, "The Decimal/float boundary"; ADR 0018).

`to_float_vector` is the ONE place where money (Decimal market values) becomes float64. Outputs go
back through `to_cents`. Session 1 has the pure pivots; the PyIceberg loader that feeds them
arrives with `jobs/risk_daily.py` in session 2.
"""

from collections.abc import Iterable, Mapping, Sequence
from decimal import ROUND_HALF_UP, Decimal

import numpy as np
from numpy.typing import NDArray

MIN_HISTORY_DAYS = 500  # historical VaR window (blueprint §8.1)
CENT = Decimal("0.01")


def to_float_vector(values: Sequence[Decimal | None]) -> NDArray[np.float64]:
    """Decimal market values → float64. An unvalued position (None) contributes 0 risk; the
    pricing step has already listed it in accounting.engine_exceptions."""
    return np.array([float(v) if v is not None else 0.0 for v in values], dtype=np.float64)


def to_cents(x: float) -> Decimal:
    """A risk statistic → a DECIMAL(38,10) money column: rounded once to cents, half-up."""
    return Decimal(str(x)).quantize(CENT, rounding=ROUND_HALF_UP)


def returns_matrix(
    rows: Iterable[tuple[str, str, float]],
) -> tuple[list[str], list[str], NDArray[np.float64]]:
    """(business_date, security_id, return) rows → (dates, ids, T×N matrix), NaN where missing."""
    data = list(rows)
    dates = sorted({r[0] for r in data})
    ids = sorted({r[1] for r in data})
    row_of = {d: i for i, d in enumerate(dates)}
    col_of = {s: j for j, s in enumerate(ids)}
    matrix = np.full((len(dates), len(ids)), np.nan)
    for d, s, r in data:
        matrix[row_of[d], col_of[s]] = r
    return dates, ids, matrix


def short_history(counts: Mapping[str, int], min_days: int = MIN_HISTORY_DAYS) -> list[str]:
    """Securities with fewer than `min_days` returns: they need a proxy, and var_results lists
    them (pitfall 18: a silent proxy makes a reviewer trust a number that is mostly a model)."""
    return sorted(s for s, n in counts.items() if n < min_days)
