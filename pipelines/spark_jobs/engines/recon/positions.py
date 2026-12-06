"""Position reconciliation (P05 deep dive §8): full outer match, classify, decompose, hint.

Key = (counterparty, account, security_id). Each joined pair is classified:
    only fund side            -> INTERNAL_ONLY
    only counterparty side    -> EXTERNAL_ONLY (UNMAPPED if its identifier did not resolve)
    both, outside tolerance   -> QUANTITY > PRICE > MARKET_VALUE (first failing check wins: a
                                 quantity difference explains an MV difference, not vice versa)
The MV difference is split exactly into
    q_f*P_f - q_e*P_e = (q_f - q_e)*P_e  +  q_f*(P_f - P_e)
                        quantity effect     price effect
and converted to USD with ONE rate, rounded half-even to cents once (Break.diff_base).
"""

from dataclasses import dataclass, replace
from datetime import date
from decimal import Decimal

from spark_jobs.engines.recon.cause_hints import (
    SplitAction,
    UnsettledTrade,
    split_hint,
    timing_hint,
)
from spark_jobs.engines.recon.model import (
    Break,
    PositionTolerance,
    Tolerances,
    natural_key,
    to_base,
)


@dataclass(frozen=True)
class Holding:
    counterparty_id: str
    account_id: str
    book_id: str | None
    security_id: str | None  # None = the counterparty's identifier did not resolve
    ext_id: str  # e.g. "CUSIP:STOCKA001" (fund side: the security_id itself)
    quantity: Decimal  # signed
    price: Decimal
    currency: str
    multiplier: Decimal = Decimal(1)
    asset_class: str | None = None

    @property
    def mv(self) -> Decimal:
        return self.quantity * self.price * self.multiplier


def classify(
    i: Holding | None, e: Holding | None, tol: PositionTolerance, fx: Decimal
) -> Break | None:
    """One joined pair -> its break, or None when it matches within tolerance."""
    side = i if i is not None else e
    assert side is not None  # noqa: S101 (a pair always has at least one side)
    instrument = side.security_id or side.ext_id
    key = natural_key("POSITION", side.counterparty_id, side.account_id, instrument)
    base = Break(  # the fields every outcome shares; each case below fills in its numbers
        recon_type="POSITION",
        break_type="",
        natural_key=key,
        counterparty_id=side.counterparty_id,
        account_id=side.account_id,
        book_id=side.book_id,
        security_id=side.security_id,
        currency=side.currency,
        diff_local=Decimal(0),
        fx_rate=fx,
    )
    if e is None:
        assert i is not None  # noqa: S101
        return replace(
            base,
            break_type="INTERNAL_ONLY",
            diff_local=i.mv,
            internal_qty=i.quantity,
            internal_price=i.price,
            internal_amount_local=i.mv,
            qty_effect_local=i.mv,
            price_effect_local=Decimal(0),
        )
    if i is None:
        return replace(
            base,
            break_type="UNMAPPED" if e.security_id is None else "EXTERNAL_ONLY",
            diff_local=-e.mv,
            external_qty=e.quantity,
            external_price=e.price,
            external_amount_local=e.mv,
            qty_effect_local=-e.mv,
            price_effect_local=Decimal(0),
        )
    dq, dp = i.quantity - e.quantity, i.price - e.price
    d_mv = i.mv - e.mv
    qty_ok = abs(dq) <= tol.qty_abs
    px_ok = abs(dp) <= max(tol.px_pct * abs(i.price), tol.px_abs)
    mv_ok = abs(to_base(d_mv, fx)) <= max(tol.mv_abs_base, tol.mv_pct * abs(to_base(i.mv, fx)))
    if qty_ok and px_ok and mv_ok:
        return None
    return replace(
        base,
        break_type="QUANTITY" if not qty_ok else "PRICE" if not px_ok else "MARKET_VALUE",
        diff_local=d_mv,
        internal_qty=i.quantity,
        external_qty=e.quantity,
        internal_price=i.price,
        external_price=e.price,
        internal_amount_local=i.mv,
        external_amount_local=e.mv,
        qty_effect_local=dq * e.price * i.multiplier,
        price_effect_local=i.quantity * dp * i.multiplier,
    )


def match_positions(
    internal: list[Holding],
    external: list[Holding],
    tolerances: Tolerances,
    fx: dict[str, Decimal],
    business_date: date,
    unsettled: dict[tuple[str | None, str], list[UnsettledTrade]] | None = None,
    splits: dict[str, list[SplitAction]] | None = None,
) -> list[Break]:
    """All position breaks for one date, with TIMING / MISSED_CORP_ACTION hints on quantity breaks.

    `fx` maps currency -> local units per USD (USD -> 1). `unsettled` is keyed by (book, security).
    """

    def key(h: Holding) -> tuple[str, str, str]:
        return (h.counterparty_id, h.account_id, h.security_id or f"?{h.ext_id}")

    fund = {key(h): h for h in internal}
    ext = {key(h): h for h in external}
    breaks = []
    for k in sorted(fund.keys() | ext.keys()):
        i, e = fund.get(k), ext.get(k)
        side = i if i is not None else e
        assert side is not None  # noqa: S101
        tol = tolerances.for_class(side.asset_class)
        b = classify(i, e, tol, fx[side.currency])
        if b is None:
            continue
        if b.break_type in ("QUANTITY", "INTERNAL_ONLY", "EXTERNAL_ONLY") and side.security_id:
            q_f = i.quantity if i else Decimal(0)
            q_e = e.quantity if e else Decimal(0)
            hint = timing_hint(
                q_f - q_e,
                (unsettled or {}).get((side.book_id, side.security_id), []),
                business_date,
            )
            if hint is None and i is not None and e is not None:
                hint = split_hint(
                    q_f,
                    q_e,
                    (splits or {}).get(side.security_id, []),
                    business_date,
                    tolerances.split_window_bd,
                )
            if hint is not None:
                b = replace(b, rule_cause_hint=hint[0], rule_evidence=hint[1])
        breaks.append(b)
    return breaks
