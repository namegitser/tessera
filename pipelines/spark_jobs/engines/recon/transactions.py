"""Transaction reconciliation (blueprint §6.6; P05 deep dive §10): trade ID, then fuzzy keys.

Tier 1  exact ID: the broker's client_ref is a fund trade_id. Quantity must be equal and price
        within tolerance, else a QUANTITY / PRICE break on that trade.
Tier 2  fuzzy 1:1 inside blocks (account, security, side, trade_date): equal quantity, price within
        tolerance, scored by (|dprice|, |dcommission|), assigned greedily with sorted-id tie-breaks.
        Two best candidates with the same score but DIFFERENT economics -> AMBIGUOUS, never a guess.
        Identical fills are interchangeable, so any deterministic pairing of them is correct.
Tier 3  many-to-one: a broker row reported at the VWAP of several fund executions. First the
        exact grouping: executions sharing an order_id (trade_event.v1 carries it, optional) whose
        quantities sum to the broker's and whose VWAP is within tolerance. Without one, subsets of
        the block's unmatched executions are searched (at most `subset_cap` candidates, 2^12 =
        4,096 subsets); the smallest VWAP gap within tolerance wins. Over the cap -> AMBIGUOUS.
Leftovers are one-sided: INTERNAL_ONLY (fund trade unknown to the broker) or EXTERNAL_ONLY.
"""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from itertools import combinations

from spark_jobs.engines.recon.model import Break, PositionTolerance, natural_key


@dataclass(frozen=True)
class FundTrade:
    trade_id: str
    counterparty_id: str
    account_id: str
    book_id: str | None
    security_id: str
    side: str  # BUY / SELL
    quantity: Decimal
    price: Decimal
    commission: Decimal
    trade_date: date
    currency: str
    order_id: str | None = None  # executions of one order share it (optional on the contract)

    @property
    def net(self) -> Decimal:
        return self.quantity * self.price + self.commission


@dataclass(frozen=True)
class BrokerTxn:
    broker_ref: str
    client_ref: str | None
    counterparty_id: str
    account_id: str
    book_id: str | None
    security_id: str | None
    side: str
    quantity: Decimal
    price: Decimal
    commission: Decimal
    trade_date: date
    currency: str
    net_amount: Decimal


@dataclass(frozen=True)
class TxnMatch:
    trade_ids: tuple[str, ...]  # one, or several for an n:1 match
    broker_ref: str
    tier: str  # ID, FUZZY, ORDER, MANY_TO_ONE


def _price_ok(fund_price: Decimal, broker_price: Decimal, tol: PositionTolerance) -> bool:
    return abs(fund_price - broker_price) <= max(tol.px_pct * abs(fund_price), tol.px_abs)


def _vwap(fills: tuple[FundTrade, ...] | list[FundTrade]) -> Decimal:
    return sum((t.quantity * t.price for t in fills), Decimal(0)) / sum(
        (t.quantity for t in fills), Decimal(0)
    )


def _block(x: FundTrade | BrokerTxn) -> tuple[str, str | None, str, date]:
    return (x.account_id, x.security_id, x.side, x.trade_date)


def _break(btype: str, fund: list[FundTrade], b: BrokerTxn | None, fx: dict[str, Decimal]) -> Break:
    side = fund[0] if fund else b
    assert side is not None  # noqa: S101 (a break has at least one side)
    f_net = sum((t.net for t in fund), Decimal(0)) if fund else None
    instrument = b.broker_ref if b else fund[0].trade_id  # the broker row names a pair's break
    return Break(
        recon_type="TRANSACTION",
        break_type=btype,
        natural_key=natural_key("TRANSACTION", side.counterparty_id, side.account_id, instrument),
        counterparty_id=side.counterparty_id,
        account_id=side.account_id,
        book_id=side.book_id,
        security_id=side.security_id,
        currency=side.currency,
        # An AMBIGUOUS break has no single counterpart, so no meaningful amount.
        diff_local=Decimal(0)
        if btype == "AMBIGUOUS"
        else (f_net or Decimal(0)) - (b.net_amount if b else Decimal(0)),
        fx_rate=fx[side.currency],
        internal_qty=sum((t.quantity for t in fund), Decimal(0)) if fund else None,
        external_qty=b.quantity if b else None,
        internal_amount_local=f_net,
        external_amount_local=b.net_amount if b else None,
        rule_evidence={
            "trade_ids": [t.trade_id for t in fund],
            "broker_ref": b.broker_ref if b else None,
        },
    )


def match_transactions(
    fund: list[FundTrade],
    broker: list[BrokerTxn],
    tol: PositionTolerance,
    subset_cap: int,
    fx: dict[str, Decimal],
) -> tuple[list[TxnMatch], list[Break]]:
    fund_by_id = {t.trade_id: t for t in fund}
    open_fund = dict(sorted(fund_by_id.items()))
    open_broker = {b.broker_ref: b for b in sorted(broker, key=lambda b: b.broker_ref)}
    matches: list[TxnMatch] = []
    breaks: list[Break] = []

    # Tier 1: exact ID.
    for ref, b in list(open_broker.items()):
        t = open_fund.get(b.client_ref or "")
        if t is None:
            continue
        del open_broker[ref], open_fund[t.trade_id]
        if t.quantity != b.quantity:
            breaks.append(_break("QUANTITY", [t], b, fx))
        elif not _price_ok(t.price, b.price, tol):
            breaks.append(_break("PRICE", [t], b, fx))
        else:
            matches.append(TxnMatch((t.trade_id,), ref, "ID"))

    # Tier 2: fuzzy 1:1 within blocks.
    for ref, b in list(open_broker.items()):
        candidates = [
            t
            for t in open_fund.values()
            if _block(t) == _block(b)
            and t.quantity == b.quantity
            and _price_ok(t.price, b.price, tol)
        ]
        if not candidates:
            continue
        scored = sorted(
            candidates,
            key=lambda t: (abs(t.price - b.price), abs(t.commission - b.commission), t.trade_id),
        )
        best = scored[0]
        tied = [
            t
            for t in scored
            if (abs(t.price - b.price), abs(t.commission - b.commission))
            == (abs(best.price - b.price), abs(best.commission - b.commission))
        ]
        if len({(t.price, t.commission) for t in tied}) > 1:  # same score, different economics
            del open_broker[ref]
            for t in tied:  # they go to a human with the broker row, not as separate breaks
                del open_fund[t.trade_id]
            breaks.append(_break("AMBIGUOUS", tied, b, fx))
            continue
        del open_broker[ref], open_fund[best.trade_id]
        matches.append(TxnMatch((best.trade_id,), ref, "FUZZY"))

    # Tier 3: many-to-one at VWAP; an order's executions first (exact grouping), then subsets.
    for ref, b in list(open_broker.items()):
        candidates = [t for t in open_fund.values() if _block(t) == _block(b)]
        if len(candidates) < 2:
            continue
        orders: dict[str, list[FundTrade]] = {}
        for t in candidates:
            if t.order_id:
                orders.setdefault(t.order_id, []).append(t)
        order_fit = next(
            (
                fills
                for _, fills in sorted(orders.items())
                if len(fills) >= 2
                and sum((t.quantity for t in fills), Decimal(0)) == b.quantity
                and _price_ok(_vwap(fills), b.price, tol)
            ),
            None,
        )
        if order_fit is not None:
            del open_broker[ref]
            for t in order_fit:
                del open_fund[t.trade_id]
            matches.append(TxnMatch(tuple(t.trade_id for t in order_fit), ref, "ORDER"))
            continue
        if len(candidates) > subset_cap:
            del open_broker[ref]
            for t in candidates:
                del open_fund[t.trade_id]
            breaks.append(_break("AMBIGUOUS", candidates, b, fx))
            continue
        best_set: tuple[FundTrade, ...] | None = None
        best_gap: Decimal | None = None
        for size in range(2, len(candidates) + 1):
            for subset in combinations(candidates, size):  # candidates are in trade_id order
                qty = sum((t.quantity for t in subset), Decimal(0))
                if qty != b.quantity:
                    continue
                vwap = _vwap(subset)
                if not _price_ok(vwap, b.price, tol):
                    continue
                gap = abs(vwap - b.price)
                if (
                    best_gap is None or gap < best_gap
                ):  # strict: the first (sorted) subset wins ties
                    best_set, best_gap = subset, gap
        if best_set is not None:
            del open_broker[ref]
            for t in best_set:
                del open_fund[t.trade_id]
            matches.append(TxnMatch(tuple(t.trade_id for t in best_set), ref, "MANY_TO_ONE"))

    breaks += [_break("INTERNAL_ONLY", [t], None, fx) for t in open_fund.values()]
    breaks += [_break("EXTERNAL_ONLY", [], b, fx) for b in open_broker.values()]
    return matches, breaks
