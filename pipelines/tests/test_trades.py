"""Spec for bitemporal trades: conform_trades and as-of queries (P02 steps 11-13). Written first.

Events go through the real step-9 sink into bronze.trades_raw with chosen broker timestamps, so
known_from is exactly the times of the phase doc's worked example (P02 "Domain concepts").
"""

import itertools
from datetime import UTC, date, datetime
from decimal import Decimal

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pyspark.sql import SparkSession

from spark_jobs.common.bitemporal import as_of, restatement_diff
from spark_jobs.conform.trades import QUARANTINE, TRADES, conform_trades
from tessera_core.knowledge import cutoff
from trade_events import DAY1, STOCK_A, Topic, at, trade
from trade_events import securities as _securities
from trade_events import worked_example as _worked_example

LATER = datetime(2026, 3, 31, tzinfo=UTC)  # a cut-off after every event below
# A well-formed id the security master does not know (the Avro contract types security_id as a
# uuid, so a non-UUID string would fail decoding instead: a different quarantine reason).
UNKNOWN = "00000000-0000-5000-8000-0000000000ff"


# The worked example's table: (trade_id, version, signed qty, known_from, known_to).
EXPECTED = {
    ("TR-0001", 1, Decimal("1000"), at(2, 15, 0), None),
    ("TR-0100", 1, Decimal("250"), at(16, 14, 2), at(16, 16, 45)),
    ("TR-0100", 2, Decimal("200"), at(16, 16, 45), None),
    ("TR-0101", 1, Decimal("50"), at(16, 15, 5), at(16, 15, 40)),
    ("TR-0101", 2, Decimal("0"), at(16, 15, 40), None),
    ("TR-0102", 1, Decimal("100"), at(17, 12, 30), None),
}


def _rows(spark: SparkSession) -> set[tuple[object, ...]]:
    """The trades table as comparable tuples, timestamps as UTC (collect() would use local time)."""
    rows = spark.sql(f"""
        SELECT trade_id, version, signed_quantity,
               CAST(known_from AS STRING) AS kf, CAST(known_to AS STRING) AS kt FROM {TRADES}
    """).collect()

    def utc(text: str | None) -> datetime | None:
        return None if text is None else datetime.fromisoformat(text).replace(tzinfo=UTC)

    # Decimal compares (and hashes) by value: 1000.0000000000 == 1000.
    return {(r.trade_id, r.version, r.signed_quantity, utc(r.kf), utc(r.kt)) for r in rows}


def _position(spark: SparkSession, k: datetime | None) -> Decimal:
    """Q(Stock A, 2026-03-16 | k); k=None is the current view."""
    trades = spark.table(TRADES)
    view = trades.where("known_to IS NULL") if k is None else as_of(trades, k)
    total = (
        view.where(f"trade_date <= DATE '{DAY1}' AND security_id = '{STOCK_A}'")
        .agg({"signed_quantity": "sum"})
        .collect()[0][0]
    )
    return Decimal(total)


def _quarantined(spark: SparkSession) -> list[tuple[str, str]]:
    return sorted((r.trade_id, r.reason) for r in spark.table(QUARANTINE).collect())


# ---- the worked example -------------------------------------------------------------------------


def test_asof_query_matches_worked_example(spark: SparkSession, tables: list[str]) -> None:
    _securities(spark)
    topic = Topic(spark)
    _worked_example(topic)
    topic.sink()

    conform_trades(spark, LATER)

    assert _position(spark, at(16, 15, 0)) == Decimal("1250")
    assert _position(spark, at(16, 15, 30)) == Decimal("1300")
    assert _position(spark, at(16, 21, 30)) == Decimal("1200")  # the doc's NAV cut-off
    assert _position(spark, cutoff(DAY1)) == Decimal("1200")  # ADR 0013's k: next 07:00 IST
    assert _position(spark, None) == Decimal("1300")
    assert _rows(spark) == EXPECTED


def test_restatement_diff_is_exactly_the_late_trade(spark: SparkSession, tables: list[str]) -> None:
    _securities(spark)
    topic = Topic(spark)
    _worked_example(topic)
    topic.sink()
    conform_trades(spark, LATER)

    diff = restatement_diff(spark.table(TRADES), DAY1, cutoff(DAY1)).collect()

    assert [(r.trade_id, r.version) for r in diff] == [("TR-0102", 1)]


def test_amend_closes_previous_version(spark: SparkSession, tables: list[str]) -> None:
    _securities(spark)
    topic = Topic(spark)
    _worked_example(topic)
    topic.sink()

    conform_trades(spark, LATER)

    v1, v2 = sorted(spark.table(TRADES).where("trade_id = 'TR-0100'").collect(),
                    key=lambda r: r.version)  # fmt: skip
    assert v1.known_to == v2.known_from and v1.is_current is False and v2.is_current is True


def test_cancel_contributes_zero(spark: SparkSession, tables: list[str]) -> None:
    _securities(spark)
    topic = Topic(spark)
    _worked_example(topic)
    topic.sink()

    conform_trades(spark, LATER)

    current = spark.table(TRADES).where("trade_id = 'TR-0101' AND known_to IS NULL").collect()
    assert [(r.status, r.signed_quantity) for r in current] == [("CANCELLED", Decimal(0))]
    assert current[0].quantity == Decimal(50)  # unsigned quantity kept as received


def test_late_trade_visible_only_after_known_from(spark: SparkSession, tables: list[str]) -> None:
    _securities(spark)
    topic = Topic(spark)
    _worked_example(topic)
    topic.sink()

    conform_trades(spark, LATER)

    trades = spark.table(TRADES)
    assert as_of(trades, cutoff(DAY1)).where("trade_id = 'TR-0102'").count() == 0
    assert as_of(trades, at(17, 12, 30)).where("trade_id = 'TR-0102'").count() == 1  # [from, to)
    assert trades.where("trade_id = 'TR-0102' AND known_to IS NULL").count() == 1


def test_batches_give_the_same_table_as_one_run(spark: SparkSession, tables: list[str]) -> None:
    """Runs at three cut-offs (the AMEND arrives in a later run than its NEW) = one big run."""
    _securities(spark)
    topic = Topic(spark)
    _worked_example(topic)
    topic.sink()

    conform_trades(spark, at(16, 15, 30))
    conform_trades(spark, cutoff(DAY1), since=at(16, 15, 30))
    conform_trades(spark, LATER, since=cutoff(DAY1))

    assert _rows(spark) == EXPECTED


def test_conform_trades_idempotent(spark: SparkSession, tables: list[str]) -> None:
    _securities(spark)
    topic = Topic(spark)
    _worked_example(topic)
    topic.send(trade("TR-0200", 1, "NEW", "5", security_id=UNKNOWN), at(16, 17, 0))
    topic.sink()
    conform_trades(spark, LATER)
    before = (_rows(spark), _quarantined(spark))

    again = conform_trades(spark, LATER)

    assert (again.inserted, again.closed, again.quarantined) == (0, 0, 0)
    assert (_rows(spark), _quarantined(spark)) == before


# ---- dedup, quarantine, lifecycle ---------------------------------------------------------------


def test_duplicate_event_id_dropped(spark: SparkSession, tables: list[str]) -> None:
    _securities(spark)
    topic = Topic(spark)
    once = trade("TR-0300", 1, "NEW", "10")
    topic.send(once, at(16, 14, 0))
    topic.send(once, at(16, 14, 1))  # the simulator's duplicate: same event_id, new offset
    topic.sink()
    first = conform_trades(spark, at(16, 23, 0))
    topic.send(once, at(17, 9, 0))  # and again in a later batch
    topic.sink()
    conform_trades(spark, LATER, since=at(16, 23, 0))

    assert spark.table(TRADES).count() == 1 and first.duplicates == 1


def test_unresolved_security_quarantined(spark: SparkSession, tables: list[str]) -> None:
    _securities(spark)
    topic = Topic(spark)
    topic.send(trade("TR-0400", 1, "NEW", "10", security_id=UNKNOWN), at(16, 14, 0))
    topic.sink()

    result = conform_trades(spark, LATER)

    assert spark.table(TRADES).count() == 0 and result.quarantined == 1
    assert _quarantined(spark) == [("TR-0400", "UNRESOLVED_SECURITY")]


def test_an_older_version_arriving_late_is_stale(spark: SparkSession, tables: list[str]) -> None:
    _securities(spark)
    topic = Topic(spark)
    topic.send(trade("TR-0500", 2, "AMEND", "20"), at(16, 15, 0))
    topic.sink()
    conform_trades(spark, at(16, 23, 0))
    topic.send(trade("TR-0500", 1, "NEW", "10"), at(17, 9, 0))  # v1 after v2 was believed
    topic.sink()

    conform_trades(spark, LATER, since=at(16, 23, 0))

    assert [r.version for r in spark.table(TRADES).collect()] == [2]
    assert _quarantined(spark) == [("TR-0500", "STALE_VERSION")]


def test_cancel_is_terminal(spark: SparkSession, tables: list[str]) -> None:
    """#25: after a CANCEL, later versions are quarantined, not believed."""
    _securities(spark)
    topic = Topic(spark)
    topic.send(trade("TR-0600", 1, "NEW", "10"), at(16, 14, 0))
    topic.send(trade("TR-0600", 2, "CANCEL", "10"), at(16, 14, 30))
    topic.send(trade("TR-0600", 3, "AMEND", "12"), at(16, 15, 0))
    topic.sink()

    conform_trades(spark, LATER)

    current = spark.table(TRADES).where("known_to IS NULL").collect()
    assert [(r.version, r.status) for r in current] == [(2, "CANCELLED")]
    assert _quarantined(spark) == [("TR-0600", "AFTER_CANCEL")]


def test_allocate_and_settle_do_not_create_versions(spark: SparkSession, tables: list[str]) -> None:
    _securities(spark)
    topic = Topic(spark)
    topic.send(trade("TR-0700", 1, "NEW", "10"), at(16, 14, 0))
    topic.send(trade("TR-0700", 1, "ALLOCATE", "10"), at(16, 21, 0))  # same version as NEW
    topic.send(trade("TR-0700", 1, "SETTLE", "10"), at(17, 14, 0))
    topic.sink()

    result = conform_trades(spark, LATER)

    assert spark.table(TRADES).count() == 1 and result.skipped == 2
    assert spark.table(QUARANTINE).count() == 0


def test_invalid_events_are_quarantined_with_a_reason(
    spark: SparkSession, tables: list[str]
) -> None:
    _securities(spark)
    topic = Topic(spark)
    topic.send(trade("TR-0800", 1, "NEW", "10", settle_date=date(2026, 3, 13)), at(16, 14, 0))
    topic.send(trade("TR-0801", 1, "NEW", "10", trade_currency="INR"), at(16, 14, 1))
    topic.send(trade("TR-0802", 1, "NEW", "0"), at(16, 14, 2))
    topic.send_raw(b"\x07not avro", at(16, 14, 3))
    topic.sink()

    conform_trades(spark, LATER)

    assert spark.table(TRADES).count() == 0
    reasons = {(r.trade_id, r.reason, r.detail) for r in spark.table(QUARANTINE).collect()}
    assert reasons == {
        ("TR-0800", "INVALID", "settle_date before trade_date"),
        ("TR-0801", "INVALID", "trade_currency INR is not the security's USD"),
        ("TR-0802", "INVALID", "quantity must be positive"),
        (None, "DECODE_ERROR", "not Confluent wire format: magic byte is not 0 (or under 5 bytes)"),
    }


def test_signs_follow_the_side(spark: SparkSession, tables: list[str]) -> None:
    _securities(spark)
    topic = Topic(spark)
    for i, side in enumerate(("BUY", "SELL", "SHORT_SELL", "BUY_TO_COVER")):
        topic.send(trade(f"TR-09{i}", 1, "NEW", "10", side=side), at(16, 14, i))
    topic.sink()

    conform_trades(spark, LATER)

    signs = {r.side: r.signed_quantity for r in spark.table(TRADES).collect()}
    assert signs == {"BUY": Decimal(10), "SELL": Decimal(-10), "SHORT_SELL": Decimal(-10),
                     "BUY_TO_COVER": Decimal(10)}  # fmt: skip


# ---- property: any event sequence ---------------------------------------------------------------

_trade_numbers = itertools.count(1)


@settings(
    max_examples=8, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
@given(st.lists(st.sampled_from(["AMEND", "CANCEL"]), max_size=4))
def test_at_most_one_version_visible_and_reruns_change_nothing(
    spark: SparkSession, tables: list[str], follow_ups: list[str]
) -> None:
    """For any NEW + AMEND/CANCEL sequence of one trade: knowledge intervals never overlap (at any
    instant 0 or 1 version is visible), and a second run inserts and closes nothing."""
    if spark.table("tessera.reference.securities").count() == 0:
        _securities(spark)
    trade_id = f"TR-P{next(_trade_numbers):04d}"
    topic = Topic(spark)
    times = [at(16, 10 + i, 0) for i in range(len(follow_ups) + 1)]
    topic.send(trade(trade_id, 1, "NEW", "10"), times[0])
    for version, (kind, when) in enumerate(zip(follow_ups, times[1:], strict=True), start=2):
        topic.send(trade(trade_id, version, kind, str(10 + version)), when)
    topic.sink()

    conform_trades(spark, LATER)
    again = conform_trades(spark, LATER)

    trades = spark.table(TRADES).where(f"trade_id = '{trade_id}'")
    for instant in [*times, at(16, 9, 0), LATER]:
        assert as_of(trades, instant).count() <= 1
    assert as_of(trades, LATER).count() == 1  # exactly one believed version in the end
    assert (again.inserted, again.closed) == (0, 0)
