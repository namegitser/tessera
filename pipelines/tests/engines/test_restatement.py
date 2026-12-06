"""Spec for restatement (P03 steps 16-17; deep dive §10). Written first.

The chain runs inside an Iceberg branch without the lots step (the tax-lot engine is HAND-BUILT);
a vendor price correction known after k creates the difference. The doc's late-trade example
(TR-0102, +90.00) needs the lot engine, so its full re-run is a strict xfail until then.
"""

from datetime import UTC, datetime
from decimal import Decimal
from functools import partial

import pytest
from pyspark.sql import SparkSession

from engine_fixtures import DAY1, run_chain, seed
from spark_jobs.engines.nav_signoff import sign
from spark_jobs.engines.run_accruals import run_accruals
from spark_jobs.engines.run_attribution import run_attribution
from spark_jobs.engines.run_corp_actions import run_corp_actions
from spark_jobs.engines.run_journal import run_journal
from spark_jobs.engines.run_nav import run_nav
from spark_jobs.engines.run_pricing import run_pricing
from spark_jobs.engines.run_restatement import Step, decide, run_restatement

D = Decimal
NOW = datetime(2026, 3, 18, tzinfo=UTC)
NO_LOTS: list[Step] = [
    run_corp_actions,
    run_pricing,
    run_accruals,
    run_journal,
    partial(run_nav, restating=True),
    run_attribution,
]
NAV = "tessera.accounting.nav"


def _signed_off_day1(spark: SparkSession) -> None:
    seed(spark)
    run_chain(spark)
    sign(spark, DAY1, "REVIEW", maker="ana", checker=None)
    sign(spark, DAY1, "SIGN_OFF", maker=None, checker="raj")


def _correct_price(spark: SparkSession, close: str) -> None:
    """The vendor re-sends Stock A's Day 1 close on 17 March 09:00 (a bitemporal correction)."""
    spark.sql("""UPDATE tessera.market.prices_eod
                 SET known_to = TIMESTAMP '2026-03-17 09:00:00', is_current = false
                 WHERE security_id = 'A' AND price_date = DATE '2026-03-16'""")
    spark.sql(f"""INSERT INTO tessera.market.prices_eod VALUES
                  ('A', DATE '2026-03-16', {close}, 'USD', 'yfinance.us_eod',
                   TIMESTAMP '2026-03-17 09:00:00', NULL, true, 'fix')""")  # noqa: S608


def _navs(spark: SparkSession) -> list[tuple[str, int, str]]:
    return sorted(
        (r.share_class_id, r.nav_version, r.nav_status) for r in spark.table(NAV).collect()
    )


def test_late_trade_restatement_decision_90() -> None:
    """P03 §10: +90.00 on 1,616,575.78 is 0.0056%, below 0.5% -> correct forward."""
    d = decide(D("1616575.78"), D("1616665.78"))

    assert (d.diff, d.diff_pct, d.decision) == (D("90.00"), D("0.0000557"), "CORRECT_FORWARD")
    assert decide(D(100), D(100)).decision == "NO_CHANGE"
    assert decide(D(100), D("100.60")).decision == "RESTATE"


def test_restatement_below_materiality_keeps_dealing_nav(
    spark: SparkSession, tables: list[str]
) -> None:
    _signed_off_day1(spark)
    _correct_price(spark, "116.00")
    before = _navs(spark)

    result = run_restatement(spark, DAY1, NOW, approve=True, steps=NO_LOTS)

    assert result.decision.decision == "CORRECT_FORWARD" and not result.published
    assert D(0) < result.decision.diff < D(1200)  # +1,200 of MV, less the extra performance fee
    assert _navs(spark) == before == [("A", 1, "SIGNED_OFF"), ("I", 1, "SIGNED_OFF")]
    (row,) = spark.table("tessera.accounting.restatements").collect()
    assert row.decision == "CORRECT_FORWARD" and row.diff == result.decision.diff


def test_restatement_never_overwrites_published_partition(
    spark: SparkSession, tables: list[str]
) -> None:
    _signed_off_day1(spark)
    _correct_price(spark, "116.00")
    published = sorted(tuple(r) for r in spark.table("tessera.accounting.positions_eod").collect())

    run_restatement(spark, DAY1, NOW, steps=NO_LOTS)

    assert (
        sorted(tuple(r) for r in spark.table("tessera.accounting.positions_eod").collect())
        == published
    )
    refs = {r.name for r in spark.sql(f"SELECT name FROM {NAV}.refs").collect()}
    assert refs == {"main"}  # the restatement branch is always dropped


def test_restatement_above_materiality_creates_version_2_and_marks_restated(
    spark: SparkSession, tables: list[str]
) -> None:
    _signed_off_day1(spark)
    _correct_price(spark, "150.00")  # +42,000 of MV: well above 0.5% of NAV

    result = run_restatement(spark, DAY1, NOW, approve=True, steps=NO_LOTS)

    assert result.decision.decision == "RESTATE" and result.published
    assert _navs(spark) == [
        ("A", 1, "SIGNED_OFF"),
        ("A", 2, "DRAFT"),
        ("I", 1, "SIGNED_OFF"),
        ("I", 2, "DRAFT"),
    ]
    sign(spark, DAY1, "REVIEW", maker="ana", checker=None)
    sign(spark, DAY1, "SIGN_OFF", maker=None, checker="raj")
    assert _navs(spark) == [
        ("A", 1, "RESTATED"),
        ("A", 2, "SIGNED_OFF"),
        ("I", 1, "RESTATED"),
        ("I", 2, "SIGNED_OFF"),
    ]


def test_only_signed_off_navs_are_restated(spark: SparkSession, tables: list[str]) -> None:
    seed(spark)
    run_chain(spark)  # DRAFT

    with pytest.raises(ValueError, match="signed-off"):
        run_restatement(spark, DAY1, NOW, steps=NO_LOTS)


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="HAND-BUILT tax-lot engine")
def test_late_trade_restatement_diff_90(spark: SparkSession, tables: list[str]) -> None:
    """The full chain (lots included) at k = now picks up TR-0102 (100 A @ 114, known 17 March)."""
    _signed_off_day1(spark)
    spark.sql("""INSERT INTO tessera.trading.trades VALUES
        ('TR-0102', 1, 'e9', 'NEW', 'ACTIVE', 'TSR', 'TSR-USLS', 'A', 'BUY', 100, 100, 114, 10, 0,
         'USD', 'USD', DATE '2026-03-16', DATE '2026-03-17', 'BRK', NULL,
         TIMESTAMP '2026-03-17 12:30:00', DATE '2026-03-16', NULL,
         TIMESTAMP '2026-03-17 12:30:00', NULL, true, 'late')""")

    result = run_restatement(spark, DAY1, NOW, steps=None)

    assert result.decision.decision == "CORRECT_FORWARD"
    assert result.explaining == ["TR-0102:1"]
