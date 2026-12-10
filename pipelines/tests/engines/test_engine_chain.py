"""End-to-end spec of the engine chain on Part 22 Day 1 with the two-class configuration (P03 steps
14-15): corporate actions -> pricing -> accruals -> journal -> NAV -> attribution.

Today's lot quantities are seeded (the tax-lot engine is HAND-BUILT by the owner); everything after
them runs for real. Expected values: the P03 §8 two-class worked example and §9 components. This is
an engine spec built from the phase doc, not the golden-day test (the owner's spreadsheet, P03 S5).
"""

from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from engine_fixtures import DAY1, K, run_chain, seed
from spark_jobs.engines.nav_signoff import apply, sign
from spark_jobs.engines.run_nav import run_nav

D = Decimal


def test_part22_two_class_chain(spark: SparkSession, tables: list[str]) -> None:
    seed(spark)

    result = run_chain(spark)

    navs = {r.share_class_id: r for r in spark.table("tessera.accounting.nav").collect()}
    assert (navs["A"].nav, navs["A"].nav_per_share) == (D("969156.38"), D("16.1526"))
    assert (navs["I"].nav, navs["I"].nav_per_share) == (D("646243.27"), D("16.1561"))
    assert {r.nav_status for r in navs.values()} == {"DRAFT"}
    lines = {(x.security_id, x.component): x.amount for x in result.lines}
    assert lines[("A", "price")] == D("5000.00") and lines[("A", "trading")] == D("600.00")
    assert lines[("B", "price")] == D("500.00")  # split-adjusted: 48.00 -> 24.00
    assert (lines[("C", "price")], lines[("C", "fx")]) == (D("238.10"), D("-142.29"))
    assert result.residual == D("0.00") and navs["A"].residual_flag is False
    unbalanced = spark.sql("""
        SELECT entry_id FROM tessera.accounting.journal_entries
        GROUP BY entry_id HAVING sum(debit) <> sum(credit)""").count()
    assert unbalanced == 0


def test_rerun_is_identical_and_signed_off_nav_is_never_overwritten(
    spark: SparkSession, tables: list[str]
) -> None:
    seed(spark)
    run_chain(spark)
    before = sorted(
        (r.share_class_id, r.nav, r.nav_version)
        for r in spark.table("tessera.accounting.nav").collect()
    )

    run_chain(spark)  # a re-run of a DRAFT day replaces it with the same numbers

    after = sorted(
        (r.share_class_id, r.nav, r.nav_version)
        for r in spark.table("tessera.accounting.nav").collect()
    )
    assert after == before
    assert sign(spark, DAY1, "REVIEW", maker="ana", checker=None) == "REVIEWED"
    with pytest.raises(ValueError, match="checker"):
        sign(spark, DAY1, "SIGN_OFF", maker=None, checker="ana")  # the reviewer cannot sign off
    assert sign(spark, DAY1, "SIGN_OFF", maker=None, checker="raj") == "SIGNED_OFF"
    with pytest.raises(ValueError, match="restatement"):
        run_nav(spark, DAY1, K)


def test_console_signoff_applies_once_and_only_to_its_version(
    spark: SparkSession, tables: list[str]
) -> None:
    """P10 step 20: nav_signoff_apply mirrors the console's sign-off; re-running changes nothing."""
    seed(spark)
    run_chain(spark)
    with pytest.raises(ValueError, match="latest NAV"):
        apply(spark, DAY1, 2, maker="arjun", checker="finance_lead")  # v2 was never computed
    assert apply(spark, DAY1, 1, maker="arjun", checker="finance_lead") == "SIGNED_OFF"
    assert apply(spark, DAY1, 1, maker="arjun", checker="finance_lead") == "SIGNED_OFF"  # no-op
    navs = spark.table("tessera.accounting.nav").collect()
    assert {(r.nav_status, r.maker, r.checker) for r in navs} == {
        ("SIGNED_OFF", "arjun", "finance_lead")
    }


def test_ops_mart_facts_follow_the_latest_nav(spark: SparkSession, tables: list[str]) -> None:
    from spark_jobs.marts.ops_mart import build_ops_mart

    seed(spark)
    run_chain(spark)

    counts = build_ops_mart(spark, DAY1, K)

    facts = {r.share_class_id: r for r in spark.table("tessera.ops_mart.fact_nav_daily").collect()}
    assert counts == {"fact_nav_daily": 2, "fact_position_daily": 3}
    assert facts["A"].nav_per_share == D("16.1526") and facts["A"].residual_base == D("0.00")
    assert facts["A"].mgmt_fee_accrued == D("39.69") and facts["A"].perf_fee_accrued == D("789.09")
