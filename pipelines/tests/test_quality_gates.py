"""Specs for the quality gates (P06 step 8; deep dive §9; blueprint §7.4). Written first.

A gate runs the checks listed for it in pipelines/quality/checks.yaml, writes every result to
meta.dq_results BEFORE deciding, opens one SEV1 incident per failed BLOCK check, routes failed
WARN checks (reasonableness -> price review queue, others -> SEV3 incident) and fails closed: a
check that crashes counts as a failure.
"""

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql import SparkSession

from engine_fixtures import insert
from spark_jobs.quality.checks import CHECKS, FAMILIES, GATES, Check, load_checks
from spark_jobs.quality.gate import GateFailed, decide, run_gate

D = Decimal
DAY0, DAY1 = date(2026, 3, 13), date(2026, 3, 16)
RECEIVED = datetime(2026, 3, 16, 22, 0, tzinfo=UTC)


class Sink:
    """Captures what the gate would send to Postgres (ops.incidents, ops.price_review_queue)."""

    def __init__(self) -> None:
        self.incidents: list[tuple[str, str]] = []  # (check_name, severity)
        self.reviews: list[tuple[str, list[str]]] = []  # (check_name, keys)

    def incident(self, row: dict[str, Any], severity: str, summary: str) -> None:
        self.incidents.append((row["check_name"], severity))

    def review(self, row: dict[str, Any], keys: list[str]) -> None:
        self.reviews.append((row["check_name"], keys))


# ---------- pure: configuration and the decision rule ----------


def test_checks_yaml_is_complete_and_valid() -> None:
    names = set()
    for gate in GATES:
        for check in load_checks(gate):
            assert check.severity in ("BLOCK", "WARN"), check
            assert check.family in FAMILIES, check
            assert check.source.exists(), f"{check.name}: {check.source} missing"
            names.add(check.name)
    assert len(names) >= 10, "every gate has its checks"
    assert CHECKS.exists()


def _row(severity: str, status: str, family: str = "VALIDITY") -> dict[str, Any]:
    return {
        "check_name": f"c.{severity}.{status}",
        "severity": severity,
        "status": status,
        "check_family": family,
    }


def test_check_error_fails_closed() -> None:
    blocking, warnings = decide([_row("BLOCK", "ERROR"), _row("BLOCK", "PASS")])
    assert [r["status"] for r in blocking] == ["ERROR"]
    assert warnings == []


def test_reasonableness_warns_not_blocks() -> None:
    blocking, warnings = decide([_row("WARN", "FAIL", "REASONABLENESS")])
    assert blocking == []
    assert [r["check_family"] for r in warnings] == ["REASONABLENESS"]


# ---------- Spark: real checks on a small golden-day fixture ----------


def _bronze_meta(source: str, n: int) -> dict[str, Any]:
    return {
        "_ingest_id": f"{source}-{n}",
        "_source": source,
        "_file_name": f"{source}.csv",
        "_received_at": RECEIVED,
        "_business_date": DAY1,
        "_schema_version": 1,
        "_ingest_date": DAY1,
    }


def _us(symbol: str, close: str, n: int = 1) -> dict[str, Any]:
    return {"symbol": symbol, "date": "2026-03-16", "close": close} | _bronze_meta(
        "yfinance.us_eod", n
    )


def _price(sec: str, d: date, close: str, ccy: str = "USD") -> dict[str, Any]:
    return {
        "security_id": sec,
        "price_date": d,
        "close_price": D(close),
        "currency": ccy,
        "source": "yfinance.us_eod" if ccy == "USD" else "nse.bhavcopy",
        "known_from": RECEIVED,
        "is_current": True,
        "_ingest_id": "x",
    }


def _golden_inputs(spark: SparkSession) -> None:
    """Three held securities (two US, one Indian), each priced once by its vendor."""
    xref = [
        ("A", "TICKER", "AAA", "XNAS"),
        ("B", "TICKER", "BBB", "XNYS"),
        ("C", "ISIN", "INE000A01011", "XNSE"),
    ]
    insert(
        spark,
        "tessera.reference.security_xref",
        [
            {
                "security_id": s,
                "id_type": t,
                "id_value": v,
                "mic": m,
                "valid_from": date(2026, 1, 1),
                "source": "spec",
            }
            for s, t, v, m in xref
        ],
    )
    insert(
        spark,
        "tessera.accounting.sod_positions",
        [
            {
                "business_date": DAY1,
                "book_id": "TSR-USLS",
                "security_id": s,
                "sod_quantity": D(q),
                "sod_avg_cost": D(1),
                "prev_close_adj": D(1),
                "fx_rate_prev": D(1),
                "currency": "USD",
                "source": "seed",
            }
            for s, q in (("A", "1000"), ("B", "-1000"), ("C", "500"))
        ],
    )
    insert(spark, "tessera.bronze.vendor_prices_us", [_us("AAA", "115.00"), _us("BBB", "23.50")])
    insert(
        spark,
        "tessera.bronze.vendor_prices_in",
        [
            {
                "ISIN": "INE000A01011",
                "TckrSymb": "CCC",
                "SctySrs": "EQ",
                "ClsPric": "366.85",
                "TradDt": "2026-03-16",
            }
            | _bronze_meta("nse.bhavcopy", 1)
        ],
    )
    insert(
        spark,
        "tessera.meta.ingestion_manifest",
        [
            {
                "ingest_id": f"{s}-1",
                "source": s,
                "file_name": f"{s}.csv",
                "checksum_sha256": "x",
                "received_at": RECEIVED,
                "business_date": DAY1,
                "status": "LOADED",
                "size_bytes": 1,
                "schema_version": 1,
                "job_run_id": "j",
            }
            for s in ("yfinance.us_eod", "nse.bhavcopy", "cust_bharat")
        ],
    )


def _golden_books(spark: SparkSession) -> None:
    """D-1 and D prices, positions, a balanced journal and a NAV within the residual limit."""
    insert(
        spark,
        "tessera.market.prices_eod",
        [
            _price("A", DAY0, "112.00"),
            _price("A", DAY1, "115.00"),
            _price("B", DAY0, "24.00"),
            _price("B", DAY1, "23.50"),
            _price("C", DAY0, "360.00", "INR"),
            _price("C", DAY1, "366.85", "INR"),
        ],
    )
    insert(
        spark,
        "tessera.accounting.positions_eod",
        [
            {
                "business_date": DAY1,
                "book_id": "TSR-USLS",
                "security_id": s,
                "currency": "USD",
                "quantity": D(q),
                "cost_local": D(0),
                "cost_base": D(0),
            }
            for s, q in (("A", "1200"), ("B", "-1000"), ("C", "500"))
        ],
    )
    insert(
        spark,
        "tessera.accounting.journal_entries",
        [
            {
                "business_date": DAY1,
                "entry_id": "E1",
                "line_no": n,
                "book_id": "TSR-USLS",
                "account_code": a,
                "debit": D(dr),
                "credit": D(cr),
                "currency": "USD",
                "event_type": "TRADE",
            }
            for n, a, dr, cr in ((1, "1100", "22400", "0"), (2, "1000", "0", "22400"))
        ],
    )
    insert(
        spark,
        "tessera.accounting.nav",
        [
            {
                "business_date": DAY1,
                "fund_id": "TSR",
                "share_class_id": "A",
                "nav_version": 1,
                "nav": D("1616575.78"),
                "shares_outstanding": D("100000"),
                "nav_per_share": D("16.1658"),
                "nav_status": "DRAFT",
                "knowledge_cutoff": RECEIVED,
                "tolerance_flag": False,
                "attribution_residual": D("0"),
                "residual_flag": False,
            }
        ],
    )


def _status(spark: SparkSession, gate: str) -> dict[str, tuple[str, str]]:
    rows = spark.sql(
        f"SELECT check_name, status, severity FROM tessera.meta.dq_results WHERE gate = '{gate}'"
    ).collect()
    return {r.check_name: (r.status, r.severity) for r in rows}


def test_golden_day_passes_gate_1(spark: SparkSession, tables: list[str]) -> None:
    _golden_inputs(spark)
    sink = Sink()

    result = run_gate(spark, "GATE_1", DAY1, sink)

    assert result.blocking == []
    statuses = _status(spark, "GATE_1")
    assert statuses and all(s == "PASS" for s, _ in statuses.values()), statuses
    assert sink.incidents == []


def test_gate1_blocks_on_missing_price(spark: SparkSession, tables: list[str]) -> None:
    _golden_inputs(spark)
    spark.sql("DELETE FROM tessera.bronze.vendor_prices_us WHERE symbol = 'BBB'")
    sink = Sink()

    with pytest.raises(GateFailed):
        run_gate(spark, "GATE_1", DAY1, sink)

    failed = {n for n, (s, _) in _status(spark, "GATE_1").items() if s != "PASS"}
    assert failed == {"completeness.every_held_security_has_a_vendor_price"}
    assert sink.incidents == [("completeness.every_held_security_has_a_vendor_price", "SEV1")]


def test_gate1_blocks_on_duplicate_price(spark: SparkSession, tables: list[str]) -> None:
    _golden_inputs(spark)
    insert(spark, "tessera.bronze.vendor_prices_us", [_us("AAA", "115.10")])  # same file, again
    sink = Sink()

    with pytest.raises(GateFailed):
        run_gate(spark, "GATE_1", DAY1, sink)

    assert _status(spark, "GATE_1")["bronze.vendor_prices_us.uniqueness"] == ("FAIL", "BLOCK")


def test_gate1_blocks_on_schema_drift(spark: SparkSession, tables: list[str]) -> None:
    """A renamed broker column is rejected at load (REJECTED_SCHEMA); the gate turns it into one
    SEV1 incident instead of 140 false breaks downstream (deep dive §10)."""
    _golden_inputs(spark)
    insert(
        spark,
        "tessera.meta.ingestion_manifest",
        [
            {
                "ingest_id": "pb-1",
                "source": "pb_alpha_pos",
                "file_name": "PB_ALPHA_POS.csv",
                "checksum_sha256": "y",
                "received_at": RECEIVED,
                "business_date": DAY1,
                "status": "REJECTED_SCHEMA",
                "size_bytes": 1,
                "schema_version": 1,
                "job_run_id": "j",
                "error": "column Qty renamed to Quantity",
            }
        ],
    )
    sink = Sink()

    with pytest.raises(GateFailed):
        run_gate(spark, "GATE_1", DAY1, sink)

    assert _status(spark, "GATE_1")["structure.no_rejected_files"] == ("FAIL", "BLOCK")


def test_gate1_validity_fails_on_zero_price(spark: SparkSession, tables: list[str]) -> None:
    _golden_inputs(spark)
    spark.sql("UPDATE tessera.bronze.vendor_prices_us SET close = '0' WHERE symbol = 'AAA'")

    with pytest.raises(GateFailed):
        run_gate(spark, "GATE_1", DAY1, Sink())

    assert _status(spark, "GATE_1")["bronze.vendor_prices_us.validity"] == ("FAIL", "BLOCK")


def test_golden_day_passes_gate_2(spark: SparkSession, tables: list[str]) -> None:
    _golden_books(spark)

    result = run_gate(spark, "GATE_2", DAY1, Sink())

    assert result.blocking == [] and result.warnings == []


def test_gate2_blocks_on_unbalanced_journal(spark: SparkSession, tables: list[str]) -> None:
    _golden_books(spark)
    spark.sql("UPDATE tessera.accounting.journal_entries SET credit = 22399.99 WHERE line_no = 2")
    sink = Sink()

    with pytest.raises(GateFailed):
        run_gate(spark, "GATE_2", DAY1, sink)

    assert sink.incidents == [("accounting.journal_entries.balanced", "SEV1")]


def test_reasonableness_split_day_not_flagged(spark: SparkSession, tables: list[str]) -> None:
    """A 2-for-1 split halves the price: that is a corporate action, not a bad price."""
    _golden_books(spark)
    spark.sql(
        "UPDATE tessera.market.prices_eod SET close_price = 57.50 "
        "WHERE security_id = 'A' AND price_date = DATE '2026-03-16'"
    )
    insert(
        spark,
        "tessera.market.corporate_actions",
        [
            {
                "ca_id": "CA1",
                "security_id": "A",
                "action_type": "SPLIT",
                "ex_date": DAY1,
                "ratio_num": D(2),
                "ratio_den": D(1),
                "known_from": RECEIVED,
                "is_current": True,
                "source": "spec",
                "_ingest_id": "ca",
            }
        ],
    )

    result = run_gate(spark, "GATE_2", DAY1, Sink())

    assert result.warnings == []


def test_reasonableness_fat_finger_goes_to_review_queue(
    spark: SparkSession, tables: list[str]
) -> None:
    """x10 price: WARN (the human sees it in the NAV pack), NAV is not blocked."""
    _golden_books(spark)
    spark.sql(
        "UPDATE tessera.market.prices_eod SET close_price = 235.00 "
        "WHERE security_id = 'B' AND price_date = DATE '2026-03-16'"
    )
    sink = Sink()

    result = run_gate(spark, "GATE_2", DAY1, sink)

    assert result.blocking == []
    check = "market.prices_eod.reasonableness.daily_return_within_20pct"
    assert _status(spark, "GATE_2")[check] == ("FAIL", "WARN")
    assert sink.reviews == [(check, ["B"])]
    assert sink.incidents == []


def test_ibor_abor_mismatch_warns_and_opens_incident(
    spark: SparkSession, tables: list[str]
) -> None:
    _golden_books(spark)
    insert(
        spark,
        "tessera.meta.dq_results",
        [
            {
                "dq_result_id": "r1",
                "business_date": DAY1,
                "check_name": "ibor_abor_consistency",
                "check_family": "CONSISTENCY",
                "severity": "WARN",
                "status": "FAIL",
                "unexpected_count": 1,
                "unexpected_sample": '["TSR-USLS:A:QTY_MISMATCH"]',
                "started_at": RECEIVED,
                "finished_at": RECEIVED,
            }
        ],
    )
    sink = Sink()

    result = run_gate(spark, "GATE_2", DAY1, sink)

    assert result.blocking == []
    assert sink.incidents == [("consistency.ibor_equals_abor", "SEV3")]


def test_nav_residual_blocks(spark: SparkSession, tables: list[str]) -> None:
    _golden_books(spark)
    spark.sql("UPDATE tessera.accounting.nav SET attribution_residual = 250, residual_flag = true")
    sink = Sink()

    with pytest.raises(GateFailed):
        run_gate(spark, "NAV_RESIDUAL", DAY1, sink)

    assert sink.incidents == [("accounting.nav.residual_within_threshold", "SEV1")]


def test_crashing_check_is_recorded_as_error_and_blocks(
    spark: SparkSession, tables: list[str]
) -> None:
    broken = Check(
        name="spec.broken",
        kind="sql",
        family="VALIDITY",
        severity="BLOCK",
        gate="GATE_1",
        source=CHECKS.parent / "sql_checks" / "no_rejected_files.sql",
        dataset="tessera.no.such_table",
        query="SELECT * FROM tessera.no.such_table",
    )

    with pytest.raises(GateFailed):
        run_gate(spark, "GATE_1", DAY1, Sink(), checks=[broken])

    assert _status(spark, "GATE_1")["spec.broken"] == ("ERROR", "BLOCK")


def test_results_carry_airflow_ids(
    spark: SparkSession, tables: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The operator passes the Airflow context to the job; retries stay visible (try_number)."""
    monkeypatch.setenv("TESSERA_DAG_ID", "eod_close")
    monkeypatch.setenv("TESSERA_TASK_ID", "gate_1_inputs")
    monkeypatch.setenv("TESSERA_RUN_ID", "scheduled__2026-03-16")
    monkeypatch.setenv("TESSERA_TRY_NUMBER", "2")
    _golden_inputs(spark)

    run_gate(spark, "GATE_1", DAY1, Sink())

    ids = spark.sql(
        "SELECT DISTINCT dag_id, task_id, run_id, try_number, gate FROM tessera.meta.dq_results"
    ).collect()
    assert [tuple(r) for r in ids] == [
        ("eod_close", "gate_1_inputs", "scheduled__2026-03-16", 2, "GATE_1")
    ]
    runs = spark.sql("SELECT job_name, status, dag_id FROM tessera.meta.job_runs").collect()
    assert [tuple(r) for r in runs] == [("quality_gate:GATE_1", "SUCCESS", "eod_close")]
