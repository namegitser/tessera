"""ml.inference_log.v1 -> bronze.inference_log (P09 step 13): one row per Kafka offset, re-runs add
nothing, retries stay as rows, and (request_id, role) de-duplicates them."""

import io
import json
import struct
from datetime import UTC, date, datetime
from pathlib import Path

import fastavro
from pyspark.sql import SparkSession

from spark_jobs.ingest import kafka_to_bronze as sink_lib
from spark_jobs.ingest.inference_log_to_bronze import INFERENCE_LOG

AVSC = Path(__file__).resolve().parents[2] / "contracts" / "avro" / "ml" / "inference_log.v1.avsc"
SCHEMA_JSON = AVSC.read_text()


def _wire(request_id: str, role: str = "CHAMPION") -> bytes:
    record = {
        "request_id": request_id,
        "event_time": datetime(2026, 3, 17, 13, 0, tzinfo=UTC),
        "api_version": "v1",
        "model_name": "break-classifier",
        "model_version": 3,
        "feature_set_version": "break_fs_v1",
        "role": role,
        "entity_id": "b1",
        "features": {"qty_ratio": 2.0, "days_since_trade": None},
        "defaulted_features": ["days_since_trade"],
        "prediction": "MISSED_CORP_ACTION",
        "probabilities": {"MISSED_CORP_ACTION": 0.8},
        "latency_ms": 4.2,
        "stage_ms": {"total": 4.2},
        "degraded": True,
        "pod": "p1",
        "caller": None,
    }
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, fastavro.parse_schema(json.loads(SCHEMA_JSON)), record)
    return b"\x00" + struct.pack(">I", 10) + buf.getvalue()


def _frame(spark: SparkSession, values: list[bytes]):  # type: ignore[no-untyped-def]
    ts = datetime(2026, 3, 17, 13, 0, 1, tzinfo=UTC)
    rows = [
        (INFERENCE_LOG.topic, i % 6, i, f"r{i}".encode(), v, ts, 1) for i, v in enumerate(values)
    ]
    return spark.createDataFrame(
        rows,
        "topic string, partition int, offset long, key binary, value binary, timestamp timestamp, "
        "timestampType int",
    )


def test_inference_log_lands_once_per_offset(spark: SparkSession, tables: list[str]) -> None:
    values = [_wire(f"req-{i}") for i in range(10)] + [_wire("retry")] * 3 + [b"not avro"]
    frame = _frame(spark, values)
    assert sink_lib.land_records(spark, INFERENCE_LOG, frame, {10: SCHEMA_JSON}) == 14
    assert sink_lib.land_records(spark, INFERENCE_LOG, frame, {10: SCHEMA_JSON}) == 0  # re-run safe
    t = spark.table(INFERENCE_LOG.table)
    good = t.where("decode_error IS NULL")
    assert good.count() == 13 and t.where("decode_error IS NOT NULL").count() == 1  # kept, with why
    assert good.select("request_id", "role").distinct().count() == 11  # the reports' dedup key
    row = good.where("request_id = 'req-0'").first()
    assert row is not None and json.loads(row.features) == {
        "days_since_trade": None,
        "qty_ratio": 2.0,
    }
    assert str(row._business_date) == "2026-03-17" and row.role == "CHAMPION"
    assert (
        sink_lib.start_offsets(spark, INFERENCE_LOG, [0, 1])[0] == 13
    )  # next offset on partition 0


def test_promotion_pairs_dedupe_and_prefer_deterministic_labels() -> None:
    from spark_jobs.marts.model_eval import evaluate, paired_rows, render

    def rec(rid: str, role: str, pred: str, offset: int, version: int = 3) -> dict:  # type: ignore[type-arg]
        return {
            "request_id": rid,
            "role": role,
            "prediction": pred,
            "model_name": "break-classifier",
            "model_version": str(version),
            "entity_id": f"b-{rid}",
            "latency_ms": "4.0",
            "decode_error": None,
            "kafka_partition": 0,
            "kafka_offset": offset,
        }

    records = [
        rec("1", "CHAMPION", "TIMING", 0),
        rec("1", "CHALLENGER", "TIMING", 1, 4),
        rec("1", "CHAMPION", "PRICE_SOURCE", 2),  # a retry: the first record wins
        rec("2", "CHAMPION", "TIMING", 3),
    ]  # no challenger prediction: not a pair
    labels = [
        {"break_id": "b-1", "label": "PRICE_SOURCE", "label_source": "ANALYST"},
        {"break_id": "b-1", "label": "TIMING", "label_source": "TIMING_RULE"},
    ]
    pairs = paired_rows(records, labels, "break-classifier", date(2026, 3, 17))
    assert len(pairs) == 1
    p = pairs[0]
    assert (p["champion_prediction"], p["challenger_version"]) == ("TIMING", 4)
    assert (p["label"], p["label_source"]) == ("TIMING", "TIMING_RULE")  # not the anchored analyst
    decision, p99 = evaluate(pairs)
    assert not decision.promote and any("500" in r for r in decision.reasons)
    assert "KEEP THE CHAMPION" in render("break-classifier", p["eval_date"], pairs, decision, p99)


def test_documents_land_once(spark: SparkSession, tables: list[str]) -> None:
    from spark_jobs.ingest.documents_to_bronze import TABLE, land

    row = {
        "document_id": "a" * 64,
        "s3_uri": None,
        "file_name": "n.pdf",
        "content_type": "application/pdf",
        "channel": "OBJECT_DROP",
        "sender": None,
        "subject": None,
        "message_id": None,
        "size_bytes": 1234,
        "received_at": datetime(2026, 3, 16, 9, 0, tzinfo=UTC),
    }
    assert land(spark, [row]) == 1
    assert (
        land(spark, [row, row | {"document_id": "b" * 64}]) == 1
    )  # only the new one; bronze never updated
    assert spark.table(TABLE).count() == 2


def test_post_loan_events_merges_once(spark: SparkSession, tables: list[str]) -> None:
    from decimal import Decimal

    from spark_jobs.credit.post_loan_events import EVENTS, RESETS, merge

    payload: dict[str, object] = {
        "doc_type": "RATE_RESET",
        "loan_reference": "L1",
        "currency": "USD",
        "effective_date": "2026-03-16",
        "principal": "500000.00",
        "reference_rate_pct": "5.30",
        "spread_pct": "6.00",
        "floor_pct": None,
        "all_in_rate_pct": "11.30",
        "period_start": "2026-03-16",
        "period_end": "2026-06-15",
        "stated_days": None,
        "interest_amount": "14281.94",
        "evidence": [],
    }
    posting = {
        "source_document_id": "doc-a",
        "event_seq": 1,
        "loan_id": "L1",
        "event_type": "RATE_RESET",
        "effective_date": date(2026, 3, 16),
        "amount": Decimal("14281.94"),
        "payload": payload,
        "posting_basis": "VALIDATED_AUTO",
        "approved_by": None,
        "posted_at": datetime(2026, 3, 16, 10, 0, tzinfo=UTC),
    }
    assert merge(spark, [posting]) == {"loan_events": 1, "rate_resets": 1}
    assert merge(spark, [posting]) == {"loan_events": 0, "rate_resets": 0}  # re-run: no new rows
    r = spark.table(RESETS).first()
    assert (
        r is not None
        and r.all_in_rate == Decimal("11.30")
        and r.computed_interest == Decimal("14281.94")
    )
    assert spark.table(EVENTS).where("is_current").count() == 1
