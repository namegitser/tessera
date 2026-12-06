"""Start-of-day positions for business date D (P04 step 9; deep dive §8).

    make sod DATE=2026-03-16                # from accounting.positions_eod of the previous date
    make sod DATE=2026-03-16 FROM_SEED=1    # bootstrap from the P01 seed files (no ABOR yet)

The IBOR (Flink) is rebased each morning to the official ABOR: positions_eod(D-1) with the corporate
actions ex D applied in projection mode (quantity x ratio, cost per share / ratio, previous close /
ratio), plus the previous FX fixing. The batch goes to accounting.sod_positions (the record) and to
the compacted topic ibor.sod_positions.v1, which the Flink job reads (design note in S20: a Kafka
bridge instead of the Iceberg streaming source until the job has Iceberg wiring).
"""

import io
import json
import struct
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

from spark_jobs.engines.core.corp_actions import Action
from tessera_core.money import MONEY_CONTEXT

TABLE = "tessera.accounting.sod_positions"
TOPIC = "ibor.sod_positions.v1"
REPO = Path(__file__).resolve().parents[3]
SPLITS = ("SPLIT", "BONUS")


def sod_rows(
    d: date, eod: list[dict[str, Any]], actions: dict[str, list[Action]]
) -> list[dict[str, Any]]:
    """Pure: positions of D-1 (quantity, cost_local, price, fx_rate) -> SOD rows of D."""
    ctx = MONEY_CONTEXT
    rows = []
    for p in eod:
        qty, prev = p["quantity"], p["price"]
        avg = ctx.divide(p["cost_local"], qty)
        applied = []
        closed = False
        for a in actions.get(p["security_id"], []):
            if a.action_type in SPLITS and a.ratio_num and a.ratio_den:
                qty = ctx.divide(ctx.multiply(qty, a.ratio_num), a.ratio_den)
                avg = ctx.divide(ctx.multiply(avg, a.ratio_den), a.ratio_num)
                prev = ctx.divide(ctx.multiply(prev, a.ratio_den), a.ratio_num)
                applied.append(a.ca_id)
            elif a.action_type == "CASH_MERGER":
                closed = True  # the position no longer exists after the merger
        if closed or qty == 0:
            continue
        rows.append(
            {
                "business_date": d,
                "book_id": p["book_id"],
                "security_id": p["security_id"],
                "sod_quantity": qty,
                "sod_avg_cost": avg,
                "prev_close_adj": prev,
                "fx_rate_prev": p["fx_rate"],
                "currency": p["currency"],
                "source": p.get("source", "ABOR"),
                "corp_actions_applied": ",".join(applied) or None,
            }
        )
    return rows


def seed_positions(fx: dict[str, Decimal]) -> list[dict[str, Any]]:
    """Bootstrap before any ABOR: the P01 seed holdings, cost = seed price (an assumption)."""
    import csv

    import yaml

    cfg = yaml.safe_load(
        (REPO / "simulators/trade-generator/config/sim.yaml").read_text(encoding="utf-8")
    )
    out = []
    for book_id, book in cfg["books"].items():
        if not book.get("trades", True):
            continue
        with (REPO / book["seed_file"]).open(encoding="utf-8") as f:
            for r in csv.DictReader(f):
                qty, price = Decimal(r["quantity"]), Decimal(r["seed_price"])
                if r["currency"] not in fx:  # never default a missing rate to 1: INR shown as USD
                    raise SystemExit(f"no USD/{r['currency']} fixing available for the bootstrap")
                out.append(
                    {
                        "book_id": book_id,
                        "security_id": r["security_id"],
                        "currency": r["currency"],
                        "quantity": qty,
                        "cost_local": qty * price,
                        "price": price,
                        "fx_rate": fx[r["currency"]],
                        "source": "SEED",
                    }
                )
    return out


def encode(row: dict[str, Any], schema: Any, schema_id: int) -> bytes:
    import fastavro

    buffer = io.BytesIO()
    record = {
        k: row[k]
        for k in (
            "business_date",
            "book_id",
            "security_id",
            "sod_quantity",
            "sod_avg_cost",
            "prev_close_adj",
            "fx_rate_prev",
            "currency",
        )
    }
    for k in ("sod_quantity", "sod_avg_cost", "prev_close_adj", "fx_rate_prev"):
        record[k] = Decimal(record[k]).quantize(
            Decimal("0.0000000001"), context=MONEY_CONTEXT
        )  # scale 10
    fastavro.schemaless_writer(buffer, schema, record)
    return b"\x00" + struct.pack(">I", schema_id) + buffer.getvalue()


def publish(rows: list[dict[str, Any]], bootstrap: str, registry: str) -> int:
    import fastavro
    import httpx
    from confluent_kafka import Producer

    schema = fastavro.parse_schema(
        json.loads((REPO / "contracts/avro/ibor/sod_position.v1.avsc").read_text())
    )
    schema_id = httpx.get(f"{registry}/subjects/{TOPIC}-value/versions/latest", timeout=60).json()[
        "id"
    ]
    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "partitioner": "murmur2_random",
        }
    )
    for r in rows:
        producer.produce(
            TOPIC,
            key=f"{r['book_id']}|{r['security_id']}".encode(),
            value=encode(r, schema, schema_id),
        )
    producer.flush()
    return len(rows)


def main() -> None:
    import argparse
    import os

    from pyspark.sql import functions as func

    from spark_jobs.common.spark_session import build_session
    from spark_jobs.engines.run_corp_actions import load_actions
    from spark_jobs.engines.run_lots_positions import fx_as_of
    from tessera_core.knowledge import cutoff
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--from-seed", action="store_true")
    args = parser.parse_args()
    settings = Settings()
    spark = build_session(settings, "build_sod_positions")
    spark.sparkContext.setLogLevel("WARN")
    k = cutoff(args.date)
    if args.from_seed:
        # Bootstrap only (no ABOR yet): FX as known NOW, because dev ingested March's rates in
        # December, so nothing is "known" at k(D). An ABOR-based run always uses k(D).
        from datetime import UTC, datetime

        eod = seed_positions(fx_as_of(spark, args.date, datetime.now(UTC)))
    else:
        earlier = spark.table("tessera.accounting.positions_eod").where(
            func.col("business_date") < func.lit(args.date)
        )
        last = earlier.agg(func.max("business_date")).collect()[0][0]
        if last is None:
            raise SystemExit("no ABOR positions before this date: use --from-seed to bootstrap")
        eod = [
            r.asDict() | {"source": f"ABOR:{last}"}
            for r in earlier.where(func.col("business_date") == func.lit(last)).collect()
        ]
    rows = sod_rows(args.date, eod, load_actions(spark, args.date, k))
    schema = spark.table(TABLE).schema
    frame = spark.createDataFrame(
        [tuple(r.get(f.name) for f in schema.fields) for r in rows], schema
    )
    frame.writeTo(TABLE).overwrite(func.col("business_date") == func.lit(args.date))
    sent = publish(
        rows,
        os.environ.get("TESSERA_KAFKA_BOOTSTRAP", settings.kafka_bootstrap),
        settings.schema_registry_url,
    )
    print(f"{len(rows)} SOD rows for {args.date} -> {TABLE} and {TOPIC} ({sent} published)")


if __name__ == "__main__":
    main()
