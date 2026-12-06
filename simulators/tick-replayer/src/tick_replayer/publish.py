"""Publish a day's tick paths to Kafka market.ticks.v1 at a speed factor (P04 step 3).

    make ticks D=2026-03-16 SPEED=60        # a 6.5-hour session in 6.5 minutes; SPEED=0 = flat out

Reads data/sim/paths/<D>.csv.gz (built by build_path.py from real closes), turns each row into a
Tick (contracts/avro/market/tick.v1.avsc): per-security `seq` from 0, `is_close` on the day's last
tick (its price is the exact vendor close), timestamps from the path (simulated session time,
never the wall clock, so a replay is deterministic). Records use the Confluent wire format and
key = security_id; the producer is idempotent with acks=all, like the trade generator.
"""

import csv
import gzip
import io
import json
import struct
import time
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import fastavro

REPO = Path(__file__).resolve().parents[4]
TOPIC = "market.ticks.v1"
TICK_SCHEMA: dict[str, Any] = json.loads(
    (REPO / "contracts" / "avro" / "market" / "tick.v1.avsc").read_text(encoding="utf-8")
)
_PARSED = fastavro.parse_schema(TICK_SCHEMA)


def ticks_from_path(rows: list[dict[str, str]], currencies: dict[str, str]) -> list[dict[str, Any]]:
    """Path rows (security_id, ts, price as text) -> ticks in time order (ties: security_id)."""
    ordered = sorted(rows, key=lambda r: (r["ts"], r["security_id"]))
    last = {r["security_id"]: r["ts"] for r in ordered}  # the final timestamp per security
    seq: dict[str, int] = {}
    ticks = []
    for r in ordered:
        sid = r["security_id"]
        seq[sid] = seq.get(sid, -1) + 1
        ticks.append(
            {
                "security_id": sid,
                "ts": datetime.fromisoformat(r["ts"].replace("Z", "+00:00")).astimezone(UTC),
                "price": Decimal(r["price"]),
                "currency": currencies[sid],
                "seq": seq[sid],
                "source": "REPLAY",
                "is_close": r["ts"] == last[sid],
            }
        )
    return ticks


def encode(tick: dict[str, Any], schema_id: int) -> bytes:
    """Confluent wire format: magic 0, 4-byte big-endian schema id, Avro binary."""
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, _PARSED, tick)
    return b"\x00" + struct.pack(">I", schema_id) + buffer.getvalue()


def _currencies(config: Path) -> dict[str, str]:
    import yaml

    cfg = yaml.safe_load(config.read_text(encoding="utf-8"))
    out = {}
    for book in cfg["books"].values():
        if book.get("trades", True):
            with (REPO / book["seed_file"]).open(encoding="utf-8") as f:
                out |= {r["security_id"]: r["currency"] for r in csv.DictReader(f)}
    return out


def main() -> None:
    import argparse
    import os

    import httpx
    from confluent_kafka import Producer

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", required=True)
    parser.add_argument("--speed", type=float, default=60.0, help="0 = as fast as possible")
    parser.add_argument("--limit", type=int, default=0, help="only the first N securities (dev)")
    args = parser.parse_args()

    path = REPO / "data" / "sim" / "paths" / f"{args.date}.csv.gz"
    with gzip.open(path, "rt", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    if args.limit:
        keep = sorted({r["security_id"] for r in rows})[: args.limit]
        rows = [r for r in rows if r["security_id"] in keep]
    ticks = ticks_from_path(rows, _currencies(REPO / "simulators/trade-generator/config/sim.yaml"))

    registry = os.environ.get("TESSERA_SCHEMA_REGISTRY_URL", "http://localhost:8081")
    latest = httpx.get(f"{registry}/subjects/{TOPIC}-value/versions/latest", timeout=60).json()
    producer = Producer(
        {
            "bootstrap.servers": os.environ.get("TESSERA_KAFKA_BOOTSTRAP", "localhost:9092"),
            "acks": "all",
            "enable.idempotence": True,
            "partitioner": "murmur2_random",  # as the Java client: same key, same partition
        }
    )
    previous: datetime | None = None
    for tick in ticks:
        if args.speed > 0 and previous is not None and tick["ts"] > previous:
            time.sleep((tick["ts"] - previous).total_seconds() / args.speed)
        previous = tick["ts"]
        value = encode(tick, latest["id"])
        while True:
            try:
                producer.produce(TOPIC, key=tick["security_id"].encode(), value=value)
                break
            except BufferError:  # local queue full (flat-out replay): wait for deliveries, retry
                producer.poll(1)
        producer.poll(0)
    producer.flush()
    closes = sum(1 for t in ticks if t["is_close"])
    print(f"{len(ticks)} ticks ({closes} securities) -> {TOPIC} at speed {args.speed}")


if __name__ == "__main__":
    main()
