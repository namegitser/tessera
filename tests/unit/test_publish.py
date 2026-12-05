"""Spec for the tick publisher's pure parts (P04 step 3). Written first."""

import io
import json
import struct
from datetime import UTC, datetime
from decimal import Decimal

import fastavro
from tick_replayer.publish import TICK_SCHEMA, encode, ticks_from_path

A, B = "00000000-0000-5000-8000-00000000000a", "00000000-0000-5000-8000-00000000000b"
ROWS = [
    {"security_id": A, "ts": "2026-03-16T13:30:00Z", "price": "110.00"},
    {"security_id": B, "ts": "2026-03-16T13:30:00Z", "price": "48.00"},
    {"security_id": A, "ts": "2026-03-16T13:30:30Z", "price": "110.05"},
    {"security_id": A, "ts": "2026-03-16T20:00:00Z", "price": "115.00"},
    {"security_id": B, "ts": "2026-03-16T20:00:00Z", "price": "23.50"},
]


def test_ticks_are_time_ordered_with_per_security_seq_and_close_flag() -> None:
    ticks = ticks_from_path(ROWS, {A: "USD", B: "USD"})

    assert [(t["security_id"], t["seq"]) for t in ticks] == [(A, 0), (B, 0), (A, 1), (A, 2), (B, 1)]
    closes = [(t["security_id"], t["price"]) for t in ticks if t["is_close"]]
    assert closes == [(A, Decimal("115.00")), (B, Decimal("23.50"))]  # the exact vendor closes
    assert ticks[0]["ts"] == datetime(2026, 3, 16, 13, 30, tzinfo=UTC)


def test_encode_is_confluent_wire_format_and_round_trips() -> None:
    (tick,) = ticks_from_path(ROWS[:1], {A: "USD"})

    raw = encode(tick, schema_id=7)

    assert raw[0] == 0 and struct.unpack(">I", raw[1:5])[0] == 7
    back = fastavro.schemaless_reader(io.BytesIO(raw[5:]), fastavro.parse_schema(TICK_SCHEMA))
    assert back["price"] == Decimal("110.00") and back["is_close"] is True
    assert json.loads(json.dumps(TICK_SCHEMA))["name"] == "Tick"
