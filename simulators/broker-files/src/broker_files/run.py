"""Write (and optionally deliver) one business date's PB-ALPHA and CUST-BHARAT files (P05).

    make broker-files D=2026-03-16 [DELIVER=1] [LATE=1] [DRIFT=RENAME_COLUMN|ADD_COLUMN]

The broker's book = the Day 0 seed holdings (settled) + the raw trade events read from Kafka (the
broker sees executions, not the platform's silver tables) through the believed book, priced at the
vendor closes of data/sim/closes.csv. Position faults are injected and logged to sim.fault_log as
the `sim` owner. Corporate actions are not fed in yet: PB_SPLIT_NOT_APPLIED is spec-only.
FILE_MISSING_OR_LATE: a MISSING delivery writes nothing; a LATE one is written but only delivered
with --deliver-late (run after the cut-off). SCHEMA_DRIFT hits PB-ALPHA's positions file monthly,
or on demand with --force-drift (P05 step 12).
"""

import csv
import hashlib
import io
import json
import os
import uuid
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

from broker_files.believed_book import Event, believed_cash, believed_positions, current_trades
from broker_files.cust_bharat import Holding, statement_lines
from broker_files.pb_alpha import PbPosition, apply_position_faults, drift_kind, write_delivery
from tessera_faults import Drawer, FaultLog, load_config

REPO = Path(__file__).resolve().parents[4]
TOPIC = "trading.trade_events.v1"


def broker_ref(trade_id: str) -> str:
    """The broker's trade reference, deterministic (Python's hash() is randomised per process)."""
    return "PBA-" + hashlib.sha256(trade_id.encode()).hexdigest()[:8].upper()


def read_events(bootstrap: str, registry: str, accounts: dict[str, str]) -> list[Event]:
    """Every trade event in the topic (a throwaway consumer group reads it from the start)."""
    import fastavro
    import httpx
    from confluent_kafka import Consumer

    reader = fastavro.parse_schema(
        json.loads((REPO / "contracts/avro/trading/trade_event.v1.avsc").read_text())
    )
    writers: dict[int, Any] = {}
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"broker-sim-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])
    events, idle = [], 0
    while idle < 5:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            idle += 1
            continue
        idle, raw = 0, msg.value()
        if raw[0] != 0:
            continue
        sid = int.from_bytes(raw[1:5], "big")
        if sid not in writers:
            schema = httpx.get(f"{registry}/schemas/ids/{sid}", timeout=60).json()["schema"]
            writers[sid] = fastavro.parse_schema(json.loads(schema))
        e = fastavro.schemaless_reader(io.BytesIO(raw[5:]), writers[sid], reader)
        if e["book_id"] in accounts:
            events.append(
                Event(
                    str(e["event_id"]),
                    e["trade_id"],
                    e["event_type"],
                    e["version"],
                    accounts[e["book_id"]],
                    str(e["security_id"]),
                    e["side"],
                    e["quantity"],
                    e["price"],
                    e["commission"],
                    e["trade_date"],
                    e["settle_date"],
                )
            )
    consumer.close()
    return events


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--out", type=Path, default=REPO / "data" / "sim" / "broker")
    parser.add_argument("--deliver", action="store_true")
    parser.add_argument("--deliver-late", action="store_true", help="also deliver LATE deliveries")
    parser.add_argument("--force-drift", choices=["ADD_COLUMN", "RENAME_COLUMN"])
    args = parser.parse_args()
    d: date = args.date

    cfg = yaml.safe_load((REPO / "simulators/broker-files/config.yaml").read_text(encoding="utf-8"))
    sim = yaml.safe_load(
        (REPO / "simulators/trade-generator/config/sim.yaml").read_text(encoding="utf-8")
    )
    faults_cfg = load_config(REPO / "config/sim/faults.yaml")
    base_date = date.fromisoformat(cfg["base_date"])
    accounts = {c["book_id"]: c["account"] for c in cfg["counterparties"].values()}
    seeds: dict[str, dict[str, str]] = {}
    base: dict[tuple[str, str], Decimal] = {}
    for book_id, account in accounts.items():
        with (REPO / sim["books"][book_id]["seed_file"]).open(encoding="utf-8") as f:
            for r in csv.DictReader(f):
                seeds[r["security_id"]] = r
                base[(account, r["security_id"])] = Decimal(r["quantity"])
    closes: dict[str, Decimal] = {}
    with (REPO / "data/sim/closes.csv").open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["business_date"] == d.isoformat():
                closes[r["security_id"]] = Decimal(r["close"])

    events = read_events(
        os.environ.get("TESSERA_KAFKA_BOOTSTRAP", "localhost:9092"),
        os.environ.get("TESSERA_SCHEMA_REGISTRY_URL", "http://localhost:8081"),
        accounts,
    )
    positions = believed_positions(base, base_date, events, [], set(), d)
    # Faults are logged as the `sim` owner (the platform's roles cannot even connect to `sim`).
    password = os.environ.get("TESSERA_PG_SIM_PASSWORD")
    dsn = os.environ.get("TESSERA_SIM_DSN") or (
        f"postgresql://sim:{password}@localhost:5432/sim" if password else None
    )
    if dsn is None:
        raise SystemExit("set TESSERA_PG_SIM_PASSWORD (.env): injected faults must be logged")
    log = FaultLog(dsn, faults_cfg.seed)
    d8 = d.strftime("%Y%m%d")
    written = []
    for name, cp in cfg["counterparties"].items():
        drawer = Drawer(faults_cfg, d, name)
        held = None  # FILE_MISSING_OR_LATE: one draw per counterparty-day
        if drawer.fires("FILE_MISSING_OR_LATE", name):
            held = "LATE" if drawer.share("FILE_MISSING_OR_LATE", name, "late_share") else "MISSING"
            log.record(d, "FILE_MISSING_OR_LATE", name, name, None, held, {})
        if held == "MISSING":
            written.append((name, 0, 0, "MISSING"))
            continue
        rows = [
            PbPosition(
                cp["account"],
                sid,
                seeds[sid]["isin"][2:11],
                seeds[sid]["ticker"],
                q,
                closes[sid],
                cp["currency"],
            )
            for (acct, sid), q in positions.items()
            if acct == cp["account"]
        ]
        rows, faults = apply_position_faults(rows, drawer)
        for f in faults:  # logged before delivery: a re-run logs nothing new (name-based ids)
            log.record(d, f.fault_type, name, f.target_key, f.original, f.injected, {})
        cash = believed_cash({cp["account"]: Decimal(cp["opening_cash"])}, base_date, events, [], d)
        folder = args.out / name / d.isoformat()
        folder.mkdir(parents=True, exist_ok=True)
        if name == "pb_alpha":
            txns = [
                {
                    "account_id": t.account_id,
                    "trade_date": t.trade_date.isoformat(),
                    "settle_date": t.settle_date.isoformat(),
                    "client_ref": t.trade_id,
                    "broker_ref": broker_ref(t.trade_id),
                    "id_type": "CUSIP",
                    "id_value": seeds[t.security_id]["isin"][2:11],
                    "side": t.side,
                    "quantity": str(t.quantity),
                    "price": str(t.price),
                    "commission": str(t.commission),
                    "net_amount": str(t.quantity * t.price + t.commission),
                    "currency": cp["currency"],
                }
                for t in current_trades(events)
                if t.trade_date == d and t.account_id == cp["account"]
            ]
            drift = args.force_drift or drift_kind(faults_cfg, d, name)
            if drift:
                log.record(
                    d,
                    "SCHEMA_DRIFT",
                    name,
                    f"PB_ALPHA_POS_{d8}.csv",
                    None,
                    drift,
                    {"forced": args.force_drift is not None},
                )
            files = write_delivery(
                folder,
                d,
                rows,
                [(cp["account"], "BAL", cp["currency"], cash[cp["account"]], d, "CLOSING", "")],
                txns,
                pos_drift=drift,
            )
            marker = folder / f"PB_ALPHA_{d8}.done"
        else:
            lines = statement_lines(
                d,
                [
                    Holding(
                        r.account_id, seeds[r.security_id]["isin"], r.quantity, r.price, r.currency
                    )
                    for r in rows
                ],
                [(cp["account"], cp["currency"], cash[cp["account"]])],
            )
            path = folder / f"CUST_BHARAT_{d8}.txt"
            path.write_text("\n".join(lines) + "\n", encoding="ascii")
            files, marker = [path], folder / f"CUST_BHARAT_{d8}.done"
            marker.write_text(
                json.dumps(
                    {
                        "counterparty": "CUST-BHARAT",
                        "business_date": d.isoformat(),
                        "files": [  # same entries as PB-ALPHA's marker: one fetcher checks both
                            {
                                "name": path.name,
                                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                                "rows": len(lines),
                            }
                        ],
                    },
                    sort_keys=True,
                )
                + "\n"
            )
        written.append((name, len(rows), len(faults), held or "ON_TIME"))
        if args.deliver and (held != "LATE" or args.deliver_late):
            from broker_files.deliver import connect, deliver

            sftp = connect("localhost", 2222, name, REPO / ".secrets" / "sftp" / name)
            deliver(sftp, files, marker)
            sftp.close()
    print(f"{d}: " + "; ".join(f"{n} {r} positions, {f} faults, {s}" for n, r, f, s in written))


if __name__ == "__main__":
    main()
