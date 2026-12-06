"""Exactly-once under failure (P04 step 14; acceptance `exactly_once_under_failure`).

    make flink-drill DATE=2026-03-16      # needs the core + stream profiles and a RUNNING job

Starts a tick replay, kills the Flink TaskManager twice at different points, restarts it, lets the
job recover from its last checkpoint, then checks:
- per (book, security), the last minute snapshot's quantity equals SOD + the net current trade
  versions (silver trading.trades: after amend/cancel, duplicates removed);
- no (book, security, snapshot_ts) appears twice in trading.positions_intraday (the Iceberg sink
  committed every checkpoint exactly once).
Prints "<n> mismatches, <m> duplicate rows" and exits non-zero if either is not 0.
"""

import subprocess
import sys
import time
from datetime import date
from decimal import Decimal

import httpx

FLINK = "http://localhost:8082"
TM = "tessera-flink-taskmanager-1"


def running_job() -> str:
    jobs = httpx.get(f"{FLINK}/jobs/overview", timeout=10).json()["jobs"]
    ids = [j["jid"] for j in jobs if j["state"] == "RUNNING" and j["name"] == "tessera-positions"]
    if not ids:
        raise SystemExit("no RUNNING tessera-positions job: make flink-job first")
    return str(ids[0])


def wait_running(job: str, timeout: int = 300) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        state = httpx.get(f"{FLINK}/jobs/{job}", timeout=10).json()
        if state["state"] == "RUNNING" and all(v["status"] == "RUNNING" for v in state["vertices"]):
            return
        time.sleep(3)
    raise SystemExit("job did not recover in time")


def completed_checkpoints(job: str) -> int:
    return int(
        httpx.get(f"{FLINK}/jobs/{job}/checkpoints", timeout=10).json()["counts"]["completed"]
    )


def main() -> None:
    day = sys.argv[1] if len(sys.argv) > 1 else "2026-03-16"
    job = running_job()
    replay = subprocess.Popen(["make", "-s", "ticks", f"D={day}", "SPEED=300"])  # ~78 s of session
    for wait in (20, 25):  # two kills at different points of the replay
        time.sleep(wait)
        subprocess.run(["docker", "kill", TM], check=True, capture_output=True)
        print(f"killed {TM}; restarting")
        time.sleep(5)
        subprocess.run(["docker", "start", TM], check=True, capture_output=True)
        wait_running(job)
    replay.wait()
    target = completed_checkpoints(job) + 3  # past a minute boundary and its commit
    while completed_checkpoints(job) < target:
        time.sleep(10)
    print(check(date.fromisoformat(day)))


def check(day: date) -> str:
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    spark = build_session(Settings(), "flink_failure_drill")
    spark.sparkContext.setLogLevel("ERROR")
    sod = {
        (r.book_id, r.security_id): r.sod_quantity
        for r in spark.sql(
            f"SELECT * FROM tessera.accounting.sod_positions WHERE business_date = DATE '{day}'"
        ).collect()
    }
    net = {
        (r.book_id, r.security_id): r.q
        for r in spark.sql(f"""
        SELECT book_id, security_id, sum(signed_quantity) AS q FROM tessera.trading.trades
        WHERE known_to IS NULL AND trade_date >= DATE '{day}' GROUP BY 1, 2""").collect()
    }
    last = {
        (r.book_id, r.security_id): r.quantity
        for r in spark.sql(f"""
        SELECT book_id, security_id, quantity FROM (
          SELECT *, row_number() OVER (
                   PARTITION BY book_id, security_id ORDER BY snapshot_ts DESC) AS rn
          FROM tessera.trading.positions_intraday
          WHERE business_date = DATE '{day}') WHERE rn = 1""").collect()
    }
    expected = {k: sod.get(k, Decimal(0)) + net.get(k, Decimal(0)) for k in set(sod) | set(net)}
    mismatches = [
        k
        for k in set(expected) | set(last)
        if expected.get(k, Decimal(0)) != last.get(k, Decimal(0))
    ]
    dupes = spark.sql(f"""
        SELECT count(*) FROM (
          SELECT book_id, security_id, snapshot_ts FROM tessera.trading.positions_intraday
          WHERE business_date = DATE '{day}' GROUP BY 1, 2, 3 HAVING count(*) > 1)""").collect()[0][
        0
    ]
    if mismatches:
        print("first mismatches:", sorted(mismatches)[:5])
    result = f"{len(mismatches)} mismatches, {dupes} duplicate rows"
    if mismatches or dupes:
        print(result)
        raise SystemExit(1)
    return result


if __name__ == "__main__":
    main()
