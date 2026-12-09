"""SLI exporter (P12 step 15, design addition): business SLIs -> Prometheus gauges.

    make sli-exporter      # http://localhost:9108/metrics, refreshed every 60 s

Alert rules live in one place (Prometheus), so the facts they need, which sit in Iceberg tables,
are turned into gauges here: dataset volume against its 20-day median, last load time, DQ pass
ratio, open breaks by age bucket, the NAV residual and sign-off, and eod stage finish times.
Read-only; `compute` is a pure function of rows (specced without a catalog).
"""

import statistics
import time
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from typing import Any

Metric = tuple[str, dict[str, str], float]
BASELINE_DAYS = 20
STAGES = {
    "load_bronze": "ingest",
    "conform": "conform",
    "engines": "engines",
    "recon": "recon",
    "ops_mart": "ops_mart",
    "risk_daily": "risk",
}


def _ts(v: datetime) -> float:
    return v.replace(tzinfo=v.tzinfo or UTC).timestamp()


def dataset_volume(manifest: list[dict[str, Any]]) -> list[Metric]:
    by_source: dict[str, dict[date, int]] = defaultdict(lambda: defaultdict(int))
    last: dict[str, datetime] = {}
    for r in manifest:
        by_source[r["source"]][r["business_date"]] += r["row_count"] or 0
        last[r["source"]] = max(last.get(r["source"], r["received_at"]), r["received_at"])
    out: list[Metric] = []
    for source, days in by_source.items():
        dates = sorted(days)
        latest = days[dates[-1]]
        history = [days[d] for d in dates[-BASELINE_DAYS - 1 : -1]] or [latest]
        out += [
            ("tessera_dataset_rows_latest", {"dataset": source}, float(latest)),
            (
                "tessera_dataset_rows_baseline",
                {"dataset": source},
                float(statistics.median(history)),
            ),
            ("tessera_dataset_last_loaded_timestamp", {"dataset": source}, _ts(last[source])),
        ]
    return out


def dq_pass_ratio(results: list[dict[str, Any]]) -> list[Metric]:
    if not results:
        return []
    latest = max(r["business_date"] for r in results)
    by_ds: dict[str, list[bool]] = defaultdict(list)
    for r in results:
        if r["business_date"] == latest:
            by_ds[r["dataset"]].append(r["status"] == "PASS")
    return [
        ("tessera_dq_pass_ratio", {"dataset": d}, sum(v) / len(v)) for d, v in sorted(by_ds.items())
    ]


def breaks_open(breaks: list[dict[str, Any]]) -> list[Metric]:
    if not breaks:
        return []
    latest = max(r["business_date"] for r in breaks)
    buckets = {"0-1": 0, "2-3": 0, "4-7": 0, ">7": 0}
    for r in breaks:
        if r["business_date"] == latest and r["status"] in (
            "OPEN",
            "INVESTIGATING",
            "PROPOSED_FIX",
        ):
            age = r["age_bd"] or 0
            buckets["0-1" if age <= 1 else "2-3" if age <= 3 else "4-7" if age <= 7 else ">7"] += 1
    return [("tessera_breaks_open", {"age_bucket": b}, float(n)) for b, n in buckets.items()]


def nav_health(navs: list[dict[str, Any]]) -> list[Metric]:
    if not navs:
        return []
    latest = max(r["business_date"] for r in navs)
    rows = [r for r in navs if r["business_date"] == latest]
    out: list[Metric] = [
        (
            "tessera_nav_residual_base",
            {"share_class": r["share_class_id"]},
            float(r.get("residual_base") or 0),
        )
        for r in rows
    ]
    out.append(
        ("tessera_nav_signed_off", {}, float(all(r["nav_status"] == "SIGNED_OFF" for r in rows)))
    )
    return out


def eod_stages(runs: list[dict[str, Any]]) -> list[Metric]:
    done = [r for r in runs if r["status"] == "SUCCESS" and r["ended_at"] and r["business_date"]]
    if not done:
        return []
    latest = max(r["business_date"] for r in done)
    finished: dict[str, float] = {}
    for r in done:
        stage = STAGES.get(r["job_name"].split(":")[0])
        if stage and r["business_date"] == latest:
            finished[stage] = max(finished.get(stage, 0.0), _ts(r["ended_at"]))
    return [
        (
            "tessera_eod_stage_finished_timestamp",
            {"stage": s, "business_date": latest.isoformat()},
            t,
        )
        for s, t in sorted(finished.items())
    ]


def eval_health(records: list[dict[str, Any]]) -> list[Metric]:
    """From ai.eval_records (oldest first): the latest score per suite, and for canary suites the
    drop below the median of the previous 7 days' canary runs (positive = worse)."""
    by_suite: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in records:
        by_suite[r["suite"]].append(r)
    out: list[Metric] = []
    for suite, rows in sorted(by_suite.items()):
        latest = rows[-1]
        out.append(("tessera_eval_score", {"suite": suite}, float(latest["score"])))
        out.append(("tessera_eval_passed", {"suite": suite}, float(bool(latest["passed"]))))
        if suite.startswith("canary:") and len(rows) > 1:
            window = latest["run_at"] - timedelta(days=7)
            week = [float(r["score"]) for r in rows[:-1] if r["run_at"] > window]
            if week:
                drop = statistics.median(week) - float(latest["score"])
                out.append(("tessera_eval_canary_drop", {"suite": suite}, drop))
    return out


def compute(tables: dict[str, list[dict[str, Any]]]) -> list[Metric]:
    return (
        dataset_volume(tables.get("meta.ingestion_manifest", []))
        + dq_pass_ratio(tables.get("meta.dq_results", []))
        + breaks_open(tables.get("recon.breaks", []))
        + nav_health(tables.get("ops_mart.fact_nav_daily", []))
        + eod_stages(tables.get("meta.job_runs", []))
        + eval_health(tables.get("ai.eval_records", []))
    )


def eval_records() -> list[dict[str, Any]]:  # pragma: no cover (live Postgres)
    """ai.eval_records from the ops DB (last 30 days); empty when the table doesn't exist yet."""
    import psycopg

    from tessera_core.ops_db import dsn

    try:
        with psycopg.connect(dsn()) as conn:
            cur = conn.execute(
                "SELECT suite, score, passed, run_at FROM ai.eval_records"
                " WHERE run_at > now() - interval '30 days' ORDER BY run_at"
            )
            keys = ("suite", "score", "passed", "run_at")
            return [dict(zip(keys, r, strict=True)) for r in cur.fetchall()]
    except psycopg.Error:
        return []


def main() -> None:  # pragma: no cover (live catalog + HTTP server)
    import os

    from prometheus_client import start_http_server
    from prometheus_client.core import REGISTRY, GaugeMetricFamily

    from tessera_core.ops_db import REPO
    from tessera_core.queries.backend import IcebergBackend

    os.chdir(REPO)  # Settings reads .env here
    backend = IcebergBackend()
    cache: dict[str, Any] = {"at": 0.0, "metrics": []}

    class Collector:
        def collect(self) -> Any:
            if time.time() - cache["at"] > 60:
                tables = {
                    t: backend.arrow(t).to_pylist()
                    for t in (
                        "meta.ingestion_manifest",
                        "meta.dq_results",
                        "recon.breaks",
                        "ops_mart.fact_nav_daily",
                        "meta.job_runs",
                    )
                }
                tables["ai.eval_records"] = eval_records()
                cache.update(at=time.time(), metrics=compute(tables))
            families: dict[str, GaugeMetricFamily] = {}
            for name, labels, value in cache["metrics"]:
                fam = families.setdefault(
                    name, GaugeMetricFamily(name, name.replace("_", " "), labels=list(labels))
                )
                fam.add_metric(list(labels.values()), value)
            yield from families.values()

    REGISTRY.register(Collector())
    start_http_server(9108)
    print("SLI exporter on :9108/metrics", flush=True)
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
