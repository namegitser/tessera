"""Champion-challenger evaluation and the promotion report (P09 step 15; deep dive §9).

    make model-eval MODEL=break-classifier DATE=2026-03-17

1. bronze.inference_log for the model, de-duplicated on (request_id, role) (a caller retry is a
   second record; the first one by Kafka offset is kept).
2. Pairs: requests with both a CHAMPION and a CHALLENGER prediction (paired scoring guarantees
   one per break during the challenger stage).
3. Labels as they arrive (ml_features.break_labels), preferring deterministic sources over analyst
   codes: an analyst who saw the champion's suggestion is anchored by it.
4. The rule (tessera_models.common.promotion): >= 500 labelled pairs, macro-F1 up, McNemar
   significant, no class down > 2 pts, challenger p99 within the 50 ms SLO. A report is written;
   a human moves the alias.
"""

from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from tessera_models.break_classifier.train import CLASSES
from tessera_models.common.promotion import Decision, decide

LOG = "tessera.bronze.inference_log"
LABELS = "tessera.ml_features.break_labels"
OUT = "tessera.ops_mart.fact_model_eval"
REPORTS = Path(__file__).resolve().parents[3] / "docs" / "reports"
SLO_MS = 50.0
SOURCE_RANK = {"SIM_FAULT": 0, "TIMING_RULE": 1, "ANALYST": 2}


def paired_rows(
    records: list[dict[str, Any]], labels: list[dict[str, Any]], model: str, eval_date: date
) -> list[dict[str, Any]]:
    first: dict[tuple[str, str], dict[str, Any]] = {}
    for r in sorted(records, key=lambda r: (r["kafka_partition"], r["kafka_offset"])):
        if r["model_name"] == model and r["decode_error"] is None:
            first.setdefault((r["request_id"], r["role"]), r)  # dedup: the first record wins
    best: dict[str, dict[str, Any]] = {}
    for lbl in labels:
        held = best.get(lbl["break_id"])
        if held is None or SOURCE_RANK[lbl["label_source"]] < SOURCE_RANK[held["label_source"]]:
            best[lbl["break_id"]] = lbl
    out = []
    for (rid, role), champ in first.items():
        chall = first.get((rid, "CHALLENGER"))
        if role != "CHAMPION" or chall is None:
            continue
        found = best.get(champ["entity_id"])
        out.append(
            {
                "eval_date": eval_date,
                "model_name": model,
                "request_id": rid,
                "entity_id": champ["entity_id"],
                "champion_version": int(champ["model_version"]),
                "challenger_version": int(chall["model_version"]),
                "champion_prediction": champ["prediction"],
                "challenger_prediction": chall["prediction"],
                "label": found["label"] if found else None,
                "label_source": found["label_source"] if found else None,
                "challenger_latency_ms": float(chall["latency_ms"]),
            }
        )
    return out


def evaluate(pairs: list[dict[str, Any]]) -> tuple[Decision, float]:
    labelled = [p for p in pairs if p["label"] in CLASSES]
    idx = {c: i for i, c in enumerate(CLASSES)}
    y = np.array([idx[p["label"]] for p in labelled], dtype=int)
    champ = np.array([idx.get(p["champion_prediction"], -1) for p in labelled], dtype=int)
    chall = np.array([idx.get(p["challenger_prediction"], -1) for p in labelled], dtype=int)
    latencies = [p["challenger_latency_ms"] for p in pairs]
    p99 = float(np.percentile(latencies, 99)) if latencies else 0.0
    return decide(y, champ, chall, len(CLASSES), p99, SLO_MS), p99


def render(model: str, d: date, pairs: list[dict[str, Any]], decision: Decision, p99: float) -> str:
    t = decision.mcnemar
    verdict = "PROMOTE (a human moves the alias)" if decision.promote else "KEEP THE CHAMPION"
    lines = [
        f"# Promotion report: {model}, {d}",
        "",
        f"**Verdict: {verdict}**",
        "",
        f"- Paired requests: {len(pairs)}; labelled: {sum(p['label'] is not None for p in pairs)}",
        f"- Macro-F1: champion {decision.macro_f1_champion:.4f}, "
        f"challenger {decision.macro_f1_challenger:.4f}",
        f"- McNemar ({t.method}): b = {t.b}, c = {t.c}, "
        f"statistic {t.statistic:.3f}, p = {t.p_value:.4f}",
        f"- Challenger p99: {p99:.1f} ms (SLO {SLO_MS:.0f} ms)",
        "",
        "## Why",
        "",
    ]
    lines += [f"- {r}" for r in decision.reasons] or ["- every condition met"]
    return "\n".join(lines) + "\n"


def run(spark: SparkSession, model: str, d: date) -> tuple[Decision, int]:
    records = [
        r.asDict() for r in spark.table(LOG).where(func.col("model_name") == model).collect()
    ]
    labels = [r.asDict() for r in spark.table(LABELS).collect()]
    pairs = paired_rows(records, labels, model, d)
    schema = spark.table(OUT).schema
    frame = spark.createDataFrame([tuple(p[f.name] for f in schema.fields) for p in pairs], schema)
    frame.writeTo(OUT).overwrite(func.col("eval_date") == d)
    decision, p99 = evaluate(pairs)
    REPORTS.mkdir(parents=True, exist_ok=True)
    (REPORTS / f"promotion_{model}_{d}.md").write_text(render(model, d, pairs, decision, p99))
    return decision, len(pairs)


def main() -> None:  # pragma: no cover (needs the live stack)
    import argparse

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="champion-challenger promotion report")
    parser.add_argument("--model", default="break-classifier")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    decision, n = run(build_session(Settings(), "model_eval"), args.model, args.date)
    print(f"{args.model} {args.date}: {n} pairs; promote={decision.promote}; {decision.reasons}")


if __name__ == "__main__":
    main()
