"""Catch rate per fault type (P05 step 18; deep dive §14). The ONLY code that reads both the hidden
sim.fault_log and the platform's outputs (ADR 0017): it runs as `sim_eval`, never inside a job.

    make catch-rate FROM=2026-03-02 TO=2026-03-27   # writes docs/reports/catch_rate_<from>_<to>.md

For each injected fault, look for its evidence:
    PB_QTY_MISMATCH, PB_SPLIT_NOT_APPLIED  QUANTITY break, same date/counterparty/account/security
    PB_PRICE_MISMATCH                      PRICE (or MARKET_VALUE) break on that key
    PB_MISSING_POSITION                    INTERNAL_ONLY break on that key
    SCHEMA_DRIFT                           the file REJECTED_SCHEMA, or an incident naming the file
    FILE_MISSING_OR_LATE                   a delivery_missing / delivery_late incident for the date
Detectability comes from the tolerance config (one owner): a price fault inside tolerance is
"undetectable by design", reported apart, not a miss. Unexplained breaks are NEW breaks that no
fault explains and that carry no TIMING hint: in a pure simulation each one is a bug.
"""

import sys
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "pipelines"))

from spark_jobs.engines.recon.model import PositionTolerance, load_tolerances  # noqa: E402

COUNTERPARTY = {"pb_alpha": "PB-ALPHA", "cust_bharat": "CUST-BHARAT"}
POSITION_EVIDENCE = {
    "PB_QTY_MISMATCH": {"QUANTITY"},
    "PB_SPLIT_NOT_APPLIED": {"QUANTITY"},
    "PB_PRICE_MISMATCH": {"PRICE", "MARKET_VALUE"},
    "PB_MISSING_POSITION": {"INTERNAL_ONLY"},
}
IN_SCOPE = (*POSITION_EVIDENCE, "SCHEMA_DRIFT", "FILE_MISSING_OR_LATE")


@dataclass(frozen=True)
class Fault:
    business_date: date
    simulator: str
    fault_type: str
    target_key: str  # account|security for positions; file name; counterparty
    original: str | None
    injected: str | None


@dataclass(frozen=True)
class BreakSeen:
    business_date: date
    counterparty_id: str
    account_id: str
    security_id: str | None
    break_type: str
    rule_cause_hint: str | None
    first_seen_date: date
    natural_key: str


@dataclass
class TypeResult:
    injected: int = 0
    detectable: int = 0
    caught: int = 0

    @property
    def recall(self) -> Decimal | None:
        return None if self.detectable == 0 else Decimal(self.caught) / Decimal(self.detectable)


@dataclass
class Report:
    by_type: dict[str, TypeResult] = field(default_factory=dict)
    missed: list[Fault] = field(default_factory=list)
    unexplained: list[BreakSeen] = field(default_factory=list)
    out_of_scope: dict[str, int] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return not self.missed and not self.unexplained


def detectable(f: Fault, tol: PositionTolerance) -> bool:
    if f.fault_type != "PB_PRICE_MISMATCH" or f.original is None or f.injected is None:
        return True
    p_fund, p_ext = Decimal(f.original), Decimal(f.injected)
    return abs(p_fund - p_ext) > max(tol.px_pct * abs(p_fund), tol.px_abs)


def evaluate(
    faults: list[Fault],
    breaks: list[BreakSeen],
    rejected_files: set[tuple[date, str]],
    incidents: set[tuple[date, str]],
    tol: PositionTolerance,
) -> Report:
    report = Report()
    used: set[str] = set()  # natural keys (per date) that are some fault's evidence
    for f in sorted(faults, key=lambda f: (f.business_date, f.fault_type, f.target_key)):
        if f.fault_type not in IN_SCOPE:
            report.out_of_scope[f.fault_type] = report.out_of_scope.get(f.fault_type, 0) + 1
            continue
        result = report.by_type.setdefault(f.fault_type, TypeResult())
        result.injected += 1
        if not detectable(f, tol):
            continue
        result.detectable += 1
        caught = False
        if f.fault_type in POSITION_EVIDENCE:
            account, security = f.target_key.split("|", 1)
            for b in breaks:
                if (b.business_date, b.counterparty_id, b.account_id, b.security_id) == (
                    f.business_date,
                    COUNTERPARTY.get(f.simulator),
                    account,
                    security,
                ) and b.break_type in POSITION_EVIDENCE[f.fault_type]:
                    caught = True
                    used.add(f"{b.business_date}|{b.natural_key}")
        elif f.fault_type == "SCHEMA_DRIFT":
            caught = (f.business_date, f.target_key) in rejected_files or any(
                d == f.business_date and f.target_key in name for d, name in incidents
            )
        else:  # FILE_MISSING_OR_LATE
            caught = any(
                (f.business_date, f"delivery_{kind}:{f.simulator}") in incidents
                for kind in ("missing", "late")
            )
        if caught:
            result.caught += 1
        else:
            report.missed.append(f)
    report.unexplained = [
        b
        for b in sorted(breaks, key=lambda b: (b.business_date, b.natural_key))
        if b.first_seen_date == b.business_date
        and b.rule_cause_hint != "TIMING"
        and f"{b.business_date}|{b.natural_key}" not in used
    ]
    return report


def render(report: Report, start: date, end: date) -> str:
    lines = [
        f"# Catch rate {start} to {end}",
        "",
        "| Fault type | Injected | Detectable | Caught | Recall |",
        "| --- | --- | --- | --- | --- |",
    ]
    for name, r in sorted(report.by_type.items()):
        recall = "n/a" if r.recall is None else f"{(r.recall * 100).quantize(Decimal('0.01'))}%"
        lines.append(f"| {name} | {r.injected} | {r.detectable} | {r.caught} | {recall} |")
    for name, n in sorted(report.out_of_scope.items()):
        lines.append(f"| {name} | {n} | | | detector not in P05 |")
    lines += ["", f"**Missed faults:** {len(report.missed)}"]
    lines += [
        f"- {f.business_date} {f.fault_type} {f.simulator} {f.target_key}" for f in report.missed
    ]
    lines += ["", f"**Unexplained breaks:** {len(report.unexplained)}"]
    lines += [f"- {b.business_date} {b.break_type} {b.natural_key}" for b in report.unexplained]
    lines += ["", f"**Result:** {'PASS' if report.passed else 'FAIL'}"]
    return "\n".join(lines) + "\n"


def main() -> None:  # pragma: no cover (needs the live stack and a multi-day simulation)
    import argparse
    import os

    import psycopg
    from pyspark.sql import functions as func

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    parser.add_argument("--to", dest="end", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    eval_pw, ops_pw = (
        os.environ["TESSERA_PG_SIM_EVAL_PASSWORD"],
        os.environ["TESSERA_PG_OPS_PASSWORD"],
    )
    with psycopg.connect(f"postgresql://sim_eval:{eval_pw}@localhost:5432/sim") as conn:
        faults = [
            Fault(*r)
            for r in conn.execute(
                "SELECT business_date, simulator, fault_type, coalesce(target_key, ''),"
                " original_value, injected_value FROM sim.fault_log"
                " WHERE business_date BETWEEN %s AND %s",
                (args.start, args.end),
            ).fetchall()
        ]
    with psycopg.connect(f"postgresql://ops:{ops_pw}@localhost:5432/ops") as conn:
        incidents = {
            (d, c)
            for d, c in conn.execute(
                "SELECT business_date, check_name FROM ops.incidents"
                " WHERE business_date BETWEEN %s AND %s",
                (args.start, args.end),
            ).fetchall()
        }
    spark = build_session(Settings(), "catch_rate")
    between = func.col("business_date").between(args.start, args.end)
    breaks = [
        BreakSeen(
            r.business_date,
            r.counterparty_id,
            r.account_id,
            r.security_id,
            r.break_type,
            r.rule_cause_hint,
            r.first_seen_date,
            r.natural_key,
        )
        for r in spark.table("tessera.recon.breaks").where(between).collect()
    ]
    rejected = {
        (r.business_date, Path(r.file_name).name)
        for r in spark.table("tessera.meta.ingestion_manifest")
        .where(between & (func.col("status") == "REJECTED_SCHEMA"))
        .collect()
    }
    tol = load_tolerances(REPO / "config" / "recon" / "tolerances.yaml").for_class(None)
    report = evaluate(faults, breaks, rejected, incidents, tol)
    out = REPO / "docs" / "reports" / f"catch_rate_{args.start}_{args.end}.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render(report, args.start, args.end), encoding="utf-8")
    print(out.read_text(encoding="utf-8"))
    raise SystemExit(0 if report.passed else 1)


if __name__ == "__main__":
    main()
