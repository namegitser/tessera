"""Eval runner for the extraction agent (P10 step 23; deep dive §10).

    make eval AGENT=extraction [N=300] [MODEL=mock|gateway]

Generates N notices with the simulator at a 15% error rate (richer than production's 3%, so recall
is measured on enough positives), runs the real extraction graph on each rendered document, and
scores deterministically:
- field accuracy: extracted values equal to what the document states (Decimal / ISO equality);
- error recall: injected-error documents that end up in review with a failing check;
- false-reject rate: clean documents sent to review.
MODEL=mock is a faithful extractor built from each document's stated values: it measures
everything after the model (validation, routing). MODEL=gateway uses the real LLM (needs a key).
"""

import os
import sys
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import yaml

from loan_notices import faults, render
from loan_notices.ground_truth import Notice, load_loans, notices_for, rng
from tessera_agents.tracing import agent_run, default_recorder
from tessera_core.credit.validation import LoanContext
from tessera_faults import Drawer, FaultConfig, load_config  # type: ignore[import-untyped]

REPO = Path(__file__).resolve().parents[4]
THRESHOLDS = Path(__file__).with_name("thresholds.yaml")
DOC_TYPE = {
    "rate_reset": "RATE_RESET",
    "drawdown": "DRAWDOWN",
    "repayment": "REPAYMENT",
    "fee": "FEE",
    "pik": "PIK",
}
FIELDS = {  # schema field -> (simulator key, how to convert); effective date per type
    "RATE_RESET": {
        "effective_date": "period_start",
        "principal": "principal",
        "reference_rate_pct": "ref_rate",
        "spread_pct": "spread",
        "all_in_rate_pct": "all_in_rate",
        "period_start": "period_start",
        "period_end": "period_end",
        "interest_amount": "interest_amount",
    },
    "DRAWDOWN": {
        "effective_date": "effective_date",
        "amount": "amount",
        "principal_before": "principal_before",
        "principal_after": "principal_after",
        "commitment": "commitment",
    },
    "REPAYMENT": {
        "effective_date": "effective_date",
        "principal_repaid": "principal_repaid",
        "interest_paid": "interest_paid",
        "principal_after": "principal_after",
    },
    "FEE": {
        "effective_date": "effective_date",
        "fee_type": "fee_type",
        "basis": "basis",
        "fee_rate_pct": "fee_rate",
        "days": "days",
        "amount": "amount",
    },
    "PIK": {
        "effective_date": "effective_date",
        "pik_rate_pct": "pik_rate",
        "pik_amount": "pik_amount",
        "principal_before": "principal_before",
        "new_principal": "new_principal",
    },
}


@dataclass
class Case:
    notice: Notice
    template: int
    pdf: bytes


def dataset(n: int, error_rate: str = "0.15") -> list[Case]:
    cfg = load_config(REPO / "config" / "sim" / "faults.yaml")
    rich = FaultConfig(
        cfg.version, cfg.seed, cfg.faults | {faults.FAULT: {"enabled": True, "rate": error_rate}}
    )
    loans = load_loans(REPO / "simulators" / "loan-notices" / "tests" / "fixtures" / "loans.csv")
    cases: list[Case] = []
    d = date(2026, 1, 5)
    while len(cases) < n:
        drawer = Drawer(rich, d, "loan_notices_eval")
        for note in notices_for(d, loans, Decimal("0.0530"), cfg.seed):
            key = f"{note.loan_id}|{note.notice_type}"
            faults.inject(note, drawer, key)
            template = rng(cfg.seed, d, key + "|render").randint(1, 5)
            cases.append(
                Case(
                    note,
                    template,
                    render.pdf(render.markup(note.notice_type, note.stated, template)),
                )
            )
        d += timedelta(days=1)
    return cases[:n]


class FaithfulMock:
    """Copies what the document states, with the exact text a reader sees as the quote."""

    def __init__(self, case: Case) -> None:
        self.case = case

    def classify(self, text: str) -> str:
        return DOC_TYPE[self.case.notice.notice_type]

    def extract(self, doc_type: str, text: str) -> dict[str, Any]:
        s, style = self.case.notice.stated, self.case.template
        out: dict[str, Any] = {
            "loan_reference": self.case.notice.loan_id,
            "currency": "USD",
            "evidence": [],
        }
        for field_name, key in FIELDS[doc_type].items():
            v = s[key]
            out[field_name] = (
                str(v * 100)
                if field_name.endswith("_pct")
                else (v.isoformat() if isinstance(v, date) else str(v))
            )
            if field_name != "effective_date" or key != "period_start":
                out["evidence"].append(
                    {"field": field_name, "quote": render.format_value(key, s, style)}
                )
        if doc_type == "RATE_RESET":
            out["evidence"].append(
                {"field": "effective_date", "quote": render.format_value("period_start", s, style)}
            )
        return out


def _same(got: Any, expected: Any) -> bool:
    """Equal as values: 92000.00 == 92000 and 5.30 == 5.3000 (the schema types), else as text."""
    try:
        return Decimal(str(got)) == Decimal(str(expected))
    except (InvalidOperation, ValueError):
        return str(got) == str(expected)


def run(n: int, model: str = "mock") -> dict[str, float]:
    from tessera_agents.graphs.extraction import GatewayExtractor, build

    book = {
        ln.loan_id: LoanContext(ln.loan_id, "USD", ln.principal)
        for ln in load_loans(
            REPO / "simulators" / "loan-notices" / "tests" / "fixtures" / "loans.csv"
        )
    }
    fields = correct = faulted = caught = clean = rejected = 0
    for i, case in enumerate(dataset(n)):
        extractor = GatewayExtractor() if model == "gateway" else FaithfulMock(case)
        with agent_run(
            "extraction",
            subject=f"eval:{i}",
            prompt="extract_notice.md",
            recorder=default_recorder(),
        ):
            state = build(extractor, book).invoke(
                {"data": case.pdf}, {"configurable": {"thread_id": f"eval:{i}"}}
            )
        expected = FaithfulMock(case).extract(DOC_TYPE[case.notice.notice_type], "")
        for name in FIELDS[DOC_TYPE[case.notice.notice_type]]:
            fields += 1
            correct += _same(state["notice"].get(name), expected[name])
        in_review = "__interrupt__" in state and any(not c["passed"] for c in state["checks"])
        if case.notice.fault:
            faulted, caught = faulted + 1, caught + in_review
        else:
            clean, rejected = clean + 1, rejected + ("__interrupt__" in state)
    return {
        "field_accuracy": correct / fields,
        "error_recall": caught / max(1, faulted),
        "false_reject": rejected / max(1, clean),
        "documents": float(n),
        "errors": float(faulted),
    }


def main() -> None:  # pragma: no cover (the CLI; scores are specced in agents/tests)
    n = int(sys.argv[sys.argv.index("--n") + 1]) if "--n" in sys.argv else 300
    t = yaml.safe_load(THRESHOLDS.read_text())["extraction"]
    s = run(n, os.environ.get("MODEL", "mock"))
    ok = (
        s["field_accuracy"] >= t["field_accuracy"]
        and s["error_recall"] >= t["error_recall"]
        and s["false_reject"] <= t["false_reject_max"]
    )
    print(
        f"extraction eval: {int(s['documents'])} docs, {int(s['errors'])} with injected errors"
        f" | field accuracy {s['field_accuracy']:.3f} (>= {t['field_accuracy']})"
        f" | error recall {s['error_recall']:.3f} (>= {t['error_recall']})"
        f" | false-reject {s['false_reject']:.3f} (<= {t['false_reject_max']})"
        f" | {'PASS' if ok else 'FAIL'}"
    )
    from tessera_agents.evals.records import record_from_cli

    record_from_cli(
        "extraction",
        os.environ.get("MODEL", "mock"),
        s["field_accuracy"],
        t["field_accuracy"],
        ok,
        {**s, "thresholds": t},
    )
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
