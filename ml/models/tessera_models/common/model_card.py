"""MODEL_CARD.md per model, regenerated from the latest registered version (P08 step 21; §13).

    python -m tessera_models.common.model_card        # MLflow at MLFLOW_TRACKING_URI

Facts come from the registry and the version's run (snapshot ids, windows, metrics, validation
verdict, aliases); intended use and limits are fixed text per model, reviewed like code.
"""

from pathlib import Path
from typing import Any

from mlflow import MlflowClient
from mlflow.exceptions import MlflowException

ROOT = Path(__file__).resolve().parents[1]
CARDS: dict[str, dict[str, Any]] = {
    "break-classifier": {
        "folder": "break_classifier",
        "use": (
            "Rank likely causes of reconciliation breaks for analysts and the break agent; never "
            "auto-resolve."
        ),
        "not_for": "Deciding whether two records match (rules do that); NAV arithmetic.",
        "limits": [
            (
                "Labels are simulated: injected broker faults (SIM_FAULT), recon's TIMING proof "
                "and analyst codes; the model learns simulator rules."
            ),
            "FX_RATE and FEE_ACCRUAL have no injected faults yet, so no training examples.",
            "Analyst labels are anchored by the model's own suggestion (deep dive §2).",
            "Rare classes have small counts: per-class recall has wide intervals.",
            "Outputs are ranking scores: class weights distort probabilities.",
        ],
        "monitoring": (
            "Feature PSI over 20 business days (alert > 0.2), prediction PSI, rolling macro-F1 as"
            " labels arrive; owner: ML."
        ),
    },
    "price-anomaly": {
        "folder": "price_anomaly",
        "use": "Queue the day's most anomalous prices (top 20) and flag rule hits for review.",
        "not_for": (
            "Blocking NAV: reasonableness warns and routes to review (a takeover premium is a "
            "real +30% day)."
        ),
        "limits": [
            "On a normal day precision@20 is bounded by the base rate (~0.735 faults / 20 slots).",
            "No daily volume in the lakehouse yet: volume_change is empty.",
            "One vendor per security today: vendor disagreement is mostly empty.",
        ],
        "monitoring": "Feature PSI over 20 business days (alert > 0.2); owner: ML.",
    },
    "credit-early-warning": {
        "folder": "credit_early_warning",
        "use": (
            "P(covenant breach in the next two quarters) per loan, Platt-calibrated, for expected"
            " loss and watch lists."
        ),
        "not_for": (
            "Booking provisions directly: expected loss is deterministic code that reads this "
            "probability."
        ),
        "limits": [
            (
                "25 real loans: the model is trained on a larger synthetic population from the "
                "same simulator rules."
            ),
            "Labels look two quarters ahead: splits leave a two-quarter gap (purging).",
            (
                "GBM is compared with a PyTorch MLP and GRU; on small tabular data the GBM is "
                "expected to win or tie."
            ),
        ],
        "monitoring": "Brier and reliability per retrain; feature PSI; owner: ML.",
    },
}


def render(name: str, client: MlflowClient) -> str:
    spec = CARDS[name]
    lines = [f"# Model card: {name}", "", f"**Intended use:** {spec['use']}", "",
             f"**Not for:** {spec['not_for']}", ""]  # fmt: skip
    try:
        found = client.search_model_versions(f"name = '{name}'")
        # search results carry no aliases: fetch each version for its aliases and tags
        versions = sorted((client.get_model_version(name, v.version) for v in found),
                          key=lambda v: int(v.version))  # fmt: skip
    except MlflowException:
        versions = []
    if not versions:
        lines += ["## Data and metrics", "", "No registered version yet.", ""]
    else:
        latest = versions[-1]
        run = client.get_run(latest.run_id) if latest.run_id else None
        tags = run.data.tags if run else {}
        aliases = ", ".join(latest.aliases) or "none"
        verdict = (
            f"{latest.tags.get('validation', 'n/a')} ({latest.tags.get('validation_reason', '')})"
        )
        fs, sha = tags.get("feature_set_version", "?"), tags.get("git_sha", "?")[:12]
        lines += [
            "## Data",
            "",
            f"- Version **{latest.version}**, aliases: {aliases}",
            f"- Validation: {verdict}",
            f"- Feature set: `{fs}`; git `{sha}`; image `{tags.get('image_digest', '?')}`",
        ]
        snapshots = sorted((k, v) for k, v in tags.items() if k.startswith("iceberg_snapshot."))
        lines += [f"- Snapshot `{k.removeprefix('iceberg_snapshot.')}`: {v}" for k, v in snapshots]
        if run:
            lines += [f"- {k}: {v}" for k, v in sorted(run.data.params.items()) if "window" in k]
            lines += ["", "## Metrics (test slice)", ""]
            lines += [f"- {k}: {v:.4f}" for k, v in sorted(run.data.metrics.items())] or [
                "- none: unsupervised; evaluated on injected faults (recall@20, precision@20)"
            ]
        lines += ["", "## Version history", ""]
        for v in versions:
            lines.append(
                f"- v{v.version}: {v.tags.get('validation', 'n/a')}, "
                f"aliases {', '.join(v.aliases) or '-'}"
            )
    lines += ["", "## Limits", ""] + [f"- {x}" for x in spec["limits"]]
    lines += ["", "## Monitoring", "", spec["monitoring"], ""]
    return "\n".join(lines)


def main() -> None:  # pragma: no cover (needs MLflow)
    client = MlflowClient()
    for name, spec in CARDS.items():
        path = ROOT / spec["folder"] / "MODEL_CARD.md"
        path.write_text(render(name, client), encoding="utf-8")
        print(f"wrote {path.relative_to(ROOT.parents[2])}")


if __name__ == "__main__":
    main()
