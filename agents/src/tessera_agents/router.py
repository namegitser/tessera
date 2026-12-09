"""Per-query model routing (P13 deep dive §6; blueprint §9.9.5): simple lookups to the small
model, multi-step analysis to the large one.

    python -m tessera_agents.router train      # fit on evals/router/router_queries.jsonl

p(complex | x) = sigmoid(w.x + b) on the question's embedding (BGE-small, the cache's embedder):
trains in seconds, costs microseconds, and its weights are a JSON file anyone can diff. A small
answer that fails a deterministic self-check is re-run on the large model (escalation), so the
router's own metric is the escalation rate as much as the accuracy.

Held-out accuracy is measured on WHOLE TEMPLATES the model never saw: the labelled queries are
generated from phrasing templates, and a random split would put sibling phrasings on both sides.
"""

import json
import math
import sys
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
QUERIES = HERE / "evals" / "router" / "router_queries.jsonl"
WEIGHTS = HERE / "evals" / "router" / "router_weights.json"
SMALL, LARGE = "tessera-small", "tessera-large"
THRESHOLD = 0.5  # route large when p(complex) > this; the acceptance run decides if it stays


class Router:
    def __init__(self, embed: Any, weights: dict[str, Any] | None = None) -> None:
        w = weights or json.loads(WEIGHTS.read_text())
        self.embed, self.w, self.b = embed, w["coef"], float(w["intercept"])
        self.threshold = float(w.get("threshold", THRESHOLD))

    def p_complex(self, question: str) -> float:
        x = self.embed(question)
        z = sum(wi * xi for wi, xi in zip(self.w, x, strict=True)) + self.b
        return 1 / (1 + math.exp(-z))

    def route(self, question: str) -> str:
        return LARGE if self.p_complex(question) > self.threshold else SMALL


def train(embed: Any, rows: list[dict[str, Any]], embed_name: str) -> dict[str, Any]:
    import numpy as np
    from sklearn.linear_model import LogisticRegression

    x = np.array([embed(r["q"]) for r in rows])
    y = np.array([r["label"] == "complex" for r in rows])
    groups = sorted({r["template"] for r in rows})
    held = {g for i, g in enumerate(groups) if i % 4 == 0}  # a quarter of templates, unseen
    test = np.array([r["template"] in held for r in rows])
    model = LogisticRegression(max_iter=2000).fit(x[~test], y[~test])
    held_acc = float((model.predict(x[test]) == y[test]).mean())
    final = LogisticRegression(max_iter=2000).fit(x, y)  # ship the model fit on everything
    return {
        "coef": [float(c) for c in final.coef_[0]],
        "intercept": float(final.intercept_[0]),
        "threshold": THRESHOLD,
        "embed_model": embed_name,
        "trained_on": len(rows),
        "held_out_templates": sorted(held),
        "held_out_accuracy": round(held_acc, 4),
    }


def main() -> None:  # pragma: no cover (downloads the embedding model once)
    from tessera_core.search.embed import FastEmbedder

    if sys.argv[1:] != ["train"]:
        sys.exit("usage: python -m tessera_agents.router train")
    e = FastEmbedder()
    rows = [json.loads(line) for line in QUERIES.read_text().splitlines() if line]
    weights = train(e.query, rows, e.name)
    WEIGHTS.write_text(json.dumps(weights) + "\n")
    print(
        f"router: {weights['trained_on']} queries; held-out templates "
        f"{weights['held_out_templates']}: accuracy {weights['held_out_accuracy']}"
    )


if __name__ == "__main__":
    main()
