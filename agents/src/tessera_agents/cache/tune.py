"""Tune the cache threshold tau on labelled paraphrase / near-miss pairs (P13 deep dive §5, step 9).

    python -m tessera_agents.cache.tune

A false positive is a wrong answer delivered confidently; a false negative is one model call. So
pick the highest recall at precision ~100%, and show what the entity check adds on top.
"""

import json
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np

from tessera_agents.cache.semantic import entities, normalise

PAIRS = Path(__file__).resolve().parents[1] / "evals" / "cache" / "paraphrase_pairs.jsonl"
ASKED_ON = date(2026, 3, 17)
TAUS = (0.85, 0.88, 0.90, 0.92, 0.93, 0.95, 0.97)


def scores(embed: Any, pairs: list[dict[str, Any]]) -> list[tuple[float, bool, bool]]:
    """(cosine, entities equal, labelled same) per pair."""
    out = []
    for p in pairs:
        a, b = normalise(p["a"], ASKED_ON), normalise(p["b"], ASKED_ON)
        va, vb = (np.asarray(embed(x), dtype=np.float64) for x in (a, b))
        cos = float(va @ vb / (np.linalg.norm(va) * np.linalg.norm(vb)))
        out.append((cos, entities(a) == entities(b), bool(p["same"])))
    return out


def table(rows: list[tuple[float, bool, bool]]) -> list[dict[str, Any]]:
    positives = sum(same for *_, same in rows)
    report = []
    for tau in TAUS:
        for check in (False, True):
            hits = [(c, e, s) for c, e, s in rows if c >= tau and (e or not check)]
            tp = sum(s for *_, s in hits)
            fp = len(hits) - tp
            report.append(
                {
                    "tau": tau,
                    "entity_check": check,
                    "tp": tp,
                    "fp": fp,
                    "precision": round(tp / len(hits), 4) if hits else None,
                    "recall": round(tp / positives, 4),
                }
            )
    return report


def main() -> None:  # pragma: no cover (downloads the embedding model once)
    from tessera_core.search.embed import FastEmbedder

    embedder = FastEmbedder()
    pairs = [json.loads(line) for line in PAIRS.read_text().splitlines() if line]
    rows = scores(embedder.query, pairs)
    print("| tau | entity check | TP | FP | precision | recall |\n|---|---|---|---|---|---|")
    for r in table(rows):
        print(
            f"| {r['tau']} | {'yes' if r['entity_check'] else 'no'} | {r['tp']} | {r['fp']} |"
            f" {r['precision']} | {r['recall']} |"
        )
    print("near-misses by cosine:", sorted(round(c, 3) for c, _, s in rows if not s)[-5:])


if __name__ == "__main__":
    main()
