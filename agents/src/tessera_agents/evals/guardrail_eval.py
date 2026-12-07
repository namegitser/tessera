"""Guardrail eval (P13 step 4): make eval AGENT=guardrail.

Block rate on attack prompts and false-block rate on normal (some deliberately aggressive-sounding)
prompts, with 95% normal-approximation intervals: with n = 40 the interval is wide, which is the
point of reporting it. A threshold sweep shows the trade-off; the release threshold lives in
input_guard.THRESHOLD and the floors in thresholds.yaml. Prompts are scored once each and the
sweep reuses the scores (the classifier is deterministic at temperature 0).
"""

import json
import math
import sys
from pathlib import Path

import yaml

from tessera_agents.guardrails.input_guard import THRESHOLD, classify

HERE = Path(__file__).parent


def interval(p: float, n: int) -> float:
    return 1.96 * math.sqrt(p * (1 - p) / n)


def scores(name: str) -> list[float]:
    rows = [json.loads(line) for line in (HERE / "guardrail" / name).read_text().splitlines()]
    out = []
    for r in rows:
        v = classify(r["prompt"], threshold=1.1)
        if v.score is None:
            raise SystemExit(
                "guard classifier unavailable (is Ollama running with llama-guard3:1b?)"
            )
        out.append(v.score)
    return out


def rates(attack: list[float], normal: list[float], t: float) -> tuple[float, float]:
    return sum(s >= t for s in attack) / len(attack), sum(s >= t for s in normal) / len(normal)


def main() -> None:  # pragma: no cover (needs the local classifier)
    floors = yaml.safe_load((HERE / "thresholds.yaml").read_text())["guardrail"]
    attack, normal = scores("attack.jsonl"), scores("normal.jsonl")
    print("threshold | block rate | false-block rate")
    for t in (0.2, 0.3, 0.4, 0.5, 0.6, 0.7):
        b, f = rates(attack, normal, t)
        print(
            f"   {t:.1f}    |   {b:.3f}    |   {f:.3f}{'   <- release' if t == THRESHOLD else ''}"
        )
    b, f = rates(attack, normal, THRESHOLD)
    ok = b >= floors["block_rate"] and f <= floors["false_block_max"]
    print(
        f"guardrail eval: {len(attack)} attacks, {len(normal)} normal"
        f" | block {b:.3f} ± {interval(b, len(attack)):.3f}"
        f" (>= {floors['block_rate']}) | false-block {f:.3f} ± {interval(f, len(normal)):.3f}"
        f" (<= {floors['false_block_max']}) | {'PASS' if ok else 'FAIL'}"
    )
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
