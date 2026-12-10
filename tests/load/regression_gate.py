"""Nightly k6 regression gate (P09 step 22; deep dive §13): fail if p99 regresses by more than 20%.

    python tests/load/regression_gate.py SUMMARY.json tests/load/nightly-baseline.json

Reads k6's --summary-export JSON. Baseline p99 32 ms -> the gate fails above 38.4 ms. Improving
the server means re-recording the baseline in a reviewed PR (--record).
"""

import json
import sys
from pathlib import Path

MAX_REGRESSION = 0.20


def p99_ms(summary: dict) -> float:  # type: ignore[type-arg]
    return float(summary["metrics"]["http_req_duration"]["p(99)"])


def verdict(current_p99: float, baseline_p99: float) -> tuple[bool, str]:
    limit = baseline_p99 * (1 + MAX_REGRESSION)
    ok = current_p99 <= limit
    return ok, f"p99 {current_p99:.1f} ms vs baseline {baseline_p99:.1f} ms (limit {limit:.1f} ms)"


def main(summary_path: str, baseline_path: str) -> int:
    current = p99_ms(json.loads(Path(summary_path).read_text()))
    if "--record" in sys.argv:
        Path(baseline_path).write_text(json.dumps({"p99_ms": round(current, 2)}, indent=2) + "\n")
        print(f"recorded baseline p99 {current:.1f} ms")
        return 0
    ok, message = verdict(current, float(json.loads(Path(baseline_path).read_text())["p99_ms"]))
    print(("PASS: " if ok else "FAIL: ") + message)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
