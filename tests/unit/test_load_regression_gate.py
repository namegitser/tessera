"""P09 step 22: the nightly gate's arithmetic (doc: baseline 32 ms -> fail above 38.4 ms)."""

import importlib.util
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "regression_gate", Path(__file__).resolve().parents[1] / "load" / "regression_gate.py"
)
assert spec and spec.loader
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


def test_twenty_percent_rule() -> None:
    assert gate.verdict(38.4, 32.0)[0] is True
    assert gate.verdict(38.5, 32.0)[0] is False
    assert gate.verdict(32.0 + 15, 32.0)[0] is False  # "a 15 ms sleep fails the nightly gate"
    assert gate.p99_ms({"metrics": {"http_req_duration": {"p(99)": 12.5}}}) == 12.5
