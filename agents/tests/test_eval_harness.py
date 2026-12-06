"""The extraction eval (P10 step 23) as a spec: on 80 generated notices at a 15% error rate, the
deterministic pipeline catches every injected error and rejects no clean notice. It found two real
gaps when first run: weekend effective dates from the simulator (V8) and no fee arithmetic rule
(V12 added)."""

from tessera_agents.evals.runner import run


def test_validation_catches_every_injected_error_and_no_clean_notice() -> None:
    s = run(80)
    assert s["errors"] >= 5  # enough positives to mean something
    assert s["field_accuracy"] == 1.0 and s["error_recall"] == 1.0 and s["false_reject"] == 0.0
