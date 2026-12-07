"""Alerting is complete and correct (P12 steps 14, 16–18).

- every alert has a sev1/2/3 severity, a summary, and a runbook_url pointing to a file that exists;
- promtool: rules are valid and the burn-rate / volume / IBOR unit tests pass;
- amtool: sev1 -> pager-and-slack, sev2 -> slack-ops, sev3 -> email-digest.
The promtool/amtool checks run the official images and skip where Docker is unavailable.
"""

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
RULES = REPO / "infra" / "prometheus" / "rules"
ALERTMANAGER = REPO / "infra" / "alertmanager"
PROMETHEUS_IMAGE, ALERTMANAGER_IMAGE = "prom/prometheus:v3.5.0", "prom/alertmanager:v0.28.1"


def alerts() -> list[dict]:  # type: ignore[type-arg]
    out = []
    for f in sorted(RULES.glob("*.yml")):
        if f.name.endswith("_test.yml"):
            continue
        for group in yaml.safe_load(f.read_text())["groups"]:
            out += [r | {"_file": f.name} for r in group["rules"] if "alert" in r]
    return out


def test_every_alert_has_runbook_and_severity() -> None:
    found = alerts()
    assert len(found) >= 15
    for a in found:
        where = f"{a['_file']}:{a['alert']}"
        assert a["labels"]["severity"] in ("sev1", "sev2", "sev3"), where
        assert a["annotations"].get("summary"), where
        runbook = a["annotations"].get("runbook_url")
        assert runbook and (REPO / runbook).is_file(), f"{where}: runbook {runbook} missing"


def test_runbooks_follow_the_template() -> None:
    for f in sorted((REPO / "docs" / "runbooks").glob("0[5789]-*.md")):
        text = f.read_text()
        for section in (
            "## Symptom",
            "## Impact",
            "## First checks",
            "## Likely causes",
            "## Fix steps",
            "## Verify",
        ):
            assert section in text, f"{f.name}: {section}"


docker = pytest.mark.skipif(
    shutil.which("docker") is None, reason="needs docker for promtool/amtool"
)


def _run(image: str, tool: str, mount: Path, *args: str) -> str:
    cmd = [
        "docker",
        "run",
        "--rm",
        "-v",
        f"{mount}:/w",
        "-w",
        "/w",
        "--entrypoint",
        tool,
        image,
        *args,
    ]
    done = subprocess.run(cmd, capture_output=True, text=True, timeout=180, check=False)  # noqa: S603
    assert done.returncode == 0, done.stdout + done.stderr
    return done.stdout


@docker
def test_promtool_checks_and_unit_tests() -> None:
    rules = sorted(f.name for f in RULES.glob("*.yml") if not f.name.endswith("_test.yml"))
    _run(PROMETHEUS_IMAGE, "promtool", RULES, "check", "rules", *rules)
    tests = sorted(f.name for f in RULES.glob("*_test.yml"))
    assert "SUCCESS" in _run(PROMETHEUS_IMAGE, "promtool", RULES, "test", "rules", *tests)


@docker
@pytest.mark.parametrize(
    ("severity", "receiver"),
    [("sev1", "pager-and-slack"), ("sev2", "slack-ops"), ("sev3", "email-digest")],
)
def test_alert_routing(severity: str, receiver: str) -> None:
    out = _run(
        ALERTMANAGER_IMAGE,
        "amtool",
        ALERTMANAGER,
        "config",
        "routes",
        "test",
        "--config.file=alertmanager.yml",
        f"severity={severity}",
    )
    assert out.strip() == receiver
