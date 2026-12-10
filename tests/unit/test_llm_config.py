"""Spec for the LLM gateway (blueprint §9.1, §9.9.9; decision #87: one frozen alias list).

No network and no API key needed: completions use LiteLLM's mock_response.
"""

import re
from pathlib import Path

import pytest
import yaml

from tessera_agents.gateway.client import complete

CONFIG = Path(__file__).parents[2] / "agents" / "llm_config.yaml"
FROZEN_ALIASES = {
    "tessera-small",
    "tessera-large",
    "tessera-large-fallback",
    "tessera-embed",
    "tessera-guard",
    "tessera-local",
}
# Anthropic models: a full versioned ID such as claude-opus-5-5, never a bare family alias.
ANTHROPIC_PINNED = re.compile(r"^anthropic/claude-(haiku|sonnet|opus|fable)-\d+(-\d+)*$")
OLLAMA_PINNED = re.compile(r"^ollama/[a-z0-9.\-]+:[a-z0-9.\-_]+$")
GEMINI_PINNED = re.compile(
    r"^gemini/gemini-\d+(\.\d+)?-(pro|flash|flash-lite)$"
)  # no -preview, no -latest


def _models() -> dict[str, str]:
    entries = yaml.safe_load(CONFIG.read_text())["model_list"]
    return {e["model_name"]: e["litellm_params"]["model"] for e in entries}


def test_alias_list_is_frozen() -> None:
    assert set(_models()) == FROZEN_ALIASES


def test_models_pinned() -> None:
    for alias, model in _models().items():
        assert "latest" not in model, f"{alias}: '{model}' can move under us"
        assert (
            ANTHROPIC_PINNED.match(model)
            or OLLAMA_PINNED.match(model)
            or GEMINI_PINNED.match(model)
        ), f"{alias}: '{model}' is not a pinned anthropic/, gemini/ or ollama/<model>:<tag> id"


def test_complete_mocked() -> None:
    reply = complete("tessera-small", [{"role": "user", "content": "ping"}], mock_response="ok")
    assert reply == "ok"


def test_unknown_alias_rejected() -> None:
    with pytest.raises(ValueError):
        complete("claude-opus-5-5", [{"role": "user", "content": "ping"}], mock_response="ok")


def test_every_model_call_is_bounded() -> None:
    """Verification pass, F5: no per-request timeout meant LiteLLM's 6,000 s default."""
    import yaml

    settings = yaml.safe_load(CONFIG.read_text())["router_settings"]
    assert 0 < settings["timeout"] <= 300 and settings["num_retries"] >= 1
