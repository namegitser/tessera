"""LLM gateway: every model call in Tessera goes through `complete` (blueprint §9.1).

Callers name an alias from agents/llm_config.yaml ("tessera-large"), never a provider model
ID, so changing provider or model is a config change, and there is one place to log cost.
The router is built lazily so importing this module needs no API key.
"""

import os
from functools import cache
from pathlib import Path
from typing import Any

import yaml

# LiteLLM downloads its model price list from GitHub on import unless told to use the bundled copy:
# a network call at import time slows every test (~60 s when it times out) and fails offline.
os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
# LiteLLM in its default DEV mode calls load_dotenv() on import, silently putting every .env value
# into the process environment. Config must be explicit (CI, tests; `make eval` sources .env).
os.environ.setdefault("LITELLM_MODE", "PRODUCTION")

from litellm.router import Router  # noqa: E402 (after the env setting above)
from litellm.types.utils import ModelResponse

CONFIG_PATH = Path(__file__).resolve().parents[3] / "llm_config.yaml"


@cache
def _config() -> dict[str, Any]:
    loaded: dict[str, Any] = yaml.safe_load(CONFIG_PATH.read_text())
    return loaded


@cache
def _router() -> Router:
    cfg = _config()
    settings = cfg.get("router_settings", {})
    router: Router = Router(
        model_list=cfg["model_list"],
        fallbacks=settings.get("fallbacks", []),
        timeout=settings.get("timeout"),  # seconds per request; None would mean LiteLLM's 6,000
        num_retries=settings.get("num_retries"),
    )
    return router


def aliases() -> set[str]:
    return {entry["model_name"] for entry in _config()["model_list"]}


def complete(alias: str, messages: list[dict[str, str]], **kwargs: Any) -> str:
    """Send `messages` to the model behind `alias` and return the reply text."""
    if alias not in aliases():
        raise ValueError(f"unknown model alias {alias!r}; use one of {sorted(aliases())}")
    if kwargs.get("stream"):
        raise ValueError("complete() returns full text; streaming gets its own function later")
    from tessera_agents.tracing import llm_call, note_llm_result

    with llm_call(alias, messages) as gen:  # a Langfuse generation + run counters, if in a run
        response = _router().completion(model=alias, messages=messages, **kwargs)
        if not isinstance(response, ModelResponse):
            raise TypeError(f"expected a full response, got {type(response).__name__}")
        content = response.choices[0].message.content
        if not isinstance(content, str):
            raise ValueError(f"model behind {alias!r} returned no text")
        usage = getattr(response, "usage", None)
        note_llm_result(
            gen,
            str(response.model or alias),
            content,
            int(getattr(usage, "prompt_tokens", 0) or 0),
            int(getattr(usage, "completion_tokens", 0) or 0),
            alias=alias,
        )
    return content
