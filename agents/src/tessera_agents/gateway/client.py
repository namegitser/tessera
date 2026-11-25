"""LLM gateway: every model call in Tessera goes through `complete` (blueprint §9.1).

Callers name an alias from agents/llm_config.yaml ("tessera-large"), never a provider model
ID, so changing provider or model is a config change, and there is one place to log cost.
The router is built lazily so importing this module needs no API key.
"""

from functools import cache
from pathlib import Path
from typing import Any

import yaml
from litellm.router import Router
from litellm.types.utils import ModelResponse

CONFIG_PATH = Path(__file__).resolve().parents[3] / "llm_config.yaml"


@cache
def _config() -> dict[str, Any]:
    loaded: dict[str, Any] = yaml.safe_load(CONFIG_PATH.read_text())
    return loaded


@cache
def _router() -> Router:
    cfg = _config()
    router: Router = Router(
        model_list=cfg["model_list"],
        fallbacks=cfg.get("router_settings", {}).get("fallbacks", []),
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
    response = _router().completion(model=alias, messages=messages, **kwargs)
    if not isinstance(response, ModelResponse):
        raise TypeError(f"expected a full response, got {type(response).__name__}")
    content = response.choices[0].message.content
    if not isinstance(content, str):
        raise ValueError(f"model behind {alias!r} returned no text")
    return content
