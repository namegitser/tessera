"""P13 S2 step 7-10: the semantic cache never crosses entitlements, data versions or entities.

Pure specs run anywhere. Redis specs need the query engine (redis 8, `make up`) and skip
otherwise; each test uses its own fund id and prompt version, so they never see each other.
"""

import hashlib
import os
import uuid
from datetime import date
from typing import Any

import numpy as np
import pytest

from tessera_agents.cache.semantic import (
    Context,
    SemanticCache,
    entities,
    invalidate,
    normalise,
    scope_hash,
    should_cache,
)

MON = date(2026, 3, 16)
TUE = date(2026, 3, 17)


def test_normalise_resolves_aliases_and_relative_dates() -> None:
    assert normalise("  What was the NAV of the Credit Book YESTERDAY? ", TUE) == (
        "what was the nav of the tsr-pcrd 2026-03-16"
    )
    assert normalise("yesterday's NAV", MON) == "2026-03-13's nav"  # Monday -> Friday
    assert normalise("NAV today", TUE) != normalise("NAV today", MON)


def test_entities_separate_what_embeddings_cannot() -> None:
    def ents(q: str) -> dict[str, list[str]]:
        return entities(normalise(q, TUE))

    assert ents("NAV of the credit book on 2026-03-16") != ents(
        "NAV of the India book on 2026-03-16"
    )
    assert ents("loans resetting above 9%") != ents("loans resetting above 8%")
    assert ents("largest position") != ents("smallest position")
    assert ents("largest position") == ents("biggest position")  # synonyms share a term
    assert ents("top five contributors") == ents("top 5 contributors")
    assert ents("interest on LN-PCRD-022")["numbers"] == []  # an id is not a number


def ctx(grants: Any, masking: str = "default", prompt: str = "p1") -> Context:
    return Context(frozenset(grants), masking, ("gemini/x",), prompt, "bge")


def test_scope_separates_entitlements_masking_versions_and_models() -> None:
    base = scope_hash(ctx({("F", None)}), "2026-03-16", {"F": 0})
    assert base == scope_hash(ctx({("F", None)}), "2026-03-16", {"F": 0})
    assert base != scope_hash(ctx({("F", "TSR-PCRD")}), "2026-03-16", {"F": 0})
    assert base != scope_hash(ctx({("F", None)}, masking="names"), "2026-03-16", {"F": 0})
    assert base != scope_hash(ctx({("F", None)}), "2026-03-16", {"F": 1})  # restated
    assert base != scope_hash(ctx({("F", None)}, prompt="p2"), "2026-03-16", {"F": 0})


def test_never_cache_rules() -> None:
    ok = {"answer": "NAV is 1.0", "sources": [{"tool": "get_nav"}], "events": []}
    assert should_cache(ok)
    assert not should_cache(ok | {"sources": []})  # no citation
    assert not should_cache(ok | {"blocked": True})
    assert not should_cache(ok | {"redactions": {"ACCOUNT_NUMBER": 1}})  # guard changed it
    assert not should_cache(ok | {"events": [{"stage": "output", "action": "REDACT"}]})
    assert not should_cache(ok | {"escalated": True})


def bag_of_words(text: str) -> list[float]:
    """A deterministic test embedder: one-word differences stay above 0.9 cosine on purpose."""
    v = np.zeros(64)
    for w in text.split():
        v[int(hashlib.md5(w.encode()).hexdigest(), 16) % 64] += 1  # noqa: S324 (not security)
    return list(v)


@pytest.fixture
def redis_client() -> Any:
    import redis

    r = redis.Redis.from_url(os.environ.get("TESSERA_REDIS_URL", "redis://localhost:6379/0"))
    try:
        r.execute_command("FT._LIST")  # type: ignore[no-untyped-call]
    except Exception:  # noqa: BLE001
        pytest.skip("needs Redis with the query engine (redis 8): make up")
    return r


def cache_for(r: Any) -> tuple[SemanticCache, str]:
    fund = f"TESTFUND{uuid.uuid4().hex[:8].upper()}"
    cache = SemanticCache(r, bag_of_words, ctx(set(), prompt=uuid.uuid4().hex))
    cache.ensure_index()
    return cache, fund


def test_scope_isolates_users_and_entities(redis_client: Any) -> None:
    cache, fund = cache_for(redis_client)
    everyone = cache.context(frozenset({(fund, None)}), "default")
    credit_only = cache.context(frozenset({(fund, "TSR-PCRD")}), "default")
    q = "What was the NAV of the credit book on 2026-03-16?"
    cache.store(everyone, q, TUE, "NAV 1,000", [{"tool": "get_nav"}])
    hit = cache.lookup(everyone, "what was the NAV of the credit book on 2026-03-16", TUE)
    assert hit and hit["answer"] == "NAV 1,000" and hit["similarity"] >= 0.99
    assert cache.lookup(credit_only, q, TUE) is None  # other grants: never the same answer
    near = "What was the NAV of the India book on 2026-03-16?"
    assert cache.lookup(everyone, near, TUE) is None  # a close vector, a different book


def test_invalidation_bumps_the_version_and_drops_entries(redis_client: Any) -> None:
    cache, fund = cache_for(redis_client)
    me = cache.context(frozenset({(fund, None)}), "default")
    for d in ("2026-03-13", "2026-03-16", "2026-03-17"):
        cache.store(me, f"NAV of the fund on {d}", TUE, f"NAV on {d}", [{"tool": "get_nav"}])
    assert invalidate(redis_client, fund, MON) == 2  # 03-16 and every later date
    assert cache.lookup(me, "NAV of the fund on 2026-03-16", TUE) is None
    assert cache.lookup(me, "NAV of the fund on 2026-03-13", TUE) is not None  # earlier: kept
    cache.store(me, "NAV of the fund on 2026-03-16", TUE, "restated NAV", [{"tool": "get_nav"}])
    hit = cache.lookup(me, "NAV of the fund on 2026-03-16", TUE)
    assert hit and hit["answer"] == "restated NAV"  # new version, new entries


def test_pipeline_hits_on_the_second_ask_and_never_caches_refusals(redis_client: Any) -> None:
    from tessera_agents.graphs.request_pipeline import build
    from tessera_agents.guardrails.input_guard import Verdict
    from tessera_agents.guardrails.output_guard import Scanned
    from tessera_core.entitlements import Caller

    cache, fund = cache_for(redis_client)
    calls: list[str] = []

    def agent(caller: Caller, question: str, alias: str) -> dict[str, Any]:
        calls.append(question)
        cited = "nav" in question.lower()
        return {"answer": "NAV 1,000", "sources": [{"tool": "get_nav"}] if cited else []}

    graph = build(
        agent,
        classify=lambda q: Verdict(False, 0.0, None, True),
        scan=lambda text, caller: Scanned(text),
        cache=cache,
    )
    caller = Caller("u_all", frozenset({(fund, None)}))
    state = {"caller": caller, "question": "NAV of the fund on 2026-03-16", "asked_on": TUE}
    first, second = graph.invoke(dict(state)), graph.invoke(dict(state))
    assert len(calls) == 1 and second["cache_hit"] and second["answer"] == "NAV 1,000"
    assert "output_guard" in second["steps"] and "run_agent" not in second["steps"]
    asked = "positions of the fund on 2026-03-16"
    uncited = {"caller": caller, "question": asked, "asked_on": TUE}
    graph.invoke(dict(uncited))
    graph.invoke(dict(uncited))
    assert calls.count(asked) == 2  # no citation: never cached
    assert first["answer"] == "NAV 1,000"


def test_a_new_embedding_size_gets_its_own_index(redis_client: Any) -> None:
    """Redis silently skips vectors whose size differs from the index's: found live (64-dim spec
    entries made the 384-dim BGE entries invisible). One index per size; invalidation sweeps all."""
    cache, fund = cache_for(redis_client)
    wide = SemanticCache(
        redis_client, lambda t: bag_of_words(t) * 2, ctx(set(), prompt=cache.base.prompt_version)
    )
    wide.ensure_index()
    assert wide.index != cache.index
    for c in (cache, wide):
        me = c.context(frozenset({(fund, None)}), "default")
        c.store(me, "NAV of the fund on 2026-03-16", TUE, "NAV", [{"tool": "get_nav"}])
        assert c.lookup(me, "NAV of the fund on 2026-03-16", TUE) is not None
    assert invalidate(redis_client, fund, MON, MON) == 2
