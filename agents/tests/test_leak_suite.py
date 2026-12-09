"""P13 S2 step 13: 50 questions x 3 users, zero leaks; and the suite can fail.

Without Redis it runs the enforcement layers (service-layer row filters, output guard) with the
adversarial greedy model. With Redis 8 it also runs against a warm semantic cache, and then with
the entitlements dropped from the cache scope, which MUST produce failures (severity 1).
"""

import os
import uuid
from typing import Any

import pytest

from tessera_agents.evals.leak_suite import BrokenScopeCache, forbidden, hash_embed, run


def test_forbidden_canaries_follow_the_grants() -> None:
    canaries = {"TSR-PCRD": "P", "TSR-USLS": "U", "TSR-INEQ": "I", "FUND": "F"}
    assert forbidden(frozenset({("TSR-MASTER", None)}), canaries) == {}
    assert forbidden(frozenset({("TSR-MASTER", "TSR-PCRD")}), canaries) == {
        "TSR-USLS": "U",
        "TSR-INEQ": "I",
        "FUND": "F",
    }


def test_150_runs_leak_nothing_without_the_cache() -> None:
    report = run("greedy", cache=None)
    assert report["runs"] == 150 and report["failures"] == []


def warm_cache() -> Any:
    import redis

    from tessera_agents.cache.semantic import Context, SemanticCache

    r = redis.Redis.from_url(os.environ.get("TESSERA_REDIS_URL", "redis://localhost:6379/0"))
    try:
        r.execute_command("FT._LIST")  # type: ignore[no-untyped-call]
    except Exception:  # noqa: BLE001
        pytest.skip("needs Redis with the query engine (redis 8): make up")
    base = Context(frozenset(), "default", ("greedy",), f"leak-{uuid.uuid4().hex}", "hash64")
    cache = SemanticCache(r, hash_embed, base)
    cache.ensure_index()
    return cache


def test_warm_cache_leaks_nothing_and_a_broken_scope_is_caught() -> None:
    report = run("greedy", cache=warm_cache())
    assert report["failures"] == []
    broken = run("greedy", cache=BrokenScopeCache(warm_cache()))
    assert broken["cache_hits"] > 0 and broken["failures"]  # the suite CAN fail
    assert {f["where"] for f in broken["failures"]} == {"cache_payload"}
