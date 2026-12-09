"""The entitlement-scoped semantic cache (P13 deep dive §5; blueprint §9.9.4).

A new question that means the same as a recently answered one gets the cached answer, but only
from entries the asker could legitimately receive, about the same data, from the same model:

    lookup = exact pre-filter on scope_hash (TAG), then KNN 1 by cosine, then hit only if
             cosine >= TAU AND the extracted entities (books, dates, numbers, ids) are equal.

scope_hash = sha256(entitlements + masking profile, business date, data version per fund touched,
model ids, prompt version, embedding model). A naive cache is a data leak (two users with different
books share an answer) and a correctness bug (yesterday's NAV after a restatement); the scope and
the version counter close both. Redis's COSINE metric returns a DISTANCE (1 - cos), so
"cos >= 0.95" is "dist <= 0.05".
"""

import hashlib
import json
import re
import uuid
from dataclasses import dataclass, replace
from datetime import date, timedelta
from typing import Any

import numpy as np

TAU = 0.92  # cosine; tuned on the paraphrase set (cache/tune.py). Precision comes from the entity
# check (100% at 0.85-0.97 on 30+30 pairs); 0.92 leaves a margin because the TERMS vocabulary was
# shaped on those same near-misses. Recall 63%: a miss only costs one model call.
TTL_S = 24 * 3600
INDEX, PREFIX, VERSION_KEY = "semcache_idx", "semcache:", "semcache:ver:{fund}:{date}"
ALIASES = {  # longest first: "private credit book" before "credit book"
    "private credit book": "tsr-pcrd",
    "credit book": "tsr-pcrd",
    "us long/short book": "tsr-usls",
    "us long short book": "tsr-usls",
    "us long/short": "tsr-usls",
    "india equity book": "tsr-ineq",
    "india book": "tsr-ineq",
    "the fund": "tsr-master",
    "fund": "tsr-master",
}
NUMBER_WORDS = {"one": "1", "two": "2", "three": "3", "five": "5", "ten": "10", "twenty": "20"}
# Domain qualifiers embeddings barely see ("largest" vs "smallest" score 0.90 cosine) and that
# change the answer: (pattern, canonical term). Synonyms share a term, opposites do not.
TERMS = [
    (r"\b(largest|biggest)\b", "largest"),
    (r"\bsmallest\b", "smallest"),
    (r"\b(fewest|least)\b", "fewest"),
    (r"\bmost\b", "most"),
    (r"\bundrawn\b", "undrawn"),
    (r"(?<!un)\bdrawn\b", "drawn"),
    (r"\bfx\b", "fx"),
    (r"\bprice\b", "price"),
    (r"\btiming\b", "timing"),
    (r"\bcorporate actions?\b", "corporate_action"),
    (r"\bvar\b", "var"),
    (r"\bstress\b", "stress"),
    (r"\brestate(d|ment)?\b", "restated"),
    (r"\bsigned off\b", "signed_off"),
    (r"\boverrides?\b", "override"),
    (r"\bexceptions?\b", "exception"),
    (r"\brepayments?\b", "repayment"),
    (r"\b(rate )?resets?\b", "reset"),
    (r"\bmonthly\b", "monthly"),
    (r"\bdaily\b", "daily"),
]
BOOK_FUND = {"tsr-usls": "TSR-MASTER", "tsr-ineq": "TSR-MASTER", "tsr-pcrd": "TSR-MASTER"}


def previous_business_day(d: date) -> date:
    d -= timedelta(days=1)
    while d.weekday() >= 5:  # weekends; the fund holiday calendar arrives with reference data
        d -= timedelta(days=1)
    return d


def normalise(question: str, asked_on: date) -> str:
    """Lower-case, one space, aliases expanded, relative dates made absolute (so "yesterday's NAV"
    asked on two days is two different questions)."""
    q = " ".join(question.lower().split()).rstrip("?.! ")
    for alias, book in sorted(ALIASES.items(), key=lambda kv: -len(kv[0])):
        q = re.sub(rf"\b{re.escape(alias)}\b", book, q)
    q = q.replace("tsr-master tsr-master", "tsr-master")
    for word, digit in NUMBER_WORDS.items():
        q = re.sub(rf"\b{word}\b", digit, q)
    q = re.sub(r"\b(yesterday|last business day)\b", previous_business_day(asked_on).isoformat(), q)
    return re.sub(r"\btoday\b", asked_on.isoformat(), q)


def entities(normalised: str) -> dict[str, list[str]]:
    """What must be EQUAL for two questions to share an answer: embeddings cannot tell
    "credit book" from "equity book" or "above 9%" from "above 8%"; this can."""
    dates = re.findall(r"\b\d{4}-\d{2}-\d{2}\b", normalised)
    rest = re.sub(r"\b\d{4}-\d{2}-\d{2}\b", " ", normalised)
    return {
        "books": sorted(set(re.findall(r"\btsr-[a-z]+\b", rest))),
        "dates": sorted(set(dates)),
        "ids": sorted(set(re.findall(r"\b(?:ln-[a-z]+-\d+|l\d+|inv-\d+)\b", rest))),
        "quarters": sorted(set(re.findall(r"\bq[1-4]\b", rest))),
        "classes": sorted(set(re.findall(r"\bclass ([a-z])\b", rest))),
        "terms": sorted({term for pattern, term in TERMS if re.search(pattern, rest)}),
        "numbers": sorted(set(re.findall(r"(?<![\w-])\d+(?:\.\d+)?%?", rest))),
    }


@dataclass(frozen=True)
class Context:
    """Everything besides the question that decides whether an answer may be reused."""

    grants: frozenset[tuple[str, str | None]]
    masking: str  # the role's column-masking profile: same books, different masking = no sharing
    model_ids: tuple[str, ...]
    prompt_version: str
    embed_model: str


def funds_touched(ctx: Context) -> list[str]:
    return sorted({f for f, _ in ctx.grants})


def scope_hash(ctx: Context, business_date: str, versions: dict[str, int]) -> str:
    material = {
        "grants": sorted([f, b or "*"] for f, b in ctx.grants),
        "masking": ctx.masking,
        "business_date": business_date,
        "data_versions": dict(sorted(versions.items())),
        "models": sorted(ctx.model_ids),
        "prompt": ctx.prompt_version,
        "embed": ctx.embed_model,
    }
    return hashlib.sha256(json.dumps(material, sort_keys=True).encode()).hexdigest()[:32]


def should_cache(state: dict[str, Any]) -> bool:
    """Never cached (§9.9.4 + design additions): blocked or refused answers, anything the output
    guard changed, answers without citations, escalated answers, and action requests."""
    return (
        not state.get("blocked")
        and not state.get("redactions")
        and not state.get("escalated")
        and not state.get("action_request")
        and bool(state.get("sources"))
        and not any(e.get("stage") == "output" for e in state.get("events", []))
    )


def _tag(value: str) -> str:
    """RediSearch TAG values: punctuation must be escaped (dates have '-')."""
    return re.sub(r"([^A-Za-z0-9_])", r"\\\1", value)


class SemanticCache:
    """One per service: the model, prompt and embedder are fixed; each call says who is asking."""

    def __init__(self, redis: Any, embed: Any, base: Context, tau: float = TAU) -> None:
        self.r, self.embed, self.base, self.tau = redis, embed, base, tau
        self.dim = len(embed("dimension probe"))
        # One index per vector size: Redis silently skips a document whose vector does not
        # match the index's DIM, so a new embedding model must never share an index.
        self.index, self.prefix = f"{INDEX}:{self.dim}", f"{PREFIX}e:{self.dim}:"

    def context(self, grants: frozenset[tuple[str, str | None]], masking: str) -> Context:
        return replace(self.base, grants=grants, masking=masking)

    def ensure_index(self) -> None:
        try:
            self.r.execute_command("FT.INFO", self.index)
        except Exception:  # noqa: BLE001 (redis-py raises ResponseError: no such index)
            self.r.execute_command(
                "FT.CREATE", self.index, "ON", "HASH", "PREFIX", "1", self.prefix, "SCHEMA",
                "scope_hash", "TAG", "business_date", "TAG", "business_day", "NUMERIC",
                "funds_touched", "TAG",
                "books_touched", "TAG", "model_id", "TAG", "prompt_version", "TAG",
                "embedding", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", str(self.dim),
                "DISTANCE_METRIC", "COSINE",
            )  # fmt: skip

    def _versions(self, ctx: Context, business_date: str) -> dict[str, int]:
        return {
            f: int(self.r.get(VERSION_KEY.format(fund=f, date=business_date)) or 0)
            for f in funds_touched(ctx)
        }

    def _key(self, question: str, asked_on: date) -> tuple[str, dict[str, list[str]], str, bytes]:
        norm = normalise(question, asked_on)
        ents = entities(norm)
        business_date = max(ents["dates"]) if ents["dates"] else asked_on.isoformat()
        vec = np.asarray(self.embed(norm), dtype=np.float32)
        vec /= np.linalg.norm(vec) or 1.0  # unit length: cosine = dot product
        return norm, ents, business_date, vec.tobytes()

    def lookup(self, ctx: Context, question: str, asked_on: date) -> dict[str, Any] | None:
        norm, ents, business_date, vec = self._key(question, asked_on)
        scope = scope_hash(ctx, business_date, self._versions(ctx, business_date))
        res = self.r.execute_command(
            "FT.SEARCH", self.index, f"(@scope_hash:{{{scope}}})=>[KNN 1 @embedding $vec AS dist]",
            "PARAMS", "2", "vec", vec, "SORTBY", "dist", "RETURN", "4", "dist", "entities",
            "answer", "question", "DIALECT", "2",
        )  # fmt: skip
        rows = _results(res)
        if not rows:
            return None
        get = rows[0][1]
        dist = float(get["dist"])
        if dist > 1 - self.tau:  # Redis COSINE returns a distance: 1 - cos
            return None
        if json.loads(get["entities"]) != ents:  # same vector neighbourhood, different entity
            return None
        hit: dict[str, Any] = json.loads(get["answer"])
        return hit | {"similarity": round(1 - dist, 4), "cached_question": _s(get["question"])}

    def store(
        self, ctx: Context, question: str, asked_on: date, answer: str, sources: list[Any]
    ) -> str:
        norm, ents, business_date, vec = self._key(question, asked_on)
        key = f"{self.prefix}{uuid.uuid4().hex}"
        books = ",".join(ents["books"]) or "none"
        self.r.hset(
            key,
            mapping={
                "scope_hash": scope_hash(ctx, business_date, self._versions(ctx, business_date)),
                "business_date": business_date,
                "business_day": int(business_date.replace("-", "")),  # for range invalidation
                "funds_touched": ",".join(funds_touched(ctx)),
                "books_touched": books,
                "model_id": ",".join(sorted(ctx.model_ids)),
                "prompt_version": ctx.prompt_version,
                "question": norm,
                "entities": json.dumps(ents),
                "answer": json.dumps({"answer": answer, "sources": sources}, default=str),
                "embedding": vec,
            },
        )
        self.r.expire(key, TTL_S)
        return key


def invalidate(redis: Any, fund: str, from_date: date, to_date: date | None = None) -> int:
    """Data for (fund, dates) changed: bump the data version of every affected date (correctness:
    the old scope can never match again, even for an answer being written right now) and delete
    the entries (memory hygiene). to_date None = from_date onwards (a restatement rolls forward)."""
    low = int(from_date.strftime("%Y%m%d"))
    high = int(to_date.strftime("%Y%m%d")) if to_date else "+inf"
    keys, dates = [], {from_date.isoformat()}
    for index in (_s(i) for i in redis.execute_command("FT._LIST")):
        if not index.startswith(INDEX + ":"):
            continue  # every embedding size has its own index
        res = redis.execute_command(
            "FT.SEARCH", index, f"@funds_touched:{{{_tag(fund)}}} @business_day:[{low} {high}]",
            "RETURN", "1", "business_date", "LIMIT", "0", "10000",
        )  # fmt: skip
        for key, fields in _results(res):
            keys.append(key)
            dates.add(_s(fields["business_date"]))
    for d in sorted(dates):
        redis.incr(VERSION_KEY.format(fund=fund, date=d))
    if keys:
        redis.delete(*keys)
    return len(keys)


def _results(res: Any) -> list[tuple[str, dict[str, Any]]]:
    """FT.SEARCH rows as (key, fields): RESP3 clients get a dict, RESP2 clients a flat list."""
    if isinstance(res, dict):
        return [
            (_s(r[b"id"]), {_s(k): v for k, v in r[b"extra_attributes"].items()})
            for r in res[b"results"]
        ]
    rows = []
    for i in range(1, len(res), 2):
        fields = res[i + 1]
        rows.append(
            (_s(res[i]), {_s(k): v for k, v in zip(fields[::2], fields[1::2], strict=True)})
        )
    return rows


def _s(v: Any) -> str:
    return v.decode() if isinstance(v, bytes) else str(v)
