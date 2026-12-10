"""search_documents: hybrid retrieval with entitlements and citations (P11 deep dive §5).

1. The caller's scope (fund, allowed books) goes INTO both queries as a filter.
2. A query naming exactly one loan id is filtered to that loan (P11 §5, lesson 3).
3. Each retriever returns up to 50 candidates; RRF fuses them; the top 10 are kept.
4. Each passage carries its document id, page range, header and a quote (the BM25 highlight, or
   the chunk's first 300 characters), plus which retrievers found it.
5. Every result is post-checked against the caller's grants (fail closed).
"""

from typing import Any, Protocol

from tessera_core.entitlements import Caller
from tessera_core.queries import BOOKS, FUND, row_allowed
from tessera_core.search import LOAN_ID
from tessera_core.search.embed import Embedder
from tessera_core.search.rrf import rrf
from tessera_core.search.stores import Scope

CANDIDATES, TOP = 50, 10


class Keyword(Protocol):
    def search(
        self, query: str, scope: Scope, filters: dict[str, str], n: int = 50
    ) -> list[dict[str, Any]]: ...
    def get(self, ids: list[str]) -> dict[str, dict[str, Any]]: ...


class Vectors(Protocol):
    def search(
        self, vector: list[float], scope: Scope, filters: dict[str, str], n: int = 50
    ) -> list[str]: ...


def scope_of(caller: Caller) -> Scope:
    if caller.allows(FUND):
        return FUND, None
    return FUND, sorted(b for b, f in BOOKS.items() if caller.allows(f, b))


def search(
    caller: Caller,
    query: str,
    keyword: Keyword,
    vectors: Vectors,
    embedder: Embedder,
    filters: dict[str, str] | None = None,
    top: int = TOP,
) -> dict[str, Any]:
    filters = {k: v for k, v in (filters or {}).items() if v}
    named = set(LOAN_ID.findall(query))
    if "loan_id" not in filters and len(named) == 1:
        filters["loan_id"] = named.pop()  # the question names one loan: other loans' look-alike
        # notices must not outrank it (vectors see "a rate reset notice" as similar for any loan)
    scope = scope_of(caller)
    if scope[1] == []:
        return {
            "passages": [],
            "total": 0,
            "note": f"{caller.sub} is not entitled to any documents",
        }
    bm25 = keyword.search(query, scope, filters, CANDIDATES)
    vec = vectors.search(embedder.query(query), scope, filters, CANDIDATES)
    fused = rrf([h["chunk_id"] for h in bm25], vec, top=top)
    found = {h["chunk_id"]: h for h in bm25}
    missing = [cid for cid, _ in fused if cid not in found]
    found |= keyword.get(missing) if missing else {}
    bm25_ids, vec_ids = {h["chunk_id"] for h in bm25}, set(vec)
    passages = []
    for cid, score in fused:
        c = found.get(cid)
        if c is None or not row_allowed(caller, {"book_id": c.get("book_id")}):
            continue  # fail closed
        passages.append(
            {
                "chunk_id": cid,
                "document_id": c["document_id"],
                "header": c["header"],
                "page_from": c["page_from"],
                "page_to": c["page_to"],
                "loan_id": c.get("loan_id"),
                "doc_type": c.get("doc_type"),
                "doc_date": c.get("doc_date"),
                "quote": c.get("_highlight") or c["text"][:300],
                "rrf_score": round(score, 6),
                "matched_by": [
                    n for n, ids in (("bm25", bm25_ids), ("vector", vec_ids)) if cid in ids
                ],
            }
        )
    return {
        "passages": passages,
        "total": len(passages),
        "applied_filters": filters,
        "embedding_model": embedder.name,
    }
