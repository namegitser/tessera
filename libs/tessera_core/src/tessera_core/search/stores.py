"""The two indexes over agent_knowledge.doc_chunks: Elasticsearch (keywords) and pgvector (meaning).

Both are written by chunk_id (ES `_id`, pgvector primary key), so re-indexing is idempotent, and
both take the caller's book filter on EVERY search: entitlements are applied inside the query,
never by trimming results afterwards (a top-10 trimmed to 0 would hide that the filter was off).
"""

import json
from typing import Any

import httpx

INDEX = "loan-notices-v1"
MAPPING = {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "analysis": {
            "analyzer": {
                "ids": {"type": "custom", "tokenizer": "whitespace", "filter": ["lowercase"]}
            }
        },
    },
    "mappings": {
        "properties": {
            "chunk_id": {"type": "keyword"},
            "document_id": {"type": "keyword"},
            "fund_id": {"type": "keyword"},
            "book_id": {"type": "keyword"},
            "loan_id": {"type": "keyword"},
            "counterparty_id": {"type": "keyword"},
            "doc_type": {"type": "keyword"},
            "doc_date": {"type": "date"},
            "page_from": {"type": "integer"},
            "page_to": {"type": "integer"},
            "header": {"type": "text", "fields": {"ids": {"type": "text", "analyzer": "ids"}}},
            "text": {
                "type": "text",
                "analyzer": "english",
                "fields": {"ids": {"type": "text", "analyzer": "ids"}},
            },
        }
    },
}
PG_DDL = """
CREATE SCHEMA IF NOT EXISTS agent_knowledge;
CREATE TABLE IF NOT EXISTS agent_knowledge.chunk_embeddings (
    chunk_id        text PRIMARY KEY,
    document_id     text NOT NULL,
    fund_id         text NOT NULL,
    book_id         text,
    loan_id         text,
    doc_type        text,
    doc_date        date,
    embedding_model text NOT NULL,
    embedding       vector(384) NOT NULL     -- dimension fixed by the pinned model (embed.DIM)
);
CREATE INDEX IF NOT EXISTS chunk_embeddings_hnsw
    ON agent_knowledge.chunk_embeddings USING hnsw (embedding vector_cosine_ops);
CREATE INDEX IF NOT EXISTS chunk_embeddings_filter
    ON agent_knowledge.chunk_embeddings (fund_id, loan_id, doc_date);
"""
Scope = tuple[str, list[str] | None]  # (fund_id, allowed books; None = the whole fund)


class ElasticStore:  # pragma: no cover (live Elasticsearch)
    def __init__(self, url: str = "http://localhost:9200", index: str = INDEX) -> None:
        self.url, self.index = url, index

    def ensure(self) -> None:
        if httpx.head(f"{self.url}/{self.index}").status_code == 404:
            httpx.put(f"{self.url}/{self.index}", json=MAPPING).raise_for_status()

    def upsert(self, docs: list[dict[str, Any]]) -> None:
        lines = []
        for d in docs:
            lines += [
                json.dumps({"index": {"_index": self.index, "_id": d["chunk_id"]}}),
                json.dumps(d, default=str),
            ]
        r = httpx.post(
            f"{self.url}/_bulk?refresh=true",
            content="\n".join(lines) + "\n",
            headers={"Content-Type": "application/x-ndjson"},
            timeout=30,
        )
        if r.raise_for_status().json().get("errors"):
            raise RuntimeError(f"bulk index errors: {r.text[:500]}")

    def ids(self) -> set[str]:
        r = httpx.post(
            f"{self.url}/{self.index}/_search",
            json={"size": 10000, "_source": False, "query": {"match_all": {}}},
        ).json()
        return {h["_id"] for h in r["hits"]["hits"]}

    def search(
        self, query: str, scope: Scope, filters: dict[str, str], n: int = 50
    ) -> list[dict[str, Any]]:
        fund, books = scope
        flt: list[dict[str, Any]] = [{"term": {"fund_id": fund}}]
        if books is not None:
            flt.append({"terms": {"book_id": books}})
        flt += [{"term": {k: v}} for k, v in filters.items()]
        body = {
            "size": n,
            "query": {
                "bool": {
                    "must": {
                        "multi_match": {
                            "query": query,
                            "fields": ["text", "text.ids^2", "header.ids^3"],
                        }
                    },
                    "filter": flt,
                }
            },
            "highlight": {"fields": {"text": {"fragment_size": 200, "number_of_fragments": 1}}},
        }
        hits = httpx.post(
            f"{self.url}/{self.index}/_search", json=body, timeout=10
        ).raise_for_status()
        return [
            h["_source"] | {"_highlight": h.get("highlight", {}).get("text", [None])[0]}
            for h in hits.json()["hits"]["hits"]
        ]

    def get(self, ids: list[str]) -> dict[str, dict[str, Any]]:
        r = httpx.post(f"{self.url}/{self.index}/_mget", json={"ids": ids}).json()
        return {d["_id"]: d["_source"] for d in r["docs"] if d.get("found")}


class VectorStore:  # pragma: no cover (live Postgres + pgvector)
    def __init__(self, conn: Any) -> None:
        self.conn = conn

    def ensure(self) -> None:
        self.conn.execute(PG_DDL)

    def upsert(self, rows: list[dict[str, Any]], vectors: list[list[float]], model: str) -> None:
        for r, v in zip(rows, vectors, strict=True):
            self.conn.execute(
                "INSERT INTO agent_knowledge.chunk_embeddings (chunk_id, document_id, fund_id,"
                " book_id, loan_id, doc_type, doc_date, embedding_model, embedding) VALUES"
                " (%s, %s, %s, %s, %s, %s, %s, %s, %s::vector) ON CONFLICT (chunk_id) DO NOTHING",
                (
                    r["chunk_id"],
                    r["document_id"],
                    r["fund_id"],
                    r["book_id"],
                    r["loan_id"],
                    r["doc_type"],
                    r["doc_date"],
                    model,
                    str(v),
                ),
            )

    def ids(self) -> set[str]:
        return {
            r[0] for r in self.conn.execute("SELECT chunk_id FROM agent_knowledge.chunk_embeddings")
        }

    def search(
        self, vector: list[float], scope: Scope, filters: dict[str, str], n: int = 50
    ) -> list[str]:
        fund, books = scope
        where, params = ["fund_id = %s"], [fund]
        if books is not None:
            where.append("book_id = ANY(%s)")
            params.append(books)  # type: ignore[arg-type]
        for k, v in filters.items():
            if k in (
                "loan_id",
                "doc_type",
                "book_id",
            ):  # column names from a fixed set, never input
                where.append(f"{k} = %s")
                params.append(v)
        sql = (
            f"SELECT chunk_id FROM agent_knowledge.chunk_embeddings WHERE {' AND '.join(where)}"  # noqa: S608
            " ORDER BY embedding <=> %s::vector LIMIT %s"
        )
        return [r[0] for r in self.conn.execute(sql, [*params, str(vector), n])]
