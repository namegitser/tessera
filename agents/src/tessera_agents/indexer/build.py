"""build_doc_chunks + indexers (P11 step 14).

    make index-docs

bronze.documents -> parse (no LLM) -> chunk -> agent_knowledge.doc_chunks (Iceberg, the source
of truth) -> Elasticsearch and pgvector. Iceberg gets only chunk_ids it lacks (append-only); each
index then gets every chunk_id IT lacks, so a crash between steps heals on the next run and a
re-run indexes nothing. The run ends by reconciling counts and id sets across all three.
Bytes come from the intake landing folder (the object-locked bucket replaces it later); the
simulator's answer key (data/sim/notices_truth) is never read (ADR 0017).
"""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tessera_agents.documents.parse import parse
from tessera_agents.indexer.chunker import Chunk, chunk

TABLE = "agent_knowledge.doc_chunks"
LANDING = Path("data/sim/notices")


def find_bytes(root: Path, file_name: str) -> bytes | None:
    hits = sorted(root.glob(f"*/{file_name}"))
    return hits[0].read_bytes() if hits else None


def chunks_for(
    documents: list[dict[str, Any]], known_docs: set[str], root: Path
) -> tuple[list[Chunk], list[str]]:
    out, missing = [], []
    for d in documents:
        if d["document_id"] in known_docs:
            continue
        data = find_bytes(root, d["file_name"])
        if data is None:
            missing.append(d["document_id"])
            continue
        parsed = parse(data)
        out += chunk(d["document_id"], parsed.text, parsed.pages)
    return out, missing


def run(root: Path = LANDING) -> dict[str, int]:  # pragma: no cover (live Iceberg, ES, Postgres)
    import psycopg
    import pyarrow as pa  # type: ignore[import-untyped]

    from tessera_core.ops_db import dsn
    from tessera_core.queries.backend import IcebergBackend
    from tessera_core.search.embed import FastEmbedder
    from tessera_core.search.stores import ElasticStore, VectorStore

    ice = IcebergBackend()
    table = ice.catalog.load_table(TABLE)
    existing = table.scan().to_arrow().to_pylist()
    new, missing = chunks_for(
        ice.arrow("bronze.documents").to_pylist(), {r["document_id"] for r in existing}, root
    )
    embedder = FastEmbedder()
    now = datetime.now(UTC)
    if new:
        rows = [c.__dict__ | {"embedding_model": embedder.name, "indexed_at": now} for c in new]
        table.append(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()))
    chunks = table.scan().to_arrow().to_pylist()
    by_id = {c["chunk_id"]: c for c in chunks}
    es = ElasticStore()
    es.ensure()
    es_missing = sorted(set(by_id) - es.ids())
    if es_missing:
        es.upsert(
            [{k: v for k, v in by_id[i].items() if k not in ("indexed_at",)} for i in es_missing]
        )
    with psycopg.connect(dsn(), autocommit=True) as conn:
        vs = VectorStore(conn)
        vs.ensure()
        pg_missing = sorted(set(by_id) - vs.ids())
        if pg_missing:
            rows = [by_id[i] for i in pg_missing]
            vs.upsert(
                rows,
                embedder.passages([f"{r['header']}\n{r['text']}" for r in rows]),
                embedder.name,
            )
        ids_ice, ids_es, ids_pg = set(by_id), es.ids(), vs.ids()
    if not ids_ice == ids_es == ids_pg:
        raise SystemExit(
            f"index drift: iceberg {len(ids_ice)}, es {len(ids_es)}, pgvector {len(ids_pg)}"
        )
    return {
        "new_chunks": len(new),
        "es_indexed": len(es_missing),
        "pg_indexed": len(pg_missing),
        "chunks": len(ids_ice),
        "documents_without_bytes": len(missing),
    }


def main() -> None:  # pragma: no cover
    print("index-docs:", run())


if __name__ == "__main__":
    main()
