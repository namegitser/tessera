"""Chunker (P11 step 14) on real rendered notices, and hybrid search with entitlements (step 15)."""

from datetime import date
from typing import Any

from loan_notices import render
from tessera_agents.documents.parse import parse
from tessera_agents.indexer.chunker import CHUNKER_VERSION, chunk, first_date
from tessera_core.entitlements import Caller
from tessera_core.search.hybrid import search

STATED = {
    "loan_id": "LN-PCRD-021",
    "period_start": date(2026, 3, 16),
    "period_end": date(2026, 6, 15),
    "ref_rate": __import__("decimal").Decimal("0.0530"),
    "spread": __import__("decimal").Decimal("0.0600"),
    "all_in_rate": __import__("decimal").Decimal("0.1130"),
    "principal": __import__("decimal").Decimal("2000000"),
    "interest_amount": __import__("decimal").Decimal("57127.78"),
}


def test_chunk_metadata_from_every_layout_and_stable_ids() -> None:
    for template in range(1, 6):
        text = parse(render.pdf(render.markup("rate_reset", STATED, template))).text
        [c] = chunk("doc-1", text)
        assert (c.loan_id, c.doc_type, c.doc_date) == (
            "LN-PCRD-021",
            "RATE_RESET",
            date(2026, 3, 16),
        ), template
        assert c.header == "[Loan LN-PCRD-021 · AGENT-ONE · RATE_RESET · 2026-03-16 · p.1]"
        assert c.book_id == "TSR-PCRD" and c.chunker_version == CHUNKER_VERSION
    assert chunk("doc-1", text)[0].chunk_id == chunk("doc-1", text)[0].chunk_id  # idempotent
    assert chunk("doc-1", text)[0].chunk_id != chunk("doc-2", text)[0].chunk_id


def test_long_text_splits_with_overlap_and_never_splits_a_line() -> None:
    lines = [f"row {i} " + "word " * 40 for i in range(40)]  # ~42 tokens per line
    chunks = chunk("doc-1", "\n".join(lines))
    assert len(chunks) > 1 and all(c.token_count <= 500 for c in chunks)
    assert chunks[1].text.splitlines()[0] in chunks[0].text  # overlap carried forward
    assert all(line.startswith("row ") for c in chunks for line in c.text.splitlines())


def test_first_date_takes_the_earliest_mention() -> None:
    assert first_date("Notice date: 16-Mar-2026 period 2026-06-15") == date(2026, 3, 16)


CHUNKS = {
    "c-l1": {
        "chunk_id": "c-l1",
        "document_id": "d1",
        "header": "[Loan LN-1 ...]",
        "text": "rate reset LN-1",
        "page_from": 1,
        "page_to": 1,
        "book_id": "TSR-PCRD",
        "loan_id": "LN-1",
        "doc_type": "RATE_RESET",
    },
    "c-l9": {
        "chunk_id": "c-l9",
        "document_id": "d9",
        "header": "[Loan LN-9 ...]",
        "text": "rate reset LN-9",
        "page_from": 1,
        "page_to": 1,
        "book_id": "TSR-PCRD",
        "loan_id": "LN-9",
        "doc_type": "RATE_RESET",
    },
}


class FakeES:
    def __init__(self) -> None:
        self.calls: list[Any] = []

    def search(
        self, query: str, scope: Any, filters: dict[str, str], n: int = 50
    ) -> list[dict[str, Any]]:
        self.calls.append((scope, filters))
        return [CHUNKS["c-l1"] | {"_highlight": "<em>rate reset</em> LN-1"}, CHUNKS["c-l9"]]

    def get(self, ids: list[str]) -> dict[str, dict[str, Any]]:
        return {i: CHUNKS[i] for i in ids}


class FakeVec:
    def search(
        self, vector: list[float], scope: Any, filters: dict[str, str], n: int = 50
    ) -> list[str]:
        return ["c-l9", "c-l1"]


class FakeEmbed:
    name = "fake"

    def query(self, text: str) -> list[float]:
        return [0.0]

    def passages(self, texts: list[str]) -> list[list[float]]:
        return [[0.0] for _ in texts]


MEERA = Caller("meera", frozenset({("TSR-MASTER", None)}))
SARA = Caller("sara", frozenset({("TSR-MASTER", "TSR-USLS")}))
DANIEL = Caller("daniel", frozenset({("TSR-MASTER", "TSR-PCRD")}))


def test_hybrid_fuses_cites_and_filters_inside_the_queries() -> None:
    es = FakeES()
    out = search(
        DANIEL, "rate reset LN-1", es, FakeVec(), FakeEmbed(), {"loan_id": "LN-1", "doc_type": ""}
    )
    assert [p["chunk_id"] for p in out["passages"]] == [
        "c-l1",
        "c-l9",
    ]  # tie on score, broken by id
    assert out["passages"][0]["quote"] == "<em>rate reset</em> LN-1"
    assert out["passages"][0]["matched_by"] == ["bm25", "vector"]
    assert es.calls == [
        (("TSR-MASTER", ["TSR-PCRD"]), {"loan_id": "LN-1"})
    ]  # scope + non-empty filters


def test_sara_gets_no_credit_documents_and_meera_searches_the_whole_fund() -> None:
    es = FakeES()
    sara = search(SARA, "rate reset", es, FakeVec(), FakeEmbed())
    assert sara["passages"] == []  # her only book's documents; post-check drops PCRD chunks
    assert es.calls[0][0] == ("TSR-MASTER", ["TSR-USLS"])
    search(MEERA, "rate reset", es, FakeVec(), FakeEmbed())
    assert es.calls[1][0] == ("TSR-MASTER", None)


def test_a_query_naming_one_loan_is_filtered_to_it() -> None:
    es = FakeES()
    q = "rate reset notice loan LN-PCRD-021 SOFR March 2026"
    out = search(DANIEL, q, es, FakeVec(), FakeEmbed())
    assert es.calls[0][1] == out["applied_filters"] == {"loan_id": "LN-PCRD-021"}
    search(DANIEL, "compare LN-PCRD-021 and LN-PCRD-009", es, FakeVec(), FakeEmbed())
    assert es.calls[1][1] == {}  # two loans named: no single-loan filter
