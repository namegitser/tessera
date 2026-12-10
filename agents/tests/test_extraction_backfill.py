"""P10 step 25: the backfill compares like with like, and APPLY never rewrites a posted event."""

from typing import Any

import pytest

from tessera_agents.documents.store import MemoryDocumentStore
from tessera_agents.extraction_backfill import backfill_one, diff

HELD = {"loan_reference": "L1", "interest_amount": "14281.94", "evidence": [{"quote": "a"}]}


def test_diff_compares_numbers_as_numbers_and_ignores_quotes() -> None:
    same = {"loan_reference": "L1", "interest_amount": "14281.940", "evidence": [{"quote": "b"}]}
    assert diff(HELD, same) == {}
    assert diff(HELD, same | {"interest_amount": "14281.95"}) == {
        "interest_amount": {"before": "14281.94", "after": "14281.95"}
    }
    assert set(diff(None, same)) == {"loan_reference", "interest_amount"}  # nothing held yet


class Conn:
    def __init__(self) -> None:
        self.sql: list[str] = []

    def execute(self, sql: str, params: Any = None) -> "Conn":
        self.sql.append(" ".join(sql.split()))
        return self


class Graph:
    def __init__(self, out: dict[str, Any]) -> None:
        self.out = out

    def invoke(self, state: Any, config: Any) -> dict[str, Any]:
        return self.out


def run(mode: str, status: str, out: dict[str, Any]) -> tuple[dict[str, Any], Conn, list[Any]]:
    store, conn, made = MemoryDocumentStore(), Conn(), []
    stored = store.put(b"%PDF-1.4 notice", "n.pdf")
    doc = {"document_id": stored.document_id, "key": stored.key, "status": status, "previous": HELD}

    def make_graph(posting_document: str | None) -> Graph:
        made.append(posting_document)
        return Graph(out)

    r = backfill_one(conn, store, make_graph, doc, mode, "bf1", ("p", "g"))
    return r, conn, made


CHANGED = {"notice": HELD | {"interest_amount": "14281.95"}, "status": "AUTO_POST"}


def test_shadow_changes_nothing_but_the_report() -> None:
    r, conn, made = run("SHADOW", "IN_REVIEW", CHANGED)
    assert r["changed"] and r["action"] == "NONE" and made == [None]  # no poster in shadow
    assert len(conn.sql) == 1 and conn.sql[0].startswith("INSERT INTO docs.backfill_results")


def test_apply_reports_a_posted_change_and_never_posts_it() -> None:
    r, conn, made = run("APPLY", "POSTED", CHANGED)
    assert r["action"] == "CORRECTION_REQUIRED" and made == [None]
    assert not any("UPDATE docs.documents" in s for s in conn.sql)


@pytest.mark.parametrize(
    ("out", "action", "status"),
    [
        (CHANGED | {"__interrupt__": ["review"]}, "REVIEW_REPLACED", "IN_REVIEW"),
        (CHANGED, "POSTED", "POSTED"),
    ],
)
def test_apply_reruns_an_unposted_document_through_the_real_path(
    out: dict[str, Any], action: str, status: str
) -> None:
    r, conn, made = run("APPLY", "IN_REVIEW", out)
    assert r["action"] == action and made[0] is not None  # this one may post
    assert any(s.startswith("UPDATE docs.documents") for s in conn.sql)
