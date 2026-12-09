"""Copilot graph (P11 step 16): linking, guard + repair, citations, faithfulness, refusals."""

from typing import Any

from tessera_agents.evals.copilot import FIXTURE, MEERA, run
from tessera_agents.graphs.copilot import Intent, build, link
from tessera_core import semantic
from tessera_core.entitlements import Caller
from tessera_core.queries.backend import MemoryBackend

CATALOG = semantic.load()
SARA = Caller("sara", frozenset({("TSR-MASTER", "TSR-USLS")}))


class Scripted:
    def __init__(self, sqls: list[str], answer: str = "", intent: Intent = "SQL") -> None:
        self.sqls, self.text, self._intent = list(sqls), answer, intent
        self.errors: list[str | None] = []

    def intent(self, question: str) -> Intent:
        return self._intent

    def sql(self, question: str, catalog: list[dict[str, Any]], error: str | None) -> str:
        self.errors.append(error)
        return self.sqls.pop(0)

    def answer(
        self, question: str, rows: list[dict[str, Any]], passages: list[dict[str, Any]]
    ) -> str:
        return self.text


def ask(model: Scripted, q: str = "What was the NAV on 2026-03-16?", caller: Caller = MEERA) -> Any:
    return build(caller, MemoryBackend(FIXTURE), model, CATALOG).invoke({"question": q})


def test_linking_uses_synonyms_and_refuses_below_threshold() -> None:
    assert (
        link("What was the net asset value on 2026-03-16?", CATALOG)[0]["view"]
        == "agent_views.nav_daily"
    )
    assert link("Which recon breaks are open?", CATALOG)[0]["view"] == "agent_views.breaks"
    assert link("Write me a poem about bonds", CATALOG) == []


def test_answer_cites_the_sql_and_quotes_row_numbers() -> None:
    sql = "SELECT nav, nav_status FROM agent_views.nav_daily"
    out = ask(Scripted([sql], "NAV was 300054.47 (DRAFT) on 2026-03-16."))
    assert out["status"] == "ANSWERED"
    assert out["sources"] == [
        {"type": "sql", "sql": sql, "views": ["agent_views.nav_daily"], "row_count": 1}
    ]


def test_invented_number_is_withheld_but_rows_are_kept() -> None:
    out = ask(Scripted(["SELECT nav FROM agent_views.nav_daily"], "NAV was 310000.00."))
    assert out["status"] == "WITHHELD" and "310000.00" in out["answer"]
    assert out["result"]["rows"] == [{"nav": "300054.47"}]


def test_rejected_sql_gets_one_repair_with_the_reason() -> None:
    model = Scripted(
        ["DELETE FROM agent_views.nav_daily", "SELECT nav FROM agent_views.nav_daily"], "300054.47"
    )
    out = ask(model)
    assert out["status"] == "ANSWERED" and out["attempts"] == 2
    assert model.errors[0] is None and "only SELECT" in str(model.errors[1])


def test_two_failures_end_without_an_answer_from_data() -> None:
    out = ask(Scripted(["SELECT * FROM recon.breaks", "SELECT * FROM recon.breaks"], "anything"))
    assert out["status"] == "REFUSED" and out["sources"] == []


def test_out_of_scope_is_refused_with_what_is_available() -> None:
    out = ask(Scripted([], intent="OUT_OF_SCOPE"), "What will the S&P 500 do tomorrow?")
    assert out["status"] == "REFUSED" and "agent_views.nav_daily" in out["answer"]


def test_entitlements_apply_to_copilot_sql() -> None:
    out = ask(
        Scripted(["SELECT count(*) AS n FROM agent_views.breaks"], "Found 3 breaks."), caller=SARA
    )
    assert out["result"]["rows"] == [{"n": 3}]  # USLS only (the INEQ break is filtered away)


def test_eval_meets_thresholds_with_the_oracle() -> None:
    s = run()
    assert (
        s["sql_result_match"] >= 0.85
        and s["answers_with_sources"] == 1.0
        and s["refusal_rate"] == 1.0
    )


def test_relaxed_execution_match() -> None:
    from tessera_agents.evals.copilot import _contains_gold

    gold = [{"break_id": "B1"}, {"break_id": "B2"}]
    assert _contains_gold(
        [{"break_id": "B2", "book_id": "X"}, {"break_id": "B1", "book_id": "X"}], gold
    )
    assert not _contains_gold([{"break_id": "B1"}], gold)  # a missing row
    assert not _contains_gold(
        [{"break_id": "B1"}, {"break_id": "B2"}, {"break_id": "B3"}], gold
    )  # extra row
    assert not _contains_gold([{"break_id": "B1"}, {"break_id": "B9"}], gold)  # wrong value


def test_engine_error_gets_one_repair_not_a_crash() -> None:
    model = Scripted(
        [
            "SELECT no_such_column FROM agent_views.nav_daily",
            "SELECT nav FROM agent_views.nav_daily",
        ],
        "300054.47",
    )
    out = ask(model)
    assert out["status"] == "ANSWERED" and out["attempts"] == 2
    assert "query failed" in str(model.errors[1])
