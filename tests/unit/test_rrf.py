"""RRF reproduces the P11 worked example (deep dive §5) and its properties."""

import pytest

from tessera_core.search.rrf import rrf

BM25 = ["L1 reset p1", "L1 drawdown p1", "L9 reset p1", "glossary SOFR", "8-K"]
VECTOR = ["L9 reset p1", "L1 reset p1", "glossary SOFR", "L1 reset p2", "L1 drawdown p1"]


def test_worked_example_order_and_scores() -> None:
    fused = rrf(BM25, VECTOR)
    assert [d for d, _ in fused] == [
        "L1 reset p1",
        "L9 reset p1",
        "L1 drawdown p1",
        "glossary SOFR",
        "L1 reset p2",
        "8-K",
    ]
    assert fused[0][1] == pytest.approx(1 / 61 + 1 / 62) and round(fused[0][1], 6) == 0.032522
    assert round(dict(fused)["8-K"], 6) == 0.015385


def test_symmetric_in_list_order_and_a_first_place_never_hurts() -> None:
    assert rrf(BM25, VECTOR) == rrf(VECTOR, BM25)
    before = [d for d, _ in rrf(BM25, VECTOR)].index("glossary SOFR")
    after = [d for d, _ in rrf(BM25, VECTOR, ["glossary SOFR"])].index("glossary SOFR")
    assert after <= before
