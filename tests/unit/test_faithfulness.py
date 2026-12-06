"""Number faithfulness and the recommendation floor (P10 steps 17–18; deep dive §6, Domain 22.8)."""

from decimal import Decimal

from tessera_core.numbers.faithfulness import extract_numbers, unsupported

D = Decimal
DAY1_TOOLS = {  # call id -> values, as the NAV tools return them (subtotals computed in code)
    "get_nav#1": [D("1616575.78"), D("16.1658"), D("16.0981"), D("0.0042026")],
    "get_pnl_attribution#1": [
        D("5000.00"),
        D("600.00"),
        D("5600.00"),
        D("238.10"),
        D("-142.29"),
        D("95.81"),
        D("-20.00"),
        D("-0.33"),
        D("-66.16"),
        D("-86.49"),
        D("0.00"),
    ],
}


def test_numbers_are_read_like_a_human_reads_them() -> None:
    nums = {
        n.text: n.value
        for n in extract_numbers(
            "NAV 1,616,575.78; per share 16.1658 (+42 bp), +0.42%, fees −86.49"
        )
    }
    assert nums["1,616,575.78"] == D("1616575.78") and nums["16.1658"] == D("16.1658")
    assert (
        nums["+42 bp"] == D("0.0042")
        and nums["+0.42%"] == D("0.0042")
        and nums["−86.49"] == D("-86.49")
    )


def test_day1_memo_is_fully_supported() -> None:
    memo = (
        "Recommend SIGN_OFF. NAV per share 16.1658 (+42 bp) on NAV 1,616,575.78. "
        "Stock A +5,600 including "
        "trading; India book +95.81 (price +238.10, FX −142.29); fees −86.49; residual 0.00."
    )
    assert unsupported(memo, DAY1_TOOLS) == []


def test_faithfulness_flags_a_sum_the_tools_do_not_have() -> None:
    """Without the subtotal, 5,600 in a memo means the LLM added 5,000 + 600 itself."""
    tools = {"get_pnl_attribution#1": [D("5000.00"), D("600.00")]}
    assert [n.text for n in unsupported("Stock A +5,600 including trading", tools)] == ["+5,600"]
