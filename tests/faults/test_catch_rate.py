"""P05 step 18 (evaluator half): fault -> evidence matching, detectability, unexplained breaks.
The live 20-day run needs real fund positions (the owner's lot engine); this checks the logic."""

from datetime import date
from decimal import Decimal

from catch_rate import REPO, BreakSeen, Fault, evaluate, render

from spark_jobs.engines.recon.model import load_tolerances

TOL = load_tolerances(REPO / "config" / "recon" / "tolerances.yaml").for_class(None)
D = date(2026, 3, 16)
ACC = "PBA-TSR-USLS"


def brk(sec: str, btype: str, hint: str | None = None, first: date = D) -> BreakSeen:
    return BreakSeen(D, "PB-ALPHA", ACC, sec, btype, hint, first, f"POSITION|PB-ALPHA|{ACC}|{sec}")


def test_each_fault_finds_its_evidence() -> None:
    faults = [
        Fault(D, "pb_alpha", "PB_QTY_MISMATCH", f"{ACC}|S1", "100", "150"),
        Fault(D, "pb_alpha", "PB_PRICE_MISMATCH", f"{ACC}|S2", "50.00", "51.00"),
        Fault(D, "pb_alpha", "PB_MISSING_POSITION", f"{ACC}|S3", "10", None),
        Fault(D, "pb_alpha", "SCHEMA_DRIFT", "PB_ALPHA_POS_20260316.csv", None, "RENAME_COLUMN"),
        Fault(D, "cust_bharat", "FILE_MISSING_OR_LATE", "cust_bharat", None, "MISSING"),
        Fault(D, "trade-generator", "LATE_TRADE", "T1", None, None),
    ]
    breaks = [brk("S1", "QUANTITY"), brk("S2", "PRICE"), brk("S3", "INTERNAL_ONLY")]
    report = evaluate(
        faults,
        breaks,
        {(D, "PB_ALPHA_POS_20260316.csv")},
        {(D, "delivery_missing:cust_bharat")},
        TOL,
    )
    assert report.passed, render(report, D, D)
    assert all(r.recall == Decimal(1) for r in report.by_type.values())
    assert report.out_of_scope == {"LATE_TRADE": 1}


def test_a_price_fault_inside_tolerance_is_undetectable_not_missed() -> None:
    tiny = Fault(D, "pb_alpha", "PB_PRICE_MISMATCH", f"{ACC}|S2", "115.00", "115.01")
    report = evaluate([tiny], [], set(), set(), TOL)
    r = report.by_type["PB_PRICE_MISMATCH"]
    assert (r.injected, r.detectable, r.caught, r.recall) == (1, 0, 0, None)
    assert report.passed


def test_misses_and_unexplained_breaks_fail_the_run() -> None:
    missed = Fault(D, "pb_alpha", "PB_QTY_MISMATCH", f"{ACC}|S1", "100", "150")
    stray = brk("S9", "PRICE")
    timing = brk("S8", "QUANTITY", hint="TIMING")
    carried = brk(
        "S7", "QUANTITY", first=date(2026, 3, 13)
    )  # not new today: counted on its first day
    report = evaluate([missed], [stray, timing, carried], set(), set(), TOL)
    assert report.missed == [missed]
    assert [b.security_id for b in report.unexplained] == ["S9"]
    assert not report.passed and "FAIL" in render(report, D, D)
