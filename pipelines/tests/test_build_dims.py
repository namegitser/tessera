"""P12 step 2: conformed dimensions from reference config (no Spark)."""

from datetime import date

from spark_jobs.marts.build_dims import all_dims, dim_date


def test_prev_business_date_skips_weekends_and_holidays() -> None:
    rows = {
        r["date_key"]: r
        for r in dim_date({date(2026, 1, 19)}, set(), date(2026, 1, 15), date(2026, 1, 21))
    }
    assert rows[date(2026, 1, 16)]["prev_business_date_us"] == date(2026, 1, 15)
    assert rows[date(2026, 1, 20)]["prev_business_date_us"] == date(
        2026, 1, 16
    )  # Mon 19th a holiday
    assert rows[date(2026, 1, 19)]["is_business_day_us"] is False
    assert rows[date(2026, 1, 19)]["is_business_day_in"] is True
    assert rows[date(2026, 1, 15)]["prev_business_date_us"] is None  # the first date in range


def test_only_the_first_business_day_lacks_a_previous_one() -> None:
    dims = all_dims()
    missing = [
        r
        for r in dims["dim_date"]
        if r["is_business_day_us"] and r["prev_business_date_us"] is None
    ]
    assert len(missing) == 1
    assert {r["book_id"] for r in dims["dim_book"]} == {"TSR-USLS", "TSR-INEQ", "TSR-PCRD"}
    assert {r["share_class_id"] for r in dims["dim_share_class"]} == {"A", "I"}
    cp = {r["counterparty_id"]: r for r in dims["dim_counterparty"]}
    assert (
        cp["PB-ALPHA"]["counterparty_type"] == "PRIME_BROKER"
        and cp["PB-ALPHA"]["book_id"] == "TSR-USLS"
    )
