"""SLI exporter (P12 step 15): gauges from rows, the values the alert rules compare."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

from tessera_sli.exporter import compute

T0 = datetime(2026, 3, 16, 12, tzinfo=UTC)


def test_volume_against_the_median_of_previous_days_and_other_gauges() -> None:
    manifest = [
        {
            "source": "yfinance.us_eod",
            "business_date": date(2026, 3, 1) + timedelta(days=i),
            "row_count": 150,
            "received_at": T0,
        }
        for i in range(20)
    ]
    manifest.append(
        {
            "source": "yfinance.us_eod",
            "business_date": date(2026, 3, 25),
            "row_count": 98,
            "received_at": T0 + timedelta(days=9),
        }
    )
    breaks = [
        {"business_date": date(2026, 3, 17), "status": "OPEN", "age_bd": a} for a in (0, 1, 2, 9)
    ]
    navs = [
        {
            "business_date": date(2026, 3, 16),
            "share_class_id": "A",
            "residual_base": Decimal("-11750"),
            "nav_status": "DRAFT",
        }
    ]
    runs = [
        {
            "job_name": "recon:2026-03-17",
            "status": "SUCCESS",
            "business_date": date(2026, 3, 17),
            "ended_at": T0,
        }
    ]
    m = {
        (name, tuple(sorted(labels.items()))): v
        for name, labels, v in compute(
            {
                "meta.ingestion_manifest": manifest,
                "recon.breaks": breaks,
                "ops_mart.fact_nav_daily": navs,
                "meta.job_runs": runs,
            }
        )
    }
    ds = (("dataset", "yfinance.us_eod"),)
    assert (
        m[("tessera_dataset_rows_latest", ds)] == 98
        and m[("tessera_dataset_rows_baseline", ds)] == 150
    )
    assert m[("tessera_breaks_open", (("age_bucket", "0-1"),))] == 2
    assert m[("tessera_breaks_open", (("age_bucket", ">7"),))] == 1
    assert m[("tessera_nav_residual_base", (("share_class", "A"),))] == -11750
    assert m[("tessera_nav_signed_off", ())] == 0
    assert (
        m[
            (
                "tessera_eod_stage_finished_timestamp",
                (("business_date", "2026-03-17"), ("stage", "recon")),
            )
        ]
        == T0.timestamp()
    )
