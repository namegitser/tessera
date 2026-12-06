"""client_share_publish: runs when a NAV is signed off (blueprint §7.2; P06 step 18). A stub until
Phase 14 publishes the client share (Snowflake/S3); it logs what it WOULD publish.

Data-aware scheduling: eod_close's await_signoff succeeds only on a SIGNED_OFF NAV and then emits
the NAV_SIGNED_OFF asset event with {"business_date": ...}. A DRAFT-only date emits nothing, so
this DAG never runs for it. The producer does not know its consumers.
"""

from typing import Any

import pendulum
from airflow.sdk import DAG, task
from common.datasets import NAV_SIGNED_OFF

with DAG(
    dag_id="client_share_publish",
    schedule=[NAV_SIGNED_OFF],
    start_date=pendulum.datetime(2026, 3, 16, tz="UTC"),
    catchup=False,
    default_args={"owner": "tessera"},
    tags=["publish", "p06", "stub"],
    doc_md=__doc__,
) as dag:

    @task
    def publish(triggering_asset_events: Any = None) -> list[str]:
        dates = [
            str((event.extra or {}).get("business_date", "unknown"))
            for event in (triggering_asset_events or {}).get(NAV_SIGNED_OFF, [])
        ]
        for d in dates:
            print(f"would publish {d}: fact_nav_daily + fact_position_daily to the client share")
        return dates

    publish()
