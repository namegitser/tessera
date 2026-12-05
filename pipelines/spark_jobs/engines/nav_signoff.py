"""Move a day's NAV through review and sign-off, four eyes enforced (P03 §8 step 6).

    make nav-signoff DATE=2026-03-16 ACTION=REVIEW MAKER=ana
    make nav-signoff DATE=2026-03-16 ACTION=SIGN_OFF MAKER=ana CHECKER=raj

Applies to the latest version of every class of the date. The P10 ops console replaces this CLI.
"""

import argparse
import re
from datetime import date

from pyspark.sql import SparkSession

from spark_jobs.engines.core.nav import next_status

NAV = "tessera.accounting.nav"
USER_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")  # user ids go into SQL: allow nothing else


def sign(spark: SparkSession, d: date, action: str, maker: str | None, checker: str | None) -> str:
    from spark_jobs.engines.run_attribution import _latest_navs

    for user in (maker, checker):
        if user is not None and not USER_ID.fullmatch(user):
            raise ValueError(f"invalid user id {user!r}")
    rows = _latest_navs(spark, d)
    if not rows:
        raise ValueError(f"no NAV for {d}")
    statuses = {r.nav_status for r in rows}
    if len(statuses) != 1:
        raise ValueError(f"classes disagree on status: {statuses}")
    maker = maker or rows[0].maker  # a sign-off keeps the reviewer recorded at review time
    new = next_status(statuses.pop(), action, maker=maker, checker=checker)
    if new == "SIGNED_OFF":  # a reissued version supersedes the earlier signed-off one
        spark.sql(f"""
            UPDATE {NAV} SET nav_status = 'RESTATED'
            WHERE business_date = DATE '{d}' AND nav_status = 'SIGNED_OFF'
        """)  # noqa: S608 (a date)
    for r in rows:
        spark.sql(f"""
            UPDATE {NAV} SET nav_status = '{new}', maker = '{maker}',
                   checker = {f"'{checker}'" if checker else "checker"}
            WHERE business_date = DATE '{d}' AND share_class_id = '{r.share_class_id}'
              AND nav_version = {r.nav_version}
        """)  # noqa: S608 (internal CLI; inputs are a date, an enum-checked action and user ids)
    return new


def main() -> None:
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--action", choices=["REVIEW", "SIGN_OFF", "REJECT"], required=True)
    parser.add_argument("--maker")
    parser.add_argument("--checker")
    args = parser.parse_args()
    spark = build_session(Settings(), "nav_signoff")
    print(sign(spark, args.date, args.action, args.maker, args.checker))


if __name__ == "__main__":
    main()
