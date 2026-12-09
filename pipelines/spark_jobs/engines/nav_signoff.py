"""Move a day's NAV through review and sign-off, four eyes enforced (P03 §8 step 6).

    make nav-signoff DATE=2026-03-16 ACTION=REVIEW MAKER=ana
    make nav-signoff DATE=2026-03-16 ACTION=SIGN_OFF MAKER=ana CHECKER=raj

Applies to the latest version of every class of the date. The P10 ops console replaces this CLI:
its sign-off (ops.nav_signoffs) triggers the nav_signoff_apply DAG, which runs ACTION=APPLY.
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


def apply(spark: SparkSession, d: date, nav_version: int, maker: str, checker: str) -> str:
    """Mirror a console sign-off into the books. Idempotent: an already SIGNED_OFF date is left
    alone, a DRAFT one is reviewed then signed (the console recorded both steps). Refuses a stale
    version: if NAV was restated after the sign-off, the new version needs its own review."""
    from spark_jobs.engines.run_attribution import _latest_navs

    rows = _latest_navs(spark, d)
    if not rows:
        raise ValueError(f"no NAV for {d}")
    latest = max(r.nav_version for r in rows)
    if latest != nav_version:
        raise ValueError(f"signed off v{nav_version}, but the latest NAV for {d} is v{latest}")
    status: str = rows[0].nav_status
    if status == "SIGNED_OFF":
        return status
    if status == "DRAFT":
        sign(spark, d, "REVIEW", maker, None)
    return sign(spark, d, "SIGN_OFF", maker, checker)


def main() -> None:
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument(
        "--action", choices=["REVIEW", "SIGN_OFF", "REJECT", "APPLY"], required=True
    )
    parser.add_argument("--maker")
    parser.add_argument("--checker")
    parser.add_argument("--nav-version", type=int, help="APPLY: the version the console signed")
    args = parser.parse_args()
    spark = build_session(Settings(), "nav_signoff")
    if args.action == "APPLY":
        if not (args.maker and args.checker and args.nav_version):
            parser.error("APPLY needs --maker, --checker and --nav-version")
        print(apply(spark, args.date, args.nav_version, args.maker, args.checker))
    else:
        print(sign(spark, args.date, args.action, args.maker, args.checker))


if __name__ == "__main__":
    main()
