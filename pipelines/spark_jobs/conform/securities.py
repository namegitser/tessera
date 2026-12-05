"""reference.securities (SCD2) and reference.security_xref from the security master (P02 step 7).

    make conform DATE=2026-03-16        # runs this first, then the market conforms

The security master (Phase 01, Postgres) is the system of record. This job snapshots its current
versions and identifiers over JDBC and keeps an SCD Type 2 copy for analytics (deep dive §7):
a changed security closes its current row at the change date and opens a new one. The change
date comes from the security master's own records, never from this job's clock.
"""

import os

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as func

SECURITIES = "tessera.reference.securities"
XREF = "tessera.reference.security_xref"
TRACKED = [
    "ticker",
    "exchange",
    "isin",
    "cusip",
    "figi",
    "name",
    "currency",
    "asset_class",
    "sector",
    "country",
    "status",
]

# Current version + current identifiers per security. effective_date = the latest change among
# them, so a ticker change (an xref row) dates itself from the security master's own record.


def _current_id(id_type: str) -> str:
    """Subquery: the security's identifier of this type valid today (latest if several)."""
    # id_type is always one of the four constants in SNAPSHOT_SQL, never input.
    return (
        "(SELECT x.id_value FROM security_xref x WHERE x.security_id = s.security_id"  # noqa: S608
        f" AND x.id_type = '{id_type}' AND x.valid_to IS NULL"
        " ORDER BY x.valid_from DESC, x.id_value LIMIT 1)"
    )


SNAPSHOT_SQL = f"""
SELECT s.security_id::text AS security_id,
       {_current_id("TICKER")} AS ticker,
       v.primary_mic AS exchange,
       {_current_id("ISIN")} AS isin,
       {_current_id("CUSIP")} AS cusip,
       {_current_id("FIGI")} AS figi,
       v.name, trim(v.currency) AS currency, v.asset_class, NULL::text AS sector,
       trim(v.country_of_risk) AS country, s.status,
       GREATEST(
           v.valid_from,
           -- the latest identifier opened, and the latest closed: both are changes
           COALESCE((SELECT max(x.valid_from) FROM security_xref x
                      WHERE x.security_id = s.security_id AND x.valid_to IS NULL), v.valid_from),
           COALESCE((SELECT max(x.valid_to) FROM security_xref x
                      WHERE x.security_id = s.security_id
                        AND x.valid_to <= CURRENT_DATE), v.valid_from)
       ) AS effective_date
  FROM security s
  JOIN security_version v ON v.security_id = s.security_id AND v.valid_to IS NULL
"""  # noqa: S608 (only the constant subqueries above are formatted in)
XREF_SQL = """
SELECT id_type, id_value, mic, security_id::text AS security_id, valid_from, valid_to, source
  FROM security_xref
"""


def attr_hash(columns: list[str]) -> Column:
    """sha256 over the tracked attributes. Nulls become '' first: concat_ws would skip them, and
    then 'A|null|B' and 'null|A|B' would hash the same."""
    return func.sha2(
        func.concat_ws("|", *[func.coalesce(func.col(c), func.lit("")) for c in columns]), 256
    )


def conform_securities(
    spark: SparkSession, snapshot: DataFrame, xref: DataFrame
) -> tuple[int, int]:
    """SCD2 MERGE into reference.securities and mirror the xref; returns (opened, closed)."""
    staged = snapshot.withColumn("attr_hash", attr_hash(TRACKED))
    staged.createOrReplaceTempView("secmaster_snapshot")
    current = spark.table(SECURITIES).where("is_current")
    joined = staged.alias("s").join(current.alias("t"), "security_id", "left")
    new = joined.where(func.col("t.attr_hash").isNull()).count()
    # A change on a later date closes the current row; a change on the same date as the current
    # row's valid_from is corrected in place (a zero-length [d, d) version cannot exist).
    changed = joined.where("t.attr_hash IS NOT NULL AND t.attr_hash <> s.attr_hash")
    # Materialise before the MERGE: a DataFrame is a recipe that re-reads the target each time it
    # is used, so after the MERGE it would see the change already applied (and count nothing).
    later_rows = changed.where("s.effective_date > t.valid_from").select("s.*")
    later = spark.createDataFrame(later_rows.collect(), later_rows.schema)
    later.createOrReplaceTempView("changed_later")
    closed = later.count()

    # Only code constants are formatted in (table names); values travel in the temp views.
    spark.sql(f"""
        WITH staged AS (
          -- with its key: closes the old row, or inserts a brand-new security
          SELECT security_id AS merge_key, * FROM secmaster_snapshot
          UNION ALL
          -- with a NULL key (never matches): inserts the new version of a changed security
          SELECT NULL AS merge_key, * FROM changed_later
        )
        MERGE INTO {SECURITIES} t
        USING staged s
        ON t.security_id = s.merge_key AND t.is_current
        WHEN MATCHED AND t.attr_hash <> s.attr_hash AND s.effective_date > t.valid_from THEN
          UPDATE SET t.valid_to = s.effective_date, t.is_current = false
        WHEN MATCHED AND t.attr_hash <> s.attr_hash THEN
          UPDATE SET t.ticker = s.ticker, t.exchange = s.exchange, t.isin = s.isin,
                     t.cusip = s.cusip,
                     t.figi = s.figi, t.name = s.name, t.currency = s.currency,
                     t.asset_class = s.asset_class, t.sector = s.sector, t.country = s.country,
                     t.status = s.status, t.attr_hash = s.attr_hash
        WHEN NOT MATCHED THEN
          INSERT (security_id, ticker, exchange, isin, cusip, figi, name, currency, asset_class,
                  sector,
                  country, status, attr_hash, valid_from, valid_to, is_current)
          VALUES (s.security_id, s.ticker, s.exchange, s.isin, s.cusip, s.figi, s.name, s.currency,
                  s.asset_class, s.sector, s.country, s.status, s.attr_hash, s.effective_date,
                  NULL, true)
    """)  # noqa: S608 (only code constants are formatted in; values travel in temp views)
    _mirror_xref(spark, xref)
    return new + closed, closed


def _mirror_xref(spark: SparkSession, xref: DataFrame) -> None:
    """Mirror the security master's identifier history (a closed identifier gets valid_to)."""
    xref.createOrReplaceTempView("xref_snapshot")
    spark.sql(f"""
        MERGE INTO {XREF} t
        USING xref_snapshot s
        ON t.id_type = s.id_type AND t.id_value = s.id_value AND t.mic = s.mic
           AND t.valid_from = s.valid_from
        WHEN MATCHED AND (t.valid_to IS DISTINCT FROM s.valid_to
                          OR t.security_id <> s.security_id) THEN
          UPDATE SET t.valid_to = s.valid_to, t.security_id = s.security_id, t.source = s.source
        WHEN NOT MATCHED THEN INSERT *
    """)


def read_security_master(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    """(snapshot, xref) from the security master's Postgres over JDBC (role secmaster)."""

    def query(sql: str) -> DataFrame:
        return (
            spark.read.format("jdbc")
            .option(
                "url",
                os.environ.get(
                    "TESSERA_SECMASTER_JDBC_URL", "jdbc:postgresql://localhost:5432/secmaster"
                ),
            )
            .option("user", os.environ.get("TESSERA_SECMASTER_DB_USER", "secmaster"))
            .option(
                "password", os.environ["TESSERA_PG_SECMASTER_PASSWORD"]
            )  # from .env, never from code
            .option("driver", "org.postgresql.Driver")
            .option("query", sql)
            .load()
        )

    return query(SNAPSHOT_SQL), query(XREF_SQL)
