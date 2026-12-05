"""bronze.trades_raw -> trading.trades, versioned and bitemporal (P02 step 12; blueprint §6.2).

    make conform-trades                 # cut-off = the start of the last Kafka sink run
    make conform-trades CUTOFF=2026-03-17T01:30:00Z

The six steps of blueprint §6.2:
1. read bronze events received up to the knowledge cut-off k (after `since`, the previous run's
   cut-off, only to prune: every later step makes re-reading harmless);
2. deduplicate on event_id, within the batch and against the table;
3. resolve the security (the event already carries the security master's id: check it is a
   known security on the trade date, in its currency);
4. build versions: known_from = the event's bronze _received_at (never the clock), known_to = the
   next version's known_from; CANCEL carries signed_quantity 0 and is terminal (#25);
5. validate; anything not accepted goes to trading.trades_quarantine with a reason;
6. one MERGE: INSERT the new versions, CLOSE the version they replace.
ALLOCATE and SETTLE repeat the current version and change no economics: they are not versions
(their status handling is Phase 03).
"""

from dataclasses import dataclass
from datetime import datetime

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as func

from spark_jobs.ingest.kafka_trades_to_bronze import FIELDS

BRONZE = "tessera.bronze.trades_raw"
SECURITIES = "tessera.reference.securities"
TRADES = "tessera.trading.trades"
QUARANTINE = "tessera.trading.trades_quarantine"
DEC = "decimal(38,10)"
LIFECYCLE = ("ALLOCATE", "SETTLE")
SIDES = ("BUY", "SELL", "SHORT_SELL", "BUY_TO_COVER")
NEGATIVE_SIDES = ("SELL", "SHORT_SELL")
# (security currency, trade currency) pairs allowed to differ. None yet: every Tessera security
# trades in its own currency. A cross-listed or ADR trade would be added here deliberately.
CROSS_CURRENCY: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class TradesResult:
    inserted: int  # new trade versions
    closed: int  # versions whose known_to was set by a newer version
    quarantined: int
    duplicates: int  # events already seen (same event_id): dropped
    skipped: int  # ALLOCATE / SETTLE: not versions


def _first(*checks: tuple[Column, Column | str]) -> Column:
    """The first failing check's message (checks in order), or NULL if all pass."""
    result: Column = func.lit(None).cast("string")
    for failed, message in reversed(checks):
        text = func.lit(message) if isinstance(message, str) else message
        result = func.when(failed, text).otherwise(result)
    return result


def _typed(raw: DataFrame) -> DataFrame:
    """Bronze text -> types. A value that does not parse becomes NULL; validation catches it."""
    return raw.select(
        "_ingest_id",
        "_received_at",
        "kafka_partition",
        "kafka_offset",
        "decode_error",
        "event_id",
        "trade_id",
        "event_type",
        func.col("version").alias("version_text"),
        func.col("version").cast("int").alias("version"),
        "fund_id",
        "book_id",
        "security_id",
        "side",
        *[func.col(c).cast(DEC).alias(c) for c in ("quantity", "price", "commission", "fees")],
        "trade_currency",
        "settle_currency",
        func.to_date("trade_date").alias("trade_date"),
        func.to_date("settle_date").alias("settle_date"),
        "counterparty_id",
        "order_id",
        func.col("event_time").cast("timestamp").alias("event_time"),
        func.to_json(func.struct(*FIELDS)).alias("payload"),
    )


def _classify(spark: SparkSession, events: DataFrame) -> DataFrame:
    """Every new event with `outcome` (ACCEPT, QUARANTINE, DUPLICATE, SKIP) and, if quarantined,
    `reason` + `detail`; accepted versions also carry the open version they replace."""
    trades = spark.table(TRADES)
    arrival = ["_received_at", "kafka_partition", "kafka_offset"]  # the order events arrived in

    # Step 2: dedup. The first arrival of an event_id wins; an event_id already in the table is old.
    first = Window.partitionBy("event_id").orderBy(*arrival)
    seen = trades.select("event_id").distinct().withColumn("_in_table", func.lit(True))
    events = (
        events.withColumn("_arrival", func.row_number().over(first))
        .join(seen, "event_id", "left")
        .withColumn(
            "_duplicate",
            # coalesce: _in_table is NULL when not in the table, and False | NULL is NULL in SQL,
            # which would make every later check NULL (neither true nor false).
            func.col("event_id").isNotNull()
            & ((func.col("_arrival") > 1) | func.coalesce(func.col("_in_table"), func.lit(False))),
        )
    )

    # Step 3: the security as of the trade date (SCD2, half-open [valid_from, valid_to)).
    securities = spark.table(SECURITIES).select(
        "security_id", "valid_from", "valid_to", func.col("currency").alias("_sec_ccy")
    )
    on_date = (
        (events.security_id == securities.security_id)
        & (securities.valid_from <= events.trade_date)
        & (securities.valid_to.isNull() | (events.trade_date < securities.valid_to))
    )
    events = events.join(securities, on_date, "left").drop(securities.security_id)
    events = events.drop("valid_from", "valid_to")

    # Step 5 (the per-event checks; version rules follow). First failing check wins.
    cross = func.lit(False)
    for sec_ccy, trade_ccy in CROSS_CURRENCY:
        cross = cross | (
            (func.col("_sec_ccy") == sec_ccy) & (func.col("trade_currency") == trade_ccy)
        )
    invalid = _first(
        (func.col("version").isNull() | (func.col("version") < 1), "version missing or below 1"),
        (func.col("quantity").isNull() | (func.col("quantity") <= 0), "quantity must be positive"),
        (~func.col("side").isin(*SIDES), "unknown side"),
        (
            func.col("price").isNull()
            | func.col("commission").isNull()
            | func.col("fees").isNull(),
            "price, commission or fees unparseable",
        ),  # fmt: skip
        (func.col("trade_date").isNull() | func.col("settle_date").isNull(), "unparseable date"),
        (func.col("settle_date") < func.col("trade_date"), "settle_date before trade_date"),
    )
    unresolved = func.concat(
        func.lit("security_id "), "security_id", func.lit(" not in reference.securities on "),
        func.col("trade_date").cast("string"),
    )  # fmt: skip
    wrong_ccy = func.concat(
        func.lit("trade_currency "),
        "trade_currency",
        func.lit(" is not the security's "),
        "_sec_ccy",
    )
    events = events.withColumn(
        "_check",
        _first(
            (func.col("decode_error").isNotNull(), func.lit("DECODE_ERROR")),
            (func.lit(True) & invalid.isNotNull(), func.lit("INVALID")),
            (func.col("_sec_ccy").isNull(), func.lit("UNRESOLVED_SECURITY")),
            ((func.col("trade_currency") != func.col("_sec_ccy")) & ~cross, func.lit("INVALID")),
        ),
    ).withColumn(
        "_check_detail",
        _first(
            (func.col("decode_error").isNotNull(), func.col("decode_error")),
            (invalid.isNotNull(), invalid),
            (func.col("_sec_ccy").isNull(), unresolved),
            ((func.col("trade_currency") != func.col("_sec_ccy")) & ~cross, wrong_ccy),
        ),
    )

    # Step 4 (version rules) against what the table already holds for each trade.
    existing = trades.groupBy("trade_id").agg(
        func.max("version").alias("_table_max"),
        func.max(func.when(func.col("known_to").isNull(), func.col("version"))).alias(
            "_open_version"
        ),
        func.max(func.when(func.col("known_to").isNull(), func.col("trade_date"))).alias(
            "_open_date"
        ),
        func.max(
            func.when(
                func.col("known_to").isNull() & (func.col("status") == "CANCELLED"),
                func.col("version"),
            )  # fmt: skip
        ).alias("_cancelled_at"),
    )
    events = events.join(existing, "trade_id", "left")
    candidate = (
        ~func.col("_duplicate")
        & ~func.col("event_type").isin(*LIFECYCLE)
        & func.col("_check").isNull()
    )
    # STALE: a version not above every version believed before it arrived (in the table, or
    # earlier in this batch). Arrival order, not version order: v1 arriving after v2 is stale.
    before = (
        Window.partitionBy("trade_id").orderBy(*arrival).rowsBetween(Window.unboundedPreceding, -1)
    )
    prior = func.greatest(
        func.coalesce(func.col("_table_max"), func.lit(0)),
        func.coalesce(
            func.max(func.when(candidate, func.col("version"))).over(before), func.lit(0)
        ),
    )
    events = events.withColumn("_prior", prior)
    stale = candidate & (func.col("version") <= func.col("_prior"))
    # AFTER_CANCEL (#25): the trade was cancelled (in the table, or by an earlier version in
    # this batch); any later version is not believed.
    trade_window = Window.partitionBy("trade_id")
    batch_cancel = func.min(
        func.when(candidate & ~stale & (func.col("event_type") == "CANCEL"), func.col("version"))
    ).over(trade_window)
    cancelled_at = func.coalesce(func.col("_cancelled_at"), batch_cancel)
    after_cancel = candidate & ~stale & (func.col("version") > cancelled_at)

    return events.select(
        "*",
        func.when(func.col("_duplicate"), "DUPLICATE")
        .when(func.col("event_type").isin(*LIFECYCLE), "SKIP")
        .when(func.col("_check").isNotNull() | stale | after_cancel, "QUARANTINE")
        .otherwise("ACCEPT")
        .alias("outcome"),
        func.when(func.col("_duplicate") | func.col("event_type").isin(*LIFECYCLE), None)
        .when(func.col("_check").isNotNull(), func.col("_check"))
        .when(stale, "STALE_VERSION")
        .when(after_cancel, "AFTER_CANCEL")
        .alias("reason"),
        func.when(func.col("_check").isNotNull(), func.col("_check_detail"))
        .when(
            stale,
            func.concat(
                func.lit("version "),
                func.col("version_text"),
                func.lit(" arrived after version "),
                func.col("_prior"),
            ),
        )  # fmt: skip
        .when(
            after_cancel,
            func.concat(func.lit("trade cancelled at version "), cancelled_at.cast("string")),
        )  # fmt: skip
        .alias("detail"),
    )


def _versions(accepted: DataFrame) -> DataFrame:
    """Accepted events -> trade versions with their knowledge intervals (step 4)."""
    chain = Window.partitionBy("trade_id").orderBy("version")
    cancelled = func.col("event_type") == "CANCEL"
    signed = (
        func.when(cancelled, func.lit(0).cast(DEC))  # never negative: see the CANCEL note above
        .when(func.col("side").isin(*NEGATIVE_SIDES), -func.col("quantity"))
        .otherwise(func.col("quantity"))
    )
    return accepted.select(
        "trade_id",
        "version",
        "event_id",
        "event_type",
        func.when(cancelled, "CANCELLED").otherwise("ACTIVE").alias("status"),
        "fund_id",
        "book_id",
        "security_id",
        "side",
        "quantity",
        signed.cast(DEC).alias("signed_quantity"),
        "price",
        "commission",
        "fees",
        "trade_currency",
        "settle_currency",
        "trade_date",
        "settle_date",
        "counterparty_id",
        "order_id",
        "event_time",
        func.col("trade_date").alias("valid_from"),
        func.lit(None).cast("date").alias("valid_to"),
        func.col("_received_at").alias("known_from"),  # deterministic: bronze, not the clock
        func.lead("_received_at").over(chain).alias("known_to"),
        func.lead("_received_at").over(chain).isNull().alias("is_current"),
        "_ingest_id",
    )


def conform_trades(
    spark: SparkSession, knowledge_cutoff: datetime, since: datetime | None = None
) -> TradesResult:
    """Merge every bronze trade event received in (since, knowledge_cutoff] into trading.trades."""
    # Step 1: the batch. Events already quarantined (by bronze row) are not looked at again.
    window = func.col("_received_at") <= func.lit(knowledge_cutoff).cast("timestamp")
    if since is not None:
        window = window & (func.col("_received_at") > func.lit(since).cast("timestamp"))
    done = spark.table(QUARANTINE).select("_ingest_id")
    raw = spark.table(BRONZE).where(window).join(done, "_ingest_id", "left_anti")

    # Freeze the classified batch: the MERGEs below change the tables it was computed from, and
    # a DataFrame is a recipe that would re-read them (the lazy-evaluation trap of S11).
    batch = _classify(spark, _typed(raw)).localCheckpoint(eager=True)
    counts = {r.outcome: r["count"] for r in batch.groupBy("outcome").count().collect()}

    quarantine = batch.where("outcome = 'QUARANTINE'").select(
        "_ingest_id", "event_id", "trade_id", func.col("version_text").alias("version"),
        "reason", "detail", "payload", func.col("_received_at").alias("received_at"),
    )  # fmt: skip
    quarantine.createOrReplaceTempView("trades_quarantine_staged")
    spark.sql(f"""
        MERGE INTO {QUARANTINE} t USING trades_quarantine_staged s ON t._ingest_id = s._ingest_id
        WHEN NOT MATCHED THEN INSERT *
    """)

    accepted = batch.where("outcome = 'ACCEPT'")
    inserts = _versions(accepted)
    # The open version a trade's new versions replace: closed at the first new version's
    # known_from. Its trade_date is in the ON clause so Iceberg reads one month's partition.
    closes = (
        accepted.where(func.col("_open_version").isNotNull())
        .groupBy("trade_id", "_open_version", "_open_date")
        .agg(func.min("_received_at").alias("close_at"))
        .select(
            "trade_id",
            func.col("_open_version").alias("version"),
            func.col("_open_date").alias("target_trade_date"),
            "close_at",
            func.lit("CLOSE").alias("action"),
        )
    )
    staged = (
        inserts.withColumn("target_trade_date", func.col("trade_date"))
        .withColumn("action", func.lit("INSERT"))
        .unionByName(closes, allowMissingColumns=True)
    )
    staged.createOrReplaceTempView("trades_staged")
    n_inserts, n_closes = inserts.count(), closes.count()
    columns = spark.table(TRADES).columns
    spark.sql(f"""
        MERGE INTO {TRADES} t
        USING trades_staged s
        ON t.trade_id = s.trade_id AND t.version = s.version
           AND t.trade_date = s.target_trade_date
        WHEN MATCHED AND s.action = 'CLOSE' AND t.known_to IS NULL THEN
          UPDATE SET t.known_to = s.close_at, t.is_current = false
        WHEN NOT MATCHED AND s.action = 'INSERT' THEN
          INSERT ({", ".join(columns)}) VALUES ({", ".join(f"s.{c}" for c in columns)})
    """)  # noqa: S608 (identifiers from code and the table's own schema; values in a temp view)
    return TradesResult(
        inserted=n_inserts,
        closed=n_closes,
        quarantined=counts.get("QUARANTINE", 0),
        duplicates=counts.get("DUPLICATE", 0),
        skipped=counts.get("SKIP", 0),
    )


def _last(spark: SparkSession, column: str, job: str) -> datetime | None:
    """The latest `column` of a successful run of `job` in meta.job_runs, as a UTC instant.
    Read as text: collect() would turn a timestamp into a naive datetime in the laptop's zone."""
    from datetime import UTC

    row = spark.sql(f"""
        SELECT CAST(max({column}) AS STRING) AS t FROM tessera.meta.job_runs
        WHERE job_name = '{job}' AND status = 'SUCCESS'
    """).collect()[0]  # noqa: S608 (constants from this module)
    return None if row.t is None else datetime.fromisoformat(row.t).replace(tzinfo=UTC)


def main() -> None:
    """make conform-trades [CUTOFF=...]: merge everything the Kafka sink landed up to k."""
    import argparse
    import uuid
    from datetime import UTC

    from spark_jobs.common.spark_session import build_session
    from spark_jobs.ingest.load_bronze import _record_run
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="bronze.trades_raw -> trading.trades")
    parser.add_argument("--cutoff", type=datetime.fromisoformat, help="k, ISO 8601 with a zone")
    args = parser.parse_args()

    spark = build_session(Settings(), "conform_trades")
    spark.sparkContext.setLogLevel("WARN")
    run_id, started = str(uuid.uuid4()), datetime.now(UTC)
    # #56: an event can sit in Kafka with a broker time before k but not yet be in bronze. Every
    # event appended before the sink STARTED is in bronze, so k may not be later than that.
    sink_started = _last(spark, "started_at", "kafka_trades_to_bronze")
    if sink_started is None:
        raise SystemExit("run `make kafka-trades` first: no successful sink run yet")
    k = args.cutoff.astimezone(UTC) if args.cutoff else sink_started
    if k > sink_started:
        raise SystemExit(
            f"cut-off {k} is after the last sink run ({sink_started}): events between them may "
            "still be in Kafka. Run `make kafka-trades` first."
        )
    since = _last(spark, "knowledge_cutoff", "conform_trades")
    result = conform_trades(spark, k, since if since is not None and since < k else None)
    # job_runs needs a business date: the UTC date of k (k(D) falls on D+1 by ADR 0013).
    _record_run(spark, run_id, "conform_trades", k.date(), started, "SUCCESS", knowledge_cutoff=k)
    print(f"conform_trades k={k} since={since}: {result}")


if __name__ == "__main__":
    main()
