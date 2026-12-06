"""PB-ALPHA CSV files -> bronze.pb_statements (P05 step 9). HAND-BUILT by the owner (decision #30).

This file holds only the interface and the rules; the specs are in
pipelines/tests/test_pb_alpha_parser.py (strict xfail until your code makes them pass). Agent-built
pieces you may reuse (or not; reuse is part of what the P15 study measures):
  * spark_jobs.ingest.file_contracts.load_file_contract / check_header  (drift classification)
  * spark_jobs.ingest.file_bronze.load_checked_file + Checked            (manifest state machine)
  * spark_jobs.ingest.load_custodian_bronze                              (the comparison task)
"""

from pyspark.sql import SparkSession

from spark_jobs.ingest.load_bronze import LandedFile, LoadResult

SOURCE = "pb_alpha"
TABLE = "tessera.bronze.pb_statements"


def load_pb_file(
    spark: SparkSession, raw: bytes, landed: LandedFile, job_run_id: str
) -> LoadResult:
    """Load one landed PB-ALPHA CSV (POS, CASH or TXN) into bronze.pb_statements.

    Rules:
      1. Choose the contract from the file name: PB_ALPHA_POS_* -> pb_alpha_pos.v1.yaml,
         PB_ALPHA_CASH_* -> pb_alpha_cash.v1.yaml, PB_ALPHA_TXN_* -> pb_alpha_txn.v1.yaml.
      2. Read the header line YOURSELF and classify it with check_header BEFORE parsing rows.
         BREAKING -> manifest REJECTED_SCHEMA, nothing loaded to bronze, the error text carries
         the rename hint (e.g. {'quantity': ['qty']}). ADDITIVE / REORDERED / NONE -> load.
      3. One bronze row per file line, the header included: _line_no (1-based), _raw_line
         (exactly as received), file_kind (POS/CASH/TXN), record_type (BAL/MOV for CASH, null
         otherwise) and fields = {header name: raw value} (null for the header line). Values stay
         strings: no type conversion in bronze.
      4. Idempotent: the same bytes for the same date insert nothing and return the same status.
         Bronze is append-only: insert-only MERGE; a bronze row is never changed or removed.
      5. Return LoadResult(ingest_id = sha256("pb_alpha|" + checksum), status, row_count).
    """
    raise NotImplementedError("hand-built by the owner (decision #30): see the docstring rules")
