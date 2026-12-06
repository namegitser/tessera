"""Quality checks: what pipelines/quality/checks.yaml lists, and how one check runs (P06 deep dive
§9; blueprint §7.4).

Three kinds, all producing ONE meta.dq_results row per check per run:
    suite     a Great Expectations suite (suites/<name>.yaml: a batch query + expectations). GX
              compiles each expectation into Spark aggregations, so the data never leaves Spark.
    sql       a SELECT that returns the offending rows (sql_checks/*.sql); zero rows = PASS.
    contract  the slice must match its table contract (spark_jobs.common.contracts.frame_problems).

A check that raises becomes status ERROR, never an exception: the gate decides what an error
means (for BLOCK checks, a failure: a gate that cannot prove the data is good must fail closed).
"""

import hashlib
import json
import uuid
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession

QUALITY = Path(__file__).resolve().parents[2] / "quality"  # pipelines/quality
CHECKS = QUALITY / "checks.yaml"
CONTRACTS = Path(__file__).resolve().parents[3] / "contracts" / "tables"
GATES = ("GATE_1", "GATE_2", "NAV_RESIDUAL", "PUBLISH")
FAMILIES = (
    "STRUCTURE",
    "COMPLETENESS",
    "VALIDITY",
    "UNIQUENESS",
    "FRESHNESS",
    "CONSISTENCY",
    "REASONABLENESS",
    "ACCOUNTING",
)
SAMPLE = 20  # at most 20 keys in unexpected_sample: never full rows (size, PII)


@dataclass(frozen=True)
class Check:
    name: str
    kind: str  # suite | sql | contract
    family: str
    severity: str  # BLOCK | WARN
    gate: str
    source: Path  # the suite, SQL or contract file; its git blob hash is the suite_version
    dataset: str
    query: str  # SQL for the batch; {business_date} is substituted
    expectations: tuple[dict[str, Any], ...] = field(default=())  # suites only
    route: str | None = None  # WARN failures: "review" or "incident"


def load_checks(gate: str, path: Path = CHECKS) -> list[Check]:
    """The checks configured for one gate, in file order."""
    config: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return [_check(gate, entry) for entry in config["gates"][gate]]


def _check(gate: str, entry: dict[str, Any]) -> Check:
    common = {
        "name": entry["check"],
        "kind": entry["kind"],
        "family": entry["family"],
        "severity": entry["severity"],
        "gate": gate,
        "route": entry.get("route"),
    }
    if entry["kind"] == "suite":
        source = QUALITY / "suites" / f"{entry['check']}.yaml"
        suite: dict[str, Any] = yaml.safe_load(source.read_text(encoding="utf-8"))
        return Check(
            **common,
            source=source,
            dataset=suite["dataset"],
            query=suite["query"],
            expectations=tuple(suite["expectations"]),
        )
    if entry["kind"] == "sql":
        source = QUALITY / "sql_checks" / entry["file"]
        return Check(
            **common, source=source, dataset=entry["dataset"], query=source.read_text("utf-8")
        )
    if entry["kind"] == "contract":
        table = f"tessera.{entry['table']}"
        query = f"SELECT * FROM {table} WHERE {entry['where']}"  # noqa: S608 (checks.yaml is code)
        return Check(
            **common, source=CONTRACTS / f"{entry['table']}.yaml", dataset=table, query=query
        )
    raise ValueError(f"{entry['check']}: unknown kind {entry['kind']!r}")


def blob_sha(path: Path) -> str:
    """The file's git blob id (what `git hash-object` prints), without needing git or .git."""
    data = path.read_bytes()
    return hashlib.sha1(b"blob %d\0" % len(data) + data, usedforsecurity=False).hexdigest()


def run_check(spark: SparkSession, check: Check, business_date: date) -> dict[str, Any]:
    """Run one check for one business date -> one meta.dq_results row (as a dict)."""
    started = datetime.now(UTC)
    try:
        query = check.query.format(business_date=business_date.isoformat())
        if check.kind == "suite":
            count, sample, observed = _run_suite(spark, check, query)
        elif check.kind == "sql":
            count, sample, observed = _run_sql(spark, query)
        else:
            count, sample, observed = _run_contract(spark, check, query)
        status = "FAIL" if count else "PASS"
    except Exception as e:  # noqa: BLE001 (any crash is recorded as ERROR: the gate fails closed)
        count, sample, observed, status = 0, [], {"error": repr(e)[:2000]}, "ERROR"
    return {
        "dq_result_id": str(uuid.uuid4()),  # a result's identity, not data: random is fine
        "business_date": business_date,
        "gate": check.gate,
        "check_family": check.family,
        "check_name": check.name,
        "dataset": check.dataset,
        "severity": check.severity,
        "status": status,
        "observed_value": json.dumps(observed, default=str),
        "unexpected_count": count,
        "unexpected_sample": json.dumps(sample[:SAMPLE], default=str),
        "suite_version": blob_sha(check.source),
        "started_at": started,
        "finished_at": datetime.now(UTC),
    }


def _run_sql(spark: SparkSession, query: str) -> tuple[int, list[str], dict[str, Any]]:
    """Offending rows: their number, the first column of up to 20 as sample, the first row."""
    df = spark.sql(query)
    count = df.count()
    rows = df.limit(SAMPLE).collect()
    observed = rows[0].asDict() if rows else {}
    return count, [str(r[0]) for r in rows], observed


def _run_suite(
    spark: SparkSession, check: Check, query: str
) -> tuple[int, list[str], dict[str, Any]]:
    """Validate the batch with GX; failed expectations' unexpected counts and values are summed."""
    import great_expectations as gx  # heavy import: only gates pay for it

    context = gx.get_context(mode="ephemeral")  # GX needs an active context before any suite
    suite = gx.ExpectationSuite(name=check.name)
    for spec in check.expectations:
        kwargs = {k: v for k, v in spec.items() if k != "type"}
        suite.add_expectation(getattr(gx.expectations, _class_name(spec["type"]))(**kwargs))
    batch = (
        context.data_sources.add_spark("spark")
        .add_dataframe_asset(check.name)
        .add_batch_definition_whole_dataframe("whole")
        .get_batch(batch_parameters={"dataframe": spark.sql(query)})
    )
    result = batch.validate(suite, result_format={"result_format": "SUMMARY"})
    count, sample, observed = 0, [], {}
    for r in result.results:
        config = r.expectation_config
        name = f"{config.type}:{config.kwargs.get('column', '')}" if config else "expectation"
        if r.exception_info.get("raised_exception"):  # a broken expectation is not a pass
            raise RuntimeError(f"{name}: {r.exception_info.get('exception_message')}")
        if not r.success:
            # A failed expectation without row counts (a table-level one) still counts once.
            n = int(r.result.get("unexpected_count") or 1)
            count += n
            sample += [str(v) for v in r.result.get("partial_unexpected_list") or []]
            observed[name] = n
    return count, sample, observed


def _class_name(snake: str) -> str:
    """expect_column_values_to_not_be_null -> ExpectColumnValuesToNotBeNull (GX's class name)."""
    return "".join(part.capitalize() for part in snake.split("_"))


def _run_contract(
    spark: SparkSession, check: Check, query: str
) -> tuple[int, list[str], dict[str, Any]]:
    from spark_jobs.common.contracts import frame_problems

    contract: dict[str, Any] = yaml.safe_load(check.source.read_text(encoding="utf-8"))
    problems = frame_problems(spark.sql(query), contract)
    return len(problems), problems, {"problems": len(problems)}
