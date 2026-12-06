"""Bronze is append-only (blueprint §5.2): no code path updates or deletes it (P02 acceptance
`test_bronze_never_updated`). Every bronze writer lives in spark_jobs/ingest, so a static scan of
those modules enforces the rule; the manifest MERGE (meta, not bronze) is the one allowed match."""

import re

from tests_paths import REPO

INGEST = REPO / "pipelines" / "spark_jobs" / "ingest"
FORBIDDEN = re.compile(r"WHEN\s+MATCHED|\bUPDATE\s+SET\b|\bDELETE\s+FROM\b|\bOVERWRITE\b", re.I)
# _merge_manifest: WHEN MATCHED + UPDATE SET on meta.ingestion_manifest (not bronze)
ALLOWED = {"load_bronze.py": 2}


def test_bronze_writers_never_update_or_delete() -> None:
    offenders = {}
    for module in sorted(INGEST.glob("*.py")):
        hits = len(FORBIDDEN.findall(module.read_text(encoding="utf-8")))
        if hits != ALLOWED.get(module.name, 0):
            offenders[module.name] = hits
    assert offenders == {}, f"update/delete SQL in bronze writers: {offenders}"
