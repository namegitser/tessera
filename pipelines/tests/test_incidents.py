"""ops.incidents writer (P05; P06 "Tables"): deterministic ids, re-runs bump occurrences."""

import os
import uuid
from datetime import date

import pytest

from spark_jobs.common.incidents import incident_id, raise_incident


def test_incident_id_is_deterministic_and_scoped() -> None:
    a = incident_id("p05_files", date(2026, 3, 16), "schema_drift:pb_alpha_pos")
    assert a == incident_id("p05_files", date(2026, 3, 16), "schema_drift:pb_alpha_pos")
    assert a != incident_id("p05_files", date(2026, 3, 17), "schema_drift:pb_alpha_pos")
    assert len(a) == 32


@pytest.mark.skipif("TESSERA_OPS_DSN" not in os.environ, reason="needs the ops database")
def test_raising_twice_keeps_one_row_with_two_occurrences() -> None:
    import psycopg

    dsn = os.environ["TESSERA_OPS_DSN"]
    check = f"spec:{uuid.uuid4()}"  # unique per run: the table is shared with real incidents
    for _ in range(2):
        raise_incident(dsn, date(2026, 3, 16), check, "SEV3", "spec incident", dag_id="spec")
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT occurrences, status FROM ops.incidents WHERE check_name = %s", (check,)
        ).fetchall()
        conn.execute("DELETE FROM ops.incidents WHERE check_name = %s", (check,))
    assert rows == [(2, "OPEN")]
