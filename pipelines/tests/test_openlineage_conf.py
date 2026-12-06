"""Spec: lineage emission is opt-in and never part of a job's correctness (P06 step 15)."""

from spark_jobs.common.spark_session import openlineage_conf


def test_no_url_means_no_listener() -> None:
    assert openlineage_conf(None) == {} and openlineage_conf("") == {}


def test_url_adds_the_listener_with_a_bounded_http_transport() -> None:
    conf = openlineage_conf("http://marquez:5000")
    assert conf["spark.extraListeners"].endswith("OpenLineageSparkListener")
    assert conf["spark.openlineage.transport.url"] == "http://marquez:5000"
    assert conf["spark.openlineage.namespace"] == "tessera"
    assert int(conf["spark.openlineage.transport.timeoutInMillis"]) <= 10_000
