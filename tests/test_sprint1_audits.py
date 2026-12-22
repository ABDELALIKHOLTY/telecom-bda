"""Test Sprint 1 audit failures without connecting to Kafka or HDFS."""
import importlib
import sys
from unittest.mock import MagicMock

import pytest

RUN = "s1-20261222120000"


@pytest.fixture
def audits(monkeypatch):
    sql = MagicMock()
    job = MagicMock()
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql)
    monkeypatch.setitem(sys.modules, "job_cdr_ingestion", job)
    audit = importlib.import_module("audit_sprint1")
    verify = importlib.import_module("verify_sprint1_records")
    try:
        yield audit, verify, sql.SparkSession.builder, job
    finally:
        sys.modules.pop("audit_sprint1", None)
        sys.modules.pop("verify_sprint1_records", None)


@pytest.mark.parametrize("missing", [1019, 1020])
def test_missing_threshold_is_strict(audits, missing):
    audit, _, builder, job = audits
    with pytest.raises(ValueError):
        audit.audit("../raw")
    spark = builder.getOrCreate.return_value
    valid, rejected = MagicMock(), MagicMock()
    spark.read.parquet.side_effect = [valid, rejected]
    valid.columns = ["year", "month", "day"]
    valid.count.return_value = 50500
    rejected.count.return_value = 500
    rows = valid.select.return_value.union.return_value
    rows.select.return_value.distinct.return_value.count.return_value = 51000
    job.missing_counts.side_effect = [
        {"caller": missing}, {"caller": 1, "callee": 1, "date": 1}]
    if missing == 1020:
        with pytest.raises(RuntimeError, match="Missing field threshold"):
            audit.audit(RUN)
    else:
        audit.audit(RUN)
        job.run_ingestion.assert_called_once_with(once=True)
        assert job.KAFKA_TOPIC == RUN + "-cdr"


@pytest.mark.parametrize("different", [True, False])
def test_sprint1_compare_detects_duplicate_substitution(audits, different):
    _, verify, builder, _ = audits
    with pytest.raises(ValueError):
        verify.run("invalid")
    spark = builder.appName.return_value.getOrCreate.return_value
    valid = spark.read.parquet.return_value
    valid.filter.return_value.take.return_value = []
    output = valid.select.return_value.union.return_value
    reader = spark.read.format.return_value
    reader.option.return_value = reader
    parsed = reader.load.return_value.select.return_value.select.return_value
    source = parsed.cache.return_value
    output.count.return_value = source.count.return_value = 51000
    output.collect.return_value = ["a", "a", "b"]
    source.collect.return_value = ["b", "a", "b" if different else "a"]
    if different:
        with pytest.raises(ValueError, match="Kafka and Parquet differ"):
            verify.run(RUN)
    else:
        verify.run(RUN)
    spark.stop.assert_called_once()
