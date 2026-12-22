"""Run production ingestion against an isolated Sprint 1 fixture."""
import re
import sys

from pyspark.sql import SparkSession
import job_cdr_ingestion as job


def audit(run):
    if not re.match(r"^s1-[0-9]{14}$", run):
        raise ValueError("Invalid test identifier")
    base = "hdfs://namenode:9000/tmp/" + run
    raw = base + "/raw"
    bad = base + "/rejected"
    job.KAFKA_TOPIC = run + "-cdr"
    job.CHECKPOINT_PATH = base + "/checkpoint"
    process = job.process_batch
    job.process_batch = lambda df, n: process(df, n, raw, bad)
    job.run_ingestion(once=True)
    spark = SparkSession.builder.getOrCreate()
    valid = spark.read.parquet(raw)
    rejected = spark.read.parquet(bad)
    good, invalid = valid.count(), rejected.count()
    all_rows = valid.select(*job.get_cdr_schema().fieldNames()).union(
        rejected.select(*job.get_cdr_schema().fieldNames()))
    unique = all_rows.select("call_id").distinct().count()
    print("Parquet valid={} rejected={} unique={}".format(
        good, invalid, unique))
    if unique != 51000 or good + invalid != unique or not good or not invalid:
        raise RuntimeError("Unexpected ingestion counts")
    if not {"year", "month", "day"}.issubset(valid.columns):
        raise RuntimeError("Missing partitions")
    if any(n * 100 >= unique * 2 for n in
           job.missing_counts(all_rows).values()):
        raise RuntimeError("Missing field threshold")
    sample = spark.createDataFrame(
        [(None, " ", "2026-01-01"), ("06", "07", "")],
        ["caller_msisdn", "callee_msisdn", "call_start"])
    if sorted(job.missing_counts(sample).values()) != [1, 1, 1]:
        raise RuntimeError("Missing field control failed")
    print("PASS Spark ingestion, partitions, quality and reconciliation")


if __name__ == "__main__":
    audit(sys.argv[1])
