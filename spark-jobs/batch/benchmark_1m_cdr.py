# -*- coding: utf-8 -*-
from __future__ import division, print_function

"""Benchmark Spark Batch sur 1 million de CDR (CDC 2.4, 5.1, 7.2).

Genere 1 000 000 de CDR sur 500 cellules et 30 jours, puis mesure le temps
total des jobs agrégés pour valider le critere < 5 minutes (300 s).
"""

import argparse
import time
import uuid

from batch_utils import create_spark_session, get_cell_metadata_df
from job_cell_analysis import compute_cell_performance
from job_daily_kpi import compute_daily_kpi
from job_top_clients import compute_top_clients

BENCHMARK_CDR_PATH = "hdfs://namenode:9000/data/benchmark/cdr_1m"
BENCHMARK_OUT_PATH = "hdfs://namenode:9000/data/benchmark/out"
MAX_ALLOWED_SECONDS = 300.0


def build_synthetic_cdr_df(spark, num_rows=1000000):
    """Genere un DataFrame Spark de N CDR conformes au schema Parquet."""
    from pyspark.sql import functions as F

    base = spark.range(0, num_rows, numPartitions=8)
    ts_base = F.unix_timestamp(F.lit("2026-11-10 00:00:00"))
    day_offset = (F.floor(F.col("id") / 500) % 30) * F.lit(86400)
    sec_offset = F.expr("pmod(hash(id), 86400)")
    call_ts = F.from_unixtime(ts_base + day_offset + sec_offset).cast(
        "timestamp"
    )

    bucket = F.expr("pmod(hash(id, 73), 20)")
    call_type = (
        F.when((F.col("id") % 3) == 0, F.lit("VOICE"))
        .when((F.col("id") % 3) == 1, F.lit("DATA"))
        .otherwise(F.lit("SMS"))
    )
    status = (
        F.when(bucket == 0, F.lit("DROPPED"))
        .when(bucket <= 2, F.lit("FAILED"))
        .otherwise(F.lit("SUCCESS"))
    )
    cell_num = (F.col("id") % F.lit(500)) + F.lit(1)
    cell_id = F.format_string("CELL_MEK_%03d", cell_num)
    caller = F.format_string("06%08d", F.expr("pmod(hash(id), 25000)"))
    callee = F.format_string("07%08d", (F.col("id") + 7) % F.lit(25000))
    duration = F.when(
        call_type == "VOICE", (F.col("id") % F.lit(1800)) + F.lit(10)
    ).otherwise(F.lit(0))
    data_mb = F.when(
        call_type == "DATA",
        F.round(((F.col("id") % F.lit(500)) + F.lit(1)) * F.lit(1.5), 2),
    ).otherwise(F.lit(0.0))

    return (
        base.select(
            F.expr("uuid()").alias("call_id"),
            caller.alias("caller_msisdn"),
            callee.alias("callee_msisdn"),
            F.date_format(call_ts, "yyyy-MM-dd HH:mm:ss").alias("call_start"),
            duration.cast("int").alias("duration_sec"),
            cell_id.alias("cell_id"),
            call_type.alias("call_type"),
            status.alias("status"),
            data_mb.cast("double").alias("data_mb"),
            call_ts.alias("call_timestamp"),
        )
        .withColumn("year", F.date_format(F.col("call_timestamp"), "yyyy"))
        .withColumn("month", F.date_format(F.col("call_timestamp"), "MM"))
        .withColumn("day", F.date_format(F.col("call_timestamp"), "dd"))
    )


def parse_args(argv=None):
    """Parse les options CLI du benchmark."""
    parser = argparse.ArgumentParser(
        description="Benchmark 1M CDR Spark Batch"
    )
    parser.add_argument("--rows", type=int, default=1000000)
    return parser.parse_args(argv)


def run_benchmark(num_rows=1000000):
    """Execute le benchmark de generation et traitement de N CDR."""
    if num_rows < 1:
        raise ValueError("Positive row count required")
    run = uuid.uuid4().hex
    source = BENCHMARK_CDR_PATH + "/" + run
    output = BENCHMARK_OUT_PATH + "/" + run
    print("Benchmark ID: " + run)
    spark = create_spark_session("Benchmark_1M_CDR", enable_hive=False)
    t_start = time.perf_counter()

    raw_df = build_synthetic_cdr_df(spark, num_rows=num_rows)
    (
        raw_df.write.mode("errorifexists")
        .partitionBy("year", "month", "day")
        .parquet(source)
    )
    t_gen = time.perf_counter()

    cdr_df = spark.read.parquet(source).cache()
    try:
        total_read = cdr_df.count()
        if total_read != num_rows:
            raise RuntimeError("Input count mismatch")
        t_read = time.perf_counter()
        cells_df = get_cell_metadata_df(spark)

        kpi_df = compute_daily_kpi(cdr_df, cells_df)
        kpi_df.write.mode("errorifexists").parquet(
            "{}/daily_kpi".format(output)
        )
        t_kpi = time.perf_counter()

        cell_df = compute_cell_performance(cdr_df, cells_df)
        cell_df.write.mode("errorifexists").parquet(
            "{}/cell_performance".format(output)
        )
        t_cell = time.perf_counter()

        top_df = compute_top_clients(cdr_df, cells_df)
        top_df.write.mode("errorifexists").parquet(
            "{}/top_clients".format(output)
        )
        t_end = time.perf_counter()
    finally:
        cdr_df.unpersist()

    batch_elapsed = t_end - t_gen
    total_elapsed = t_end - t_start
    print("=== BENCHMARK {} CDR ===".format(total_read))
    print("Generation Parquet (30j, 500 cellules) : {:.2f} s".format(
        t_gen - t_start
    ))
    print("Lecture + cache : {:.2f} s".format(t_read - t_gen))
    print("job_daily_kpi      : {:.2f} s".format(t_kpi - t_read))
    print("job_cell_analysis  : {:.2f} s".format(t_cell - t_kpi))
    print("job_top_clients    : {:.2f} s".format(t_end - t_cell))
    print("Total traitement Batch : {:.2f} s (seuil CDC < 300 s)".format(
        batch_elapsed
    ))
    print("Total bout-en-bout     : {:.2f} s".format(total_elapsed))

    if num_rows == 1000000:
        if batch_elapsed >= MAX_ALLOWED_SECONDS:
            raise RuntimeError("CDC limit exceeded: {:.3f}s".format(
                batch_elapsed))
        verify_outputs(spark, output, num_rows)
        print("PASS CDC batch 1000000 rows in {:.3f}s".format(batch_elapsed))
    else:
        print("Diagnostic only: expected 1000000 rows for CDC")
    return batch_elapsed


def verify_outputs(spark, output, expected):
    """Read outputs after timing, including all 500 x 30 cells."""
    for folder in ("daily_kpi", "cell_performance"):
        df = spark.read.parquet(output + "/" + folder)
        total = df.groupBy().sum("total_calls").first()[0]
        if total != expected:
            raise RuntimeError("Invalid total for " + folder)
        if folder == "cell_performance":
            pairs = df.select("analysis_date", "cell_id").distinct().count()
            if pairs != 15000:
                raise RuntimeError("Missing cell/day pairs")
        print("Verified {}: {} calls".format(folder, total))
    top = spark.read.parquet(output + "/top_clients")
    weeks = top.groupBy("report_week").count().collect()
    if len(weeks) != 5 or any(w["count"] != 100 for w in weeks):
        raise RuntimeError("Expected five weekly Top 100 reports")
    print("Verified 15000 cell/day pairs and 5 weekly Top 100 reports")


def main():
    """Point d'entree CLI."""
    args = parse_args()
    run_benchmark(num_rows=args.rows)


if __name__ == "__main__":
    main()
