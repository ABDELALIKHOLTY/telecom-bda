# -*- coding: utf-8 -*-
from __future__ import division, print_function

"""Benchmark Spark Batch sur 1 million de CDR (CDC 2.4, 5.1, 7.2).

Genere 1 000 000 de CDR sur 500 cellules et 30 jours, puis mesure le temps
total des jobs agrégés pour valider le critere < 5 minutes (300 s).
"""

import argparse
import time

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
    day_offset = (F.col("id") % F.lit(30)) * F.lit(86400)
    sec_offset = F.col("id") % F.lit(86400)
    call_ts = F.from_unixtime(ts_base + day_offset + sec_offset).cast(
        "timestamp"
    )

    call_type = (
        F.when((F.col("id") % 3) == 0, F.lit("VOICE"))
        .when((F.col("id") % 3) == 1, F.lit("DATA"))
        .otherwise(F.lit("SMS"))
    )
    status = (
        F.when((F.col("id") % 20) == 0, F.lit("DROPPED"))
        .when((F.col("id") % 10) == 0, F.lit("FAILED"))
        .otherwise(F.lit("SUCCESS"))
    )
    cell_num = (F.col("id") % F.lit(500)) + F.lit(1)
    cell_id = F.format_string("CELL_MEK_%03d", cell_num)
    caller = F.format_string("06%08d", F.col("id") % F.lit(25000))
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
            F.col("id").cast("string").alias("call_id"),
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
    spark = create_spark_session("Benchmark_1M_CDR", enable_hive=False)
    t_start = time.time()

    raw_df = build_synthetic_cdr_df(spark, num_rows=num_rows)
    (
        raw_df.write.mode("overwrite")
        .partitionBy("year", "month", "day")
        .parquet(BENCHMARK_CDR_PATH)
    )
    t_gen = time.time()

    cdr_df = spark.read.parquet(BENCHMARK_CDR_PATH).cache()
    try:
        total_read = cdr_df.count()
        cells_df = get_cell_metadata_df(spark)

        kpi_df = compute_daily_kpi(cdr_df, cells_df)
        kpi_df.write.mode("overwrite").parquet(
            "{}/daily_kpi".format(BENCHMARK_OUT_PATH)
        )
        t_kpi = time.time()

        cell_df = compute_cell_performance(cdr_df, cells_df)
        cell_df.write.mode("overwrite").parquet(
            "{}/cell_performance".format(BENCHMARK_OUT_PATH)
        )
        t_cell = time.time()

        top_df = compute_top_clients(cdr_df, cells_df)
        top_df.write.mode("overwrite").parquet(
            "{}/top_clients".format(BENCHMARK_OUT_PATH)
        )
        t_end = time.time()
    finally:
        cdr_df.unpersist()

    batch_elapsed = t_end - t_gen
    total_elapsed = t_end - t_start
    print("=== BENCHMARK {} CDR ===".format(total_read))
    print("Generation Parquet (30j, 500 cellules) : {:.2f} s".format(
        t_gen - t_start
    ))
    print("job_daily_kpi      : {:.2f} s".format(t_kpi - t_gen))
    print("job_cell_analysis  : {:.2f} s".format(t_cell - t_kpi))
    print("job_top_clients    : {:.2f} s".format(t_end - t_cell))
    print("Total traitement Batch : {:.2f} s (seuil CDC < 300 s)".format(
        batch_elapsed
    ))
    print("Total bout-en-bout     : {:.2f} s".format(total_elapsed))

    if total_elapsed >= MAX_ALLOWED_SECONDS:
        raise RuntimeError(
            "Benchmark trop lent : {:.2f}s >= 300s".format(total_elapsed)
        )
    return total_elapsed


def main():
    """Point d'entree CLI."""
    args = parse_args()
    run_benchmark(num_rows=args.rows)


if __name__ == "__main__":
    main()
