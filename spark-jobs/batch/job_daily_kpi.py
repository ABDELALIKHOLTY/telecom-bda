# -*- coding: utf-8 -*-
from __future__ import division, print_function

"""Job Spark Batch : calcul des KPIs reseau journaliers (CDC BF3, 4.3).

Lit les CDR bruts HDFS, enrichit la zone par broadcast join, met en cache
le jeu de donnees et ecrit dans /data/processed/ et Hive cdr_daily_kpi.
"""

import argparse

from batch_utils import (
    PROCESSED_BASE_PATH,
    RAW_CDR_PATH,
    create_spark_session,
    get_cell_metadata_df,
    save_processed_and_hive,
)

DAILY_KPI_PARQUET = "{}/daily_kpi".format(PROCESSED_BASE_PATH)
DAILY_KPI_TABLE = "telecom_bda.cdr_daily_kpi"


def compute_daily_kpi(cdr_df, cells_df):
    """Calcule les KPIs reseau par date, heure, type et zone."""
    from pyspark.sql import functions as F

    enriched = (
        cdr_df.join(
            F.broadcast(cells_df.select("cell_id", "zone")),
            on="cell_id",
            how="left",
        )
        .withColumn(
            "kpi_date",
            F.date_format(F.col("call_timestamp"), "yyyy-MM-dd"),
        )
        .withColumn("call_hour", F.hour(F.col("call_timestamp")))
        .withColumn("zone", F.coalesce(F.col("zone"), F.lit("Inconnue")))
    )

    agg_df = enriched.groupBy(
        "kpi_date", "call_hour", "call_type", "zone"
    ).agg(
        F.count("*").alias("total_calls"),
        F.sum(F.when(F.col("status") == "SUCCESS", 1).otherwise(0)).alias(
            "success_calls"
        ),
        F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias(
            "failed_calls"
        ),
        F.sum(F.when(F.col("status") == "DROPPED", 1).otherwise(0)).alias(
            "dropped_calls"
        ),
        F.round(F.avg("duration_sec"), 2).alias("avg_duration_sec"),
        F.round(F.sum("data_mb"), 2).alias("total_data_mb"),
        F.round(F.avg("data_mb"), 2).alias("avg_data_mb"),
    )

    return agg_df.select(
        F.col("kpi_date"),
        F.col("call_hour"),
        F.col("call_type"),
        F.col("zone"),
        F.col("total_calls"),
        F.col("success_calls"),
        F.col("failed_calls"),
        F.col("dropped_calls"),
        F.round(
            F.lit(100.0) * F.col("dropped_calls") / F.col("total_calls"), 2
        ).alias("drop_rate_pct"),
        F.round(
            F.lit(100.0) * F.col("failed_calls") / F.col("total_calls"), 2
        ).alias("failure_rate_pct"),
        F.col("avg_duration_sec"),
        F.col("total_data_mb"),
        F.col("avg_data_mb"),
    )


def parse_args(argv=None):
    """Parse les arguments CLI du job."""
    parser = argparse.ArgumentParser(description="Job Daily KPI TelecomBDA")
    parser.add_argument("--input-path", default=RAW_CDR_PATH)
    parser.add_argument("--output-path", default=DAILY_KPI_PARQUET)
    parser.add_argument("--no-hive", action="store_true")
    return parser.parse_args(argv)


def run_job(
    input_path=RAW_CDR_PATH,
    output_path=DAILY_KPI_PARQUET,
    write_hive=True,
):
    """Execute le job Spark de calcul des KPIs journaliers."""
    spark = create_spark_session("Job_Daily_KPI", enable_hive=write_hive)
    cdr_df = spark.read.parquet(input_path)
    cells_df = get_cell_metadata_df(spark)
    kpi_df = compute_daily_kpi(cdr_df, cells_df)
    kpi_df.persist()
    try:
        save_processed_and_hive(
            kpi_df, output_path, DAILY_KPI_TABLE, write_hive=write_hive
        )
        row_count = kpi_df.count()
        print("[job_daily_kpi] {} lignes KPI ecrites.".format(row_count))
        return row_count
    finally:
        kpi_df.unpersist()


def main():
    """Point d'entree CLI."""
    args = parse_args()
    run_job(
        input_path=args.input_path,
        output_path=args.output_path,
        write_hive=not args.no_hive,
    )


if __name__ == "__main__":
    main()
