# -*- coding: utf-8 -*-
from __future__ import division, print_function

"""Job Spark Batch : analyse de performance des cellules (CDC BF3, 4.3).

Utilise un broadcast join sur le referentiel des 500 cellules et ecrit les
resultats dans /data/processed/ et la table Hive cell_performance.
"""

import argparse

from batch_utils import (
    PROCESSED_BASE_PATH,
    RAW_CDR_PATH,
    create_spark_session,
    get_cell_metadata_df,
    save_processed_and_hive,
)

CELL_PERF_PARQUET = "{}/cell_performance".format(PROCESSED_BASE_PATH)
CELL_PERF_TABLE = "telecom_bda.cell_performance"


def compute_cell_performance(cdr_df, cells_df):
    """Agrege la charge, le taux d'erreur et le trafic par cellule."""
    from pyspark.sql import functions as F

    enriched = cdr_df.join(
        F.broadcast(cells_df), on="cell_id", how="left"
    ).withColumn(
        "analysis_date", F.date_format(F.col("call_timestamp"), "yyyy-MM-dd")
    )

    agg_df = enriched.groupBy(
        "analysis_date",
        "cell_id",
        F.coalesce(F.col("zone"), F.lit("Inconnue")).alias("zone"),
        F.coalesce(F.col("city"), F.lit("Inconnue")).alias("city"),
        F.coalesce(F.col("latitude"), F.lit(0.0)).alias("latitude"),
        F.coalesce(F.col("longitude"), F.lit(0.0)).alias("longitude"),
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
    )

    err_rate = F.round(
        F.lit(100.0)
        * (F.col("failed_calls") + F.col("dropped_calls"))
        / F.col("total_calls"),
        2,
    )

    with_err = agg_df.withColumn("error_rate_pct", err_rate)
    congestion = (
        F.when(
            (F.col("error_rate_pct") > 15.0) | (F.col("total_calls") > 500),
            F.lit("CRITIQUE"),
        )
        .when(
            (F.col("error_rate_pct") > 8.0) | (F.col("total_calls") > 250),
            F.lit("ELEVE"),
        )
        .otherwise(F.lit("NORMAL"))
    )

    return with_err.select(
        F.col("analysis_date"),
        F.col("cell_id"),
        F.col("zone"),
        F.col("city"),
        F.col("latitude"),
        F.col("longitude"),
        F.col("total_calls"),
        F.col("success_calls"),
        F.col("failed_calls"),
        F.col("dropped_calls"),
        F.col("error_rate_pct"),
        F.col("avg_duration_sec"),
        F.col("total_data_mb"),
        congestion.alias("congestion_level"),
    )


def parse_args(argv=None):
    """Parse les arguments CLI du job."""
    parser = argparse.ArgumentParser(
        description="Job Cell Analysis TelecomBDA"
    )
    parser.add_argument("--input-path", default=RAW_CDR_PATH)
    parser.add_argument("--output-path", default=CELL_PERF_PARQUET)
    parser.add_argument("--no-hive", action="store_true")
    return parser.parse_args(argv)


def run_job(
    input_path=RAW_CDR_PATH,
    output_path=CELL_PERF_PARQUET,
    write_hive=True,
):
    """Execute le job Spark d'analyse des cellules."""
    spark = create_spark_session("Job_Cell_Analysis", enable_hive=write_hive)
    cdr_df = spark.read.parquet(input_path)
    cells_df = get_cell_metadata_df(spark)
    cell_df = compute_cell_performance(cdr_df, cells_df)
    cell_df.persist()
    try:
        save_processed_and_hive(
            cell_df, output_path, CELL_PERF_TABLE, write_hive=write_hive
        )
        row_count = cell_df.count()
        print("[job_cell_analysis] {} cellules analysees.".format(row_count))
        return row_count
    finally:
        cell_df.unpersist()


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
