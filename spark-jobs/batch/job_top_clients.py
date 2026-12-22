# -*- coding: utf-8 -*-
from __future__ import division, print_function

"""Job Spark Batch : Top 100 clients hebdomadaire DATA et VOICE (CDC BF3, 4.3).

Calcule les consommations et revenus estimes par abonne, classe via Window
et sauvegarde dans /data/processed/ et la table Hive top_clients.
"""

import argparse

from batch_utils import (
    PROCESSED_BASE_PATH,
    RAW_CDR_PATH,
    create_spark_session,
    get_cell_metadata_df,
    save_processed_and_hive,
)

TOP_CLIENTS_PARQUET = "{}/top_clients".format(PROCESSED_BASE_PATH)
TOP_CLIENTS_TABLE = "telecom_bda.top_clients"
TOP_LIMIT = 100


def compute_top_clients(cdr_df, cells_df, top_n=TOP_LIMIT):
    """Retourne le Top N clients par semaine (DATA + VOICE + revenu)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # Accumulate in units of 1/120 MAD so each VOICE second is exact.
    # Round once after aggregation, independently of partition order.
    revenue_expr = (
        F.when(
            F.col("call_type") == "VOICE",
            F.col("duration_sec"),
        )
        .when(
            F.col("call_type") == "DATA",
            F.col("data_mb").cast("decimal(18,8)") * 24 / 10,
        )
        .otherwise(F.lit(18))
    )

    # Thursday determines the ISO week-year, including New Year.
    monday = F.to_date(F.date_trunc("week", F.col("call_timestamp")))
    enriched = (
        cdr_df.join(
            F.broadcast(cells_df.select("cell_id", "zone")),
            on="cell_id",
            how="left",
        )
        .withColumn(
            "report_week",
            F.concat(
                F.year(F.date_add(monday, 3)),
                F.lit("-W"),
                F.lpad(
                    F.weekofyear(F.col("call_timestamp")).cast("string"),
                    2,
                    "0",
                ),
            ),
        )
        .withColumn("zone", F.coalesce(F.col("zone"), F.lit("Inconnue")))
        .withColumn(
            "revenue_units",
            F.when(F.col("status") == "SUCCESS", revenue_expr)
            .otherwise(0).cast("decimal(24,8)"),
        )
        .withColumn("_zone_calls", F.count("*").over(
            Window.partitionBy("report_week", "caller_msisdn", "zone")
        ))
    )

    agg_df = enriched.groupBy("report_week", "caller_msisdn").agg(
        F.max(F.struct("_zone_calls", "zone")).getField("zone").alias(
            "primary_zone"
        ),
        F.count("*").alias("total_calls"),
        F.sum("duration_sec").alias("total_duration_sec"),
        F.round(F.sum("data_mb"), 2).alias("total_data_mb"),
        F.round(F.sum("revenue_units") / 120, 2).cast("double").alias(
            "estimated_revenue_mad"
        ),
        F.sum(F.when(F.col("call_type") == "VOICE", 1).otherwise(0)).alias(
            "_voice_cnt"
        ),
        F.sum(F.when(F.col("call_type") == "DATA", 1).otherwise(0)).alias(
            "_data_cnt"
        ),
        F.sum(F.when(F.col("call_type") == "SMS", 1).otherwise(0)).alias(
            "_sms_cnt"
        ),
    )

    dominant_col = (
        F.when(
            (F.col("_data_cnt") >= F.col("_voice_cnt"))
            & (F.col("_data_cnt") >= F.col("_sms_cnt")),
            F.lit("DATA"),
        )
        .when(F.col("_voice_cnt") >= F.col("_sms_cnt"), F.lit("VOICE"))
        .otherwise(F.lit("SMS"))
    )

    rank_win = Window.partitionBy("report_week").orderBy(
        F.col("total_data_mb").desc(),
        F.col("total_duration_sec").desc(),
        F.col("estimated_revenue_mad").desc(),
        F.col("caller_msisdn").asc(),
    )

    ranked = (
        agg_df.withColumn("rank_global", F.row_number().over(rank_win))
        .withColumn("dominant_call_type", dominant_col)
        .filter(F.col("rank_global") <= top_n)
    )

    return ranked.select(
        F.col("report_week"),
        F.col("rank_global"),
        F.col("caller_msisdn"),
        F.col("primary_zone"),
        F.col("total_calls"),
        F.col("total_duration_sec"),
        F.col("total_data_mb"),
        F.col("estimated_revenue_mad"),
        F.col("dominant_call_type"),
    )


def parse_args(argv=None):
    """Parse les arguments CLI du job."""
    parser = argparse.ArgumentParser(description="Job Top Clients TelecomBDA")
    parser.add_argument("--input-path", default=RAW_CDR_PATH)
    parser.add_argument("--output-path", default=TOP_CLIENTS_PARQUET)
    parser.add_argument("--top-n", type=int, default=TOP_LIMIT)
    parser.add_argument("--no-hive", action="store_true")
    return parser.parse_args(argv)


def run_job(
    input_path=RAW_CDR_PATH,
    output_path=TOP_CLIENTS_PARQUET,
    top_n=TOP_LIMIT,
    write_hive=True,
):
    """Execute le job Spark du Top N clients."""
    spark = create_spark_session("Job_Top_Clients", enable_hive=write_hive)
    cdr_df = spark.read.parquet(input_path)
    cells_df = get_cell_metadata_df(spark)
    top_df = compute_top_clients(cdr_df, cells_df, top_n=top_n)
    top_df.persist()
    try:
        save_processed_and_hive(
            top_df, output_path, TOP_CLIENTS_TABLE, write_hive=write_hive
        )
        row_count = top_df.count()
        print("[job_top_clients] {} clients ecrits.".format(row_count))
        return row_count
    finally:
        top_df.unpersist()


def main():
    """Point d'entree CLI."""
    args = parse_args()
    run_job(
        input_path=args.input_path,
        output_path=args.output_path,
        top_n=args.top_n,
        write_hive=not args.no_hive,
    )


if __name__ == "__main__":
    main()
