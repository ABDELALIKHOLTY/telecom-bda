# -*- coding: utf-8 -*-
from __future__ import division, print_function

"""Job Spark Structured Streaming : detection d'anomalies reseau < 5s.

Consomme le topic Kafka 'cdr-events', detecte les 4 anomalies du CDC 4.4 :
1. Surcharge cellule (> 500 appels/minute -> ALERTE ROUGE)
2. Taux d'echec anormal (> 15% FAILED sur fenetre 5 min -> ALERTE)
3. Pic consommation DATA (> 1 TB/heure sur une zone -> ALERTE ROUGE)
4. Latence reseau / timeout (duree anormalement elevee -> ALERTE)
Publie les alertes vers Kafka 'network-alerts' et HDFS Parquet.
"""

import argparse
import os
import sys
import time

BATCH_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "batch"
)
if BATCH_DIR not in sys.path:
    sys.path.insert(0, BATCH_DIR)

from batch_utils import (  # noqa: E402
    build_cell_metadata_rows,
    create_spark_session,
)

KAFKA_BOOTSTRAP = "kafka:9092,kafka2:9092,kafka3:9092"
TOPIC_CDR = "cdr-events"
TOPIC_ALERTS = "network-alerts"
ALERTS_PARQUET_PATH = (
    "hdfs://namenode:9000/data/processed/streaming_alerts"
)
CHECKPOINT_PATH = (
    "hdfs://namenode:9000/data/checkpoints/streaming_alerts"
)

CELL_OVERLOAD_THRESHOLD = 500
FAILURE_RATE_THRESHOLD_PCT = 15.0
MIN_CALLS_FOR_FAILURE_RATE = 10
DATA_SPIKE_THRESHOLD_MB = 1048576.0  # 1 TB = 1024 * 1024 MB
HIGH_LATENCY_THRESHOLD_SEC = 10800   # 3 heures


def get_cdr_schema():
    """Retourne le schema StructType des 9 champs CDR (CDC 4.1)."""
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    return StructType([
        StructField("call_id", StringType(), True),
        StructField("caller_msisdn", StringType(), True),
        StructField("callee_msisdn", StringType(), True),
        StructField("call_start", StringType(), True),
        StructField("duration_sec", IntegerType(), True),
        StructField("cell_id", StringType(), True),
        StructField("call_type", StringType(), True),
        StructField("status", StringType(), True),
        StructField("data_mb", DoubleType(), True),
    ])


def _format_alert_df(
    df,
    alert_type,
    severity,
    threshold_val,
    metric_col,
    cell_expr,
    zone_expr,
    desc_expr,
):
    """Normalise un DataFrame d'anomalies vers le schema unifie d'alertes."""
    from pyspark.sql import functions as F

    return df.select(
        F.expr("uuid()").alias("alert_id"),
        F.date_format(
            F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"
        ).alias("detected_at"),
        F.lit(alert_type).alias("alert_type"),
        cell_expr.alias("cell_id"),
        zone_expr.alias("zone"),
        F.lit(severity).alias("severity"),
        F.round(metric_col.cast("double"), 2).alias("metric_value"),
        F.lit(float(threshold_val)).alias("threshold"),
        desc_expr.alias("description"),
    )


def detect_cell_overload(enriched_df, threshold=CELL_OVERLOAD_THRESHOLD):
    """Anomalie 1 : > 500 appels/minute sur une cellule -> ALERTE ROUGE."""
    from pyspark.sql import functions as F

    agg = (
        enriched_df.groupBy(
            F.window("call_timestamp", "1 minute").alias("win"),
            "cell_id",
            "zone",
        )
        .agg(F.count("*").alias("call_count"))
        .filter(F.col("call_count") > threshold)
    )
    return _format_alert_df(
        agg,
        alert_type="CELL_OVERLOAD",
        severity="ALERTE ROUGE",
        threshold_val=threshold,
        metric_col=F.col("call_count"),
        cell_expr=F.col("cell_id"),
        zone_expr=F.col("zone"),
        desc_expr=F.concat(
            F.lit("Surcharge cellule "),
            F.col("cell_id"),
            F.lit(" : "),
            F.col("call_count"),
            F.lit(" appels/min"),
        ),
    )


def detect_high_failure_rate(
    enriched_df,
    threshold_pct=FAILURE_RATE_THRESHOLD_PCT,
    min_calls=MIN_CALLS_FOR_FAILURE_RATE,
):
    """Anomalie 2 : > 15% d'appels FAILED sur fenetre de 5 min -> ALERTE."""
    from pyspark.sql import functions as F

    agg = (
        enriched_df.groupBy(
            F.window("call_timestamp", "5 minutes").alias("win"),
            "cell_id",
            "zone",
        )
        .agg(
            F.count("*").alias("total_calls"),
            F.sum(
                F.when(F.col("status") == "FAILED", 1).otherwise(0)
            ).alias("failed_calls"),
        )
        .filter(F.col("total_calls") >= min_calls)
        .withColumn(
            "failure_rate_pct",
            (F.col("failed_calls") * 100.0) / F.col("total_calls"),
        )
        .filter(F.col("failure_rate_pct") > threshold_pct)
    )
    return _format_alert_df(
        agg,
        alert_type="HIGH_FAILURE_RATE",
        severity="ALERTE",
        threshold_val=threshold_pct,
        metric_col=F.col("failure_rate_pct"),
        cell_expr=F.col("cell_id"),
        zone_expr=F.col("zone"),
        desc_expr=F.concat(
            F.lit("Taux d'echec eleve sur "),
            F.col("cell_id"),
            F.lit(" : "),
            F.round(F.col("failure_rate_pct"), 2),
            F.lit("%"),
        ),
    )


def detect_data_spike(enriched_df, threshold_mb=DATA_SPIKE_THRESHOLD_MB):
    """Anomalie 3 : > 1 TB/heure sur une zone -> ALERTE ROUGE."""
    from pyspark.sql import functions as F

    agg = (
        enriched_df.filter(F.col("call_type") == "DATA")
        .groupBy(F.window("call_timestamp", "1 hour").alias("win"), "zone")
        .agg(F.sum("data_mb").alias("total_data_mb"))
        .filter(F.col("total_data_mb") > threshold_mb)
    )
    return _format_alert_df(
        agg,
        alert_type="DATA_SPIKE",
        severity="ALERTE ROUGE",
        threshold_val=threshold_mb,
        metric_col=F.col("total_data_mb"),
        cell_expr=F.lit("ZONE_WIDE"),
        zone_expr=F.col("zone"),
        desc_expr=F.concat(
            F.lit("Pic DATA sur zone "),
            F.col("zone"),
            F.lit(" : "),
            F.round(F.col("total_data_mb") / 1024.0, 2),
            F.lit(" GB/h"),
        ),
    )


def detect_high_latency(
    enriched_df, threshold_sec=HIGH_LATENCY_THRESHOLD_SEC
):
    """Anomalie 4 : duree d'appel anormalement elevee / timeout -> ALERTE."""
    from pyspark.sql import functions as F

    anomalies = enriched_df.filter(
        F.col("duration_sec") >= threshold_sec
    )
    return _format_alert_df(
        anomalies,
        alert_type="HIGH_LATENCY",
        severity="ALERTE",
        threshold_val=threshold_sec,
        metric_col=F.col("duration_sec"),
        cell_expr=F.col("cell_id"),
        zone_expr=F.col("zone"),
        desc_expr=F.concat(
            F.lit("Latence/timeout sur "),
            F.col("cell_id"),
            F.lit(" : "),
            F.col("duration_sec"),
            F.lit(" s"),
        ),
    )


def detect_all_anomalies(enriched_df, config):
    """Combine les 4 detecteurs CDC en un DataFrame d'alertes unifie."""
    a1 = detect_cell_overload(enriched_df, config["overload_threshold"])
    a2 = detect_high_failure_rate(
        enriched_df, config["failure_rate_pct"], config["min_calls"]
    )
    a3 = detect_data_spike(enriched_df, config["data_spike_mb"])
    a4 = detect_high_latency(enriched_df, config["latency_sec"])
    return a1.unionByName(a2).unionByName(a3).unionByName(a4)


def process_microbatch(
    batch_df,
    batch_id,
    cells_df,
    config,
    kafka_bootstrap=KAFKA_BOOTSTRAP,
    alerts_topic=TOPIC_ALERTS,
    parquet_path=ALERTS_PARQUET_PATH,
):
    """Traite un micro-batch CDR et publie les alertes vers Kafka et HDFS."""
    from pyspark.sql import functions as F

    start_time = time.time()
    cdr_count = batch_df.count()
    if cdr_count == 0:
        return 0

    enriched = batch_df.join(
        F.broadcast(cells_df.select("cell_id", "zone")),
        on="cell_id",
        how="left",
    ).withColumn("zone", F.coalesce(F.col("zone"), F.lit("Inconnue")))

    enriched.cache()
    alerts_df = detect_all_anomalies(enriched, config)
    alert_count = alerts_df.count()

    if alert_count > 0:
        latency_ms = round((time.time() - start_time) * 1000.0, 2)
        out_df = alerts_df.withColumn(
            "processing_latency_ms", F.lit(latency_ms)
        )
        kafka_out = out_df.select(
            F.col("alert_id").cast("string").alias("key"),
            F.to_json(F.struct("*")).alias("value"),
        )
        (
            kafka_out.write.format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap)
            .option("topic", alerts_topic)
            .save()
        )
        out_df.write.mode("append").parquet(parquet_path)

    enriched.unpersist()
    total_ms = round((time.time() - start_time) * 1000.0, 2)
    print(
        "[Streaming Batch {}] cdrs={} | alertes={} | latence={} ms".format(
            batch_id, cdr_count, alert_count, total_ms
        )
    )
    return alert_count


def parse_args():
    """Parse les arguments CLI du pipeline Structured Streaming."""
    parser = argparse.ArgumentParser(
        description="Spark Structured Streaming Alerting TelecomBDA"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Traite les messages disponibles puis s'arrete",
    )
    parser.add_argument(
        "--trigger-seconds",
        type=int,
        default=2,
        help="Intervalle micro-batch en secondes (< 5s, defaut: 2)",
    )
    parser.add_argument(
        "--starting-offsets",
        default="latest",
        help="Offset initial Kafka (earliest ou latest)",
    )
    parser.add_argument(
        "--overload-threshold",
        type=int,
        default=CELL_OVERLOAD_THRESHOLD,
        help="Seuil surcharge cellule appels/min (defaut: 500)",
    )
    parser.add_argument(
        "--failure-rate",
        type=float,
        default=FAILURE_RATE_THRESHOLD_PCT,
        help="Seuil taux d'echec FAILED %% (defaut: 15.0)",
    )
    parser.add_argument(
        "--min-calls",
        type=int,
        default=MIN_CALLS_FOR_FAILURE_RATE,
        help="Nb min d'appels pour calcul taux echec (defaut: 10)",
    )
    parser.add_argument(
        "--data-spike-mb",
        type=float,
        default=DATA_SPIKE_THRESHOLD_MB,
        help="Seuil pic DATA MB/heure (defaut: 1048576 = 1 TB)",
    )
    parser.add_argument(
        "--latency-sec",
        type=int,
        default=HIGH_LATENCY_THRESHOLD_SEC,
        help="Seuil latence/timeout en secondes (defaut: 10800)",
    )
    return parser.parse_args()


def run_streaming(args):
    """Demarre le flux Spark Structured Streaming depuis Kafka cdr-events."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        DoubleType,
        StringType,
        StructField,
        StructType,
    )

    spark = create_spark_session(
        "Streaming_Network_Alerts", enable_hive=False, shuffle_partitions=4
    )
    cell_rows = build_cell_metadata_rows(500)
    cell_schema = StructType([
        StructField("cell_id", StringType(), False),
        StructField("zone", StringType(), False),
        StructField("city", StringType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
    ])
    cells_df = spark.createDataFrame(cell_rows, schema=cell_schema).cache()

    config = {
        "overload_threshold": args.overload_threshold,
        "failure_rate_pct": args.failure_rate,
        "min_calls": args.min_calls,
        "data_spike_mb": args.data_spike_mb,
        "latency_sec": args.latency_sec,
    }

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_CDR)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_stream = (
        raw_stream.select(
            F.from_json(
                F.col("value").cast("string"), get_cdr_schema()
            ).alias("data")
        )
        .select("data.*")
        .filter(F.col("call_id").isNotNull() & F.col("cell_id").isNotNull())
        .withColumn(
            "call_timestamp",
            F.coalesce(
                F.to_timestamp(F.col("call_start"), "yyyy-MM-dd HH:mm:ss"),
                F.to_timestamp(F.col("call_start")),
                F.current_timestamp(),
            ),
        )
        .withWatermark("call_timestamp", "10 seconds")
    )

    writer = parsed_stream.writeStream.option(
        "checkpointLocation", CHECKPOINT_PATH
    ).foreachBatch(
        lambda df, bid: process_microbatch(df, bid, cells_df, config)
    )

    if args.once:
        query = writer.trigger(once=True).start()
    else:
        query = writer.trigger(
            processingTime="{} seconds".format(args.trigger_seconds)
        ).start()

    query.awaitTermination()


def main():
    """Point d'entree CLI."""
    args = parse_args()
    run_streaming(args)


if __name__ == "__main__":
    main()
