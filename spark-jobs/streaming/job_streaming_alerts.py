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
    "hdfs://namenode:9000/data/processed/streaming_alerts_v3"
)
CHECKPOINT_PATH = (
    "hdfs://namenode:9000/data/checkpoints/streaming_alerts_v3"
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


def stateful_alerts(events, cells, config):
    """Sliding event-time windows with a single checkpointed state store.

    Keep the first window ending after the latest event per key. This
    prevents a single burst emitting six equivalent overload alarms.
    """
    from pyspark.sql import functions as F

    c = F.col
    base = events.join(
        F.broadcast(cells.select("cell_id", "zone")), "cell_id", "left"
    ).fillna({"zone": "Inconnue"})
    stamp = c("call_timestamp").cast("long")
    long_call = c("duration_sec") >= config["latency_sec"]
    kinds = F.array(
        F.lit("CELL_OVERLOAD"), F.lit("HIGH_FAILURE_RATE"),
        F.when(c("call_type") == "DATA", "DATA_SPIKE"),
        F.when(long_call, "HIGH_LATENCY"),
    )
    # SQL expressions avoid Python UDF serialization on the event path.
    kind = c("alert_type")
    data = kind == "DATA_SPIKE"
    overload = kind == "CELL_OVERLOAD"
    failure = kind == "HIGH_FAILURE_RATE"
    seconds = (F.when(overload, 60).when(failure, 300)
               .when(data, 3600).otherwise(1))
    # Epoch-aligned half-open intervals, including across hour boundaries.
    step = (F.when(overload, 10).when(failure, 60)
            .when(data, 300).otherwise(1))
    last = F.floor(stamp / step) * step
    starts = F.sequence(last - seconds + step, last, step.cast("long"))
    rows = (base.withColumn("alert_type", F.explode(kinds))
            .filter(kind.isNotNull())
            .withColumn("scope", F.when(data, "ZONE_WIDE")
                        .otherwise(c("cell_id")))
            .withColumn("bucket", F.explode(starts))
            .withColumn("window_start", c("bucket").cast("timestamp"))
            .withWatermark("window_start", "3610 seconds")
            .withColumn("event", F.when(kind == "HIGH_LATENCY", c("call_id"))
                        .otherwise(F.lit(""))))
    agg = rows.groupBy(
        "window_start",
        "alert_type", "zone", "scope", "bucket", "event",
    ).agg(
        F.max(stamp).alias("latest"), F.count("*").alias("n"),
        F.sum(F.when(c("status") == "FAILED", 1).otherwise(0)).alias("bad"),
        F.sum("data_mb").alias("mb"), F.max("duration_sec").alias("duration"),
    )
    metric = (F.when(overload, c("n")).when(failure, 100.0*c("bad")/c("n"))
              .when(data, c("mb")).otherwise(c("duration")))
    threshold = (F.when(overload, config["overload_threshold"])
                 .when(failure, config["failure_rate_pct"])
                 .when(data, config["data_spike_mb"])
                 .otherwise(config["latency_sec"]))
    above = ((metric > threshold) | (kind == "HIGH_LATENCY"))
    keep = above & (~failure | (c("n") >= config["min_calls"]))
    # Only emit the rolling interval anchored at the last observed step.
    keep = keep & (c("latest") >= c("bucket") + seconds - step)
    key = F.concat_ws("|", kind, "zone", "scope", "bucket", "event")
    return agg.filter(keep).select(
        F.sha2(key, 256).alias("alert_id"),
        F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss")
        .alias("detected_at"),
        kind, c("scope").alias("cell_id"), "zone",
        F.when(overload | data, "ALERTE ROUGE").otherwise("ALERTE")
        .alias("severity"),
        F.round(metric.cast("double"), 2).alias("metric_value"),
        threshold.cast("double").alias("threshold"),
        F.concat_ws(" ", kind, "scope", "zone", F.from_unixtime(c("bucket")))
        .alias("description"),
    )


def publish(alerts, batch_id):
    """Emit updates with stable Kafka keys and replay-safe Parquet paths."""
    from pyspark.sql import functions as F

    started = time.monotonic()
    alerts.persist()
    try:
        count = alerts.count()  # Consume every partition of the state store.
        if count:
            out = alerts.withColumn(
                "processing_latency_ms",
                F.lit(round((time.monotonic() - started) * 1000, 2)),
            )
            (out.selectExpr("alert_id AS key", "to_json(struct(*)) AS value")
             .write.format("kafka")
             .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
             .option("topic", TOPIC_ALERTS).option("kafka.acks", "all")
             .save())
            path = ALERTS_PARQUET_PATH + "/batch_id=" + str(batch_id)
            out.write.mode("overwrite").parquet(path)
        print("[Streaming Batch {}] alertes={} elapsed_ms={:.0f}".format(
            batch_id, count, (time.monotonic() - started)*1000), flush=True)
        return count
    finally:
        alerts.unpersist()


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
        default=1,
        help="Intervalle micro-batch en secondes (< 5s, defaut: 1)",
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

    spark = create_spark_session(
        "Streaming_Network_Alerts", enable_hive=False, shuffle_partitions=2
    )
    # No empty state batches between traffic bursts. Watermark cleanup
    # resumes with the next data batch.
    spark.conf.set("spark.sql.streaming.noDataMicroBatches.enabled", "false")
    # Only the two trusted, generated reference columns are needed.
    # VALUES creates a JVM LocalRelation without launching Python workers.
    pairs = ["('{}','{}')".format(cell, zone)
             for cell, zone, *_ in build_cell_metadata_rows(500)]
    cells_df = spark.sql("SELECT * FROM VALUES " + ",".join(pairs)
                         + " AS cells(cell_id, zone)")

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
        .option("failOnDataLoss", "true")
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
            ),
        )
        .filter(F.col("call_timestamp").isNotNull())
    )

    updates = stateful_alerts(parsed_stream, cells_df, config)
    writer = (updates.writeStream.outputMode("update")
              .option("checkpointLocation", CHECKPOINT_PATH)
              .foreachBatch(publish))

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
