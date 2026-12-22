# -*- coding: utf-8 -*-
from __future__ import print_function

"""Job Spark d'ingestion CDR : Kafka -> nettoyage qualite -> HDFS Parquet.

Conforme au cahier des charges TelecomBDA (sec.4.1, sec.4.2, sec.4.3, sec.5.2).
"""

import argparse
import re
from datetime import datetime

MSISDN_PATTERN = r"^0[67][0-9]{8}$"
MIN_DURATION_SEC = 0
MAX_DURATION_SEC = 14400
MIN_DATA_MB = 0.0
MAX_DATA_MB = 10000.0
VALID_CALL_TYPES = ("VOICE", "DATA", "SMS")
VALID_STATUSES = ("SUCCESS", "FAILED", "DROPPED")

KAFKA_BROKERS = "kafka:9092,kafka2:9092,kafka3:9092"
KAFKA_TOPIC = "cdr-events"
RAW_OUTPUT_PATH = "hdfs://namenode:9000/data/raw/cdr"
REJECTED_OUTPUT_PATH = "hdfs://namenode:9000/data/rejected/cdr"
CHECKPOINT_PATH = "hdfs://namenode:9000/tmp/checkpoints/cdr-ingestion"


def is_valid_cdr_record(record):
    """Valide un dictionnaire CDR selon les regles qualite du CDC (sec.5.2)."""
    if not isinstance(record, dict):
        return False

    required = (
        "call_id",
        "caller_msisdn",
        "callee_msisdn",
        "call_start",
        "duration_sec",
        "cell_id",
        "call_type",
        "status",
        "data_mb",
    )
    if any(record.get(field) is None for field in required):
        return False

    if not re.match(MSISDN_PATTERN, str(record["caller_msisdn"])):
        return False
    if not re.match(MSISDN_PATTERN, str(record["callee_msisdn"])):
        return False

    try:
        duration = int(record["duration_sec"])
        data_mb = float(record["data_mb"])
    except (TypeError, ValueError):
        return False

    if not (MIN_DURATION_SEC <= duration <= MAX_DURATION_SEC):
        return False
    if not (MIN_DATA_MB <= data_mb <= MAX_DATA_MB):
        return False
    if record["call_type"] not in VALID_CALL_TYPES:
        return False
    if record["status"] not in VALID_STATUSES:
        return False

    call_start = str(record["call_start"])
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f"):
        try:
            datetime.strptime(call_start, fmt)
            return True
        except ValueError:
            continue
    return False


def get_cdr_schema():
    """Retourne le schema Spark StructType des CDR (sec.4.1)."""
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


def split_valid_and_rejected(df):
    """Separe les CDR valides des rejets selon les regles qualite."""
    from pyspark.sql.functions import coalesce, col, lit

    valid_cond = (
        col("call_id").isNotNull()
        & col("call_timestamp").isNotNull()
        & col("cell_id").isNotNull()
        & col("caller_msisdn").rlike(MSISDN_PATTERN)
        & col("callee_msisdn").rlike(MSISDN_PATTERN)
        & col("duration_sec").between(MIN_DURATION_SEC, MAX_DURATION_SEC)
        & col("data_mb").between(MIN_DATA_MB, MAX_DATA_MB)
        & col("call_type").isin(list(VALID_CALL_TYPES))
        & col("status").isin(list(VALID_STATUSES))
    )
    is_valid = coalesce(valid_cond, lit(False))
    return df.filter(is_valid), df.filter(~is_valid)


def missing_counts(df):
    """Count null and blank fields before filtering, including bad JSON."""
    from pyspark.sql import functions as F

    fields = ("caller_msisdn", "callee_msisdn", "call_start")
    return df.agg(*[
        F.count(F.when(F.col(k).isNull() | (F.trim(k) == ""), 1)).alias(k)
        for k in fields
    ]).first().asDict()


def process_batch(
    batch_df,
    batch_id,
    raw_path=RAW_OUTPUT_PATH,
    rejected_path=REJECTED_OUTPUT_PATH,
):
    """Ecrit les CDR valides en Parquet partitionne et isole les rejets."""
    batch_df.persist()
    try:
        valid_df, rejected_df = split_valid_and_rejected(batch_df)
        valid_count = valid_df.count()
        rejected_count = rejected_df.count()

        total = valid_count + rejected_count
        if total:
            for field, count in sorted(missing_counts(batch_df).items()):
                print("quality {} missing={}/{} ({:.4f}%) {}".format(
                    field, count, total, 100.0 * count / total,
                    "PASS" if count * 100 < total * 2 else "FAIL"))
        if valid_count > 0:
            (
                valid_df.write.mode("append")
                .partitionBy("year", "month", "day")
                .parquet(raw_path)
            )

        if rejected_count > 0:
            rejected_df.write.mode("append").parquet(rejected_path)

        print(
            "[Batch {}] valides={} | rejetes={}".format(
                batch_id, valid_count, rejected_count
            )
        )
    finally:
        batch_df.unpersist()


def parse_args(argv=None):
    """Analyse les options CLI du job Spark."""
    parser = argparse.ArgumentParser(
        description="Ingestion Kafka -> HDFS Parquet (TelecomBDA)"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Traite les messages disponibles puis s'arrete (mode batch)",
    )
    return parser.parse_args(argv)


def run_ingestion(once=False):
    """Demarre le flux Structured Streaming Kafka vers HDFS."""
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import (
        coalesce,
        col,
        date_format,
        from_json,
        to_timestamp,
    )

    spark = (
        SparkSession.builder.appName("CDR_Ingestion_Job")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.hadoop.dfs.replication", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    ts_col = coalesce(
        to_timestamp(col("call_start"), "yyyy-MM-dd HH:mm:ss"),
        to_timestamp(col("call_start"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"),
    )

    df_parsed = (
        df_stream.select(
            from_json(col("value").cast("string"), get_cdr_schema()).alias(
                "data"
            )
        )
        .select("data.*")
        .withColumn("call_timestamp", ts_col)
        .withColumn("year", date_format(col("call_timestamp"), "yyyy"))
        .withColumn("month", date_format(col("call_timestamp"), "MM"))
        .withColumn("day", date_format(col("call_timestamp"), "dd"))
    )

    writer = (
        df_parsed.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_PATH)
    )
    if once:
        writer = writer.trigger(once=True)

    query = writer.start()
    query.awaitTermination()


def main():
    """Point d'entree CLI."""
    args = parse_args()
    run_ingestion(once=args.once)


if __name__ == "__main__":
    main()
