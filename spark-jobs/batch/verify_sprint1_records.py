"""Cross-check one isolated Kafka load against its Parquet output."""
from collections import Counter
import re
import sys
from pyspark.sql import SparkSession, functions as F


def run(name):
    if not re.fullmatch(r"s1-[0-9]{14}", name):
        raise ValueError("Invalid test identifier")
    spark = SparkSession.builder.appName("S1_Compare").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    root = "hdfs://namenode:9000/tmp/" + name
    try:
        valid = spark.read.parquet(root + "/raw")
        rejected = spark.read.parquet(root + "/rejected")
        day = F.concat_ws("-", "year", F.lpad("month", 2, "0"),
                          F.lpad("day", 2, "0"))
        correct = day.eqNullSafe(F.substring("call_start", 1, 10))
        if valid.filter(~correct).take(1):
            raise ValueError("Incorrect date partition")
        fields = ["call_id", "call_type", "status", "duration_sec", "cell_id",
                  "caller_msisdn", "callee_msisdn", "data_mb", "call_start"]
        output = valid.select(*fields).union(rejected.select(*fields))
        brokers = "kafka:9092,kafka2:9092,kafka3:9092"
        records = (spark.read.format("kafka")
                   .option("kafka.bootstrap.servers", brokers)
                   .option("subscribe", name + "-cdr")
                   .option("startingOffsets", "earliest")
                   .option("endingOffsets", "latest").load())
        source = records.select(F.from_json(
            F.col("value").cast("string"), output.schema
        ).alias("data")).select("data.*").cache()
        if source.count() != 51000:
            raise ValueError("Expected 51000 Kafka messages")
        # This fixed-size audit compares complete rows with their multiplicity.
        if output.count() != 51000:
            raise ValueError("Expected 51000 Parquet rows")
        expected = Counter(source.collect())
        if expected != Counter(output.collect()):
            raise ValueError("Kafka and Parquet differ")
        print("PASS Kafka and Parquet match: 51000 rows x 9 fields, "
              "including multiplicities. Date partitions verified.")
    finally:
        spark.stop()


if __name__ == "__main__":
    run(sys.argv[1])
