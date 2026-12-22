"""Publish the million-row benchmark fixture only to a new audit topic."""
import re
import sys


def main(topic):
    if not re.fullmatch("s2_[a-f0-9]{12}-cdr", topic):
        raise ValueError("Only an isolated audit topic is accepted")
    from pyspark.sql import functions as F
    from batch_utils import create_spark_session
    from benchmark_1m_cdr import build_synthetic_cdr_df
    from job_cdr_ingestion import KAFKA_BROKERS, get_cdr_schema

    spark = create_spark_session("S2_Kafka_fixture", enable_hive=False)
    try:
        fields = get_cdr_schema().fieldNames()
        source = build_synthetic_cdr_df(spark)
        messages = source.select(F.to_json(F.struct(*fields)).alias("value"))
        (messages.write.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA_BROKERS)
         .option("kafka.acks", "all")
         .option("kafka.compression.type", "lz4")
         .option("topic", topic).save())
    finally:
        spark.stop()


if __name__ == "__main__":
    main(sys.argv[1])
