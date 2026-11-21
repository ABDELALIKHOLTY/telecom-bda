# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, year, month, dayofmonth
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# 1. Initialisation de la SparkSession
spark = SparkSession.builder \
    .appName("CDR_Ingestion_Job") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Définition du schéma des données CDR (conforme au cahier des charges)
schema = StructType([
    StructField("call_id", StringType(), True),
    StructField("caller_msisdn", StringType(), True),
    StructField("callee_msisdn", StringType(), True),
    StructField("call_start", StringType(), True),
    StructField("duration_sec", IntegerType(), True),
    StructField("cell_id", StringType(), True),
    StructField("call_type", StringType(), True),
    StructField("status", StringType(), True),
    StructField("data_mb", DoubleType(), True)
])

# 3. Lecture du flux depuis Kafka (Topic cdr-events)
# Note : On utilise kafka:9092 car on est à l'intérieur du réseau Docker
df_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "cdr-events") \
    .option("startingOffsets", "earliest") \
    .load()

# 4. Transformation des données
# On récupère la colonne 'value' (qui est en binaire), on la convertit en string, puis on applique le schéma JSON
df_parsed = df_stream \
    .select(from_json(col("value").cast("string"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("call_timestamp", to_timestamp(col("call_start"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")) \
    .withColumn("year", year(col("call_timestamp"))) \
    .withColumn("month", month(col("call_timestamp"))) \
    .withColumn("day", dayofmonth(col("call_timestamp")))

# 5. Écriture dans HDFS au format Parquet avec partitionnement
# Exigence Cahier des charges : /data/raw/cdr/year=YYYY/month=MM/day=DD/
query = df_parsed.writeStream \
    .format("parquet") \
    .option("path", "hdfs://namenode:9000/data/raw/cdr") \
    .option("checkpointLocation", "hdfs://namenode:9000/tmp/checkpoints/cdr-ingestion") \
    .partitionBy("year", "month", "day") \
    .outputMode("append") \
    .start()

# Attendre l'exécution en continu
query.awaitTermination()
