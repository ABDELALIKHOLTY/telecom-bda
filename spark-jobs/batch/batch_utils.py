# -*- coding: utf-8 -*-
from __future__ import division, print_function

"""Utilitaires partages pour les jobs Batch PySpark TelecomBDA (CDC BF3, 4.3).

Python 3.10 et PySpark 3.5.5 dans les conteneurs Docker.
"""

RAW_CDR_PATH = "hdfs://namenode:9000/data/raw/cdr"
CELL_METADATA_PATH = "hdfs://namenode:9000/data/raw/cell_metadata"
PROCESSED_BASE_PATH = "hdfs://namenode:9000/data/processed/cdr_aggregated"
HIVE_WAREHOUSE_DIR = "hdfs://namenode:9000/user/hive/warehouse"
HIVE_METASTORE_URI = "thrift://hive-metastore:9083"

ZONES_CONFIG = (
    ("Meknes-Centre", "Meknes", 33.8935, -5.5473),
    ("Meknes-Hamria", "Meknes", 33.8992, -5.5318),
    ("Fes-Nord", "Fes", 34.0331, -5.0003),
    ("Fes-Sud", "Fes", 33.9985, -4.9850),
    ("Rabat-Agdal", "Rabat", 34.0008, -6.8498),
    ("Casablanca-Anfa", "Casablanca", 33.5883, -7.6114),
)


def create_spark_session(app_name, enable_hive=True, shuffle_partitions=8):
    """Cree et configure une SparkSession connectee a HDFS et Hive."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.hadoop.dfs.replication", "2")
        .config("spark.sql.warehouse.dir", HIVE_WAREHOUSE_DIR)
    )
    if enable_hive:
        builder = builder.config(
            "hive.metastore.uris", HIVE_METASTORE_URI
        ).enableHiveSupport()

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def build_cell_metadata_rows(num_cells=500):
    """Genere le referentiel deterministe des 500 cellules (CDC 5.1)."""
    rows = []
    num_zones = len(ZONES_CONFIG)
    for idx in range(1, num_cells + 1):
        zone, city, base_lat, base_lon = ZONES_CONFIG[(idx - 1) % num_zones]
        lat_offset = ((idx % 17) - 8) * 0.004
        lon_offset = ((idx % 13) - 6) * 0.004
        rows.append((
            "CELL_MEK_{:03d}".format(idx),
            zone,
            city,
            round(base_lat + lat_offset, 5),
            round(base_lon + lon_offset, 5),
        ))
    return rows


def get_cell_metadata_df(spark, num_cells=500):
    """Retourne le DataFrame Spark du referentiel des cellules."""
    from pyspark.sql.types import (
        DoubleType,
        StringType,
        StructField,
        StructType,
    )

    schema = StructType([
        StructField("cell_id", StringType(), False),
        StructField("zone", StringType(), False),
        StructField("city", StringType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
    ])
    return spark.createDataFrame(build_cell_metadata_rows(num_cells), schema)


def classify_congestion(error_rate_pct, total_calls):
    """Classe le niveau de congestion d'une cellule reseau."""
    if error_rate_pct > 15.0 or total_calls > 500:
        return "CRITIQUE"
    if error_rate_pct > 8.0 or total_calls > 250:
        return "ELEVE"
    return "NORMAL"


def classify_churn_risk(churn_probability, threshold=0.31):
    """Classe un client selon sa probabilite de churn."""
    if churn_probability <= threshold:
        return "LOW"
    if churn_probability >= 0.70:
        return "HIGH"
    return "MEDIUM"


def score_and_risk(scored_df):
    """Apply the loaded classifier decision before splitting priorities."""
    from pyspark.sql import functions as F

    # Keep the raw probability. Rounding belongs in the dashboard only.
    # Spark 3.5 exposes the VectorUDT as a struct without pandas or a UDF.
    vector = F.unwrap_udt(F.col("probability"))
    values = vector.getField("values")
    indices = vector.getField("indices")
    sparse = F.map_from_arrays(indices, values)
    score = F.when(indices.isNull(), values[1]).otherwise(
        F.coalesce(sparse[1], F.lit(0.0))
    )
    with_prob = scored_df.withColumn("churn_probability", score)
    # The saved classifier owns the decision threshold, including ties.
    risk_expr = (
        F.when(F.col("prediction") == 0, F.lit("LOW"))
        .when(F.col("churn_probability") >= 0.70, F.lit("HIGH"))
        .otherwise(F.lit("MEDIUM"))
    )

    return with_prob, risk_expr


def save_processed_and_hive(
    df, parquet_path, hive_table, write_hive=True
):
    """Ecrit les resultats en Parquet HDFS et peuple la table Hive cible."""
    df.write.mode("overwrite").parquet(parquet_path)
    if write_hive:
        df.write.mode("overwrite").insertInto(hive_table)
        spark = getattr(df, "sparkSession", None) or df.sql_ctx.sparkSession
        # Invalidate stale Hive counts without first scanning the new table.
        spark.sql(
            "ALTER TABLE {} UNSET TBLPROPERTIES IF EXISTS "
            "('COLUMN_STATS_ACCURATE', 'numRows', 'rawDataSize')".format(
                hive_table
            )
        )
