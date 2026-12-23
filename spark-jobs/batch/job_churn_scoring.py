# -*- coding: utf-8 -*-
from __future__ import division, print_function

"""Job Spark Batch : scoring de churn hebdomadaire (CDC 4.3, 4.5).

Charge le modele MLlib sauvegarde dans /data/models/churn_model_s3_cv_2212/ et
ecrit les predictions dans /data/processed/ et Hive churn_predictions.
"""

import argparse
import os
import sys

ML_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "ml"
)
if ML_DIR not in sys.path:
    sys.path.insert(0, ML_DIR)

from batch_utils import (  # noqa: E402
    PROCESSED_BASE_PATH,
    classify_churn_risk,
    create_spark_session,
    save_processed_and_hive,
)
from churn_features import prepare_client_features  # noqa: E402

CHURN_DATASET_PATH = "hdfs://namenode:9000/data/ml/churn_dataset"
CHURN_MODEL_PATH = os.environ.get(
    "CHURN_MODEL_PATH",
    "hdfs://namenode:9000/data/models/churn_model_s3_cv_2212"
)
CHURN_PRED_PARQUET = "{}/churn_predictions".format(PROCESSED_BASE_PATH)
CHURN_PRED_TABLE = "telecom_bda.churn_predictions"
MODEL_VERSION = "s3_cv_2212"


def format_predictions(
    scored_df, prediction_date, model_version=MODEL_VERSION
):
    """Formate les colonnes selon le schema Hive churn_predictions."""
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

    return with_prob.select(
        F.lit(prediction_date).alias("prediction_date"),
        F.col("customerID").alias("customer_id"),
        F.col("Contract").alias("contract_type"),
        F.col("tenure").cast("int").alias("tenure"),
        F.col("MonthlyCharges").alias("monthly_charges"),
        F.col("prediction").cast("int").alias("predicted_churn"),
        F.col("churn_probability"),
        risk_expr.alias("risk_segment"),
        F.lit(model_version).alias("model_version"),
    )


def hdfs_path_exists(spark, path):
    """Verifie l'existence d'un chemin HDFS via l'API Hadoop."""
    sc = spark.sparkContext
    jvm = sc._jvm
    conf = sc._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(
        jvm.java.net.URI(path), conf
    )
    return fs.exists(jvm.org.apache.hadoop.fs.Path(path))


def parse_args(argv=None):
    """Parse les arguments CLI du job."""
    parser = argparse.ArgumentParser(description="Job Churn Scoring")
    parser.add_argument("--input-path", default=CHURN_DATASET_PATH)
    parser.add_argument("--model-path", default=CHURN_MODEL_PATH)
    parser.add_argument("--output-path", default=CHURN_PRED_PARQUET)
    parser.add_argument("--no-hive", action="store_true")
    return parser.parse_args(argv)


def run_job(
    input_path=CHURN_DATASET_PATH,
    model_path=CHURN_MODEL_PATH,
    output_path=CHURN_PRED_PARQUET,
    write_hive=True,
):
    """Applique le modele MLlib sauvegarde aux clients actifs."""
    from datetime import datetime

    spark = create_spark_session("Job_Churn_Scoring", enable_hive=write_hive)
    if not hdfs_path_exists(spark, model_path):
        raise RuntimeError(
            "[job_churn_scoring] Modele absent ({}) : entrainement requis "
            "au Sprint 3.".format(model_path)
        )

    if not hdfs_path_exists(spark, input_path):
        raise RuntimeError(
            "[job_churn_scoring] Dataset absent ({}).".format(input_path)
        )

    from pyspark.ml import PipelineModel

    raw_df = spark.read.csv(input_path, header=True, inferSchema=False)
    # In the historical dataset Churn=Yes identifies former customers.
    active = raw_df.filter("lower(trim(Churn)) = 'no'")
    features_df = prepare_client_features(active)
    model = PipelineModel.load(model_path)
    scored_df = model.transform(features_df)

    today = datetime.now().strftime("%Y-%m-%d")
    version = os.path.basename(model_path.rstrip("/"))
    if version.startswith("churn_model_"):
        version = version[len("churn_model_"):]
    print("[job_churn_scoring] model_version={}".format(version))
    pred_df = format_predictions(scored_df, today, model_version=version)
    pred_df.persist()
    try:
        count = pred_df.count()
        if not count:
            raise RuntimeError("Aucune prediction")
        save_processed_and_hive(
            pred_df, output_path, CHURN_PRED_TABLE, write_hive=write_hive
        )
        print("[job_churn_scoring] {} predictions ecrites.".format(count))
        return count
    finally:
        pred_df.unpersist()


def main():
    """Point d'entree CLI."""
    args = parse_args()
    run_job(
        input_path=args.input_path,
        model_path=args.model_path,
        output_path=args.output_path,
        write_hive=not args.no_hive,
    )


__all__ = [
    "classify_churn_risk",
    "prepare_client_features",
    "format_predictions",
    "hdfs_path_exists",
    "run_job",
    "parse_args",
    "main",
]

if __name__ == "__main__":
    main()
