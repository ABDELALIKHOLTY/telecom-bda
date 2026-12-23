"""Score Iranian Churn demo rows using the evaluated Spark RF pipeline."""
import argparse
from batch_utils import (
    PROCESSED_BASE_PATH, create_spark_session, save_processed_and_hive,
    score_and_risk,
)

VERSION = "uci_iran_rf_s3_v1"
MODEL = "hdfs://namenode:9000/data/models/" + VERSION
INPUT = "hdfs://namenode:9000/data/ml/uci_iran_holdout_v1.csv"
OUTPUT = PROCESSED_BASE_PATH + "/uci_churn_predictions"
TABLE = "telecom_bda.uci_churn_predictions"


def check_schema(columns, features):
    if (len(features) != 10 or len(set(features)) != 10
            or {"label", "fold", "Churn", "customer_id"} & set(features)
            or list(columns) != ["customer_id"] + list(features)):
        raise ValueError("Expected ID and 10 ordered Iranian Churn variables")


def run(model_path, input_path):
    if model_path != MODEL:
        raise ValueError("Unexpected model for UCI release")

    from pyspark.ml import PipelineModel
    from pyspark.sql import functions as F

    spark = create_spark_session("UCI_Iran_Churn_Scoring", enable_hive=True)
    try:
        model = PipelineModel.load(model_path)
        features = model.stages[0].getInputCols()
        if model.stages[-1].getThresholds() != [0.55, 0.45]:
            raise ValueError("Unexpected UCI decision threshold")
        raw = spark.read.csv(input_path, header=True, inferSchema=True,
                             mode="FAILFAST")
        check_schema(raw.columns, features)
        scores, risk = score_and_risk(model.transform(raw))
        result = scores.select(
            F.current_date().cast("string").alias("prediction_date"),
            "customer_id", F.col("prediction").cast("int").alias(
                "predicted_churn"), "churn_probability",
            risk.alias("risk_segment"), F.lit(VERSION).alias("model_version"),
        ).persist()
        valid = (F.col("churn_probability").between(0, 1)
                 & (F.col("predicted_churn") ==
                    (F.col("churn_probability") > 0.45).cast("int")))
        stats = result.agg(
            F.count("*"), F.countDistinct("customer_id"),
            F.count(F.when(valid, 1)), F.sum("predicted_churn")).first()
        if tuple(stats[:3]) != (622, 622, 622):
            raise ValueError("Invalid UCI demo scores")
        save_processed_and_hive(result, OUTPUT, TABLE)
        print("UCI version={} rows={} alerts={}".format(
            VERSION, stats[0], stats[3]))
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-path", default=MODEL)
    parser.add_argument("--input-path", default=INPUT)
    args = parser.parse_args()
    run(args.model_path, args.input_path)
