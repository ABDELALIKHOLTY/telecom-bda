"""Score two local MLlib pipelines in an isolated Spark process."""
import json
from pathlib import Path
import sys

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

from churn_features import prepare_client_features


def score(spark, folder, dataset):
    base = Path(folder)
    model = PipelineModel.load((base / dataset).as_uri())
    frame = spark.read.csv((base / (dataset + ".csv")).as_uri(),
                           header=True, inferSchema=dataset == "uci")
    if dataset == "ibm":
        frame = prepare_client_features(frame)
    rows = model.transform(frame).select("rid", "probability", "prediction")
    return dict(threshold=model.stages[-1].getThresholds()[1],
                rows=[[int(r.rid), float(r.probability[1]), int(r.prediction)]
                      for r in rows.collect()])


if __name__ == "__main__":
    session = SparkSession.builder.appName("S3-Holdout").getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    try:
        out = {k: score(session, sys.argv[1], k) for k in ("ibm", "uci")}
        print("S3_RESULT=" + json.dumps(out))
    finally:
        session.stop()
