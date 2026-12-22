"""Score saved Spark model and refit five times with usage groups held out."""
import json
import sys
from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.sql import SparkSession


def scores(model, df):
    pred = model.transform(df).select("rid", "probability")
    return {r.rid: float(r.probability[1]) for r in pred.collect()}


def main(csv, folder, dest):
    spark = SparkSession.builder.appName("S3-generalization").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    data = spark.read.csv(csv, header=True, inferSchema=True).cache()
    saved = PipelineModel.load(folder)
    cols = saved.stages[0].getInputCols()
    if cols != data.columns[:10]:
        raise ValueError("Unexpected features")
    baseline = scores(saved, data)
    real = saved.stages[0].transform(data.filter("label >= 0")).cache()
    oof = {}
    for k in range(5):
        rf = RandomForestClassifier(
            numTrees=120, maxDepth=12, maxBins=64, seed=42,
            featureSubsetStrategy="0.7", maxMemoryInMB=128)
        model = rf.fit(real.filter(real.stress != k))
        oof.update(scores(model, real.filter(real.stress == k)))
        print("OOF", k+1, len(oof), flush=True)
    with open(dest, "w") as f:
        json.dump({"original": baseline, "stress": oof}, f)
    spark.stop()


if __name__ == "__main__":
    main(*sys.argv[1:])
