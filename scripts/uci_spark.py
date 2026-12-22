"""Independent Spark MLlib comparison on the frozen UCI group split."""
import json
import sys
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession


def metrics(rows, t):
    n = len(rows)
    pos = sum(y for y, _ in rows)
    tp = sum(y for y, p in rows if p > t)
    fp = sum(1-y for y, p in rows if p > t)
    return dict(n=n, positives=pos, precision=tp/max(1, tp+fp), recall=tp/pos,
                tp=tp, fp=fp, fn=pos-tp, tn=n-pos-fp, threshold=t,
                accuracy=(tp+n-pos-fp)/n)


def rank(m):
    return min(m["precision"]-.75, m["recall"]-.70)


def run(csv, folder, report_path):
    spark = (SparkSession.builder.appName("UCI563_S3")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    df = spark.read.csv(csv, header=True, inferSchema=True)
    inputs = [k for k in df.columns if k not in ("fold", "label")]
    assert len(inputs) == 10
    fit = df.filter("fold >= 0").cache()
    assert fit.count() == 2528
    model = RandomForestClassifier(
        numTrees=120, maxDepth=12, maxBins=64, seed=42,
        featureSubsetStrategy="0.7", maxMemoryInMB=128)
    pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=inputs, outputCol="features"), model])
    auc = BinaryClassificationEvaluator(rawPredictionCol="probability")
    oof, areas = [], []
    for i in range(5):
        clf = pipeline.fit(fit.filter(fit.fold != i))
        pred = clf.transform(fit.filter(fit.fold == i)).cache()
        areas.append(auc.evaluate(pred))
        oof.extend((r.label, r.probability[1])
                   for r in pred.select("label", "probability").collect())
        print("Fold", i, areas[-1], flush=True)
        pred.unpersist()
    cv = max((metrics(oof, i / 100) for i in range(10, 91)), key=rank)
    t = cv["threshold"]
    model._set(thresholds=[1-t, t])
    print("Frozen", cv, flush=True)
    final = pipeline.fit(fit)
    final.save(folder + "/model")
    pred = final.transform(df.filter("fold = -1")).cache()
    test = metrics([(r.label, r.probability[1]) for r in
                    pred.select("label", "probability").collect()], t)
    assert pred.filter("prediction=1").count() == test["tp"] + test["fp"]
    test["auc"] = auc.evaluate(pred)
    print("Test", test)
    with open(report_path, "w") as out:
        json.dump(dict(cv=cv, fold_auc=areas, test=test), out, indent=2)
    spark.stop()


if __name__ == "__main__":
    run(*sys.argv[1:])
