"""Export anonymous predictions locally to audit the saved MLlib forest."""
import json
import os
import sys

from pyspark.ml import Pipeline, PipelineModel

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import train_churn_model as train  # noqa: E402


def rows(predictions):
    return [
        (int(r.label), float(r.probability[1]), r.Contract, int(r.tenure))
        for r in predictions.select(
            "label", "probability", "Contract", "tenure").collect()
    ]


def main(model_path, folds_path, output):
    spark = train.create_spark_session("S3_ForestAudit", enable_hive=False)
    raw = spark.read.csv(train.CHURN_DATASET_PATH, header=True)
    frame = train.add_binary_label(train.prepare_client_features(raw))
    x, test = train.stratified_train_test_split(frame)
    folded = train.assign_stratified_folds(x, num_folds=5).cache()
    with open(folds_path) as stream:
        reference = json.load(stream)
    actual = {r.customerID: r.fold_id
              for r in folded.select("customerID", "fold_id").collect()}
    if actual != reference:
        raise ValueError("Training folds differ from reference")
    model = PipelineModel.load(model_path)
    scores = rows(model.transform(test))
    if len(scores) != 1329:
        raise ValueError("Unexpected test sample")
    with open(output + ".test", "w") as f:
        json.dump(scores, f)
    rf = next(c for name, c, _ in train.get_candidate_models()
              if name == "RandomForest")
    results = []
    for k in range(5):
        pipeline = Pipeline(stages=train.build_preprocessing_stages() + [rf])
        fitted = pipeline.fit(folded.filter("fold_id != {}".format(k)))
        results.extend(rows(fitted.transform(
            folded.filter("fold_id = {}".format(k)))))
        print("OOF fold", k+1, "rows", len(results), flush=True)
    with open(output, "w") as f:
        json.dump(results, f)
    spark.stop()


if __name__ == "__main__":
    main(*sys.argv[1:])
