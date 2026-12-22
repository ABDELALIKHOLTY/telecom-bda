# -*- coding: utf-8 -*-
from __future__ import division, print_function

"""Entrainement et selection MLlib de prediction du churn (CDC 4.5).

Compare 4 algorithmes (LogisticRegression, RandomForestClassifier,
GBTClassifier, DecisionTreeClassifier) avec cross-validation 5-fold
stratifiee par classe, verifie les seuils CDC (AUC-ROC >= 0.80,
Precision >= 75%, Rappel >= 70%), sauvegarde le meilleur modele dans HDFS
(/data/models/churn_model_v1/) et exporte les metriques pour Jupyter/Hive.
"""

import argparse
import json
import os
import sys

BATCH_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "batch"
)
if BATCH_DIR not in sys.path:
    sys.path.insert(0, BATCH_DIR)

from batch_utils import create_spark_session  # noqa: E402
from churn_features import (  # noqa: E402
    add_binary_label,
    build_preprocessing_stages,
    compute_class_weights,
    prepare_client_features,
)

CHURN_DATASET_PATH = "hdfs://namenode:9000/data/ml/churn_dataset"
CHURN_MODEL_PATH = "hdfs://namenode:9000/data/models/churn_model_v1"
DEFAULT_REPORT_PATH = "/opt/spark-jobs/ml/ml_evaluation_report.json"

MIN_AUC_ROC = 0.80
MIN_PRECISION = 0.75
MIN_RECALL = 0.70


def stratified_train_test_split(df, train_ratio=0.8, seed=42):
    """Decoupe train/test en conservant la proportion de chaque classe."""
    neg_train, neg_test = df.filter("label = 0.0").randomSplit(
        [train_ratio, 1.0 - train_ratio], seed=seed
    )
    pos_train, pos_test = df.filter("label = 1.0").randomSplit(
        [train_ratio, 1.0 - train_ratio], seed=seed
    )
    return neg_train.unionByName(pos_train), neg_test.unionByName(pos_test)


def assign_stratified_folds(df, num_folds=5, seed=42):
    """Assigne un indice de fold [0..k-1] stratifie par classe (label)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    win = Window.partitionBy("label").orderBy(F.rand(seed))
    return df.withColumn(
        "fold_id", (F.row_number().over(win) - F.lit(1)) % F.lit(num_folds)
    )


def get_candidate_models(weight_col="class_weight"):
    """Retourne les 4 classifieurs CDC 4.5 a comparer."""
    from pyspark.ml.classification import (
        DecisionTreeClassifier,
        GBTClassifier,
        LogisticRegression,
        RandomForestClassifier,
    )

    return (
        (
            "LogisticRegression",
            LogisticRegression(
                featuresCol="features",
                labelCol="label",
                maxIter=100,
                regParam=0.05,
                elasticNetParam=0.0,
            ),
            False,
        ),
        (
            "RandomForest",
            RandomForestClassifier(
                featuresCol="features",
                labelCol="label",
                numTrees=80,
                maxDepth=6,
                seed=42,
            ),
            False,
        ),
        (
            "GBTClassifier",
            GBTClassifier(
                featuresCol="features",
                labelCol="label",
                maxIter=40,
                maxDepth=4,
                seed=42,
            ),
            False,
        ),
        (
            "DecisionTree",
            DecisionTreeClassifier(
                featuresCol="features",
                labelCol="label",
                maxDepth=5,
                seed=42,
            ),
            False,
        ),
        (
            "LogisticRegression_Weighted",
            LogisticRegression(
                featuresCol="features",
                labelCol="label",
                weightCol=weight_col,
                maxIter=100,
                regParam=0.05,
            ),
            True,
        ),
    )


def evaluate_predictions(predictions):
    """Calcule AUC-ROC, metriques ponderees MLlib et metriques classe 1."""
    from pyspark.ml.evaluation import (
        BinaryClassificationEvaluator,
        MulticlassClassificationEvaluator,
    )

    auc_eval = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC",
    )
    acc_eval = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy"
    )
    prec_eval = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="weightedPrecision",
    )
    rec_eval = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="weightedRecall",
    )
    f1_eval = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="f1"
    )

    tp = predictions.filter("label = 1.0 AND prediction = 1.0").count()
    fp = predictions.filter("label = 0.0 AND prediction = 1.0").count()
    fn = predictions.filter("label = 1.0 AND prediction = 0.0").count()
    tn = predictions.filter("label = 0.0 AND prediction = 0.0").count()

    pos_prec = float(tp) / float(tp + fp) if (tp + fp) > 0 else 0.0
    pos_rec = float(tp) / float(tp + fn) if (tp + fn) > 0 else 0.0

    return {
        "auc_roc": round(float(auc_eval.evaluate(predictions)), 4),
        "accuracy": round(float(acc_eval.evaluate(predictions)), 4),
        "weighted_precision": round(float(prec_eval.evaluate(predictions)), 4),
        "weighted_recall": round(float(rec_eval.evaluate(predictions)), 4),
        "f1_score": round(float(f1_eval.evaluate(predictions)), 4),
        "churn_precision": round(pos_prec, 4),
        "churn_recall": round(pos_rec, 4),
        "confusion_matrix": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
    }


def cross_validate_model(
    folded_df, classifier, num_folds=5, use_weights=False
):
    """Execute une validation croisee k-fold stratifiee sans data leakage."""
    from pyspark.ml import Pipeline

    fold_aucs = []
    fold_precisions = []
    fold_recalls = []

    for fold in range(num_folds):
        train_fold = folded_df.filter("fold_id != {}".format(fold))
        val_fold = folded_df.filter("fold_id = {}".format(fold))
        if use_weights:
            train_fold = compute_class_weights(train_fold)

        pipeline = Pipeline(stages=build_preprocessing_stages() + [classifier])
        model = pipeline.fit(train_fold)
        preds = model.transform(val_fold)
        metrics = evaluate_predictions(preds)
        fold_aucs.append(metrics["auc_roc"])
        fold_precisions.append(metrics["weighted_precision"])
        fold_recalls.append(metrics["weighted_recall"])

    return {
        "cv_auc_roc": round(sum(fold_aucs) / float(num_folds), 4),
        "cv_weighted_precision": round(
            sum(fold_precisions) / float(num_folds), 4
        ),
        "cv_weighted_recall": round(sum(fold_recalls) / float(num_folds), 4),
    }


def extract_top_features(fitted_model, sample_preds, top_n=12):
    """Extrait les top features (coefficients ou importances) du modele."""
    meta = sample_preds.schema["raw_features"].metadata.get("ml_attr", {})
    attrs = meta.get("attrs", {})
    idx_to_name = {}
    for group in attrs.values():
        for item in group:
            idx_to_name[item["idx"]] = item["name"]

    last_stage = fitted_model.stages[-1]
    if hasattr(last_stage, "featureImportances"):
        raw_scores = [
            float(x) for x in last_stage.featureImportances.toArray()
        ]
    elif hasattr(last_stage, "coefficients"):
        raw_scores = [abs(float(x)) for x in last_stage.coefficients.toArray()]
    else:
        return []

    paired = [
        {
            "feature": idx_to_name.get(i, "f_{}".format(i)),
            "importance": round(score, 5),
        }
        for i, score in enumerate(raw_scores)
    ]
    paired.sort(key=lambda item: item["importance"], reverse=True)
    return paired[:top_n]


def extract_roc_curve(predictions, num_thresholds=25):
    """Calcule les points (fpr, tpr) de la courbe ROC sur le jeu de test."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType

    prob_udf = F.udf(
        lambda v: float(v[1]) if v is not None and len(v) > 1 else 0.0,
        DoubleType(),
    )
    rows = (
        predictions.select(
            F.col("label").cast("int").alias("y"),
            prob_udf(F.col("probability")).alias("p"),
        )
        .collect()
    )
    pos_total = sum(1 for r in rows if r["y"] == 1) or 1
    neg_total = sum(1 for r in rows if r["y"] == 0) or 1

    points = []
    for step in range(num_thresholds + 1):
        thresh = step / float(num_thresholds)
        tp = sum(1 for r in rows if r["y"] == 1 and r["p"] >= thresh)
        fp = sum(1 for r in rows if r["y"] == 0 and r["p"] >= thresh)
        points.append({
            "threshold": round(thresh, 2),
            "fpr": round(fp / float(neg_total), 4),
            "tpr": round(tp / float(pos_total), 4),
        })
    return points


def meets_cdc_thresholds(metrics):
    """Verifie si un modele respecte tous les seuils exiges par le CDC 4.5."""
    return (
        metrics["auc_roc"] >= MIN_AUC_ROC
        and metrics["weighted_precision"] >= MIN_PRECISION
        and metrics["weighted_recall"] >= MIN_RECALL
    )


def select_best_model(results):
    """Selectionne le meilleur modele respectant les seuils CDC."""
    eligible = [r for r in results if meets_cdc_thresholds(r["test_metrics"])]
    pool = eligible if eligible else results
    return max(pool, key=lambda r: r["test_metrics"]["auc_roc"])


def parse_args(argv=None):
    """Parse les options CLI de l'entrainement MLlib."""
    parser = argparse.ArgumentParser(
        description="Entrainement Spark MLlib Churn TelecomBDA"
    )
    parser.add_argument("--input-path", default=CHURN_DATASET_PATH)
    parser.add_argument("--model-path", default=CHURN_MODEL_PATH)
    parser.add_argument("--report-path", default=DEFAULT_REPORT_PATH)
    parser.add_argument("--num-folds", type=int, default=5)
    return parser.parse_args(argv)


def run_training(
    input_path=CHURN_DATASET_PATH,
    model_path=CHURN_MODEL_PATH,
    report_path=DEFAULT_REPORT_PATH,
    num_folds=5,
):
    """Entraine, compare et sauvegarde le meilleur PipelineModel dans HDFS."""
    from pyspark.ml import Pipeline

    spark = create_spark_session("Train_Churn_MLlib", enable_hive=False)
    raw_df = spark.read.csv(input_path, header=True, inferSchema=False)
    featured_df = add_binary_label(prepare_client_features(raw_df)).cache()

    train_df, test_df = stratified_train_test_split(featured_df)
    train_df = train_df.cache()
    test_df = test_df.cache()

    folded_df = assign_stratified_folds(train_df, num_folds=num_folds).cache()

    results = []
    trained_models = {}
    roc_curves = {}
    best_preds = None
    for name, classifier, use_weights in get_candidate_models():
        cv_metrics = cross_validate_model(
            folded_df,
            classifier,
            num_folds=num_folds,
            use_weights=use_weights,
        )
        fit_df = compute_class_weights(train_df) if use_weights else train_df
        pipeline = Pipeline(stages=build_preprocessing_stages() + [classifier])
        fitted_model = pipeline.fit(fit_df)
        test_preds = fitted_model.transform(test_df)
        test_metrics = evaluate_predictions(test_preds)
        trained_models[name] = fitted_model
        roc_curves[name] = extract_roc_curve(test_preds)
        if best_preds is None:
            best_preds = (name, test_preds)

        results.append({
            "model_name": name,
            "weighted_training": use_weights,
            "cv_metrics": cv_metrics,
            "test_metrics": test_metrics,
            "cdc_compliant": meets_cdc_thresholds(test_metrics),
        })
        print(
            "[MLlib] {} | CV_AUC={} | Test_AUC={} | Prec={} | Rec={}".format(
                name,
                cv_metrics["cv_auc_roc"],
                test_metrics["auc_roc"],
                test_metrics["weighted_precision"],
                test_metrics["weighted_recall"],
            )
        )

    best = select_best_model(results)
    best_name = best["model_name"]
    trained_models[best_name].write().overwrite().save(model_path)
    best_sample_preds = (
        best_preds[1]
        if best_preds and best_preds[0] == best_name
        else trained_models[best_name].transform(test_df)
    )
    top_features = extract_top_features(
        trained_models[best_name], best_sample_preds
    )

    report = {
        "dataset_rows": int(featured_df.count()),
        "train_rows": int(train_df.count()),
        "test_rows": int(test_df.count()),
        "num_folds": num_folds,
        "best_model": best_name,
        "best_test_metrics": best["test_metrics"],
        "models_comparison": results,
        "roc_curves": roc_curves,
        "top_features": top_features,
    }
    report_dir = os.path.dirname(report_path)
    if report_dir and not os.path.exists(report_dir):
        os.makedirs(report_dir)
    with open(report_path, "w") as handle:
        json.dump(report, handle, indent=2)

    print(
        "[MLlib] Meilleur modele '{}' sauvegarde -> {} (AUC={})".format(
            best_name, model_path, best["test_metrics"]["auc_roc"]
        )
    )
    return report


def main():
    """Point d'entree CLI."""
    args = parse_args()
    run_training(
        input_path=args.input_path,
        model_path=args.model_path,
        report_path=args.report_path,
        num_folds=args.num_folds,
    )


if __name__ == "__main__":
    main()
