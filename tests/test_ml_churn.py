"""Tests unitaires pour le module Machine Learning Spark MLlib (CDC 4.5)."""

import json
import sys
import types
from unittest.mock import MagicMock, patch

import churn_features as cf
import train_churn_model as tcm


class _FakeCol:
    """Stub minimal de Column PySpark pour tests sans JVM."""

    def _op(self, other=None):
        return self

    __eq__ = _op
    __ne__ = _op
    __gt__ = _op
    __lt__ = _op
    __ge__ = _op
    __and__ = _op
    __or__ = _op
    __add__ = _op
    __sub__ = _op
    __mul__ = _op
    __truediv__ = _op
    __mod__ = _op
    __call__ = _op
    cast = _op
    alias = _op
    isNotNull = _op  # noqa: N815
    over = _op
    otherwise = _op


def _fake_pyspark_modules():
    """Construit un environnement stub complet pour pyspark.sql & ml."""
    fake_pyspark = types.ModuleType("pyspark")
    fake_sql = types.ModuleType("pyspark.sql")
    fake_sql.Window = MagicMock()
    fake_functions = MagicMock()
    for fn in (
        "col",
        "lit",
        "when",
        "trim",
        "coalesce",
        "greatest",
        "rand",
        "row_number",
        "udf",
    ):
        getattr(fake_functions, fn).return_value = _FakeCol()
    fake_types = MagicMock()
    fake_sql.functions = fake_functions
    fake_sql.types = fake_types

    fake_ml = types.ModuleType("pyspark.ml")
    fake_ml.Pipeline = MagicMock()
    fake_ml_feat = types.ModuleType("pyspark.ml.feature")
    for cls_name in (
        "Imputer",
        "StringIndexer",
        "OneHotEncoder",
        "VectorAssembler",
        "StandardScaler",
    ):
        setattr(fake_ml_feat, cls_name, MagicMock())
    fake_ml_cls = types.ModuleType("pyspark.ml.classification")
    for cls_name in (
        "LogisticRegression",
        "RandomForestClassifier",
        "GBTClassifier",
        "DecisionTreeClassifier",
    ):
        setattr(fake_ml_cls, cls_name, MagicMock())
    fake_ml_eval = types.ModuleType("pyspark.ml.evaluation")
    fake_ml_eval.BinaryClassificationEvaluator = MagicMock()
    fake_ml_eval.MulticlassClassificationEvaluator = MagicMock()

    return {
        "pyspark": fake_pyspark,
        "pyspark.sql": fake_sql,
        "pyspark.sql.functions": fake_functions,
        "pyspark.sql.types": fake_types,
        "pyspark.ml": fake_ml,
        "pyspark.ml.feature": fake_ml_feat,
        "pyspark.ml.classification": fake_ml_cls,
        "pyspark.ml.evaluation": fake_ml_eval,
    }


def test_prepare_client_features_and_label_and_weights():
    """Verifie le feature engineering, le label binaire et les poids."""
    mock_df = MagicMock()
    mock_df.groupBy.return_value.count.return_value.collect.return_value = [
        {"label": 0.0, "count": 300},
        {"label": 1.0, "count": 100},
    ]

    with patch.dict(sys.modules, _fake_pyspark_modules()):
        feat_df = cf.prepare_client_features(mock_df)
        labeled_df = cf.add_binary_label(feat_df)
        weighted_df = cf.compute_class_weights(labeled_df)
        stages = cf.build_preprocessing_stages()

    assert feat_df is not None
    assert weighted_df is not None
    # 1 Imputer + 15 StringIndexers + OneHot + Assembler + Scaler = 19
    assert len(stages) == 19


def test_stratified_split_folds_and_models():
    """Verifie le split stratifie, l'assignation des folds et les modeles."""
    mock_df = MagicMock()
    mock_df.filter.return_value.randomSplit.return_value = (
        MagicMock(),
        MagicMock(),
    )
    with patch.dict(sys.modules, _fake_pyspark_modules()):
        train_df, test_df = tcm.stratified_train_test_split(mock_df)
        folded = tcm.assign_stratified_folds(train_df, num_folds=5)
        models = tcm.get_candidate_models()

    assert train_df is not None and test_df is not None
    assert folded is not None
    assert len(models) == 5
    names = [m[0] for m in models]
    assert "LogisticRegression" in names
    assert "RandomForest" in names
    assert "GBTClassifier" in names
    assert "DecisionTree" in names


def test_threshold_selection_uses_only_fold_predictions():
    import pytest
    with pytest.raises(ValueError):
        tcm.choose_threshold([(1, 0.95)])
    pairs = [(0, 0.1), (1, 0.8), (0, 0.2), (1, 0.4)]
    best = tcm.choose_threshold(pairs)
    assert best["churn_f1"] == 1
    assert best["threshold"] == 0.2
    weaker = dict(best, cv_auc_roc=0.7)
    strong = dict(best, cv_auc_roc=0.82)
    models = [
        {"cv_metrics": weaker, "test_metrics": {"auc_roc": 1.0}},
        {"cv_metrics": strong, "test_metrics": {"auc_roc": 0.5}},
    ]
    assert tcm.select_best_model(models) is models[1]
    assert tcm.meets_cdc_thresholds(
        dict(weaker, auc_roc=0.7)) is False
    assert tcm.meets_cdc_thresholds(dict(strong, auc_roc=0.82))


def test_fold_preprocessing_is_shared_and_predictions_out_of_fold():
    from types import SimpleNamespace
    modules = _fake_pyspark_modules()
    pipeline = modules["pyspark.ml"].Pipeline.return_value
    clf = MagicMock()
    pred = clf.fit.return_value.transform.return_value
    cache = pred.select.return_value.cache.return_value
    cache.collect.return_value = [
        SimpleNamespace(label=0, probability=[0.9, 0.1]),
        SimpleNamespace(label=1, probability=[0.2, 0.8])]
    with patch.dict(sys.modules, modules):
        result = tcm.validate_candidates(
            MagicMock(), [("lr", clf, False), ("tree", clf, False)], 5)
    assert pipeline.fit.call_count == 5
    assert clf.fit.call_count == 10
    assert len(result) == 2
    assert result[0]["cv_metrics"]["churn_f1"] == 1


def test_evaluate_predictions_and_roc_and_importances():
    """Verifie le calcul des metriques, courbe ROC et top features."""
    mock_preds = MagicMock()
    mock_preds.filter.return_value.count.side_effect = [25, 10, 15, 50]
    mock_preds.select.return_value.collect.return_value = [
        {"y": 1, "p": 0.9},
        {"y": 1, "p": 0.6},
        {"y": 0, "p": 0.2},
        {"y": 0, "p": 0.7},
    ]
    mock_preds.schema = {
        "raw_features": MagicMock(
            metadata={
                "ml_attr": {
                    "attrs": {
                        "numeric": [
                            {"idx": 0, "name": "tenure_imp"},
                            {"idx": 1, "name": "MonthlyCharges_imp"},
                        ]
                    }
                }
            }
        )
    }

    mock_stage = MagicMock()
    mock_stage.featureImportances.toArray.return_value = [0.72, 0.28]
    mock_model = MagicMock(stages=[mock_stage])

    with patch.dict(sys.modules, _fake_pyspark_modules()):
        metrics = tcm.evaluate_predictions(mock_preds)
        roc = tcm.extract_roc_curve(mock_preds, num_thresholds=5)
        feats = tcm.extract_top_features(mock_model, mock_preds, top_n=5)

    assert metrics["confusion_matrix"] == {
        "tp": 25,
        "fp": 10,
        "fn": 15,
        "tn": 50,
    }
    assert len(roc) == 6
    assert feats[0]["feature"] == "tenure_imp"


def test_cross_validate_and_run_training(tmp_path):
    """Verifie la validation croisee 5-fold et le pipeline complet."""
    report_file = tmp_path / "report.json"

    cv = dict(cv_auc_roc=0.84, weighted_precision=0.8, weighted_recall=0.8,
              churn_recall=0.73, churn_precision=0.6,
              churn_f1=0.65, threshold=0.3)
    result = dict(model_name="RandomForest", weighted_training=False,
                  cv_metrics=cv)
    with patch.dict(sys.modules, _fake_pyspark_modules()), patch.object(
        tcm, "validate_candidates", return_value=[result]
    ):
        with patch("train_churn_model.create_spark_session") as mock_spark_fn:
            with patch(
                "train_churn_model.evaluate_predictions",
                return_value={
                    "auc_roc": 0.84,
                    "accuracy": 0.80,
                    "weighted_precision": 0.80,
                    "weighted_recall": 0.80,
                    "f1_score": 0.79,
                    "churn_precision": 0.65,
                    "churn_recall": 0.58,
                    "confusion_matrix": {
                        "tp": 200, "fp": 90, "fn": 140, "tn": 970
                    },
                },
            ):
                with patch(
                    "train_churn_model.extract_roc_curve", return_value=[]
                ):
                    with patch(
                        "train_churn_model.extract_top_features",
                        return_value=[
                            {"feature": "Contract_ohe", "importance": 0.4}
                        ],
                    ):
                        mock_train = MagicMock()
                        mock_train.count.return_value = 5600
                        mock_test = MagicMock()
                        mock_test.count.return_value = 1443
                        with patch(
                            "train_churn_model.stratified_train_test_split",
                            return_value=(mock_train, mock_test),
                        ):
                            mock_spark = MagicMock()
                            mock_feat = (
                                mock_spark.read.csv.return_value
                                .withColumn.return_value
                                .withColumn.return_value
                                .withColumn.return_value
                                .withColumn.return_value
                                .withColumn.return_value
                                .withColumn.return_value
                                .withColumn.return_value
                                .withColumn.return_value
                                .withColumn.return_value
                                .cache.return_value
                            )
                            mock_feat.count.return_value = 7043
                            mock_spark_fn.return_value = mock_spark
                            with patch.object(
                                sys,
                                "argv",
                                [
                                    "train_churn_model.py",
                                    "--report-path",
                                    str(report_file),
                                    "--num-folds",
                                    "2",
                                ],
                            ):
                                tcm.main()

    saved = json.loads(report_file.read_text())
    assert saved["num_folds"] == 2
    assert len(saved["models_comparison"]) == 1
    assert saved["best_test_metrics"]["auc_roc"] == 0.84
