# -*- coding: utf-8 -*-
from __future__ import division, print_function

"""Validation d'integration du modele MLlib sur des clients inedits.

Execute via spark-submit dans le conteneur spark-master :
  /spark/bin/spark-submit --master spark://spark-master:7077 \
      /opt/spark-jobs/... ou montage local.
Charge hdfs://namenode:9000/data/models/churn_model_v1 et teste 6 profils
synthetiques absents du dataset Kaggle (haut risque, moyen, fidele et cas
limite TotalCharges vide avec tenure=0).
"""

import os
import sys

SPARK_JOBS_DIR = os.environ.get("SPARK_JOBS_DIR", "/opt/spark-jobs")
for sub_dir in ("batch", "ml"):
    full_path = os.path.join(SPARK_JOBS_DIR, sub_dir)
    if full_path not in sys.path:
        sys.path.insert(0, full_path)

from batch_utils import create_spark_session  # noqa: E402
from churn_features import prepare_client_features  # noqa: E402

MODEL_PATH = os.environ.get(
    "CHURN_MODEL_PATH", "hdfs://namenode:9000/data/models/churn_model_v1"
)

COLUMNS = [
    "customerID",
    "gender",
    "SeniorCitizen",
    "Partner",
    "Dependents",
    "tenure",
    "PhoneService",
    "MultipleLines",
    "InternetService",
    "OnlineSecurity",
    "OnlineBackup",
    "DeviceProtection",
    "TechSupport",
    "StreamingTV",
    "StreamingMovies",
    "Contract",
    "PaperlessBilling",
    "PaymentMethod",
    "MonthlyCharges",
    "TotalCharges",
]

UNSEEN_PROFILES = [
    (
        "NEW_HIGH_01", "Female", 1, "No", "No", 1, "Yes", "No",
        "Fiber optic", "No", "No", "No", "No", "Yes", "Yes",
        "Month-to-month", "Yes", "Electronic check", 104.5, "104.5",
    ),
    (
        "NEW_HIGH_02", "Male", 1, "No", "No", 2, "Yes", "Yes",
        "Fiber optic", "No", "No", "No", "No", "Yes", "No",
        "Month-to-month", "Yes", "Electronic check", 95.8, "191.6",
    ),
    (
        "NEW_MED_01", "Female", 0, "No", "No", 10, "Yes", "No",
        "Fiber optic", "No", "Yes", "No", "No", "No", "No",
        "Month-to-month", "Yes", "Mailed check", 74.2, "742.0",
    ),
    (
        "NEW_EDGE_NEW", "Male", 0, "Yes", "No", 0, "Yes", "No",
        "DSL", "No", "No", "No", "No", "No", "No",
        "Month-to-month", "Yes", "Electronic check", 45.0, " ",
    ),
    (
        "NEW_LOW_01", "Male", 0, "Yes", "Yes", 62, "Yes", "Yes",
        "DSL", "Yes", "Yes", "Yes", "Yes", "No", "No",
        "Two year", "No", "Bank transfer (automatic)", 64.0, "3968.0",
    ),
    (
        "NEW_LOW_02", "Female", 0, "Yes", "Yes", 70, "Yes", "No",
        "No", "No internet service", "No internet service",
        "No internet service", "No internet service",
        "No internet service", "No internet service",
        "Two year", "No", "Credit card (automatic)", 20.5, "1435.0",
    ),
]

EXPECTED_RISK = {
    "NEW_HIGH_01": "HIGH",
    "NEW_HIGH_02": "HIGH",
    "NEW_MED_01": "MEDIUM",
    "NEW_EDGE_NEW": "MEDIUM",
    "NEW_LOW_01": "LOW",
    "NEW_LOW_02": "LOW",
}


def classify_segment(probability):
    """Associe la probabilite churn au segment metier TelecomBDA."""
    if probability >= 0.70:
        return "HIGH"
    if probability >= 0.40:
        return "MEDIUM"
    return "LOW"


def main():
    """Charge le PipelineModel HDFS et evalue les 6 profils inedits."""
    from pyspark.ml import PipelineModel

    spark = create_spark_session(
        "Validate_Churn_Model_Unseen", enable_hive=False
    )
    model = PipelineModel.load(MODEL_PATH)

    raw_df = spark.createDataFrame(UNSEEN_PROFILES, COLUMNS)
    features_df = prepare_client_features(raw_df)
    preds = (
        model.transform(features_df)
        .select(
            "customerID", "Contract", "tenure", "prediction", "probability"
        )
        .collect()
    )

    print("=== VALIDATION MODELE MLlib SUR 6 CLIENTS INEDITS ===")
    print("Modele : {}".format(MODEL_PATH))
    print(
        "{:<14} {:<15} {:<7} {:<5} {:<8} {:<8} {}".format(
            "client_id", "contract", "tenure", "pred",
            "proba", "segment", "attendu",
        )
    )
    probs = {}
    for row in preds:
        cid = row["customerID"]
        prob = round(float(row["probability"][1]), 4)
        seg = classify_segment(prob)
        probs[cid] = prob
        print(
            "{:<14} {:<15} {:<7} {:<5} {:<8.4f} {:<8} {}".format(
                cid,
                row["Contract"],
                int(row["tenure"]),
                int(row["prediction"]),
                prob,
                seg,
                EXPECTED_RISK.get(cid, "-"),
            )
        )

    high_avg = (probs["NEW_HIGH_01"] + probs["NEW_HIGH_02"]) / 2.0
    low_avg = (probs["NEW_LOW_01"] + probs["NEW_LOW_02"]) / 2.0
    coherent = high_avg > probs["NEW_MED_01"] > low_avg
    print(
        "Cohérence ordonnancement : HIGH_avg={:.4f} > MED={:.4f} > "
        "LOW_avg={:.4f} -> {}".format(
            high_avg, probs["NEW_MED_01"], low_avg, "OK" if coherent else "KO"
        )
    )
    spark.stop()
    if not coherent or any(classify_segment(probs[k]) != segment
                           for k, segment in EXPECTED_RISK.items()):
        raise RuntimeError("Profil inattendu")


if __name__ == "__main__":
    main()
