# -*- coding: utf-8 -*-
from __future__ import division, print_function

"""Feature Engineering et pipeline Spark MLlib pour le churn (CDC 4.5).

Partage entre l'entrainement (train_churn_model.py) et le scoring batch
(job_churn_scoring.py) afin de garantir l'exacte coherence des features.
"""

CATEGORICAL_COLS = (
    "gender",
    "Partner",
    "Dependents",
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
)

SERVICE_COLS = (
    "PhoneService",
    "MultipleLines",
    "OnlineSecurity",
    "OnlineBackup",
    "DeviceProtection",
    "TechSupport",
    "StreamingTV",
    "StreamingMovies",
)

IMPUTE_NUMERIC_COLS = ("TotalCharges", "MonthlyCharges", "tenure")

NUMERIC_FEATURE_COLS = (
    "SeniorCitizen",
    "tenure_imp",
    "MonthlyCharges_imp",
    "TotalCharges_imp",
    "num_services",
    "avg_monthly_spend",
    "charge_ratio",
    "has_fiber_no_support",
)


def prepare_client_features(raw_df):
    """Nettoie TotalCharges, normalise les types et calcule les features."""
    from pyspark.sql import functions as F

    cleaned_total = F.when(
        F.trim(F.col("TotalCharges")) == "", F.lit(None).cast("double")
    ).otherwise(F.col("TotalCharges").cast("double"))

    df = (
        raw_df.withColumn("SeniorCitizen", F.col("SeniorCitizen").cast("int"))
        .withColumn("tenure", F.col("tenure").cast("double"))
        .withColumn("MonthlyCharges", F.col("MonthlyCharges").cast("double"))
        .withColumn("TotalCharges", cleaned_total)
    )

    service_sum = None
    for col_name in SERVICE_COLS:
        flag = F.when(F.col(col_name) == "Yes", F.lit(1.0)).otherwise(
            F.lit(0.0)
        )
        service_sum = flag if service_sum is None else (service_sum + flag)

    safe_tenure = F.greatest(
        F.coalesce(F.col("tenure"), F.lit(0.0)), F.lit(1.0)
    )
    avg_spend = F.when(
        F.col("TotalCharges").isNotNull(),
        F.col("TotalCharges") / safe_tenure,
    ).otherwise(F.coalesce(F.col("MonthlyCharges"), F.lit(0.0)))

    safe_avg = F.greatest(avg_spend, F.lit(1.0))
    charge_ratio = F.coalesce(F.col("MonthlyCharges"), F.lit(0.0)) / safe_avg
    fiber_no_sup = F.when(
        (F.col("InternetService") == "Fiber optic")
        & (F.col("TechSupport") == "No"),
        F.lit(1.0),
    ).otherwise(F.lit(0.0))

    return (
        df.withColumn("num_services", service_sum)
        .withColumn("avg_monthly_spend", avg_spend)
        .withColumn("charge_ratio", charge_ratio)
        .withColumn("has_fiber_no_support", fiber_no_sup)
    )


def add_binary_label(df, source_col="Churn", label_col="label"):
    """Convertit la colonne cible Churn ('Yes'/'No') en binaire 1.0 / 0.0."""
    from pyspark.sql import functions as F

    return df.withColumn(
        label_col,
        F.when(F.trim(F.col(source_col)) == "Yes", F.lit(1.0)).otherwise(
            F.lit(0.0)
        ),
    )


def compute_class_weights(
    train_df, label_col="label", weight_col="class_weight"
):
    """Ponderation inversement proportionnelle (train uniquement)."""
    from pyspark.sql import functions as F

    counts = {
        row[label_col]: row["count"]
        for row in train_df.groupBy(label_col).count().collect()
    }
    n_neg = float(counts.get(0.0, 1))
    n_pos = float(counts.get(1.0, 1))
    n_total = n_neg + n_pos
    w_neg = n_total / (2.0 * n_neg)
    w_pos = n_total / (2.0 * n_pos)
    return train_df.withColumn(
        weight_col,
        F.when(F.col(label_col) == 1.0, F.lit(w_pos)).otherwise(F.lit(w_neg)),
    )


def build_preprocessing_stages():
    """Construit les etapes Imputer -> StringIndexer -> OneHot -> Scaler."""
    from pyspark.ml.feature import (
        Imputer,
        OneHotEncoder,
        StandardScaler,
        StringIndexer,
        VectorAssembler,
    )

    imp_out = ["{}_imp".format(c) for c in IMPUTE_NUMERIC_COLS]
    imputer = Imputer(
        strategy="median",
        inputCols=list(IMPUTE_NUMERIC_COLS),
        outputCols=imp_out,
    )

    indexers = [
        StringIndexer(
            inputCol=col_name,
            outputCol="{}_idx".format(col_name),
            handleInvalid="keep",
        )
        for col_name in CATEGORICAL_COLS
    ]

    indexed_cols = ["{}_idx".format(c) for c in CATEGORICAL_COLS]
    encoded_cols = ["{}_ohe".format(c) for c in CATEGORICAL_COLS]
    encoder = OneHotEncoder(
        inputCols=indexed_cols,
        outputCols=encoded_cols,
        handleInvalid="keep",
    )

    assembler_inputs = list(NUMERIC_FEATURE_COLS) + encoded_cols
    assembler = VectorAssembler(
        inputCols=assembler_inputs,
        outputCol="raw_features",
        handleInvalid="keep",
    )

    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withStd=True,
        withMean=False,
    )

    return [imputer] + indexers + [encoder, assembler, scaler]
