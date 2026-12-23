"""Optional local challenger. Use only training IDs exported by MLlib."""
import argparse
import json
import sys
from pathlib import Path

import pandas as pd
from catboost import CatBoostClassifier
from sklearn.metrics import roc_auc_score

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "spark-jobs/ml"))
from train_churn_model import choose_threshold  # noqa: E402


def compare(csv, folds):
    split = pd.Series(json.loads(Path(folds).read_text()))
    frame = pd.read_csv(csv, index_col="customerID").loc[split.index].copy()
    labels = frame.pop("Churn").eq("Yes").astype(int)
    frame["TotalCharges"] = pd.to_numeric(frame.TotalCharges, errors="coerce")
    cats = frame.select_dtypes(exclude="number").columns.tolist()
    scores, areas = [], []
    for fold in sorted(split.unique()):
        mask = split == fold
        clf = CatBoostClassifier(
            iterations=200, depth=5, learning_rate=0.05, random_seed=42,
            thread_count=2, verbose=False, allow_writing_files=False,
        )
        clf.fit(frame[~mask], labels[~mask], cat_features=cats)
        prob = clf.predict_proba(frame[mask])[:, 1]
        areas.append(roc_auc_score(labels[mask], prob))
        scores.extend(zip(labels[mask], prob.tolist()))
    point = choose_threshold(scores)
    point.update(cv_auc_roc=sum(areas) / len(areas), fold_auc=areas,
                 training_rows=len(frame))
    return point


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("csv")
    parser.add_argument("folds")
    args = parser.parse_args()
    print(json.dumps(compare(args.csv, args.folds), indent=2))
