"""Compare operating points on the MLlib training folds, excluding test."""
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier as HGB
from sklearn.ensemble import RandomForestClassifier as RF
from sklearn.linear_model import LogisticRegression as LR
from sklearn.metrics import average_precision_score, precision_recall_curve
from sklearn.metrics import roc_auc_score
from sklearn.preprocessing import StandardScaler


def frontier(y, score):
    if len(set(y)) != 2:
        raise ValueError("Both classes required")
    p, r, t = precision_recall_curve(y, score)
    p, r = p[:-1], r[:-1]

    def best(mask, objective):
        ids = np.flatnonzero(mask)
        if not len(ids):
            return None
        i = ids[objective[ids].argmax()]
        return dict(precision=p[i], recall=r[i], cutoff_inclusive=t[i])

    return dict(auc=roc_auc_score(y, score),
                ap=average_precision_score(y, score),
                at70=best(r >= .70, p), at75=best(p >= .75, r),
                joint=bool(np.any((p >= .75) & (r >= .70))))


def compare(csv, mapping, output):
    from catboost import CatBoostClassifier
    folds = pd.Series(json.loads(Path(mapping).read_text()))
    raw = pd.read_csv(csv, index_col="customerID")
    if not raw.index.is_unique or set(folds) != set(range(5)):
        raise ValueError("Invalid customers or folds")
    x = raw.loc[folds.index].copy()
    y = x.pop("Churn").eq("Yes").astype(int)
    x.TotalCharges = pd.to_numeric(x.TotalCharges, errors="coerce")
    extra = x.copy()
    extra["avg_spend"] = x.TotalCharges / x.tenure.clip(lower=1)
    extra["gap"] = x.MonthlyCharges - extra.avg_spend
    extra["new"] = (x.tenure <= 6).astype(int)
    fiber = x.InternetService == "Fiber optic"
    extra["fiber_no_help"] = (fiber & (x.TechSupport == "No")).astype(int)
    extra["monthly_fiber"] = (fiber & (x.Contract == "Month-to-month")).astype(
        int)
    clfs = {
        "LR": LR(C=.1, max_iter=500),
        "LR balanced": LR(C=.1, class_weight="balanced", max_iter=500),
        "RF 6": RF(n_estimators=180, max_depth=6, random_state=42, n_jobs=2),
        "RF 12": RF(n_estimators=180, max_depth=12, min_samples_leaf=8,
                    random_state=42, n_jobs=2),
        "HistGB 7": HGB(max_leaf_nodes=7, max_iter=110, learning_rate=.045,
                        l2_regularization=2, random_state=42),
        "HistGB 15": HGB(max_leaf_nodes=15, max_iter=140, learning_rate=.04,
                         l2_regularization=5, random_state=42),
    }
    cats = {"CatBoost base": (x, 5, 200, .05),
            "CatBoost enriched": (extra, 5, 200, .05),
            "CatBoost 4": (extra, 4, 250, .04)}
    scores = {k: np.zeros(len(y)) for k in [*clfs, *cats]}
    for fold in range(5):
        val = folds == fold
        train = ~val
        a = pd.get_dummies(extra[train], dtype=float)
        b = pd.get_dummies(extra[val], dtype=float).reindex(
            columns=a.columns, fill_value=0)
        med = a.median()
        scale = StandardScaler().fit(a.fillna(med))
        for name, clf in clfs.items():
            clf.fit(scale.transform(a.fillna(med)), y[train])
            scores[name][val] = clf.predict_proba(
                scale.transform(b.fillna(med)))[:, 1]
        for name, (data, depth, iters, rate) in cats.items():
            clf = CatBoostClassifier(
                iterations=iters, depth=depth, learning_rate=rate,
                random_seed=42, thread_count=2, verbose=False,
                allow_writing_files=False)
            categorical = data.select_dtypes(exclude="number").columns.tolist()
            clf.fit(data[train], y[train], cat_features=categorical)
            scores[name][val] = clf.predict_proba(data[val])[:, 1]
        print("Completed fold", fold + 1, flush=True)
    scores["Blend"] = np.mean([scores[k] for k in (
        "CatBoost enriched", "HistGB 7", "LR", "RF 6")], axis=0)
    results = {k: frontier(y, pred) for k, pred in scores.items()}
    Path(output).write_text(json.dumps(results, indent=2), encoding="utf8")


if __name__ == "__main__":
    compare(*sys.argv[1:])
