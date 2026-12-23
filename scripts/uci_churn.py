"""Independent UCI 563 benchmark. Source DOI 10.24432/C5JW3Z, CC BY 4.0."""
import argparse
import hashlib
import io
import json
from pathlib import Path
import urllib.request
import zipfile

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import ExtraTreesClassifier, RandomForestClassifier
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.model_selection import StratifiedGroupKFold
from sklearn.neighbors import KNeighborsClassifier
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.svm import SVC

URL = "https://archive.ics.uci.edu/static/public/563/iranian+churn+dataset.zip"


def read(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        with urllib.request.urlopen(URL, timeout=45) as response:
            archive = zipfile.ZipFile(io.BytesIO(response.read()))
            path.write_bytes(archive.read("Customer Churn.csv"))
    data = pd.read_csv(path)
    data.columns = [" ".join(c.split()) for c in data]
    if data.shape != (3150, 14) or data.isna().any().any():
        raise ValueError("Unexpected UCI data")
    y = data.pop("Churn")
    x = data.drop(columns=["Status", "Customer Value", "Age Group"])
    groups = pd.util.hash_pandas_object(x, index=False)
    return x, y, groups


def splits(x, y, groups, seed):
    cv = StratifiedGroupKFold(5, shuffle=True, random_state=seed)
    for tr, va in cv.split(x, y, groups):
        if set(groups.iloc[tr]) & set(groups.iloc[va]):
            raise RuntimeError("Group overlap")
        yield tr, va


def metrics(y, scores, threshold):
    y = np.asarray(y)
    pos = scores >= threshold
    tp = int(y[pos].sum())
    fp = int(pos.sum()) - tp
    fn = int(y.sum()) - tp
    tn = len(y) - tp - fp - fn
    precision = tp / max(tp + fp, 1)
    recall = tp / (tp + fn)
    auc = roc_auc_score(y, scores)
    return dict(n=len(y), positives=int(y.sum()), tp=tp, fp=fp, fn=fn, tn=tn,
                precision=precision, recall=recall, auc=auc,
                accuracy=(tp+tn)/len(y), ap=average_precision_score(y, scores),
                threshold=float(threshold),
                passed=bool(auc >= .80 and precision >= .75 and recall >= .70))


def choose(y, scores):
    # Maximise the smaller of the margins above the two class targets.
    actual = np.asarray(y)
    options = []
    for t in np.arange(10, 91) / 100:
        mask = scores >= t
        hits = actual[mask].sum()
        p = hits / max(1, mask.sum())
        r = hits / actual.sum()
        options.append((min(p - .75, r - .70), p + r, t))
    return metrics(y, scores, max(options)[2])


def candidates():
    return {
        "Logistic": make_pipeline(StandardScaler(), LogisticRegression()),
        "Forest": RandomForestClassifier(n_estimators=300, max_features=.7,
                                         random_state=42, n_jobs=2),
        "ExtraTrees": ExtraTreesClassifier(n_estimators=350, max_features=.8,
                                           random_state=42, n_jobs=2),
        "HistGB": HistGradientBoostingClassifier(
            learning_rate=.08, max_iter=220, max_leaf_nodes=15,
            min_samples_leaf=8, l2_regularization=.1, random_state=42),
        "KNN": make_pipeline(StandardScaler(),
                             KNeighborsClassifier(7, weights="distance")),
        "SVM": make_pipeline(StandardScaler(), SVC(
            C=10, probability=True, random_state=42)),
    }


def benchmark(x, y, groups, root):
    folder = root / "data/uci"
    folder.mkdir(parents=True, exist_ok=True)
    models_dir = root / "models"
    models_dir.mkdir(exist_ok=True)
    tr, te = next(splits(x, y, groups, 42))
    X, Y, G = x.iloc[tr], y.iloc[tr], groups.iloc[tr]
    inner = list(splits(X, Y, G, 43))
    models = candidates()
    scores = {}
    validation = {}
    for name, model in models.items():
        pred = np.zeros(len(Y))
        for fit, val in inner:
            model.fit(X.iloc[fit], Y.iloc[fit])
            pred[val] = model.predict_proba(X.iloc[val])[:, 1]
        scores[name] = pred
        validation[name] = choose(Y, pred)
    blend = ["ExtraTrees", "Forest", "HistGB"]
    mean = np.mean([scores[k] for k in blend], axis=0)
    validation["Blend"] = choose(Y, mean)

    def rank(name):
        m = validation[name]
        return (m["auc"] >= .80, min(m["precision"]-.75, m["recall"]-.70),
                m["ap"])

    best = max(validation, key=rank)
    print("Selected before test", best, validation[best], flush=True)
    features = list(x)
    names = blend if best == "Blend" else [best]
    trained = [models[k].fit(X, Y) for k in names]
    t = validation[best]["threshold"]
    path = models_dir / "uci_iran_extra_trees_sklearn.joblib"
    joblib.dump(dict(models=trained, columns=features, threshold=t), path)
    saved = joblib.load(path)
    raw = [m.predict_proba(x.iloc[te])[:, 1] for m in saved["models"]]
    test = metrics(y.iloc[te], np.mean(raw, axis=0), saved["threshold"])
    print("Holdout", test)
    tagged = x.assign(label=y, fold=-1)
    for fold, (_, val) in enumerate(inner):
        tagged.loc[X.index[val], "fold"] = fold
    tagged.to_csv(folder / "uci-folds.csv", index=False)
    return dict(source="10.24432/C5JW3Z", n=len(x), groups=groups.nunique(),
                train=len(tr), features=features, cv=validation,
                best=best, test=test)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--csv", type=Path, default=Path("data/uci/uci563.csv"))
    args = parser.parse_args()
    result = benchmark(*read(args.csv), Path("."))
    result["sha256"] = hashlib.sha256(args.csv.read_bytes()).hexdigest()
    Path("reports/uci-results.json").write_text(
        json.dumps(result, indent=2), encoding="utf8")
