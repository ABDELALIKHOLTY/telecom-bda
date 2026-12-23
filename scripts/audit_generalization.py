"""Audit fixed cutoffs and compare real holdouts with unlabelled examples."""
import json
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.base import clone
from sklearn.metrics import roc_auc_score

ROOT = Path("reports")


def evaluate(y, prob, cutoff, inclusive):
    y = np.asarray(y)
    prob = np.asarray(prob)
    if set(y) != {0, 1} or not np.isfinite(prob).all():
        raise ValueError("Invalid labels or probabilities")
    alert = prob >= cutoff if inclusive else prob > cutoff
    tp = int(y[alert].sum())
    fp = int(alert.sum()) - tp
    fn = int(y.sum()) - tp
    tn = len(y)-tp-fp-fn
    return dict(n=len(y), tp=tp, fp=fp, fn=fn, tn=tn,
                auc=float(roc_auc_score(y, prob)),
                precision=tp/max(tp+fp, 1), recall=tp/(tp+fn),
                accuracy=(tp+tn)/len(y))


def audit(df, original, oof, cutoff, inclusive):
    real = df.label >= 0
    subsets = {"train": df.fold >= 0, "test": df.fold == -1,
               "novel": df.novel == 1, "stress": real}
    subsets.update({f"group_{k}": df.stress == k for k in range(5)})
    report = {}
    for name, mask in subsets.items():
        scores = original if name in ("train", "test", "novel") else oof
        report[name] = evaluate(df.label[mask], scores[mask],
                                cutoff, inclusive)
        print(name, report[name])
    report["fictional"] = list(original[~real])
    return report


def extra(df):
    saved = joblib.load(Path("models/uci_iran_extra_trees_sklearn.joblib"))
    x = df[saved["columns"]]
    model = saved["models"][0]
    original = model.predict_proba(x)[:, 1]
    oof = np.full(len(df), np.nan)
    for k in range(5):
        fit = (df.stress >= 0) & (df.stress != k)
        val = df.stress == k
        fitted = clone(model).fit(x[fit], df.label[fit])
        oof[val] = fitted.predict_proba(x[val])[:, 1]
    return audit(df, original, oof, saved["threshold"], True)


def spark(df):
    raw = json.loads((ROOT / "audit-spark.json").read_text())
    original, stress = [
        np.array([raw[key].get(str(i), np.nan) for i in df.rid])
        for key in ("original", "stress")]
    return audit(df, original, stress, .45, False)


if __name__ == "__main__":
    data = pd.read_csv(Path("data/uci/audit-input.csv"))
    for name, run, reference in [
        ("extra", extra, "uci-results"), ("spark", spark, "uci-spark")
    ]:
        report = run(data)
        prior = json.loads((ROOT / (reference + ".json")).read_text())["test"]
        keys = ("tp", "tn", "fp", "fn")
        if any(prior[k] != report["test"][k] for k in keys):
            raise RuntimeError("Historical predictions differ")
        (ROOT / ("audit-" + name + "-summary.json")).write_text(
            json.dumps(report, indent=2), encoding="utf8")
