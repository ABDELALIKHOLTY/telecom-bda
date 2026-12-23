"""Training-only feature ablation on UCI. Reuses the frozen inner folds."""
import json
from pathlib import Path

import numpy as np
import pandas as pd

if __package__:
    from .uci_churn import candidates, choose
else:
    from uci_churn import candidates, choose


def ablate(data):
    train = data.loc[data.fold >= 0]
    y = train.label
    profiles = ["Subscription Length", "Charge Amount", "Tariff Plan", "Age"]
    usage = ["Seconds of Use", "Frequency of use", "Frequency of SMS",
             "Distinct Called Numbers"]
    blocks = {
        "profile": profiles,
        "profile_usage": profiles + usage,
        "without_complaints": profiles + usage + ["Call Failure"],
        "all": profiles + usage + ["Call Failure", "Complains"],
    }
    results = {}
    for name, columns in blocks.items():
        scores = np.zeros(len(train))
        x = train[[k for k in train if k in columns]]
        for i in range(5):
            val = train.fold == i
            clf = candidates()["ExtraTrees"]
            clf.fit(x[~val], y[~val])
            scores[val] = clf.predict_proba(x[val])[:, 1]
        results[name] = choose(y, scores)
        print(name, results[name], flush=True)
    return results


if __name__ == "__main__":
    frame = pd.read_csv("data/uci/uci-folds.csv")
    Path("reports/uci-blocks.json").write_text(
        json.dumps(ablate(frame), indent=2), encoding="utf8")
