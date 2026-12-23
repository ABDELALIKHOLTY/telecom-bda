"""Compare the historical RF cutoff with two training-only policies."""
import json
import sys
from collections import Counter
from itertools import groupby
from math import isfinite
from pathlib import Path


def metrics(tp, count, positives, threshold):
    return dict(threshold=threshold, precision=tp / count if count else 0,
                recall=tp / positives, tp=tp, fp=count - tp, fn=positives - tp)


def operating_points(rows):
    """Sweep tied scores together. Prediction is positive at score >= t."""
    if {row[0] for row in rows} != {0, 1}:
        raise ValueError("Both labels required")
    positives = sum(row[0] for row in rows)
    ranked = sorted(rows, key=lambda row: -row[1])
    tp = count = 0
    for prob, group in groupby(ranked, key=lambda row: row[1]):
        if not isfinite(prob) or not 0 <= prob <= 1:
            raise ValueError("Invalid probability")
        for row in group:
            tp += row[0]
            count += 1
        yield metrics(tp, count, positives, prob)


def choose(rows):
    points = list(operating_points(rows))
    at70 = max((m for m in points if m["recall"] >= .70),
               key=lambda m: (m["precision"], m["recall"]))
    at75 = max((m for m in points if m["precision"] >= .75),
               key=lambda m: (m["recall"], m["precision"]), default=None)
    return {"at70": at70, "at75": at75, "joint": at70["precision"] >= .75}


def report(training, test):
    policies = choose(training)
    positives = sum(r[0] for r in test)
    observed = {}
    for name, threshold in [
        ("current", .31), ("old", .50),
        ("at70", policies["at70"]["threshold"]),
        ("at75", policies["at75"]["threshold"] if policies["at75"] else None),
    ]:
        if threshold is None:
            continue
        alerts = [r for r in test if (r[1] > threshold if name in
                  ("current", "old") else r[1] >= threshold)]
        observed[name] = metrics(sum(r[0] for r in alerts), len(alerts),
                                 positives, threshold)
    by_contract = {
        label: dict(Counter(r[2] for r in test
                            if r[0] == value and r[1] > .31))
        for label, value in [("false_positive", 0), ("true_positive", 1)]
    }
    return dict(validation=policies, historical_test=observed,
                alerts_by_contract=by_contract)


if __name__ == "__main__":
    cv, holdout, destination = map(Path, sys.argv[1:])
    result = report(json.loads(cv.read_text()),
                    json.loads(holdout.read_text()))
    destination.write_text(json.dumps(result, indent=2), encoding="utf8")
