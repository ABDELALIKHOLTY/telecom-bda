"""Prepare anonymous audit inputs without changing the frozen split."""
from pathlib import Path
import pandas as pd
from sklearn.model_selection import StratifiedGroupKFold

# Fictional counterfactual pairs, no ground truth.
EXAMPLES = [
    [1, 0, 39, 3, 9200, 126, 160, 48, 2, 30],
    [1, 1, 39, 3, 9200, 126, 160, 48, 2, 30],
    [7, 0, 32, 1, 942, 18, 3, 7, 1, 25],
    [7, 1, 32, 1, 942, 18, 3, 7, 1, 25],
    [3, 0, 36, 2, 3591, 54, 23, 19, 1, 45],
    [3, 1, 36, 2, 3591, 54, 23, 19, 1, 45],
]


def prepare(frame):
    cols = frame.columns[:10].tolist()
    x = frame[cols]
    groups = x.iloc[:, 4:8].floordiv([600, 10, 20, 5]).astype(int)
    codes = pd.util.hash_pandas_object(groups, index=False)
    original = frame.fold >= 0
    known = set(map(tuple, x[original].values))
    if known.intersection(map(tuple, x[~original].values)):
        raise ValueError("Duplicate test profiles")
    if set(map(tuple, x.values)).intersection(map(tuple, EXAMPLES)):
        raise ValueError("Previously seen example")
    data = frame.copy()
    data["novel"] = (~codes.isin(codes[original])).astype(int)
    cv = StratifiedGroupKFold(5, shuffle=True, random_state=2026)
    for k, (tr, te) in enumerate(cv.split(x, frame.label, codes)):
        if set(codes.iloc[tr]) & set(codes.iloc[te]):
            raise ValueError("Similar usage across folds")
        data.loc[frame.index[te], "stress"] = k
    data["stress"] = data.stress.astype(int)
    fake = pd.DataFrame(EXAMPLES, columns=cols).assign(
        label=-1, fold=-2, novel=-1, stress=-1)
    print("Usage groups", codes.nunique(), "novel", data.novel.sum())
    return pd.concat([data, fake], ignore_index=True).assign(
        rid=range(len(data)+len(fake)))


if __name__ == "__main__":
    path = Path("data/uci")
    prepare(pd.read_csv(path / "uci-folds.csv")).to_csv(
        path / "audit-input.csv", index=False)
