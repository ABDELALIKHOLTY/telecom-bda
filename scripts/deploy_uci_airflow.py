"""Publish frozen Iranian Churn demo inputs and the trained Spark pipeline."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import uuid
import zipfile

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
MODEL = "/data/models/uci_iran_rf_s3_v1"
DATA = "/data/ml/uci_iran_holdout_v1.csv"
ARCHIVE_SHA = (
    "976c34596a8c8845947fdb51a2296fadf3706fb1c4acaee75cdc8ef335d15097"
)


def demo_rows(df, features):
    if set(df) != set(features) | {"fold", "label"} or len(features) != 10:
        raise ValueError("Unexpected UCI schema")
    if df.groupby(features).fold.nunique().max() != 1:
        raise ValueError("Profile shared across folds")
    test = df.loc[df.fold == -1, features].copy()
    test.insert(0, "customer_id", [f"UCI-{i:04d}" for i in test.index])
    return test


def deploy():
    archive = ROOT / "models/uci_iran_rf_spark.zip"
    info = json.loads((ROOT / "reports/uci-results.json").read_text())
    csv = ROOT / "data/uci/uci563.csv"
    if hashlib.sha256(csv.read_bytes()).hexdigest() != info["sha256"]:
        raise ValueError("Unexpected source CSV")
    if hashlib.sha256(archive.read_bytes()).hexdigest() != ARCHIVE_SHA:
        raise ValueError("This release requires the evaluated Spark archive")
    from uci_churn import read, splits
    x, y, groups = read(csv)
    _, test = next(splits(x, y, groups, 42))
    df = pd.read_csv(ROOT / "data/uci/uci-folds.csv")
    rows = demo_rows(df, info["features"])
    pd.testing.assert_frame_equal(rows.iloc[:, 1:], x.iloc[test])
    if len(rows) != 622 or not df.label.eq(y).all():
        raise ValueError("Unexpected test split")
    remote = "/tmp/uci-stage-" + uuid.uuid4().hex
    with tempfile.TemporaryDirectory() as tmp:
        with zipfile.ZipFile(archive) as z:
            z.extractall(tmp)
        rows.to_csv(Path(tmp) / "input.csv", index=False)
        subprocess.run(["docker", "cp", tmp, "namenode:" + remote],
                       check=True)
    for source, dest in [("uci-spark-model", MODEL), ("input.csv", DATA)]:
        cmd = ["docker", "exec", "namenode", "hdfs", "dfs"]
        if subprocess.run(cmd + ["-test", "-e", dest]).returncode == 0:
            raise FileExistsError(dest + " already deployed")
        subprocess.run(cmd + ["-put", remote + "/" + source, dest], check=True)
        print("Published", dest)


if __name__ == "__main__":
    deploy()
