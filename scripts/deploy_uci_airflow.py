"""Publish frozen Iranian Churn demo inputs and the trained Spark pipeline."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import uuid
import zipfile

if __package__:
    from .uci_churn import read, splits
else:
    from uci_churn import read, splits

ROOT = Path(__file__).resolve().parents[1]
MODEL = "/data/models/uci_iran_rf_s3_v1"
DATA = "/data/ml/uci_iran_holdout_v1.csv"
ARCHIVE_SHA = (
    "976c34596a8c8845947fdb51a2296fadf3706fb1c4acaee75cdc8ef335d15097"
)


HOLDOUT_SHA = (
    "cead4d167874fa479dcd2799d11f5108b1f607426c9f6a9a9d21952bf07754d7"
)


def prepare():
    archive = ROOT / "models/uci_iran_rf_spark.zip"
    info = json.loads((ROOT / "reports/uci-results.json").read_text())
    if hashlib.sha256(archive.read_bytes()).hexdigest() != ARCHIVE_SHA:
        raise ValueError("This release requires the evaluated Spark archive")
    csv = ROOT / "data/uci/uci563.csv"
    x, y, groups = read(csv)
    if hashlib.sha256(csv.read_bytes()).hexdigest() != info["sha256"]:
        raise ValueError("Unexpected source CSV")
    _, test = next(splits(x, y, groups, 42))
    rows = x.iloc[test].copy()
    if len(rows) != 622 or list(rows) != info["features"]:
        raise ValueError("Unexpected UCI demo schema or size")
    rows.insert(0, "customer_id", [f"UCI-{i:04d}" for i in rows.index])
    payload = rows.to_csv(index=False, lineterminator="\n").encode("utf8")
    if hashlib.sha256(payload).hexdigest() != HOLDOUT_SHA:
        raise ValueError("Unexpected UCI test split, check requirements-uci.txt")
    print("Verified Spark model, UCI source and 622 unlabeled holdout rows")
    return archive, payload


def deploy(archive, payload):
    cmd = ["docker", "exec", "namenode", "hdfs", "dfs"]
    for dest in (MODEL, DATA):
        check = subprocess.run(cmd + ["-test", "-e", dest])
        if check.returncode == 0:
            raise FileExistsError(dest + " already deployed")
        if check.returncode != 1:
            check.check_returncode()
    remote = "/tmp/uci-stage-" + uuid.uuid4().hex
    with tempfile.TemporaryDirectory() as tmp:
        with zipfile.ZipFile(archive) as z:
            z.extractall(tmp)
        (Path(tmp) / "input.csv").write_bytes(payload)
        subprocess.run(["docker", "cp", tmp, "namenode:" + remote],
                       check=True)
    for source, dest in [("uci-spark-model", MODEL), ("input.csv", DATA)]:
        subprocess.run(cmd + ["-put", remote + "/" + source, dest], check=True)
        print("Published", dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-only", action="store_true",
                        help="Verify the model and input without Docker or HDFS")
    args = parser.parse_args()
    verified = prepare()
    if not args.check_only:
        deploy(*verified)
