"""Offline checks for the independent UCI exercise."""
import importlib
import json
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pytest.importorskip("sklearn")
from scripts import uci_churn as u  # noqa: E402
from scripts import uci_blocks as blocks  # noqa: E402


def test_groups_and_features(tmp_path):
    frame = pd.DataFrame(np.zeros((3150, 14)), columns=[
        "Status", "Age Group", "Customer Value", "Churn",
        *[str(i) for i in range(10)]])
    frame["0"] = np.arange(len(frame)) // 2
    frame["Churn"] = frame["0"] % 2
    csv = tmp_path / "test.csv"
    frame.to_csv(csv, index=False)
    x, y, g = u.read(csv)
    assert x.shape == (3150, 10)
    assert set(x.columns).isdisjoint({"Status", "Customer Value", "Churn"})
    for a, b in u.splits(x, y, g, 42):
        assert not set(g.iloc[a]) & set(g.iloc[b])


def test_confusion_matrix():
    m = u.metrics([0, 0, 1, 1], np.array([.3, .6, .2, .8]), .6)
    assert [m[k] for k in ["tp", "fp", "fn", "tn"]] == [1, 1, 1, 1]
    assert not m["passed"]
    assert u.choose([0, 1], np.array([.05, .95]))["passed"]


def test_full_local_comparison(tmp_path):
    rng = np.random.default_rng(42)
    frame = pd.DataFrame(rng.random((300, 10)), columns=[
        "Call Failure", "Complains", "Subscription Length", "Charge Amount",
        "Seconds of Use", "Frequency of use", "Frequency of SMS",
        "Distinct Called Numbers", "Tariff Plan", "Age"])
    y = (frame["Complains"] > .7).astype(int)
    m = u.candidates()["Forest"].set_params(n_estimators=4, n_jobs=1)
    with patch.object(u, "candidates", return_value={"Forest": m,
                      "ExtraTrees": m, "HistGB": m}), patch.object(
                          blocks, "candidates",
                          return_value={"ExtraTrees": m}):
        report = u.benchmark(frame, y, frame.index.to_series(), tmp_path)
        artifact = tmp_path / "models/uci_iran_extra_trees_sklearn.joblib"
        assert artifact.is_file()
        tagged = pd.read_csv(tmp_path / "data/uci/uci-folds.csv")
        assert report["test"]["n"] == sum(tagged.fold == -1)
        assert len(blocks.ablate(tagged)) == 4


def test_spark_protocol(tmp_path):
    fake = {name: MagicMock() for name in (
        "pyspark", "pyspark.ml", "pyspark.ml.classification",
        "pyspark.ml.evaluation", "pyspark.ml.feature", "pyspark.sql")}
    with patch.dict(sys.modules, fake):
        job = importlib.import_module("scripts.uci_spark")
        session = fake["pyspark.sql"].SparkSession
        spark = session.builder.appName().config().getOrCreate()
        df = spark.read.csv.return_value
        df.columns = [str(i) for i in range(10)] + ["label", "fold"]
        df.filter().cache().count.return_value = 2528
        pipeline = fake["pyspark.ml"].Pipeline.return_value
        pred = pipeline.fit().transform().cache()
        pred.select().collect.return_value = [
            SimpleNamespace(label=0, probability=[1., 0.]),
            SimpleNamespace(label=1, probability=[0., 1.])]
        pred.filter().count.return_value = 1
        ev = fake["pyspark.ml.evaluation"].BinaryClassificationEvaluator
        ev.return_value.evaluate.return_value = 1.
        output = tmp_path / "spark.json"
        job.run("input", "folder", output)
        report = json.loads(output.read_text())
        assert len(report["fold_auc"]) == 5
        assert report["test"]["recall"] == 1.
        pipeline.fit().save.assert_called_once_with("folder/model")


def test_airflow_model_is_shipped_and_pinned():
    import hashlib
    import zipfile
    from scripts import deploy_uci_airflow as release

    archive = release.ROOT / "models/uci_iran_rf_spark.zip"
    assert hashlib.sha256(archive.read_bytes()).hexdigest() == release.ARCHIVE_SHA
    with zipfile.ZipFile(archive) as model:
        assert model.testzip() is None
        assert any(n.startswith("uci-spark-model/metadata/")
                   for n in model.namelist())
