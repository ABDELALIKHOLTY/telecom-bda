"""Contract checks for the UCI batch served by Airflow."""
import sys
from unittest.mock import MagicMock, patch

import pytest

import job_uci_scoring as job


FEATURES = [f"usage_{i}" for i in range(10)]


@pytest.mark.parametrize("bad", [
    ["label"] + FEATURES, FEATURES + ["fold"], FEATURES[::-1],
    ["Churn"] + FEATURES[1:], FEATURES[:-1],
])
def test_reject_mismatched_inputs(bad):
    with pytest.raises(ValueError):
        job.check_schema(["customer_id"] + bad, FEATURES)


def test_reject_ibm_model():
    with pytest.raises(ValueError):
        job.run("churn_model_s3_cv_2212", job.INPUT)


@pytest.mark.parametrize("n", [621, 622])
def test_validate_before_publish(n):
    sql = MagicMock()
    col = sql.functions.col.return_value
    col.__gt__.return_value = col
    col.__eq__.return_value = col
    ml = MagicMock()
    model = ml.PipelineModel.load.return_value
    assembler, forest = MagicMock(), MagicMock()
    assembler.getInputCols.return_value = FEATURES
    forest.getThresholds.return_value = [0.55, 0.45]
    model.stages = [assembler, forest]
    spark, scored = MagicMock(), MagicMock()
    spark.read.csv.return_value.columns = ["customer_id"] + FEATURES
    result = scored.select.return_value.persist.return_value
    result.agg.return_value.first.return_value = (622, n, 622, 91)
    with patch.dict(sys.modules, {"pyspark.ml": ml,
                                  "pyspark.sql": sql}), \
            patch.object(job, "create_spark_session", return_value=spark), \
            patch.object(job, "score_and_risk",
                         return_value=(scored, MagicMock())), \
            patch.object(job, "save_processed_and_hive") as publish:
        if n == 622:
            job.run(job.MODEL, job.INPUT)
            publish.assert_called_once_with(
                result, job.OUTPUT, "telecom_bda.uci_churn_predictions")
        else:
            with pytest.raises(ValueError, match="Invalid UCI"):
                job.run(job.MODEL, job.INPUT)
            publish.assert_not_called()
    spark.stop.assert_called_once()
