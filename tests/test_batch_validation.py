"""Checks for batch acceptance gates and shared scoring features."""
import sys
from unittest.mock import MagicMock, patch

import pytest

import benchmark_1m_cdr as bench
import churn_features as features
import job_churn_scoring as scoring


def test_empty_predictions_do_not_replace_existing_output():
    with patch.object(scoring, "create_spark_session") as session, \
            patch.object(scoring, "hdfs_path_exists", return_value=True), \
            patch.object(scoring, "prepare_client_features") as prepare, \
            patch.object(scoring, "format_predictions") as formatted, \
            patch.object(scoring, "save_processed_and_hive") as save, \
            patch.dict(sys.modules, {"pyspark.ml": MagicMock()}):
        formatted.return_value.count.return_value = 0
        with pytest.raises(RuntimeError, match="Aucune prediction"):
            scoring.run_job()
        raw = session.return_value.read.csv.return_value
        raw.filter.assert_called_once_with("lower(trim(Churn)) = 'no'")
        prepare.assert_called_once_with(raw.filter.return_value)
        save.assert_not_called()


@pytest.mark.parametrize("rows,reason", [
    (1000000, "CDC limit exceeded"),
    (999999, "Input count mismatch"),
])
def test_invalid_benchmark(rows, reason):
    spark = MagicMock()
    cached = spark.read.parquet.return_value.cache.return_value
    cached.count.return_value = rows
    with patch.multiple(
        bench, create_spark_session=MagicMock(return_value=spark),
        build_synthetic_cdr_df=MagicMock(), get_cell_metadata_df=MagicMock(),
        compute_daily_kpi=MagicMock(), compute_cell_performance=MagicMock(),
        compute_top_clients=MagicMock(),
    ), patch.object(
        bench.time, "perf_counter", side_effect=[0, 10, 12, 20, 40, 310]
    ), pytest.raises(RuntimeError, match=reason):
        bench.run_benchmark()
    cached.unpersist.assert_called_once()


def test_output_controls():
    spark = MagicMock()
    df = spark.read.parquet.return_value
    totals = df.groupBy.return_value.sum.return_value.first
    pairs = df.select.return_value.distinct.return_value.count
    weeks = df.groupBy.return_value.count.return_value.collect
    totals.return_value = [1000000]
    pairs.return_value = 15000
    weeks.return_value = [{"count": 100}] * 5
    bench.verify_outputs(spark, "/audit", 1000000)
    weeks.return_value = [{"count": 99}] * 5
    with pytest.raises(RuntimeError, match="weekly"):
        bench.verify_outputs(spark, "/audit", 1000000)
    pairs.return_value = 14999
    with pytest.raises(RuntimeError, match="cell/day"):
        bench.verify_outputs(spark, "/audit", 1000000)
    totals.return_value = [999999]
    with pytest.raises(RuntimeError, match="daily_kpi"):
        bench.verify_outputs(spark, "/audit", 1000000)


def test_invalid_row_count():
    with pytest.raises(ValueError):
        bench.run_benchmark(0)


def test_shared_model_inputs():
    sql = MagicMock()
    ml = MagicMock()
    frame = MagicMock()
    frame.withColumn.return_value = frame
    frame.groupBy.return_value.count.return_value.collect.return_value = [
        {"label": 0.0, "count": 300}, {"label": 1.0, "count": 100}]
    with patch.dict(sys.modules, {
        "pyspark.sql": sql, "pyspark.ml.feature": ml,
    }):
        features.compute_class_weights(features.add_binary_label(
            features.prepare_client_features(frame)))
        stages = features.build_preprocessing_stages()
    names = [call.args[0] for call in frame.withColumn.call_args_list]
    assert names[-6:] == [
        "num_services", "avg_monthly_spend", "charge_ratio",
        "has_fiber_no_support", "label", "class_weight",
    ]
    sql.functions.lit.assert_any_call(2.0)
    assert len(stages) == len(features.CATEGORICAL_COLS) + 4
    ml.StandardScaler.assert_called_once_with(
        inputCol="raw_features", outputCol="features",
        withStd=True, withMean=False,
    )
