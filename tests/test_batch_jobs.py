"""Tests unitaires pour les jobs Batch PySpark (CDC 4.3, 6.2)."""

from unittest.mock import MagicMock, patch

import pytest

import batch_utils as bu
import benchmark_1m_cdr as bench
import job_cell_analysis as jca
import job_churn_scoring as jcs
import job_daily_kpi as jdk
import job_top_clients as jtc


def test_build_cell_metadata_rows_generates_500_unique_cells():
    """Le referentiel contient 500 cellules distinctes sur 6 zones."""
    rows = bu.build_cell_metadata_rows(500)
    assert len(rows) == 500
    cell_ids = {r[0] for r in rows}
    zones = {r[1] for r in rows}
    assert len(cell_ids) == 500
    assert rows[0][0] == "CELL_MEK_001"
    assert rows[-1][0] == "CELL_MEK_500"
    assert len(zones) == 6
    assert 33.0 <= rows[0][3] <= 35.0
    assert -8.0 <= rows[0][4] <= -4.0


def test_classify_congestion_levels():
    """Verifie les seuils de congestion reseau."""
    assert bu.classify_congestion(16.0, 100) == "CRITIQUE"
    assert bu.classify_congestion(5.0, 501) == "CRITIQUE"
    assert bu.classify_congestion(9.5, 100) == "ELEVE"
    assert bu.classify_congestion(2.0, 300) == "ELEVE"
    assert bu.classify_congestion(4.0, 120) == "NORMAL"


def test_classify_churn_risk_segments():
    """Verifie la segmentation du risque de churn."""
    assert bu.classify_churn_risk(0.31) == "LOW"
    assert bu.classify_churn_risk(0.310001) == "MEDIUM"
    assert bu.classify_churn_risk(0.69) == "MEDIUM"
    assert bu.classify_churn_risk(0.70) == "HIGH"
    assert bu.classify_churn_risk(0.35, threshold=0.50) == "LOW"
    assert bu.classify_churn_risk(0.85) == "HIGH"
    assert bu.classify_churn_risk(0.55) == "MEDIUM"
    assert bu.classify_churn_risk(0.15) == "LOW"


def test_save_processed_and_hive_writes_both():
    """save_processed_and_hive ecrit Parquet et insere dans Hive."""
    mock_df = MagicMock()
    bu.save_processed_and_hive(
        mock_df, "/processed/out", "telecom_bda.tbl", write_hive=True
    )
    assert mock_df.write.mode.call_count == 2
    mock_df.write.mode.return_value.parquet.assert_called_once_with(
        "/processed/out"
    )
    mock_df.write.mode.return_value.insertInto.assert_called_once_with(
        "telecom_bda.tbl"
    )
    mock_df.sparkSession.sql.assert_called_once()
    assert "UNSET TBLPROPERTIES" in mock_df.sparkSession.sql.call_args[0][0]


def test_save_processed_and_hive_skips_hive_when_disabled():
    """N'insere pas dans Hive si write_hive=False."""
    mock_df = MagicMock()
    bu.save_processed_and_hive(
        mock_df, "/processed/out", "telecom_bda.tbl", write_hive=False
    )
    mock_df.write.mode.return_value.parquet.assert_called_once_with(
        "/processed/out"
    )
    mock_df.write.mode.return_value.insertInto.assert_not_called()


def test_parse_args_batch_jobs():
    """Verifie les options CLI des 4 jobs et du benchmark."""
    assert jdk.parse_args(["--no-hive"]).no_hive is True
    assert jca.parse_args(["--input-path", "/in"]).input_path == "/in"
    assert jtc.parse_args(["--top-n", "50"]).top_n == 50
    assert jcs.parse_args(["--model-path", "/m"]).model_path == "/m"
    assert bench.parse_args(["--rows", "5000"]).rows == 5000


@patch("job_daily_kpi.save_processed_and_hive")
@patch("job_daily_kpi.compute_daily_kpi")
@patch("job_daily_kpi.get_cell_metadata_df")
@patch("job_daily_kpi.create_spark_session")
def test_job_daily_kpi_run_job(
    mock_spark_fn, mock_cells_fn, mock_compute_fn, mock_save_fn
):
    """run_job met en cache le resultat, calcule les KPI et libere le cache."""
    mock_spark = MagicMock()
    mock_cdr = MagicMock()
    mock_spark.read.parquet.return_value = mock_cdr
    mock_spark_fn.return_value = mock_spark
    mock_kpi = MagicMock()
    mock_kpi.count.return_value = 18
    mock_compute_fn.return_value = mock_kpi

    result = jdk.run_job(input_path="/in", output_path="/out", write_hive=True)

    assert result == 18
    mock_save_fn.assert_called_once_with(
        mock_kpi, "/out", jdk.DAILY_KPI_TABLE, write_hive=True
    )
    mock_kpi.persist.assert_called_once()
    mock_kpi.unpersist.assert_called_once()


@patch("job_cell_analysis.save_processed_and_hive")
@patch("job_cell_analysis.compute_cell_performance")
@patch("job_cell_analysis.get_cell_metadata_df")
@patch("job_cell_analysis.create_spark_session")
def test_job_cell_analysis_run_job(
    mock_spark_fn, mock_cells_fn, mock_compute_fn, mock_save_fn
):
    """run_job calcule les performances cellules et libere le cache."""
    mock_spark = MagicMock()
    mock_cdr = MagicMock()
    mock_spark.read.parquet.return_value = mock_cdr
    mock_spark_fn.return_value = mock_spark
    mock_cell = MagicMock()
    mock_cell.count.return_value = 500
    mock_compute_fn.return_value = mock_cell

    result = jca.run_job(input_path="/in", output_path="/out", write_hive=True)

    assert result == 500
    mock_save_fn.assert_called_once_with(
        mock_cell, "/out", jca.CELL_PERF_TABLE, write_hive=True
    )
    mock_cell.persist.assert_called_once()
    mock_cell.unpersist.assert_called_once()


@patch("job_top_clients.save_processed_and_hive")
@patch("job_top_clients.compute_top_clients")
@patch("job_top_clients.get_cell_metadata_df")
@patch("job_top_clients.create_spark_session")
def test_job_top_clients_run_job(
    mock_spark_fn, mock_cells_fn, mock_compute_fn, mock_save_fn
):
    """run_job calcule le Top N clients et libere le cache."""
    mock_spark = MagicMock()
    mock_cdr = MagicMock()
    mock_spark.read.parquet.return_value = mock_cdr
    mock_spark_fn.return_value = mock_spark
    mock_top = MagicMock()
    mock_top.count.return_value = 100
    mock_compute_fn.return_value = mock_top

    result = jtc.run_job(
        input_path="/in", output_path="/out", top_n=100, write_hive=False
    )

    assert result == 100
    mock_save_fn.assert_called_once_with(
        mock_top, "/out", jtc.TOP_CLIENTS_TABLE, write_hive=False
    )
    mock_top.persist.assert_called_once()
    mock_top.unpersist.assert_called_once()


@patch("job_churn_scoring.hdfs_path_exists", return_value=False)
@patch("job_churn_scoring.create_spark_session")
def test_job_churn_scoring_handles_missing_model(
    mock_spark_fn, mock_exists_fn, capsys
):
    with pytest.raises(RuntimeError, match="Modele absent"):
        jcs.run_job(write_hive=False)


@patch("job_churn_scoring.hdfs_path_exists", side_effect=[True, False])
@patch("job_churn_scoring.create_spark_session")
def test_job_churn_scoring_handles_missing_dataset(
    mock_spark_fn, mock_exists_fn, capsys
):
    with pytest.raises(RuntimeError, match="Dataset absent"):
        jcs.run_job(write_hive=False)


@patch("job_churn_scoring.save_processed_and_hive")
@patch("job_churn_scoring.format_predictions")
@patch("job_churn_scoring.prepare_client_features")
@patch("job_churn_scoring.hdfs_path_exists", return_value=True)
@patch("job_churn_scoring.create_spark_session")
def test_job_churn_scoring_runs_when_model_exists(
    mock_spark_fn,
    mock_exists_fn,
    mock_prep_fn,
    mock_fmt_fn,
    mock_save_fn,
):
    """Score les clients et ecrit les predictions quand le modele existe."""
    mock_ml = MagicMock()
    mock_pred = MagicMock()
    mock_pred.count.return_value = 7043
    mock_fmt_fn.return_value = mock_pred

    with patch.dict("sys.modules", {"pyspark.ml": mock_ml}):
        res = jcs.run_job(write_hive=True)

    assert res == 7043
    mock_ml.PipelineModel.load.assert_called_once()
    mock_save_fn.assert_called_once()


def test_hdfs_path_exists_calls_hadoop_fs():
    """hdfs_path_exists interroge FileSystem.exists via JVM."""
    mock_spark = MagicMock()
    mock_fs = MagicMock()
    mock_fs.exists.return_value = True
    jvm = mock_spark.sparkContext._jvm
    jvm.org.apache.hadoop.fs.FileSystem.get.return_value = mock_fs
    exists = jcs.hdfs_path_exists(mock_spark, "hdfs://namenode:9000/data")
    assert exists is True


@patch("benchmark_1m_cdr.compute_top_clients")
@patch("benchmark_1m_cdr.compute_cell_performance")
@patch("benchmark_1m_cdr.compute_daily_kpi")
@patch("benchmark_1m_cdr.get_cell_metadata_df")
@patch("benchmark_1m_cdr.build_synthetic_cdr_df")
@patch("benchmark_1m_cdr.create_spark_session")
def test_benchmark_1m_cdr_run_benchmark(
    mock_spark_fn,
    mock_build_fn,
    mock_cells_fn,
    mock_kpi_fn,
    mock_cell_fn,
    mock_top_fn,
):
    """run_benchmark genere, execute les 3 jobs et retourne la duree."""
    mock_spark = MagicMock()
    mock_cdr = MagicMock()
    mock_cdr.count.return_value = 1000000
    mock_spark.read.parquet.return_value.cache.return_value = mock_cdr
    mock_spark_fn.return_value = mock_spark

    with patch.object(bench, "verify_outputs") as verify, patch.object(
        bench.time, "perf_counter", side_effect=[0, 400, 402, 410, 415, 420]
    ):
        elapsed = bench.run_benchmark(num_rows=1000000)
    verify.assert_called_once()
    assert elapsed == 20

    assert elapsed < 300.0
    mock_build_fn.assert_called_once_with(mock_spark, num_rows=1000000)
    mock_cdr.unpersist.assert_called_once()


@patch("benchmark_1m_cdr.run_benchmark")
@patch("benchmark_1m_cdr.parse_args")
@patch("job_churn_scoring.run_job")
@patch("job_churn_scoring.parse_args")
@patch("job_top_clients.run_job")
@patch("job_top_clients.parse_args")
@patch("job_cell_analysis.run_job")
@patch("job_cell_analysis.parse_args")
@patch("job_daily_kpi.run_job")
@patch("job_daily_kpi.parse_args")
def test_mains_delegate_to_run_job(
    mock_dk_p,
    mock_dk_r,
    mock_ca_p,
    mock_ca_r,
    mock_tc_p,
    mock_tc_r,
    mock_cs_p,
    mock_cs_r,
    mock_b_p,
    mock_b_r,
):
    """Les points d'entree CLI transmettent les bons parametres."""
    mock_dk_p.return_value = MagicMock(
        input_path="/in", output_path="/out", no_hive=True
    )
    jdk.main()
    mock_dk_r.assert_called_once_with(
        input_path="/in", output_path="/out", write_hive=False
    )

    mock_ca_p.return_value = MagicMock(
        input_path="/in", output_path="/out", no_hive=False
    )
    jca.main()
    mock_ca_r.assert_called_once_with(
        input_path="/in", output_path="/out", write_hive=True
    )

    mock_tc_p.return_value = MagicMock(
        input_path="/in", output_path="/out", top_n=50, no_hive=True
    )
    jtc.main()
    mock_tc_r.assert_called_once_with(
        input_path="/in", output_path="/out", top_n=50, write_hive=False
    )

    mock_cs_p.return_value = MagicMock(
        input_path="/ds", model_path="/m", output_path="/out", no_hive=False
    )
    jcs.main()
    mock_cs_r.assert_called_once_with(
        input_path="/ds", model_path="/m", output_path="/out", write_hive=True
    )

    mock_b_p.return_value = MagicMock(rows=1000)
    bench.main()
    mock_b_r.assert_called_once_with(num_rows=1000)
