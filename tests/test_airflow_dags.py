"""Tests unitaires pour les utilitaires et DAGs Apache Airflow TelecomBDA."""

import importlib
import sys
import types
from unittest.mock import MagicMock, patch

import dag_utils


class _FakeBashOperator:
    """Substitut leger pour airflow.operators.bash.BashOperator."""

    def __init__(self, task_id, bash_command, **kwargs):
        self.task_id = task_id
        self.bash_command = bash_command
        self.downstream_task_ids = set()
        self.upstream_task_ids = set()

    def _link(self, target):
        targets = target if isinstance(target, list) else [target]
        for node in targets:
            self.downstream_task_ids.add(node.task_id)
            node.upstream_task_ids.add(self.task_id)
        return target

    def __rshift__(self, other):
        return self._link(other)

    def __rrshift__(self, other):
        sources = other if isinstance(other, list) else [other]
        for src in sources:
            src._link(self)
        return self


class _FakeDAG:
    """Substitut leger pour airflow.DAG."""

    def __init__(self, dag_id, **kwargs):
        self.dag_id = dag_id
        self.kwargs = kwargs

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False


def _load_dag_module(module_name):
    """Charge un module DAG avec un mock propre du package airflow."""
    fake_airflow = types.ModuleType("airflow")
    fake_airflow.DAG = _FakeDAG
    fake_ops = types.ModuleType("airflow.operators")
    fake_bash = types.ModuleType("airflow.operators.bash")
    fake_bash.BashOperator = _FakeBashOperator

    stubbed = {
        "airflow": fake_airflow,
        "airflow.operators": fake_ops,
        "airflow.operators.bash": fake_bash,
    }
    with patch.dict(sys.modules, stubbed):
        if module_name in sys.modules:
            return importlib.reload(sys.modules[module_name])
        return importlib.import_module(module_name)


def test_dag_utils_command_builders():
    """Verifie les constructeurs de commandes Spark, Hive, HDFS et Kafka."""
    cmd_plain = dag_utils.build_spark_submit_cmd("job_daily_kpi.py")
    assert "sudo docker exec spark-master" in cmd_plain
    assert "/spark/bin/spark-submit" in cmd_plain
    assert "--packages" not in cmd_plain
    assert "--master spark://spark-master:7077" in cmd_plain
    assert "--driver-memory 640m" in cmd_plain
    assert "--executor-memory 640m" in cmd_plain
    assert cmd_plain.endswith("/opt/spark-jobs/batch/job_daily_kpi.py")

    cmd_kafka = dag_utils.build_spark_submit_cmd(
        "job_cdr_ingestion.py",
        extra_args="--once",
        packages=dag_utils.KAFKA_SPARK_PACKAGE,
        max_cores=4,
    )
    assert "--total-executor-cores 4" in cmd_kafka
    assert "--packages" not in cmd_kafka
    assert cmd_kafka.endswith("job_cdr_ingestion.py --once")

    beeline = dag_utils.build_beeline_cmd("SHOW TABLES;")
    assert 'beeline -u "jdbc:hive2://localhost:10000" -n root' in beeline
    assert "SHOW TABLES;" in beeline

    hdfs_cmd = dag_utils.build_hdfs_test_cmd("/data/raw/cdr")
    assert hdfs_cmd == (
        "sudo docker exec namenode hdfs dfs -test -d /data/raw/cdr"
    )

    kafka_cmd = dag_utils.build_kafka_topic_check_cmd("cdr-events")
    assert "--topic cdr-events" in kafka_cmd


def test_dag_utils_default_args_and_failure_callback(capsys):
    """Verifie default_args et le callback de journalisation d'echec."""
    args = dag_utils.build_default_args(retries=3, retry_delay_minutes=4)
    assert args["owner"] == "data-engineer"
    assert args["retries"] == 3
    assert args["retry_delay"].total_seconds() == 240
    assert args["depends_on_past"] is False

    mock_ti = MagicMock(task_id="run_job_daily_kpi")
    mock_dag = MagicMock(dag_id="telecom_daily_batch_analytics")
    args["on_failure_callback"](
        {
            "task_instance": mock_ti,
            "dag": mock_dag,
            "execution_date": "2026-12-09T02:00:00",
        }
    )
    out = capsys.readouterr().out
    assert "[ALERT AIRFLOW]" in out
    assert "run_job_daily_kpi" in out
    assert "telecom_daily_batch_analytics" in out


def test_hourly_cdr_ingestion_dag_structure():
    """Verifie le DAG horaire CDC (Kafka -> Spark --once -> Hive MSCK)."""
    mod = _load_dag_module("dag_hourly_cdr_ingestion")
    assert mod.dag.dag_id == "telecom_hourly_cdr_ingestion"
    assert mod.dag.kwargs["schedule"] == "0 * * * *"
    assert mod.dag.kwargs["catchup"] is False
    assert mod.dag.kwargs["max_active_runs"] == 1

    assert "run_job_cdr_ingestion" in mod.check_kafka_topic.downstream_task_ids
    assert (
        "repair_hive_cdr_raw"
        in mod.run_job_cdr_ingestion.downstream_task_ids
    )
    assert "check_hive_cdr_raw" in mod.repair_hive_cdr_raw.downstream_task_ids
    assert "job_cdr_ingestion.py --once" in (
        mod.run_job_cdr_ingestion.bash_command
    )
    assert "MSCK REPAIR TABLE" in mod.repair_hive_cdr_raw.bash_command


def test_daily_batch_analytics_dag_structure():
    """Verifie le DAG quotidien 02h00 CDC (KPI + Cell Analysis)."""
    mod = _load_dag_module("dag_daily_batch_analytics")
    assert mod.dag.dag_id == "telecom_daily_batch_analytics"
    assert mod.dag.kwargs["schedule"] == "0 2 * * *"
    assert mod.dag.kwargs["catchup"] is False

    assert mod.check_hdfs_raw_cdr.downstream_task_ids == {
        "run_job_daily_kpi",
        "run_job_cell_analysis",
    }
    assert (
        "verify_daily_hive_tables"
        in mod.run_job_daily_kpi.downstream_task_ids
    )
    assert (
        "verify_daily_hive_tables"
        in mod.run_job_cell_analysis.downstream_task_ids
    )
    assert "job_daily_kpi.py" in mod.run_job_daily_kpi.bash_command
    assert "job_cell_analysis.py" in mod.run_job_cell_analysis.bash_command


def test_weekly_client_ml_dag_structure():
    """Verifie le DAG hebdomadaire CDC (Top 100 clients + Churn scoring)."""
    mod = _load_dag_module("dag_weekly_client_ml")
    assert mod.dag.dag_id == "telecom_weekly_client_ml"
    assert mod.dag.kwargs["schedule"] == "0 3 * * 1"
    assert mod.dag.kwargs["catchup"] is False

    assert mod.check_hdfs_raw_cdr.downstream_task_ids == {
        "run_job_top_clients",
        "run_job_churn_scoring",
    }
    assert (
        "verify_weekly_hive_tables"
        in mod.run_job_top_clients.downstream_task_ids
    )
    assert (
        "verify_weekly_hive_tables"
        in mod.run_job_churn_scoring.downstream_task_ids
    )
    assert "job_top_clients.py" in mod.run_job_top_clients.bash_command
    assert "job_uci_scoring.py" in mod.run_job_churn_scoring.bash_command
    command = mod.run_job_churn_scoring.bash_command
    assert "--model-path hdfs://namenode:9000/data/models/" in command
    assert command.endswith("uci_iran_rf_s3_v1")
    verify = mod.verify_weekly_hive_tables.bash_command
    assert "model_version = 'uci_iran_rf_s3_v1'" in verify
    assert "risk_segment" in verify
    assert "uci_iran_holdout_v1.csv" in command
    assert "telecom_bda.uci_churn_predictions" in verify
    assert "--master local[2]" in mod.run_job_churn_scoring.bash_command
    assert "--master spark://" in mod.run_job_top_clients.bash_command
