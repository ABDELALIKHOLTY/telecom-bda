"""DAG Airflow hebdomadaire : Top 100 clients et scoring churn ML."""

from airflow import DAG
from airflow.operators.bash import BashOperator

from dag_utils import (
    build_beeline_cmd,
    build_default_args,
    build_hdfs_test_cmd,
    build_spark_submit_cmd,
)

with DAG(
    dag_id="telecom_weekly_client_ml",
    description="Calcul hebdomadaire Top 100 clients et scoring churn ML",
    default_args=build_default_args(retries=2, retry_delay_minutes=5),
    schedule="0 3 * * 1",
    catchup=False,
    max_active_runs=1,
    tags=["telecom-bda", "batch", "weekly", "ml"],
) as dag:
    check_hdfs_raw_cdr = BashOperator(
        task_id="check_hdfs_raw_cdr",
        bash_command=build_hdfs_test_cmd("/data/raw/cdr"),
    )

    run_job_top_clients = BashOperator(
        task_id="run_job_top_clients",
        bash_command=build_spark_submit_cmd("job_top_clients.py"),
    )

    run_job_churn_scoring = BashOperator(
        task_id="run_job_churn_scoring",
        # The 7,043-profile file fits in one Spark JVM on the master.
        # HDFS, Hive and the saved MLlib model remain shared.
        bash_command=build_spark_submit_cmd(
            "job_churn_scoring.py", master="local[2]"
        ),
    )

    verify_weekly_hive_tables = BashOperator(
        task_id="verify_weekly_hive_tables",
        bash_command=build_beeline_cmd(
            "SELECT assert_true(COUNT(*)>0) FROM telecom_bda.top_clients; "
            "SELECT assert_true(COUNT(*)>0) FROM "
            "telecom_bda.churn_predictions;"
        ),
    )

    (
        check_hdfs_raw_cdr
        >> [run_job_top_clients, run_job_churn_scoring]
        >> verify_weekly_hive_tables
    )
