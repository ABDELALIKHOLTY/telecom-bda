"""DAG Airflow quotidien (02h00) : KPI reseau et performance cellules."""

from airflow import DAG
from airflow.operators.bash import BashOperator

from dag_utils import (
    build_beeline_cmd,
    build_default_args,
    build_hdfs_test_cmd,
    build_spark_submit_cmd,
)

with DAG(
    dag_id="telecom_daily_batch_analytics",
    description="Calcul quotidien 02h00 KPIs reseau et cellules",
    default_args=build_default_args(retries=2, retry_delay_minutes=5),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["telecom-bda", "batch", "daily"],
) as dag:
    check_hdfs_raw_cdr = BashOperator(
        task_id="check_hdfs_raw_cdr",
        bash_command=build_hdfs_test_cmd("/data/raw/cdr"),
    )

    run_job_daily_kpi = BashOperator(
        task_id="run_job_daily_kpi",
        bash_command=build_spark_submit_cmd("job_daily_kpi.py"),
    )

    run_job_cell_analysis = BashOperator(
        task_id="run_job_cell_analysis",
        bash_command=build_spark_submit_cmd("job_cell_analysis.py"),
    )

    verify_daily_hive_tables = BashOperator(
        task_id="verify_daily_hive_tables",
        bash_command=build_beeline_cmd(
            "SELECT assert_true(COUNT(*)>0) FROM telecom_bda.cdr_daily_kpi; "
            "SELECT assert_true(COUNT(*)>0) FROM telecom_bda.cell_performance;"
        ),
    )

    (
        check_hdfs_raw_cdr
        >> [run_job_daily_kpi, run_job_cell_analysis]
        >> verify_daily_hive_tables
    )
