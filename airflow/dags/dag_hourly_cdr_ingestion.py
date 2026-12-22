"""DAG Airflow horaire : ingestion Kafka -> HDFS Parquet -> Hive cdr_raw."""

from airflow import DAG
from airflow.operators.bash import BashOperator

from dag_utils import (
    KAFKA_SPARK_PACKAGE,
    build_beeline_cmd,
    build_default_args,
    build_kafka_topic_check_cmd,
    build_spark_submit_cmd,
)

with DAG(
    dag_id="telecom_hourly_cdr_ingestion",
    description="Ingestion horaire Kafka (cdr-events) vers HDFS Parquet",
    default_args=build_default_args(retries=2, retry_delay_minutes=2),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["telecom-bda", "ingestion", "hourly"],
) as dag:
    check_kafka_topic = BashOperator(
        task_id="check_kafka_topic",
        bash_command=build_kafka_topic_check_cmd("cdr-events"),
    )

    run_job_cdr_ingestion = BashOperator(
        task_id="run_job_cdr_ingestion",
        bash_command=build_spark_submit_cmd(
            "job_cdr_ingestion.py",
            extra_args="--once",
            max_cores=3,  # One task per Kafka partition.
            packages=KAFKA_SPARK_PACKAGE,
        ),
    )

    repair_hive_cdr_raw = BashOperator(
        task_id="repair_hive_cdr_raw",
        bash_command=build_beeline_cmd(
            "MSCK REPAIR TABLE telecom_bda.cdr_raw;"
        ),
    )

    check_hive_cdr_raw = BashOperator(
        task_id="check_hive_cdr_raw",
        bash_command=build_beeline_cmd(
            "SELECT assert_true(COUNT(*)>0) FROM telecom_bda.cdr_raw;"
        ),
    )

    (
        check_kafka_topic
        >> run_job_cdr_ingestion
        >> repair_hive_cdr_raw
        >> check_hive_cdr_raw
    )
