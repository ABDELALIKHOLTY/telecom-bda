"""Utilitaires partages pour les DAGs Apache Airflow TelecomBDA."""

from datetime import datetime, timedelta

KAFKA_SPARK_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.0"
SPARK_MASTER_URL = "spark://spark-master:7077"
HIVE_JDBC_URL = "jdbc:hive2://localhost:10000"


def log_task_failure(context):
    """Enregistre les details d'echec d'une tache Airflow pour diagnostic."""
    task_instance = context.get("task_instance")
    dag = context.get("dag")
    dag_id = dag.dag_id if dag else "inconnu"
    task_id = task_instance.task_id if task_instance else "inconnu"
    exec_date = context.get("execution_date", "inconnue")
    print(
        "[ALERT AIRFLOW] Echec tache={} | dag={} | execution={}".format(
            task_id, dag_id, exec_date
        )
    )


def build_default_args(retries=2, retry_delay_minutes=5):
    """Construit la configuration default_args commune aux DAGs batch."""
    return {
        "owner": "data-engineer",
        "depends_on_past": False,
        "start_date": datetime(2026, 12, 1),
        "email_on_failure": False,
        "email_on_retry": False,
        "retries": retries,
        "retry_delay": timedelta(minutes=retry_delay_minutes),
        "on_failure_callback": log_task_failure,
    }


def build_spark_submit_cmd(
    script_name, extra_args="", packages=None, max_cores=2
):
    """Genere la commande spark-submit executee dans le conteneur Spark."""
    pkg_flag = "--packages {} ".format(packages) if packages else ""
    args_suffix = (
        " {}".format(extra_args.strip()) if extra_args.strip() else ""
    )
    return (
        "sudo docker exec spark-master /spark/bin/spark-submit "
        "--master {master} "
        "--total-executor-cores {cores} "
        "--executor-memory 1g "
        "{pkg}"
        "/opt/spark-jobs/batch/{script}{args}"
    ).format(
        master=SPARK_MASTER_URL,
        cores=max_cores,
        pkg=pkg_flag,
        script=script_name,
        args=args_suffix,
    )


def build_beeline_cmd(query):
    """Genere la commande Beeline Hive pour le conteneur hive-server."""
    return (
        'sudo docker exec hive-server beeline -u "{jdbc}" -n root -e "{sql}"'
    ).format(jdbc=HIVE_JDBC_URL, sql=query)


def build_hdfs_test_cmd(hdfs_path):
    """Verifie l'existence d'un repertoire HDFS depuis namenode."""
    return "sudo docker exec namenode hdfs dfs -test -d {}".format(hdfs_path)


def build_kafka_topic_check_cmd(topic="cdr-events"):
    """Verifie la disponibilite d'un topic Kafka avant ingestion."""
    return (
        "sudo docker exec kafka kafka-topics "
        "--bootstrap-server kafka:9092 --describe --topic {}"
    ).format(topic)
