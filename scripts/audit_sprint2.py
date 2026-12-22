"""Replay the Sprint 1 producer and Sprint 2 DAGs in isolated namespaces."""
import argparse
import ast
import re
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
import uuid
from datetime import datetime
from pathlib import Path

from kafka import KafkaAdminClient
from kafka.admin import NewTopic

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from producers import cdr_producer as cp  # noqa: E402


def docker(*args):
    result = subprocess.run(
        ["docker", *args], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        encoding="utf8", errors="replace", timeout=900,
    )
    print(result.stdout, flush=True)
    result.check_returncode()
    return result.stdout


def hive(sql):
    return docker(
        "exec", "hive-server", "beeline", "-u", "jdbc:hive2://localhost:10000",
        "-n", "root", "--silent=true", "--showHeader=false",
        "--outputformat=tsv2", "-e", sql,
    )


def load_cdr(topic, base, million):
    admin = KafkaAdminClient(bootstrap_servers=cp.BOOTSTRAP_SERVERS)
    try:
        admin.create_topics([NewTopic(topic, 3, 3, topic_configs={
            "retention.ms": "86400000", "min.insync.replicas": "2"})])
    finally:
        admin.close()
    if million:
        docker("exec", "spark-master", "/spark/bin/spark-submit",
               "--master", "spark://spark-master:7077",
               "--total-executor-cores", "2", "--executor-memory", "1g",
               "--packages",
               "org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.0",
               base + "/batch/load_million.py", topic)
        return
    producer = cp.create_producer()
    try:
        sends = [producer.send(topic, cp.generate_cdr()) for _ in range(1500)]
        sends.extend(producer.send(topic, {}) for _ in range(15))
        for send in sends:
            send.get(timeout=30)
    finally:
        producer.close()
    print("Kafka acknowledged 1500 valid and 15 invalid CDR", flush=True)


def task_seconds(log):
    """Measure first command to last DAG end, including overlap."""
    starts, ends = [], []
    for line in log.splitlines():
        if "Running command:" in line:
            target = starts
        elif "DagRun Finished:" in line and "state=success" in line:
            target = ends
        else:
            continue
        stamp = line.split("]", 1)[0].lstrip("[")
        target.append(datetime.fromisoformat(stamp))
    if not starts or len(ends) != 3:
        raise ValueError("Incomplete Airflow log")
    elapsed = (max(ends) - min(starts)).total_seconds()
    if elapsed <= 0:
        raise ValueError("Invalid timestamps")
    return elapsed


def main():
    name = "s2_" + uuid.uuid4().hex[:12]
    stage = 0
    parser = argparse.ArgumentParser()
    parser.add_argument("--serial", action="store_true")
    parser.add_argument("--million", action="store_true")
    parser.add_argument("--resume", nargs=2, metavar=("ID", "STEP"))
    args = parser.parse_args()
    rows = 1000000 if args.million else 1500
    if args.resume:
        name, step = args.resume
        stage = int(step)
        valid = re.fullmatch("s2_[0-9a-f]{12}", name)
        if not valid or stage not in range(1, 5):
            raise ValueError("Expected audit ID and resume step 1..4")
    base = "/tmp/" + name
    print("Audit", name, "stage", stage, flush=True)

    def adapt(text):
        for old, new in [
            ("telecom_bda", name),
            ('dag_id="telecom_', 'dag_id="' + name + "_"),
            ("/data/raw/cdr", base + "/raw"),
            ("/data/rejected/cdr", base + "/rejected"),
            ("/data/processed/cdr_aggregated", base + "/out"),
            ("/tmp/checkpoints/cdr-ingestion", base + "/checkpoint"),
            ("/opt/spark-jobs/batch", base + "/batch"),
            ("cdr-events", name + "-cdr"),
        ]:
            text = text.replace(old, new)
        return text

    with tempfile.TemporaryDirectory() as folder:
        for src in ["spark-jobs/batch", "spark-jobs/ml", "airflow/dags"]:
            dest = Path(folder) / Path(src).name
            dest.mkdir()
            for file in (ROOT / src).glob("*.py"):
                (dest / file.name).write_bytes(
                    adapt(file.read_text(encoding="utf8")).encode())
        if args.million:
            source = ROOT / "scripts/load_million.py"
            (Path(folder) / "batch/load_million.py").write_bytes(
                source.read_bytes())
        for container in ["spark-master", "airflow-scheduler"]:
            docker("exec", container, "mkdir", "-p", base)
            docker("cp", folder + "/.", container + ":" + base)

    def airflow(*args):
        cmd = ["exec"]
        for setting in [
            "CORE__DAGS_FOLDER=" + base + "/dags",
            "CORE__LOAD_EXAMPLES=False", "CORE__EXECUTOR=SequentialExecutor",
            "DATABASE__SQL_ALCHEMY_CONN=sqlite:///" + base + "/audit.db",
            "LOGGING__COLORED_CONSOLE_LOG=False",
        ]:
            cmd.extend(["-e", "AIRFLOW__" + setting])
        return docker(*cmd, "-e", "PYTHONPATH=" + base + "/dags",
                      "airflow-scheduler", "airflow", *args)

    if not stage:
        airflow("db", "migrate")
        docker("exec", "namenode", "hdfs", "dfs", "-mkdir", "-p",
               base + "/raw")
        ddl = ROOT / "sql/hive/01_create_database_tables.sql"
        hive(adapt(re.sub(r"--[^\n]*", "", ddl.read_text(encoding="utf8"))))
        load_cdr(name + "-cdr", base, args.million)

    dags = (
        "hourly_cdr_ingestion", "daily_batch_analytics", "weekly_client_ml"
    )

    def run_dag(index):
        dag = dags[index - 1]
        if stage <= index:
            print("Step", index, dag, flush=True)
            log = airflow("dags", "test", name + "_" + dag, "2026-12-21")
            if index == 1 and not stage:
                bad = 0 if args.million else 15
                if f"valides={rows} | rejetes={bad}" not in log:
                    raise RuntimeError("Unexpected ingestion counts")
            if not re.search(r"DagRun Finished: .*state=success", log):
                raise RuntimeError("Check Airflow log " + dag)
            return log
        return ""

    started = time.perf_counter()
    logs = [run_dag(1)]
    # Both downstream DAGs read the same immutable raw input.
    if args.serial:
        logs.extend(run_dag(i) for i in (2, 3))
    else:
        with ThreadPoolExecutor(max_workers=2) as pool:
            logs.extend(pool.map(run_dag, (2, 3)))
    elapsed = time.perf_counter() - started
    if stage <= 1:
        print(f"Three DAG commands (including CLI startup): {elapsed:.3f}s")
        seconds = task_seconds("\n".join(logs))
        print(f"Airflow tasks: {seconds:.3f}s, margin {300-seconds:.3f}s")
        if args.million and seconds >= 300:
            print("WARNING: integrated Airflow run reached 300 seconds")
        print(f"Serial={args.serial} rows={rows}", flush=True)
    # A resume must also prove that previously skipped tasks succeeded.
    status = docker(
        "exec", "airflow-scheduler", "python", "-c",
        "import sqlite3,sys; "
        "db=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True); "
        "print(db.execute('SELECT dag_id, task_id, state "
        "FROM task_instance').fetchall())",
        base + "/audit.db",
    )
    tasks = ast.literal_eval(status.strip())
    if len(tasks) != 12 or any(t[2] != "success" for t in tasks):
        raise RuntimeError("Expected 12 successful Airflow tasks")
    queries = ROOT / "sql/hive/queries/analytics_queries.sql"
    hive(adapt(re.sub(r"--[^\n]*", "", queries.read_text(encoding="utf8"))))
    result = hive(f"""
        USE {name};
        SET hive.compute.query.using.stats=false;
        SELECT 'raw', count(*) FROM cdr_raw;
        SELECT 'daily', sum(total_calls) FROM cdr_daily_kpi;
        SELECT 'cells', sum(total_calls) FROM cell_performance;
        SELECT 'bad_kpi', count(*) FROM cdr_daily_kpi
        WHERE total_calls <> success_calls + dropped_calls + failed_calls
        OR zone IS NULL OR zone = 'Inconnue' OR drop_rate_pct IS NULL
        OR abs(drop_rate_pct - 100.0*dropped_calls/total_calls) > 0.00501;
        SELECT 'bad_cells', count(*) FROM cell_performance
        WHERE total_calls <> success_calls + dropped_calls + failed_calls
        OR error_rate_pct IS NULL
        OR abs(error_rate_pct - 100.0*(failed_calls+dropped_calls)
            /total_calls) > 0.00501;
        SELECT 'top', count(*) FROM (
            SELECT report_week FROM top_clients GROUP BY report_week
            HAVING count(*)=100 AND count(distinct caller_msisdn)=100
            AND min(rank_global)=1 AND max(rank_global)=100
            AND count(distinct rank_global)=100
        ) complete_weeks;
        SELECT 'active', count(distinct customer_id) FROM client_profile
        WHERE lower(trim(churn)) = 'no';
        SELECT 'scores', count(distinct p.customer_id)
        FROM churn_predictions p JOIN client_profile c
        ON p.customer_id = c.customer_id
        WHERE lower(trim(c.churn)) = 'no'
        AND p.churn_probability BETWEEN 0 AND 1;
        SELECT 'total', count(*) FROM churn_predictions;
    """)
    weeks = 5 if args.million else 1
    for key, count in [("raw", rows), ("daily", rows), ("cells", rows),
                       ("top", weeks), ("active", 5174), ("scores", 5174),
                       ("total", 5174), ("bad_kpi", 0), ("bad_cells", 0)]:
        if f"{key}\t{count}" not in result.splitlines():
            raise RuntimeError("Unexpected value for " + key)
    print("PASS", name)


if __name__ == "__main__":
    main()
