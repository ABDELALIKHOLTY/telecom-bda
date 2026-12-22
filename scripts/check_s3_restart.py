"""Verify state recovery on an isolated, completed audit only."""
import json
import re
import subprocess
import sys
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests/integration"))
from streaming_scenario import build_anomaly_burst  # noqa: E402


def verify(name):
    if not re.fullmatch("s3audit[0-9a-f]{10}", name):
        raise ValueError("Expected isolated audit ID")
    brokers = "127.0.0.1:29092"
    base = "/tmp/" + name
    job = base + "/streaming/audit.py"
    code = subprocess.check_output(
        ["docker", "exec", "spark-master", "cat", job], text=True)
    required = (name + "-cdr", name + "-alerts", base + "/state")
    if not all(x in code for x in required):
        raise ValueError("Not an isolated job")
    consumer = KafkaConsumer(bootstrap_servers=brokers, group_id=None,
                             enable_auto_commit=False)
    parts = [TopicPartition(name + "-alerts", i) for i in range(3)]
    consumer.assign(parts)
    for part, offset in consumer.end_offsets(parts).items():
        consumer.seek(part, offset)
    row = build_anomaly_burst()[0]
    row["call_start"] = "2026-12-22 14:12:11"
    producer = KafkaProducer(bootstrap_servers=brokers, acks="all")
    producer.send(name + "-cdr", json.dumps(row).encode()).get(timeout=10)
    producer.close()
    subprocess.run([
        "docker", "exec", "spark-master", "/spark/bin/spark-submit",
        "--master", "spark://spark-master:7077", "--total-executor-cores", "2",
        "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.0",
        job, "--once", "--starting-offsets", "earliest",
    ], check=True, timeout=150)
    rows = [json.loads(msg.value) for batch in
            consumer.poll(timeout_ms=8000).values() for msg in batch]
    consumer.close()
    values = [(x["alert_type"], x["metric_value"]) for x in rows]
    if values != [("CELL_OVERLOAD", 511)]:
        raise RuntimeError(values)
    print("PASS checkpoint restored 510 + 1 = 511")


if __name__ == "__main__":
    verify(sys.argv[1])
