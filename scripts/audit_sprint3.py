"""Isolated Kafka -> Spark -> Kafka acceptance test. Run at repo root."""
import json
from pathlib import Path
import queue
import subprocess
import sys
import tempfile
import threading
import time
import uuid

from kafka import (KafkaAdminClient, KafkaConsumer, KafkaProducer,
                   TopicPartition)
from kafka.admin import NewTopic

sys.path.insert(0, "tests/integration")
from streaming_scenario import build_anomaly_burst  # noqa: E402

BROKER = "127.0.0.1:29092"
PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.0"
EXPECTED = {"CELL_OVERLOAD", "HIGH_FAILURE_RATE", "DATA_SPIKE", "HIGH_LATENCY"}


def stage(name):
    def docker(*args):
        subprocess.run(["docker", *args], check=True)

    base = "/tmp/" + name
    docker("exec", "spark-master", "mkdir", "-p", base + "/batch",
           base + "/streaming")
    docker("cp", "spark-jobs/batch/batch_utils.py",
           "spark-master:" + base + "/batch/")
    src = Path("spark-jobs/streaming/job_streaming_alerts.py")
    code = src.read_text(encoding="utf8")
    for old, new in [
        ("cdr-events", name + "-cdr"), ("network-alerts", name + "-alerts"),
        ("/data/processed/streaming_alerts_v2", base + "/out"),
        ("/data/checkpoints/streaming_alerts_v2", base + "/state"),
        ("query.awaitTermination()",
         "query.awaitTermination(100)\n    query.stop()"),
    ]:
        if old not in code:
            raise RuntimeError("Unexpected streaming configuration " + old)
        code = code.replace(old, new)
    target = base + "/streaming/audit.py"
    with tempfile.TemporaryDirectory() as tmp:
        f = Path(tmp) / "audit.py"
        f.write_bytes(code.encode())
        docker("cp", str(f), "spark-master:" + target)
    return target


def run():
    name = "s3audit" + uuid.uuid4().hex[:10]
    print("AUDIT", name, flush=True)
    target = stage(name)
    src, out = name + "-cdr", name + "-alerts"
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    admin.create_topics([NewTopic(t, 3, 3, topic_configs={
        "retention.ms": "86400000", "min.insync.replicas": "2",
    }) for t in (src, out)])
    admin.close()
    producer = KafkaProducer(bootstrap_servers=BROKER, acks="all",
                             value_serializer=lambda o: json.dumps(o).encode())
    consumer = KafkaConsumer(bootstrap_servers=BROKER, group_id=None,
                             enable_auto_commit=False,
                             auto_offset_reset="earliest")
    consumer.assign([TopicPartition(out, i) for i in range(3)])
    consumer.poll(timeout_ms=500)

    def send(rows, hour):
        stamp = "2026-12-22 {:02d}:12:10".format(hour)
        pending = []
        for row in rows:
            row["call_start"] = stamp
            pending.append(producer.send(src, row))
        for ack in pending:
            ack.get(timeout=15)

    send(build_anomaly_burst(), 10)
    q = queue.Queue()
    proc = subprocess.Popen([
        "docker", "exec", "-e", "PYTHONUNBUFFERED=1", "spark-master",
        "/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
        "--total-executor-cores", "2", "--executor-memory", "1g",
        "--packages", PACKAGE, target, "--starting-offsets", "earliest",
    ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, encoding="utf8",
        errors="replace")

    def reader():
        for line in proc.stdout:
            print(line.rstrip(), flush=True)
            if "[Streaming Batch" in line:
                q.put(line)
        q.put(None)

    threading.Thread(target=reader, daemon=True).start()

    def receive(n, start, timeout=25):
        records = []
        deadline = start + timeout
        while len(records) < n and time.monotonic() < deadline:
            for batch in consumer.poll(timeout_ms=100).values():
                for msg in batch:
                    records.append((json.loads(msg.value),
                                    time.monotonic() - start))
            if proc.poll() is not None:
                break
        print("OBSERVED", [(a["alert_type"], a["metric_value"], round(t, 3))
                           for a, t in records], flush=True)
        return records

    def finish_batch():
        line = q.get(timeout=90)
        if not line:
            raise RuntimeError("Stream stopped early")

    finish_batch()
    warm = receive(6, time.monotonic(), 5)
    if len(warm) != 6:
        raise RuntimeError("Warm-up incomplete")
    maxima = []
    for hour in (11, 12, 13):
        rows = build_anomaly_burst()
        start = time.monotonic()
        send(rows, hour)
        result = receive(6, start)
        types = {a["alert_type"] for a, _ in result}
        if types != EXPECTED or len(result) != 6:
            raise RuntimeError("Missing alert")
        maxima.append(max(t for _, t in result))
        finish_batch()
        time.sleep(1.5)

    rows = build_anomaly_burst()
    voice, failed, data = rows[:510], rows[510:530], rows[530:645]
    for row in data:
        row["cell_id"] = "CELL_MEK_004"
    send(voice[:300] + failed[10:] + data[:60], 14)
    # Wait for the first half to commit; it must not trigger an alert.
    time.sleep(6)
    if receive(1, time.monotonic(), 1):
        raise RuntimeError("False alarm before threshold")
    start = time.monotonic()
    send(voice[300:] + failed[:10] + data[60:], 14)
    result = receive(3, start)
    metrics = {a["alert_type"]: a["metric_value"] for a, _ in result}
    if metrics != {"CELL_OVERLOAD": 510, "HIGH_FAILURE_RATE": 40,
                   "DATA_SPIKE": 1092500}:
        raise RuntimeError("Lost state across batches")
    maxima.append(max(t for _, t in result))
    print("MAXIMA", maxima, flush=True)
    producer.close()
    consumer.close()
    if proc.wait(timeout=135) or max(maxima) >= 5:
        raise RuntimeError("Stream exit or SLA failure")
    print("PASS", name)


if __name__ == "__main__":
    run()
