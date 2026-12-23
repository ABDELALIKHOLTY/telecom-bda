"""Isolated Kafka -> Spark -> Kafka acceptance test. Run at repo root."""
import json
import os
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
MASTER = os.getenv("AUDIT_SPARK_MASTER", "spark-master")
EXPECTED = {"CELL_OVERLOAD", "HIGH_FAILURE_RATE", "DATA_SPIKE", "HIGH_LATENCY"}


def stage(name):
    def docker(*args):
        subprocess.run(["docker", *args], check=True)

    base = "/tmp/" + name
    docker("exec", MASTER, "mkdir", "-p", base + "/batch",
           base + "/streaming")
    docker("cp", "spark-jobs/batch/batch_utils.py",
           MASTER + ":" + base + "/batch/")
    src = Path("spark-jobs/streaming/job_streaming_alerts.py")
    code = src.read_text(encoding="utf8")
    for old, new in [
        ("cdr-events", name + "-cdr"), ("network-alerts", name + "-alerts"),
        ("/data/processed/streaming_alerts_v3", base + "/out"),
        ("/data/checkpoints/streaming_alerts_v3", base + "/state"),
        ("query.awaitTermination()",
         "query.awaitTermination(80)\n    query.stop()"),
    ]:
        if old not in code:
            raise RuntimeError("Unexpected streaming configuration " + old)
        code = code.replace(old, new)
    target = base + "/streaming/audit.py"
    with tempfile.TemporaryDirectory() as tmp:
        f = Path(tmp) / "audit.py"
        f.write_bytes(code.encode())
        docker("cp", str(f), MASTER + ":" + target)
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

    def send(rows, hour, minute_second="12:10"):
        stamp = "2026-12-22 {:02d}:{}".format(hour, minute_second)
        pending = []
        for row in rows:
            row["call_start"] = stamp
            pending.append(producer.send(src, row))
        for ack in pending:
            ack.get(timeout=15)

    cold_start = time.monotonic()
    send(build_anomaly_burst(), 10)
    q = queue.Queue()
    proc = subprocess.Popen([
        "docker", "exec", "-e", "PYTHONUNBUFFERED=1", MASTER,
        "/spark/bin/spark-submit", "--master", "spark://" + MASTER + ":7077",
        "--total-executor-cores", "2", "--executor-memory", "1g",
        target, "--starting-offsets", "earliest",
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
        # Kafka may split a burst across micro-batches. Wait for final
        # values on distinct keys, including all three timeout call IDs.
        values = {"CELL_OVERLOAD": 625 if n == 6 else 510,
                  "HIGH_FAILURE_RATE": 40, "DATA_SPIKE": 1092500}
        if n == 6:
            values["HIGH_LATENCY"] = 12500
        final = {}
        records = []
        deadline = start + timeout
        while len(final) < n and time.monotonic() < deadline:
            for batch in consumer.poll(timeout_ms=100).values():
                for msg in batch:
                    item = json.loads(msg.value)
                    entry = (item, time.monotonic() - start)
                    records.append(entry)
                    target = values.get(item["alert_type"])
                    if n == 1 or target == item["metric_value"]:
                        final[item["alert_id"]] = entry
            if proc.poll() is not None:
                break
        print("OBSERVED", [(a["alert_type"], a["metric_value"], round(t, 3))
                           for a, t in records], flush=True)
        if n > 1 and len(final) != n:
            raise RuntimeError("Missing final values for distinct alert keys")
        return list(final.values())

    def finish_batch():
        line = q.get(timeout=90)
        if not line:
            raise RuntimeError("Stream stopped early")

    warm = receive(6, cold_start, 150)
    print("COLD_MAX", max((t for _, t in warm), default=None), flush=True)
    finish_batch()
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
    send(voice[:300] + failed[10:] + data[:60], 14, "59:45")
    # Cross an hour boundary and all three fixed window sizes.
    # Wait for the first half to commit; it must not trigger an alert.
    finish_batch()
    time.sleep(6)
    if receive(1, time.monotonic(), 1):
        raise RuntimeError("False alarm before threshold")
    start = time.monotonic()
    send(voice[300:] + failed[:10] + data[60:], 15, "00:15")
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
