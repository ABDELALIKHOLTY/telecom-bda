"""Stop the leader of a dedicated test partition and verify every record."""
import argparse
import subprocess
import time
from pathlib import Path

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka import TopicPartition
from kafka.admin import NewTopic

ROOT = Path(__file__).resolve().parents[1]
SERVERS = ["127.0.0.1:29092", "127.0.0.1:29093", "127.0.0.1:29094"]


def compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True)


def wait_ready(admin, topics):
    for _ in range(40):
        details = admin.describe_topics(topics)
        if len(details) == len(topics) and all(
            t["partitions"] and all(
                set(p["isr_nodes"]) == {1, 2, 3} and p["leader_id"] > 0
                for p in t["partitions"]
            ) for t in details
        ):
            return
        time.sleep(2)
    raise RuntimeError("Expected three synchronized replicas")


def verify(topic, count):
    reader = KafkaConsumer(bootstrap_servers=SERVERS, group_id=None,
                           enable_auto_commit=False, consumer_timeout_ms=15000)
    try:
        tp = TopicPartition(topic, 0)
        reader.assign([tp])
        reader.seek(tp, 0)
        values = []
        for record in reader:
            values.append(int(record.value))
            if len(values) == count:
                break
        if values != list(range(count)) or (
                reader.end_offsets([tp])[tp] != count):
            raise RuntimeError("Missing, reordered or duplicate messages")
        print("Verified", count, "messages in order", flush=True)
    finally:
        reader.close()


def run():
    topic = "s1-failure-" + str(int(time.time()))
    topics = ["cdr-events", "network-alerts", "billing-events", topic]
    admin = KafkaAdminClient(bootstrap_servers=SERVERS)
    try:
        admin.create_topics([NewTopic(
            topic, -1, -1, replica_assignments={0: [3, 1, 2]},
            topic_configs={"min.insync.replicas": "2",
                           "retention.ms": "86400000"})])
        wait_ready(admin, topics)
        part = admin.describe_topics([topic])[0]["partitions"][0]
        if part["leader_id"] != 3:
            raise RuntimeError("Expected leader 3")
        print(topic, "leader=3 ISR=", part["isr_nodes"], flush=True)
    finally:
        admin.close()
    producer = KafkaProducer(bootstrap_servers=SERVERS, acks="all",
                             enable_idempotence=True)

    def send(start):
        pending = [producer.send(topic, str(i).encode(), partition=0)
                   for i in range(start, start + 100)]
        for i, future in enumerate(pending, start):
            if future.get(timeout=90).offset != i:
                raise RuntimeError("Offset mismatch")

    try:
        send(0)
        try:
            compose("stop", "-t", "0", "kafka3")
            send(100)
            verify(topic, 200)
        finally:
            compose("start", "kafka3")
        admin = KafkaAdminClient(bootstrap_servers=SERVERS[:2])
        try:
            wait_ready(admin, topics)
        finally:
            admin.close()
        send(200)
        verify(topic, 300)
        print("PASS Kafka failover and recovery")
    finally:
        producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--stop-kafka3", action="store_true", required=True,
                        help="Interrupt broker 3 temporarily")
    parser.parse_args()
    run()
