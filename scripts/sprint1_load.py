"""Five-minute load test on new, short-lived Kafka data."""
import sys
from pathlib import Path

from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
from kafka.admin import NewTopic

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from producers import cdr_producer as cp  # noqa: E402


def main(run):
    topics = [run + "-cdr", run + "-billing"]
    admin = KafkaAdminClient(bootstrap_servers=cp.BOOTSTRAP_SERVERS)
    try:
        admin.create_topics([
            NewTopic(t, 3, 3, topic_configs={
                "retention.ms": "86400000", "min.insync.replicas": "2"})
            for t in topics])
    finally:
        admin.close()
    producer = cp.create_producer()
    try:
        count, billed, elapsed, minutes = cp.produce(
            producer, cp.DEFAULT_RATE, 300, 0.01, *topics)
    finally:
        producer.close()
    consumer = KafkaConsumer(bootstrap_servers=cp.BOOTSTRAP_SERVERS,
                             group_id=None, enable_auto_commit=False)
    try:
        parts = [TopicPartition(t, i) for t in topics for i in range(3)]
        ends = consumer.end_offsets(parts)
        totals = [sum(ends[p] for p in parts if p.topic == topic)
                  for topic in topics]
    finally:
        consumer.close()
    rate = count * 60 / elapsed
    print("Kafka totals={} elapsed={:.3f}s CDR/min={:.2f} windows={}"
          .format(totals, elapsed, rate, minutes))
    if (totals != [count, billed] or billed <= 0 or rate < 10000
            or any(minutes.get(i, 0) < 10000 for i in range(5))):
        raise RuntimeError("Kafka throughput or acknowledgements failed")


if __name__ == "__main__":
    main(sys.argv[1])
