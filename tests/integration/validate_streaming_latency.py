"""Measure end-to-end Kafka alert latency for the synthetic CDC anomaly burst.

Requires an active Spark streaming query. This writes 648 synthetic CDRs to
the shared cdr-events topic and may create persistent Kafka/HDFS alerts.
Run from the repository root with kafka-python installed:
python tests/integration/validate_streaming_latency.py --confirm-live-write
"""

import argparse
import time
import uuid

from streaming_scenario import build_anomaly_burst

BOOTSTRAP_SERVERS = "localhost:29092"
TOPIC_CDR = "cdr-events"
TOPIC_ALERTS = "network-alerts"
SLA_MS = 5000.0
EXPECTED_ALERT_TYPES = {
    "CELL_OVERLOAD",
    "HIGH_FAILURE_RATE",
    "DATA_SPIKE",
    "HIGH_LATENCY",
}
MINIMUM_METRICS = {
    "CELL_OVERLOAD": 510.0,
    "HIGH_FAILURE_RATE": 40.0,
    "DATA_SPIKE": 1092500.0,
    "HIGH_LATENCY": 12500.0,
}


def parse_args():
    parser = argparse.ArgumentParser(
        description="Validate end-to-end Kafka alert latency (< 5 seconds)."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=BOOTSTRAP_SERVERS,
        help="Kafka bootstrap servers (default: localhost:29092).",
    )
    parser.add_argument(
        "--confirm-live-write",
        action="store_true",
        help="Confirm that synthetic CDRs may be written to the shared topic.",
    )
    args = parser.parse_args()
    if not args.confirm_live_write:
        parser.error(
            "Refusing to write to Kafka without --confirm-live-write."
        )
    return args


def wait_for_assignment(consumer, timeout_seconds=15.0):
    deadline = time.monotonic() + timeout_seconds
    while not consumer.assignment():
        if time.monotonic() >= deadline:
            raise RuntimeError(
                "Kafka consumer did not receive a partition assignment."
            )
        consumer.poll(timeout_ms=250)


def run_validation(bootstrap_servers):
    from kafka import KafkaConsumer, KafkaProducer
    from kafka.serializer import JsonSerializer

    run_id = uuid.uuid4().hex[:12]
    cell_ids = {
        "CELL_OVERLOAD": "CELL_TEST_{}_001".format(run_id),
        "HIGH_FAILURE_RATE": "CELL_TEST_{}_002".format(run_id),
        "HIGH_LATENCY": "CELL_TEST_{}_003".format(run_id),
    }
    records = build_anomaly_burst(run_id)
    print(
        "Run {}: publishing {} synthetic CDRs; SLA < {:.0f} ms.".format(
            run_id, len(records), SLA_MS
        )
    )
    consumer = KafkaConsumer(
        bootstrap_servers=[bootstrap_servers],
        group_id="streaming-latency-{}".format(uuid.uuid4().hex),
        auto_offset_reset="latest",
        enable_auto_commit=False,
        value_deserializer=JsonSerializer(),
    )
    consumer.subscribe([TOPIC_ALERTS])
    producer = None
    try:
        wait_for_assignment(consumer)
        producer = KafkaProducer(
            bootstrap_servers=[bootstrap_servers],
            value_serializer=JsonSerializer(),
        )
        if not producer.partitions_for(TOPIC_CDR):
            raise RuntimeError(
                "Kafka topic '{}' is unavailable.".format(TOPIC_CDR)
            )

        started_at = time.monotonic()
        futures = []
        for record in records:
            futures.append(producer.send(TOPIC_CDR, record))
        producer.flush(timeout=5.0)
        for future in futures:
            future.get(timeout=0)
        print("Kafka acknowledged {} CDRs.".format(len(futures)))

        observed = {}
        deadline = started_at + SLA_MS / 1000.0
        while EXPECTED_ALERT_TYPES.difference(observed):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            messages = consumer.poll(
                timeout_ms=max(1, min(250, int(remaining * 1000)))
            )
            received_at = time.monotonic()
            for partition_messages in messages.values():
                for message in partition_messages:
                    alert = message.value
                    alert_type = alert.get("alert_type")
                    if alert_type not in EXPECTED_ALERT_TYPES:
                        continue
                    expected_cell = cell_ids.get(alert_type)
                    if expected_cell is not None:
                        if alert.get("cell_id") != expected_cell:
                            continue
                    elif alert.get("zone") != "Inconnue":
                        continue
                    if float(alert.get("metric_value")) < MINIMUM_METRICS[
                        alert_type
                    ]:
                        continue
                    observed.setdefault(
                        alert_type,
                        (received_at - started_at) * 1000.0,
                    )

        for alert_type in sorted(observed):
            print(
                "{}: {:.2f} ms".format(
                    alert_type, observed[alert_type]
                )
            )

        missing = EXPECTED_ALERT_TYPES.difference(observed)
        over_sla = {
            alert_type: latency
            for alert_type, latency in observed.items()
            if latency >= SLA_MS
        }
        if missing or over_sla:
            if missing:
                print(
                    "FAIL: alert types not observed before the deadline: "
                    + ", ".join(sorted(missing))
                )
            if over_sla:
                print(
                    "FAIL: one or more observed alert latencies were not "
                    "strictly below {:.0f} ms.".format(SLA_MS)
                )
            return 1

        print(
            "PASS: all four alert types reached Kafka in less than "
            "{:.0f} ms (maximum {:.2f} ms).".format(
                SLA_MS, max(observed.values())
            )
        )
        return 0
    finally:
        if producer is not None:
            producer.close()
        consumer.close()


def main():
    args = parse_args()
    return run_validation(args.bootstrap_servers)


if __name__ == "__main__":
    raise SystemExit(main())
