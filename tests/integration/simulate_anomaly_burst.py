"""Injecte un burst CDR dans Kafka pour declencher les 4 anomalies CDC 4.4."""

from kafka import KafkaProducer
from kafka.serializer import JsonSerializer

from streaming_scenario import build_anomaly_burst

BOOTSTRAP_SERVERS = "localhost:29092"
TOPIC_CDR = "cdr-events"


def main():
    """Envoie les 4 scenarios d'anomalies vers cdr-events."""
    producer = KafkaProducer(
        bootstrap_servers=[BOOTSTRAP_SERVERS],
        value_serializer=JsonSerializer(),
    )

    records = build_anomaly_burst()
    for record in records:
        producer.send(TOPIC_CDR, record)

    producer.flush()
    producer.close()
    print(
        "Burst de {} CDRs anomalies envoye vers '{}'.".format(
            len(records), TOPIC_CDR
        )
    )


if __name__ == "__main__":
    main()
