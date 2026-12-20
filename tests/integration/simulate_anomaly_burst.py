"""Injecte un burst CDR dans Kafka pour declencher les 4 anomalies CDC 4.4."""

import json
import uuid
from datetime import datetime

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:29092"
TOPIC_CDR = "cdr-events"


def _make_cdr(cell_id, call_type, status, duration_sec=60, data_mb=0.0):
    return {
        "call_id": str(uuid.uuid4()),
        "caller_msisdn": "0612345678",
        "callee_msisdn": "0798765432",
        "call_start": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "duration_sec": duration_sec,
        "cell_id": cell_id,
        "call_type": call_type,
        "status": status,
        "data_mb": data_mb,
    }


def main():
    """Envoie les 4 scenarios d'anomalies vers cdr-events."""
    producer = KafkaProducer(
        bootstrap_servers=[BOOTSTRAP_SERVERS],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    # 1. Surcharge cellule (> 500 appels/min sur CELL_MEK_001)
    for _ in range(510):
        producer.send(
            TOPIC_CDR, _make_cdr("CELL_MEK_001", "VOICE", "SUCCESS", 45, 0.0)
        )

    # 2. Taux d'echec anormal (> 15% FAILED sur CELL_MEK_002)
    for idx in range(20):
        status = "FAILED" if idx < 8 else "SUCCESS"
        producer.send(
            TOPIC_CDR, _make_cdr("CELL_MEK_002", "VOICE", status, 30, 0.0)
        )

    # 3. Pic consommation DATA (> 1 TB = 1 048 576 MB sur Meknes-Centre)
    for _ in range(115):
        producer.send(
            TOPIC_CDR, _make_cdr("CELL_MEK_001", "DATA", "SUCCESS", 0, 9500.0)
        )

    # 4. Latence reseau / timeout (duration_sec >= 10800)
    for _ in range(3):
        producer.send(
            TOPIC_CDR,
            _make_cdr("CELL_MEK_003", "VOICE", "SUCCESS", 12500, 0.0),
        )

    producer.flush()
    producer.close()
    print("Burst de 648 CDRs anomalies envoye vers '{}'.".format(TOPIC_CDR))


if __name__ == "__main__":
    main()
