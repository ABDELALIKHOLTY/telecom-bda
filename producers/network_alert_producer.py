"""Simulateur d'alertes reseau vers Kafka (topic network-alerts)."""

import json
import random
import time
import uuid
from datetime import datetime

from kafka import KafkaProducer

TOPIC_NAME = "network-alerts"
BOOTSTRAP_SERVERS = "127.0.0.1:29092,127.0.0.1:29093,127.0.0.1:29094"
ALERT_TYPES = (
    "CELL_OVERLOAD",      # Surcharge de cellule
    "HIGH_FAILURE_RATE",  # Taux d'echec eleve
    "DATA_SPIKE",         # Pic de consommation DATA
    "HIGH_LATENCY",       # Latence anormale
)
SEVERITIES = ("WARNING", "CRITICAL")


def create_producer(bootstrap_servers=BOOTSTRAP_SERVERS):
    """Instancie le KafkaProducer (evite la connexion a l'import)."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        acks="all",
        enable_idempotence=True,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def generate_alert():
    """Genere une alerte reseau (surcharge, panne, latence)."""
    alert_type = random.choice(ALERT_TYPES)

    return {
        "alert_id": str(uuid.uuid4()),
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "alert_type": alert_type,
        "cell_id": f"CELL_MEK_{random.randint(1, 500):03d}",
        "severity": random.choice(SEVERITIES),
        "description": f"Detection de {alert_type} sur la cellule",
        "metric_value": round(random.uniform(80.0, 100.0), 2),
    }


def main(max_alerts=0):
    """Envoie environ 1 alerte reseau par seconde vers Kafka."""
    producer = create_producer()
    print(
        f"Demarrage du simulateur d'alertes reseau "
        f"(envoi vers '{TOPIC_NAME}')..."
    )
    print("Appuyez sur Ctrl+C pour arreter.\n")

    sent = 0
    try:
        while max_alerts == 0 or sent < max_alerts:
            alert = generate_alert()
            producer.send(TOPIC_NAME, alert)
            producer.flush()
            sent += 1
            now = datetime.now().strftime("%H:%M:%S")
            print(
                f"[{now}] Alerte envoyee : "
                f"{alert['alert_type']} sur {alert['cell_id']}"
            )
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nArret du simulateur d'alertes.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
