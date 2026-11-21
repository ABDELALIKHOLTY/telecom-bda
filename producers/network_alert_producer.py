import json
import time
import random
import uuid
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:29092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = 'network-alerts'

def generate_alert():
    """Génère une alerte réseau (surcharge, panne, latence)"""
    alert_types = [
        "CELL_OVERLOAD",     # Surcharge de cellule
        "HIGH_FAILURE_RATE", # Taux d'échec élevé
        "DATA_SPIKE",        # Pic de consommation DATA
        "HIGH_LATENCY"       # Latence anormale
    ]
    
    alert_type = random.choice(alert_types)
    
    return {
        "alert_id": str(uuid.uuid4()),
        "timestamp": datetime.now().isoformat(),
        "alert_type": alert_type,
        "cell_id": f"CELL_MEK_{random.randint(1, 500):03d}",
        "severity": random.choice(["WARNING", "CRITICAL"]),
        "description": f"Détection de {alert_type} sur la cellule",
        "metric_value": round(random.uniform(80.0, 100.0), 2)
    }

def main():
    print(f"Démarrage du simulateur d'alertes réseau (envoi vers '{TOPIC_NAME}')...")
    print("Appuyez sur Ctrl+C pour arrêter.\n")
    
    # On génère environ 1 alerte toutes les secondes
    try:
        while True:
            alert = generate_alert()
            producer.send(TOPIC_NAME, alert)
            producer.flush()
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Alerte envoyée : {alert['alert_type']} sur {alert['cell_id']}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nArrêt du simulateur d'alertes.")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
