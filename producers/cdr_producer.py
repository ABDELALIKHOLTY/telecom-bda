import json
import time
import random
import uuid
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker


fake = Faker('fr_FR')



producer = KafkaProducer(
    bootstrap_servers=['localhost:29092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = 'cdr-events'

def generate_msisdn():
    """Génère un numéro de téléphone marocain fictif (10 chiffres, commence par 06 ou 07)"""
    prefix = random.choice(['06', '07'])
    suffix = ''.join([str(random.randint(0, 9)) for _ in range(8)])
    return prefix + suffix

def generate_cdr():
    """Génère un seul Call Detail Record (CDR)"""
    call_type = random.choice(['VOICE', 'DATA', 'SMS'])
    status = random.choices(['SUCCESS', 'FAILED', 'DROPPED'], weights=[85, 10, 5])[0]
    
    
    duration = random.randint(1, 14400) if call_type == 'VOICE' else 0
    data_mb = round(random.uniform(0.1, 10000.0), 2) if call_type == 'DATA' else 0.0

    return {
        "call_id": str(uuid.uuid4()),
        "caller_msisdn": generate_msisdn(),
        "callee_msisdn": generate_msisdn(),
        "call_start": datetime.now().isoformat(),
        "duration_sec": duration,
        "cell_id": f"CELL_MEK_{random.randint(1, 500):03d}",
        "call_type": call_type,
        "status": status,
        "data_mb": data_mb
    }

def main():
    print(f"Démarrage du simulateur CDR (envoi vers le topic '{TOPIC_NAME}')...")
    print("Appuyez sur Ctrl+C pour arrêter.\n")
    
    
    
    
    
    messages_per_second = 166
    count = 0
    
    try:
        while True:
            start_time = time.time()
            
            
            for _ in range(messages_per_second):
                cdr = generate_cdr()
                producer.send(TOPIC_NAME, cdr)
                count += 1
            
            producer.flush() 
            
           
            if count % (messages_per_second * 2) == 0:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] {count} messages envoyés...")

            
            elapsed = time.time() - start_time
            sleep_time = max(0, 1.0 - elapsed)
            time.sleep(sleep_time)

    except KeyboardInterrupt:
        print("\nArrêt du simulateur.")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
