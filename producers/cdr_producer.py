"""Simulateur de CDR telecom et facturation vers Kafka (CDC BF1, 4.1, 5.2)."""

import argparse
import json
import random
import time
from datetime import datetime

from faker import Faker
from kafka import KafkaProducer

fake = Faker("fr_FR")

TOPIC_CDR = "cdr-events"
TOPIC_BILLING = "billing-events"
BOOTSTRAP_SERVERS = "127.0.0.1:29092,127.0.0.1:29093,127.0.0.1:29094"
DEFAULT_RATE = 170  # 170 msg/s = 10 200 msg/min (>= 10 000 msg/min BF1)


def generate_msisdn():
    """Genere un numero marocain valide (10 chiffres, prefixe 06 ou 07)."""
    prefix = random.choice(["06", "07"])
    suffix = "".join(str(random.randint(0, 9)) for _ in range(8))
    return prefix + suffix


def generate_cdr(inject_noise=False):
    """Genere un Call Detail Record conforme au schema 4.1."""
    call_type = random.choice(["VOICE", "DATA", "SMS"])
    status = random.choices(
        ["SUCCESS", "FAILED", "DROPPED"], weights=[85, 10, 5]
    )[0]

    duration = random.randint(1, 14400) if call_type == "VOICE" else 0
    data_mb = (
        round(random.uniform(0.1, 10000.0), 2)
        if call_type == "DATA"
        else 0.0
    )

    cdr = {
        "call_id": fake.uuid4(),
        "caller_msisdn": generate_msisdn(),
        "callee_msisdn": generate_msisdn(),
        "call_start": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "duration_sec": duration,
        "cell_id": f"CELL_MEK_{random.randint(1, 500):03d}",
        "call_type": call_type,
        "status": status,
        "data_mb": data_mb,
    }

    if inject_noise:
        defect = random.choice(["bad_msisdn", "bad_duration", "bad_data"])
        if defect == "bad_msisdn":
            cdr["caller_msisdn"] = "0512345"
        elif defect == "bad_duration":
            cdr["duration_sec"] = 20000
        else:
            cdr["data_mb"] = 15000.0

    return cdr


def generate_billing_event(cdr):
    """Genere un evenement de facturation pour un CDR SUCCESS."""
    if cdr["call_type"] == "VOICE":
        amount = round((cdr["duration_sec"] / 60.0) * 0.50, 2)
    elif cdr["call_type"] == "DATA":
        amount = round(cdr["data_mb"] * 0.02, 2)
    else:
        amount = 0.15

    return {
        "call_id": cdr["call_id"],
        "caller_msisdn": cdr["caller_msisdn"],
        "call_start": cdr["call_start"],
        "call_type": cdr["call_type"],
        "amount_mad": amount,
    }


def create_producer(bootstrap_servers=BOOTSTRAP_SERVERS):
    """Instancie le KafkaProducer (evite la connexion a l'import)."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        acks="all",
        enable_idempotence=True,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def parse_args():
    """Parse les options CLI du simulateur."""
    parser = argparse.ArgumentParser(
        description="Simulateur CDR TelecomBDA"
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=DEFAULT_RATE,
        help="Messages/seconde (defaut: 170 = 10 200/min)",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=0,
        help="Duree en secondes (0 = infini)",
    )
    parser.add_argument(
        "--noise-rate",
        type=float,
        default=0.01,
        help="Part d'anomalies injectees (< 0.02, defaut: 0.01)",
    )
    return parser.parse_args()


def produce(producer, rate, duration, noise_rate, cdr_topic=TOPIC_CDR,
            billing_topic=TOPIC_BILLING):
    """Count broker acknowledgements in real elapsed minute windows."""
    if rate <= 0 or duration < 0 or not 0 <= noise_rate <= 1:
        raise ValueError("Invalid rate, duration or noise rate")
    started = time.perf_counter()
    confirmed = billed = tick = 0
    minutes = {}
    while not duration or tick < duration:
        pending = []
        bills = []
        for _ in range(rate):
            noisy = random.random() < noise_rate
            cdr = generate_cdr(inject_noise=noisy)
            pending.append(producer.send(cdr_topic, cdr))
            if not noisy and cdr["status"] == "SUCCESS":
                bills.append(producer.send(
                    billing_topic, generate_billing_event(cdr)
                ))
        producer.flush(timeout=30)
        for future in pending:
            future.get(timeout=30)
            minute = int((time.perf_counter() - started) // 60)
            minutes[minute] = minutes.get(minute, 0) + 1
            confirmed += 1
        for future in bills:
            future.get(timeout=30)
            billed += 1
        tick += 1
        elapsed = time.perf_counter() - started
        if tick % 10 == 0:
            print("CDR confirmed={} billing={} elapsed={:.2f}s".format(
                confirmed, billed, elapsed), flush=True)
        time.sleep(max(0, tick - elapsed))
    elapsed = time.perf_counter() - started
    return confirmed, billed, elapsed, minutes


def main():
    args = parse_args()
    producer = create_producer()
    try:
        count, bills, seconds, windows = produce(
            producer, args.rate, args.duration, args.noise_rate)
        print("Confirmed CDR={} billing={} elapsed={:.3f}s "
              "CDR/min={:.2f} windows={}".format(
                  count, bills, seconds, count * 60 / seconds, windows))
    except KeyboardInterrupt:
        print("Interrupted")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
