"""Tests unitaires pour producers/cdr_producer.py (CDC BF1, 4.1, 5.2, 6.2)."""

import re
import sys
from unittest.mock import MagicMock, patch

import pytest

from producers import cdr_producer as cp


def test_default_rate_meets_throughput_requirement():
    """Le debit par defaut doit depasser 10 000 messages/minute (BF1)."""
    assert cp.DEFAULT_RATE * 60 >= 10000


def test_generate_msisdn_format():
    """Les MSISDN generes ont 10 chiffres et commencent par 06 ou 07."""
    for _ in range(50):
        msisdn = cp.generate_msisdn()
        assert re.match(r"^0[67]\d{8}$", msisdn)


def test_generate_cdr_valid_schema_and_bounds():
    """Un CDR sain respecte les 9 champs et bornes du cahier des charges."""
    expected_keys = {
        "call_id",
        "caller_msisdn",
        "callee_msisdn",
        "call_start",
        "duration_sec",
        "cell_id",
        "call_type",
        "status",
        "data_mb",
    }
    for _ in range(50):
        cdr = cp.generate_cdr(inject_noise=False)
        assert set(cdr.keys()) == expected_keys
        assert re.match(r"^0[67]\d{8}$", cdr["caller_msisdn"])
        assert re.match(r"^0[67]\d{8}$", cdr["callee_msisdn"])
        assert re.match(
            r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$", cdr["call_start"]
        )
        assert 0 <= cdr["duration_sec"] <= 14400
        assert 0.0 <= cdr["data_mb"] <= 10000.0
        assert cdr["cell_id"].startswith("CELL_MEK_")
        assert cdr["call_type"] in ("VOICE", "DATA", "SMS")
        assert cdr["status"] in ("SUCCESS", "FAILED", "DROPPED")


def test_generate_cdr_inject_noise_produces_invalid_values():
    """Le mode bruit injecte bien des anomalies de MSISDN, duree ou data."""
    defects_seen = set()
    for _ in range(100):
        cdr = cp.generate_cdr(inject_noise=True)
        if cdr["caller_msisdn"] == "0512345":
            defects_seen.add("bad_msisdn")
        if cdr["duration_sec"] == 20000:
            defects_seen.add("bad_duration")
        if cdr["data_mb"] == 15000.0:
            defects_seen.add("bad_data")
    assert defects_seen == {"bad_msisdn", "bad_duration", "bad_data"}


def test_generate_billing_event_calculations():
    """Verifie le calcul de facturation pour VOICE, DATA et SMS."""
    base = {
        "call_id": "id-1",
        "caller_msisdn": "0612345678",
        "call_start": "2026-11-23 23:40:54",
    }

    voice_bill = cp.generate_billing_event(
        {**base, "call_type": "VOICE", "duration_sec": 120, "data_mb": 0.0}
    )
    assert voice_bill["amount_mad"] == 1.0

    data_bill = cp.generate_billing_event(
        {**base, "call_type": "DATA", "duration_sec": 0, "data_mb": 100.0}
    )
    assert data_bill["amount_mad"] == 2.0

    sms_bill = cp.generate_billing_event(
        {**base, "call_type": "SMS", "duration_sec": 0, "data_mb": 0.0}
    )
    assert sms_bill["amount_mad"] == 0.15


@patch("producers.cdr_producer.KafkaProducer")
def test_create_producer_serializes_json(mock_kafka_cls):
    """create_producer configure le serveur et la serialisation UTF-8."""
    cp.create_producer("kafka:9092")
    mock_kafka_cls.assert_called_once()
    kwargs = mock_kafka_cls.call_args.kwargs
    assert kwargs["acks"] == "all"
    assert kwargs["enable_idempotence"]
    assert kwargs["bootstrap_servers"] == ["kafka:9092"]
    assert kwargs["value_serializer"]({"ok": True}) == b'{"ok": true}'


def test_parse_args_custom_values(monkeypatch):
    """parse_args lit correctement --rate, --duration et --noise-rate."""
    monkeypatch.setattr(
        sys,
        "argv",
        ["cdr_producer.py", "--rate", "180", "--duration", "3",
         "--noise-rate", "0.0"],
    )
    args = cp.parse_args()
    assert args.rate == 180
    assert args.duration == 3
    assert args.noise_rate == 0.0


@patch("producers.cdr_producer.time.sleep")
@patch("producers.cdr_producer.create_producer")
@patch("producers.cdr_producer.parse_args")
def test_main_sends_and_closes_producer(
    mock_args, mock_create_producer, mock_sleep
):
    """main envoie les CDR et ferme proprement le producteur."""
    mock_args.return_value = MagicMock(rate=5, duration=2, noise_rate=0.0)
    mock_producer = MagicMock()
    mock_create_producer.return_value = mock_producer

    cp.main()

    assert mock_producer.flush.call_count == 2
    assert mock_producer.send.call_count >= 10
    mock_producer.close.assert_called_once()
    assert mock_sleep.call_count == 2


def test_slow_confirmation_counts_real_time():
    producer = MagicMock()
    with patch.object(cp.time, "perf_counter", side_effect=[0, 65, 65, 65]), \
            patch.object(cp.time, "sleep"):
        count, _, elapsed, windows = cp.produce(producer, 1, 1, 0)
    assert (count, elapsed, windows) == (1, 65, {1: 1})
    producer.send.return_value.get.assert_called_with(timeout=30)


def test_broker_error_is_not_success():
    producer = MagicMock()
    producer.send.return_value.get.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        cp.produce(producer, 1, 1, 0)
