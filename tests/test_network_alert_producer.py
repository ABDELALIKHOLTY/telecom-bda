"""Tests unitaires pour producers/network_alert_producer.py."""

import re
from unittest.mock import MagicMock, patch

from producers import network_alert_producer as nap


def test_generate_alert_schema_and_bounds():
    """Une alerte reseau contient les 7 champs valides attendus."""
    expected_keys = {
        "alert_id",
        "timestamp",
        "alert_type",
        "cell_id",
        "severity",
        "description",
        "metric_value",
    }
    for _ in range(30):
        alert = nap.generate_alert()
        assert set(alert.keys()) == expected_keys
        assert alert["alert_type"] in nap.ALERT_TYPES
        assert alert["severity"] in nap.SEVERITIES
        assert alert["cell_id"].startswith("CELL_MEK_")
        assert 80.0 <= alert["metric_value"] <= 100.0
        assert re.match(
            r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$", alert["timestamp"]
        )


@patch("producers.network_alert_producer.KafkaProducer")
def test_create_producer_configures_serializer(mock_kafka_cls):
    """create_producer configure le broker et la serialisation JSON."""
    nap.create_producer("kafka:9092")
    mock_kafka_cls.assert_called_once()
    kwargs = mock_kafka_cls.call_args.kwargs
    assert kwargs["acks"] == "all"
    assert kwargs["enable_idempotence"]
    assert kwargs["bootstrap_servers"] == ["kafka:9092"]
    assert kwargs["value_serializer"]({"a": 1}) == b'{"a": 1}'


@patch("producers.network_alert_producer.time.sleep")
@patch("producers.network_alert_producer.create_producer")
def test_main_sends_alerts_and_closes_producer(
    mock_create_producer, mock_sleep
):
    """main envoie le nombre demande d'alertes puis ferme le producteur."""
    mock_producer = MagicMock()
    mock_create_producer.return_value = mock_producer

    nap.main(max_alerts=2)

    assert mock_producer.send.call_count == 2
    assert mock_producer.flush.call_count == 2
    assert mock_sleep.call_count == 2
    mock_producer.close.assert_called_once()
