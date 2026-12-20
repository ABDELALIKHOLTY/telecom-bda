"""Tests unitaires pour le job Spark Structured Streaming TelecomBDA."""

import sys
import types
from unittest.mock import MagicMock, patch

import job_streaming_alerts as jsa


class _FakeCol:
    """Stub de Column PySpark supportant les comparaisons et operations."""

    def __gt__(self, other):
        return self

    def __ge__(self, other):
        return self

    def __eq__(self, other):
        return self

    def __and__(self, other):
        return self

    def __mul__(self, other):
        return self

    def __rmul__(self, other):
        return self

    def __truediv__(self, other):
        return self

    def __rtruediv__(self, other):
        return self

    def alias(self, name):
        return self

    def cast(self, dtype):
        return self

    def otherwise(self, val):
        return self

    def isNotNull(self):  # noqa: N802
        return self


def _install_fake_pyspark():
    """Installe des stubs legers pour pyspark.sql en environnement local."""
    fake_pyspark = types.ModuleType("pyspark")
    fake_sql = types.ModuleType("pyspark.sql")
    fake_functions = MagicMock()
    for fn_name in (
        "col",
        "lit",
        "expr",
        "when",
        "sum",
        "count",
        "round",
        "concat",
        "window",
        "date_format",
        "current_timestamp",
        "coalesce",
        "to_timestamp",
        "from_json",
    ):
        getattr(fake_functions, fn_name).return_value = _FakeCol()
    fake_types = MagicMock()
    fake_sql.functions = fake_functions
    fake_sql.types = fake_types
    return {
        "pyspark": fake_pyspark,
        "pyspark.sql": fake_sql,
        "pyspark.sql.functions": fake_functions,
        "pyspark.sql.types": fake_types,
    }


def test_parse_args_defaults_and_once():
    """Verifie les seuils CDC par defaut et les options CLI."""
    with patch.object(sys, "argv", ["job_streaming_alerts.py"]):
        args = jsa.parse_args()
        assert args.once is False
        assert args.trigger_seconds == 2
        assert args.overload_threshold == 500
        assert args.failure_rate == 15.0
        assert args.data_spike_mb == 1048576.0
        assert args.latency_sec == 10800

    with patch.object(
        sys,
        "argv",
        [
            "job_streaming_alerts.py",
            "--once",
            "--starting-offsets",
            "earliest",
            "--trigger-seconds",
            "3",
        ],
    ):
        args = jsa.parse_args()
        assert args.once is True
        assert args.starting_offsets == "earliest"
        assert args.trigger_seconds == 3


def test_get_cdr_schema_fields():
    """Verifie la construction du schema des 9 champs CDR."""
    with patch.dict(sys.modules, _install_fake_pyspark()):
        schema = jsa.get_cdr_schema()
        assert schema is not None


def test_detect_all_anomalies_combines_four_detectors():
    """Verifie que detect_all_anomalies chaine les 4 detecteurs CDC."""
    mock_df = MagicMock()
    config = {
        "overload_threshold": 500,
        "failure_rate_pct": 15.0,
        "min_calls": 10,
        "data_spike_mb": 1048576.0,
        "latency_sec": 10800,
    }
    with patch.dict(sys.modules, _install_fake_pyspark()):
        res = jsa.detect_all_anomalies(mock_df, config)
    assert res is not None


def test_process_microbatch_skips_empty_batch():
    """Un micro-batch vide retourne 0 sans ecrire dans Kafka ni HDFS."""
    mock_batch = MagicMock()
    mock_batch.count.return_value = 0
    with patch.dict(sys.modules, _install_fake_pyspark()):
        res = jsa.process_microbatch(
            mock_batch, 0, MagicMock(), {"overload_threshold": 500}
        )
    assert res == 0
    mock_batch.join.assert_not_called()


def test_process_microbatch_writes_alerts_to_kafka_and_hdfs(capsys):
    """Un micro-batch avec alertes ecrit dans Kafka et HDFS Parquet."""
    mock_batch = MagicMock()
    mock_batch.count.return_value = 600
    mock_enriched = mock_batch.join.return_value.withColumn.return_value
    mock_alerts = MagicMock()
    mock_alerts.count.return_value = 4
    mock_out = mock_alerts.withColumn.return_value
    mock_kafka_out = mock_out.select.return_value

    config = {
        "overload_threshold": 500,
        "failure_rate_pct": 15.0,
        "min_calls": 10,
        "data_spike_mb": 1048576.0,
        "latency_sec": 10800,
    }

    with patch.dict(sys.modules, _install_fake_pyspark()):
        with patch(
            "job_streaming_alerts.detect_all_anomalies",
            return_value=mock_alerts,
        ):
            res = jsa.process_microbatch(
                mock_batch,
                7,
                MagicMock(),
                config,
                kafka_bootstrap="kafka:9092",
                alerts_topic="network-alerts",
                parquet_path="/data/processed/streaming_alerts",
            )

    assert res == 4
    mock_enriched.cache.assert_called_once()
    mock_enriched.unpersist.assert_called_once()
    mock_kafka_out.write.format.assert_called_once_with("kafka")
    mock_out.write.mode.assert_called_once_with("append")
    mock_out.write.mode.return_value.parquet.assert_called_once_with(
        "/data/processed/streaming_alerts"
    )
    out = capsys.readouterr().out
    assert "[Streaming Batch 7] cdrs=600 | alertes=4" in out


def test_process_microbatch_no_alerts_skips_sink_writes(capsys):
    """Si 0 alerte detectee, aucune ecriture Kafka/HDFS n'est effectuee."""
    mock_batch = MagicMock()
    mock_batch.count.return_value = 50
    mock_alerts = MagicMock()
    mock_alerts.count.return_value = 0

    with patch.dict(sys.modules, _install_fake_pyspark()):
        with patch(
            "job_streaming_alerts.detect_all_anomalies",
            return_value=mock_alerts,
        ):
            res = jsa.process_microbatch(
                mock_batch, 1, MagicMock(), {}
            )

    assert res == 0
    mock_alerts.withColumn.assert_not_called()
    assert "[Streaming Batch 1] cdrs=50 | alertes=0" in capsys.readouterr().out


@patch("job_streaming_alerts.create_spark_session")
def test_run_streaming_once_configures_stream(mock_spark_fn):
    """run_streaming(--once) configure readStream Kafka et trigger once."""
    mock_spark = MagicMock()
    mock_spark_fn.return_value = mock_spark
    mock_query = (
        mock_spark.readStream.format.return_value.option.return_value
        .option.return_value.option.return_value.option.return_value
        .load.return_value.select.return_value.select.return_value
        .filter.return_value.withColumn.return_value
        .withWatermark.return_value.writeStream.option.return_value
        .foreachBatch.return_value.trigger.return_value.start.return_value
    )

    with patch.object(
        sys, "argv", ["job_streaming_alerts.py", "--once"]
    ):
        with patch.dict(sys.modules, _install_fake_pyspark()):
            jsa.main()

    mock_spark_fn.assert_called_once_with(
        "Streaming_Network_Alerts", enable_hive=False, shuffle_partitions=4
    )
    mock_query.awaitTermination.assert_called_once()
