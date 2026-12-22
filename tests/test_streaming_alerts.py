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
        assert args.trigger_seconds == 1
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


def test_stateful_alerts_use_one_window_and_three_periods():
    sql = MagicMock()
    col = MagicMock()
    col.__eq__.return_value = col
    col.__gt__.return_value = col
    col.__ge__.return_value = col
    sql.functions.col.return_value = col
    chain = sql.functions.when.return_value
    chain.when.return_value = chain
    chain.otherwise.return_value = col
    chain.otherwise.return_value.__gt__.return_value = col
    config = dict(overload_threshold=500, failure_rate_pct=15, min_calls=10,
                  data_spike_mb=1048576, latency_sec=10800)
    with patch.dict(sys.modules, {"pyspark.sql": sql}):
        jsa.stateful_alerts(MagicMock(), MagicMock(), config)
    sql.functions.window.assert_called_once_with("call_timestamp", "1 hour")
    sql.functions.explode.assert_called_once()
    sql.functions.sha2.assert_called_once()


def test_publish_empty():
    frame = MagicMock()
    frame.count.return_value = 0
    with patch.dict(sys.modules, _install_fake_pyspark()):
        assert jsa.publish(frame, 5) == 0
    frame.withColumn.assert_not_called()
    frame.unpersist.assert_called_once()


def test_publish_keyed_kafka_and_replayable_parquet():
    frame = MagicMock()
    frame.count.return_value = 6
    out = frame.withColumn.return_value
    sink = out.selectExpr.return_value.write
    sink.format.return_value = sink
    sink.option.return_value = sink
    with patch.dict(sys.modules, _install_fake_pyspark()):
        assert jsa.publish(frame, 7) == 6
    sink.save.assert_called_once()
    sink.option.assert_any_call("topic", "network-alerts")
    out.write.mode.assert_called_once_with("overwrite")
    out.write.mode.return_value.parquet.assert_called_once_with(
        jsa.ALERTS_PARQUET_PATH + "/batch_id=7")
    frame.unpersist.assert_called_once()


@patch("job_streaming_alerts.stateful_alerts")
@patch("job_streaming_alerts.create_spark_session")
def test_run_streaming_once_configures_stream(session, alerts):
    with patch.object(sys, "argv", ["streaming", "--once"]):
        with patch.dict(sys.modules, _install_fake_pyspark()):
            jsa.main()
    writer = alerts.return_value.writeStream
    writer.outputMode.assert_called_once_with("update")
    opt = writer.outputMode.return_value.option
    opt.assert_called_once_with("checkpointLocation", jsa.CHECKPOINT_PATH)
    handler = opt.return_value.foreachBatch
    handler.assert_called_once_with(jsa.publish)
    handler.return_value.trigger.assert_called_once_with(once=True)
