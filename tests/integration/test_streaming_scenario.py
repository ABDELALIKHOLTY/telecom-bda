"""Unit tests for the synthetic streaming latency scenario."""

from streaming_scenario import build_anomaly_burst


def test_anomaly_burst_exceeds_all_four_cdc_thresholds():
    records = build_anomaly_burst()
    assert len(records) == 648
    assert len({record["call_id"] for record in records}) == 648

    overload = [
        record
        for record in records
        if record["cell_id"] == "CELL_MEK_001"
        and record["call_type"] == "VOICE"
    ]
    assert len(overload) == 510
    assert len(overload) > 500

    failures = [
        record
        for record in records
        if record["cell_id"] == "CELL_MEK_002"
    ]
    failure_rate = sum(
        record["status"] == "FAILED" for record in failures
    ) / float(len(failures))
    assert len(failures) == 20
    assert failure_rate > 0.15

    data_records = [
        record
        for record in records
        if record["call_type"] == "DATA"
    ]
    assert len(data_records) == 115
    assert sum(record["data_mb"] for record in data_records) > 1048576.0

    slow_calls = [
        record
        for record in records
        if record["duration_sec"] >= 10800
    ]
    assert len(slow_calls) == 3


def test_run_id_uses_isolated_cell_ids():
    records = build_anomaly_burst("validation")
    assert {
        record["cell_id"] for record in records
    } == {
        "CELL_TEST_validation_001",
        "CELL_TEST_validation_002",
        "CELL_TEST_validation_003",
    }
