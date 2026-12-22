"""Synthetic CDR scenario for the four CDC streaming alert thresholds."""

import uuid
from datetime import datetime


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


def build_anomaly_burst(run_id=None):
    """Build the 648 CDRs intended to trigger each CDC anomaly detector."""
    records = []
    if run_id is None:
        overload_cell = "CELL_MEK_001"
        failure_cell = "CELL_MEK_002"
        latency_cell = "CELL_MEK_003"
    else:
        overload_cell = "CELL_TEST_{}_001".format(run_id)
        failure_cell = "CELL_TEST_{}_002".format(run_id)
        latency_cell = "CELL_TEST_{}_003".format(run_id)

    records.extend(
        _make_cdr(overload_cell, "VOICE", "SUCCESS", 45, 0.0)
        for _ in range(510)
    )
    records.extend(
        _make_cdr(
            failure_cell,
            "VOICE",
            "FAILED" if idx < 8 else "SUCCESS",
            30,
            0.0,
        )
        for idx in range(20)
    )
    records.extend(
        _make_cdr(overload_cell, "DATA", "SUCCESS", 0, 9500.0)
        for _ in range(115)
    )
    records.extend(
        _make_cdr(latency_cell, "VOICE", "SUCCESS", 12500, 0.0)
        for _ in range(3)
    )
    return records
