"""Tests unitaires pour spark-jobs/batch/job_cdr_ingestion.py (CDC 5.2)."""

from unittest.mock import MagicMock, patch

import pytest

import job_cdr_ingestion as job


def _valid_cdr():
    """Retourne un CDR valide de reference."""
    return {
        "call_id": "cad229f7-bbdd-4d08-af0f-19a4b256d1be",
        "caller_msisdn": "0720238408",
        "callee_msisdn": "0627204793",
        "call_start": "2026-11-23 23:40:54",
        "duration_sec": 300,
        "cell_id": "CELL_MEK_476",
        "call_type": "VOICE",
        "status": "SUCCESS",
        "data_mb": 0.0,
    }


def test_is_valid_cdr_record_accepts_standard_and_iso_timestamps():
    """Accepte le format standard CDC et le format ISO de repli."""
    record = _valid_cdr()
    assert job.is_valid_cdr_record(record) is True

    record["call_start"] = "2026-11-23T23:40:54.123456"
    assert job.is_valid_cdr_record(record) is True


@pytest.mark.parametrize(
    "override",
    [
        {"call_id": None},
        {"caller_msisdn": "0512345678"},
        {"callee_msisdn": "06123"},
        {"duration_sec": "not_an_int"},
        {"duration_sec": -1},
        {"duration_sec": 14401},
        {"data_mb": -0.1},
        {"data_mb": 10000.5},
        {"call_type": "VIDEO"},
        {"status": "PENDING"},
        {"call_start": "23/11/2026"},
    ],
)
def test_is_valid_cdr_record_rejects_invalid_fields(override):
    """Rejette tout CDR violant une regle qualite du CDC."""
    record = _valid_cdr()
    record.update(override)
    assert job.is_valid_cdr_record(record) is False


def test_is_valid_cdr_record_rejects_non_dict():
    """Rejette une entree qui n est pas un dictionnaire."""
    assert job.is_valid_cdr_record("invalid") is False


def test_parse_args_default_and_once():
    """Verifie l option CLI --once."""
    assert job.parse_args([]).once is False
    assert job.parse_args(["--once"]).once is True


@patch("job_cdr_ingestion.split_valid_and_rejected")
@patch("job_cdr_ingestion.missing_counts", return_value={"call_start": 1})
def test_process_batch_writes_valid_and_rejected(mock_missing, mock_split):
    """Ecrit les valides en Parquet et isole les rejets."""
    batch_df = MagicMock()
    valid_df = MagicMock()
    rejected_df = MagicMock()
    valid_df.count.return_value = 840
    rejected_df.count.return_value = 10
    mock_split.return_value = (valid_df, rejected_df)

    job.process_batch(
        batch_df, 0, raw_path="/raw", rejected_path="/rejected"
    )

    batch_df.persist.assert_called_once()
    valid_df.write.mode.assert_called_once_with("append")
    valid_df.write.mode.return_value.partitionBy.assert_called_once_with(
        "year", "month", "day"
    )
    rejected_df.write.mode.assert_called_once_with("append")
    rejected_df.write.mode.return_value.parquet.assert_called_once_with(
        "/rejected"
    )
    batch_df.unpersist.assert_called_once()


@patch("job_cdr_ingestion.split_valid_and_rejected")
def test_process_batch_skips_writes_when_empty(mock_split):
    """N ecrit rien si le micro-batch est vide mais libere bien le cache."""
    batch_df = MagicMock()
    valid_df = MagicMock()
    rejected_df = MagicMock()
    valid_df.count.return_value = 0
    rejected_df.count.return_value = 0
    mock_split.return_value = (valid_df, rejected_df)

    job.process_batch(batch_df, 1)

    valid_df.write.mode.assert_not_called()
    rejected_df.write.mode.assert_not_called()
    batch_df.unpersist.assert_called_once()


@patch("job_cdr_ingestion.run_ingestion")
@patch("job_cdr_ingestion.parse_args")
def test_main_delegates_to_run_ingestion(mock_parse_args, mock_run):
    """main transmet bien l argument --once a run_ingestion."""
    mock_parse_args.return_value = MagicMock(once=True)
    job.main()
    mock_run.assert_called_once_with(once=True)
