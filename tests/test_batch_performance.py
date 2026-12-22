"""Timing and cache safety on success, overlap and failure."""
from unittest.mock import MagicMock, patch

import pytest

from scripts.audit_sprint2 import task_seconds
import job_daily_kpi as daily


def test_wall_time_includes_overlap_once():
    # Logs arrive in completion order and may be printed out of order.
    log = """
[2026-12-22T16:02:00+0000] Running command: daily
[2026-12-22T16:04:12+0000] DagRun Finished: daily state=success
[2026-12-22T16:00:10+0000] Running command: ingestion
[2026-12-22T16:01:50+0000] DagRun Finished: ingestion state=success
[2026-12-22T16:02:02+0000] Running command: weekly
[2026-12-22T16:04:02+0000] DagRun Finished: weekly state=success
"""
    assert task_seconds(log) == 242
    with pytest.raises(ValueError, match="Incomplete"):
        task_seconds(log.replace("daily state=success", "daily state=failed"))


def test_hive_failure_releases_aggregate():
    spark, result = MagicMock(), MagicMock()
    with patch.object(daily, "create_spark_session", return_value=spark), \
            patch.object(daily, "get_cell_metadata_df"), \
            patch.object(daily, "compute_daily_kpi", return_value=result), \
            patch.object(daily, "save_processed_and_hive",
                         side_effect=RuntimeError("Hive failure")), \
            pytest.raises(RuntimeError, match="Hive failure"):
        daily.run_job()
    spark.read.parquet.return_value.cache.assert_not_called()
    result.persist.assert_called_once()
    result.unpersist.assert_called_once()
