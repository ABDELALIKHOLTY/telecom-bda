-- ============================================================================
-- TelecomBDA - Table Hive des alertes temps reel (Spark Structured Streaming)
-- ============================================================================
USE telecom_bda;

CREATE EXTERNAL TABLE IF NOT EXISTS network_alerts_v3 (
    alert_id              STRING,
    detected_at           STRING,
    alert_type            STRING,
    cell_id               STRING,
    zone                  STRING,
    severity              STRING,
    metric_value          DOUBLE,
    threshold             DOUBLE,
    description           STRING,
    processing_latency_ms DOUBLE
)
PARTITIONED BY (batch_id BIGINT)
STORED AS PARQUET
LOCATION '/data/processed/streaming_alerts_v3';
MSCK REPAIR TABLE network_alerts_v3;
