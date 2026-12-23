-- ============================================================================
-- TelecomBDA - Creation de la base de donnees et des tables Hive (Sprint 2)
-- Conformite Cahier des Charges : BF2 (externes + internes), §4.2, §4.3
-- ============================================================================

CREATE DATABASE IF NOT EXISTS telecom_bda
COMMENT 'Entrepot de donnees TelecomBDA (Batch Layer)'
LOCATION '/user/hive/warehouse/telecom_bda.db';

USE telecom_bda;

-- ----------------------------------------------------------------------------
-- 1. TABLE EXTERNE : cdr_raw (donnees brutes Parquet partitionnees par date)
--    Aligne sur job_cdr_ingestion.py (9 champs CDC + call_timestamp + partitions)
-- ----------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS cdr_raw (
    call_id        STRING,
    caller_msisdn  STRING,
    callee_msisdn  STRING,
    call_start     STRING,
    duration_sec   INT,
    cell_id        STRING,
    call_type      STRING,
    status         STRING,
    data_mb        DOUBLE,
    call_timestamp TIMESTAMP
)
PARTITIONED BY (year STRING, month STRING, day STRING)
STORED AS PARQUET
LOCATION '/data/raw/cdr';

-- Decouverte automatique des partitions HDFS existantes
MSCK REPAIR TABLE telecom_bda.cdr_raw;

-- ----------------------------------------------------------------------------
-- 2. TABLE EXTERNE : client_profile (Kaggle Telecom Churn Dataset - 21 champs)
-- ----------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS client_profile (
    customer_id       STRING,
    gender            STRING,
    senior_citizen    INT,
    partner           STRING,
    dependents        STRING,
    tenure            INT,
    phone_service     STRING,
    multiple_lines    STRING,
    internet_service  STRING,
    online_security   STRING,
    online_backup     STRING,
    device_protection STRING,
    tech_support      STRING,
    streaming_tv      STRING,
    streaming_movies  STRING,
    contract          STRING,
    paperless_billing STRING,
    payment_method    STRING,
    monthly_charges   DOUBLE,
    total_charges     STRING,
    churn             STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/data/ml/churn_dataset'
TBLPROPERTIES ('skip.header.line.count'='1');

-- ----------------------------------------------------------------------------
-- 3. TABLE INTERNE : cdr_daily_kpi (sortie job_daily_kpi - Quotidien 02h00)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cdr_daily_kpi (
    kpi_date          STRING,
    call_hour         INT,
    call_type         STRING,
    zone              STRING,
    total_calls       BIGINT,
    success_calls     BIGINT,
    failed_calls      BIGINT,
    dropped_calls     BIGINT,
    drop_rate_pct     DOUBLE,
    failure_rate_pct  DOUBLE,
    avg_duration_sec  DOUBLE,
    total_data_mb     DOUBLE,
    avg_data_mb       DOUBLE
)
STORED AS PARQUET;

-- ----------------------------------------------------------------------------
-- 4. TABLE INTERNE : cell_performance (sortie job_cell_analysis - Quotidien)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cell_performance (
    analysis_date     STRING,
    cell_id           STRING,
    zone              STRING,
    city              STRING,
    latitude          DOUBLE,
    longitude         DOUBLE,
    total_calls       BIGINT,
    success_calls     BIGINT,
    failed_calls      BIGINT,
    dropped_calls     BIGINT,
    error_rate_pct    DOUBLE,
    avg_duration_sec  DOUBLE,
    total_data_mb     DOUBLE,
    congestion_level  STRING
)
STORED AS PARQUET;

-- ----------------------------------------------------------------------------
-- 5. TABLE INTERNE : top_clients (sortie job_top_clients - Hebdomadaire)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS top_clients (
    report_week           STRING,
    rank_global           INT,
    caller_msisdn         STRING,
    primary_zone          STRING,
    total_calls           BIGINT,
    total_duration_sec    BIGINT,
    total_data_mb         DOUBLE,
    estimated_revenue_mad DOUBLE,
    dominant_call_type    STRING
)
STORED AS PARQUET;

-- ----------------------------------------------------------------------------
-- 6. TABLE INTERNE : churn_predictions (sortie job_churn_scoring - Hebdo)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS churn_predictions (
    prediction_date   STRING,
    customer_id       STRING,
    contract_type     STRING,
    tenure            INT,
    monthly_charges   DOUBLE,
    predicted_churn   INT,
    churn_probability DOUBLE,
    risk_segment      STRING,
    model_version     STRING
)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS uci_churn_predictions (
    prediction_date STRING,
    customer_id STRING,
    predicted_churn INT,
    churn_probability DOUBLE,
    risk_segment STRING,
    model_version STRING
)
STORED AS PARQUET;

SHOW TABLES IN telecom_bda;
