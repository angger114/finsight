-- ============================================================================
-- FinSight AI - Amazon Redshift Schema  (REAL ULB dataset)
-- LKS NASIONAL 2026 - Cloud Computing - Module C (Cloud AI, Data & Analytics)
-- ----------------------------------------------------------------------------
-- Dataset columns: Time, V1..V28 (PCA components), Amount, Class.
-- Run the FULL file in Redshift Query Editor v2, connected to database
-- 'fraud_db' on cluster 'finsight-redshift' as user 'adminuser'.
-- Creates: 1 schema, 4 tables, 3 views, 1 stored procedure.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS finsight;
SET search_path TO finsight;

-- ---------------------------------------------------------------------------
-- Table 1: transactions_processed  (loaded by the Glue ETL job)
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS finsight.transactions_processed CASCADE;
CREATE TABLE finsight.transactions_processed (
    txn_id        VARCHAR(48) NOT NULL,
    "time"        DOUBLE PRECISION,
    amount        DOUBLE PRECISION,
    amount_log    DOUBLE PRECISION,
    amount_scaled DOUBLE PRECISION,
    time_scaled   DOUBLE PRECISION,
    hour_of_day   INTEGER,
    amount_bucket VARCHAR(16),
    is_night      INTEGER,
    is_fraud      INTEGER,
    v1  DOUBLE PRECISION, v2  DOUBLE PRECISION, v3  DOUBLE PRECISION,
    v4  DOUBLE PRECISION, v5  DOUBLE PRECISION, v6  DOUBLE PRECISION,
    v7  DOUBLE PRECISION, v8  DOUBLE PRECISION, v9  DOUBLE PRECISION,
    v10 DOUBLE PRECISION, v11 DOUBLE PRECISION, v12 DOUBLE PRECISION,
    v13 DOUBLE PRECISION, v14 DOUBLE PRECISION, v15 DOUBLE PRECISION,
    v16 DOUBLE PRECISION, v17 DOUBLE PRECISION, v18 DOUBLE PRECISION,
    v19 DOUBLE PRECISION, v20 DOUBLE PRECISION, v21 DOUBLE PRECISION,
    v22 DOUBLE PRECISION, v23 DOUBLE PRECISION, v24 DOUBLE PRECISION,
    v25 DOUBLE PRECISION, v26 DOUBLE PRECISION, v27 DOUBLE PRECISION,
    v28 DOUBLE PRECISION
)
DISTSTYLE EVEN
SORTKEY (amount_bucket, hour_of_day);

-- ---------------------------------------------------------------------------
-- Table 2: fraud_prediction_log  (dual-write target from the /score Lambda)
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS finsight.fraud_prediction_log CASCADE;
CREATE TABLE finsight.fraud_prediction_log (
    txn_id               VARCHAR(48) NOT NULL,
    prediction_timestamp VARCHAR(32) NOT NULL,
    amount               DOUBLE PRECISION,
    hour_of_day          INTEGER,
    fraud_score          DOUBLE PRECISION,
    risk_level           VARCHAR(16),
    model_version        VARCHAR(128)
)
DISTKEY (txn_id)
SORTKEY (prediction_timestamp);

-- ---------------------------------------------------------------------------
-- Table 3: model_registry
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS finsight.model_registry CASCADE;
CREATE TABLE finsight.model_registry (
    model_version   VARCHAR(128) NOT NULL,
    auc             DOUBLE PRECISION,
    aucpr           DOUBLE PRECISION,
    training_job    VARCHAR(256),
    endpoint_name   VARCHAR(128),
    approval_status VARCHAR(32),
    registered_at   TIMESTAMP DEFAULT GETDATE()
)
DISTSTYLE ALL
SORTKEY (registered_at);

-- ---------------------------------------------------------------------------
-- Table 4: daily_fraud_summary  (populated by sp_update_daily_summary)
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS finsight.daily_fraud_summary CASCADE;
CREATE TABLE finsight.daily_fraud_summary (
    summary_date    DATE NOT NULL,
    total_tx        BIGINT,
    high_risk_tx    BIGINT,
    high_risk_rate  DOUBLE PRECISION,
    avg_fraud_score DOUBLE PRECISION,
    total_amount    DOUBLE PRECISION,
    flagged_amount  DOUBLE PRECISION
)
DISTSTYLE ALL
SORTKEY (summary_date);

-- ============================================================================
-- Analytical Views
-- ============================================================================

-- View 1: served-prediction statistics grouped by risk level
CREATE OR REPLACE VIEW finsight.v_fraud_stats AS
SELECT
    risk_level,
    COUNT(*)                       AS total_predictions,
    ROUND(AVG(fraud_score), 4)     AS avg_score,
    ROUND(AVG(amount), 2)          AS avg_amount,
    ROUND(SUM(amount), 2)          AS total_amount
FROM finsight.fraud_prediction_log
GROUP BY risk_level;

-- View 2: day-by-day prediction volume + HIGH-risk count
CREATE OR REPLACE VIEW finsight.v_hourly_fraud_trend AS
SELECT
    LEFT(prediction_timestamp, 10) AS prediction_day,
    COUNT(*)                       AS predictions,
    SUM(CASE WHEN risk_level = 'HIGH' THEN 1 ELSE 0 END) AS high_risk,
    ROUND(AVG(fraud_score), 4)     AS avg_score
FROM finsight.fraud_prediction_log
GROUP BY LEFT(prediction_timestamp, 10)
ORDER BY prediction_day DESC;

-- View 3: fraud rate by transaction-amount band (from the processed dataset)
CREATE OR REPLACE VIEW finsight.v_amount_risk AS
SELECT
    amount_bucket,
    COUNT(*)                                     AS total_tx,
    SUM(is_fraud)                                AS fraud_tx,
    ROUND(100.0 * SUM(is_fraud) / COUNT(*), 4)   AS fraud_rate_pct,
    ROUND(AVG(amount), 2)                        AS avg_amount
FROM finsight.transactions_processed
GROUP BY amount_bucket
ORDER BY fraud_rate_pct DESC;

-- ============================================================================
-- Stored Procedure: sp_update_daily_summary
-- ============================================================================
CREATE OR REPLACE PROCEDURE finsight.sp_update_daily_summary()
AS $$
BEGIN
    TRUNCATE TABLE finsight.daily_fraud_summary;
    INSERT INTO finsight.daily_fraud_summary
    SELECT
        CAST(LEFT(prediction_timestamp, 10) AS DATE)                  AS summary_date,
        COUNT(*)                                                      AS total_tx,
        SUM(CASE WHEN risk_level = 'HIGH' THEN 1 ELSE 0 END)          AS high_risk_tx,
        ROUND(100.0 * SUM(CASE WHEN risk_level = 'HIGH' THEN 1 ELSE 0 END)
              / NULLIF(COUNT(*), 0), 4)                               AS high_risk_rate,
        ROUND(AVG(fraud_score), 4)                                    AS avg_fraud_score,
        ROUND(SUM(amount), 2)                                         AS total_amount,
        ROUND(SUM(CASE WHEN risk_level = 'HIGH' THEN amount ELSE 0 END), 2) AS flagged_amount
    FROM finsight.fraud_prediction_log
    GROUP BY CAST(LEFT(prediction_timestamp, 10) AS DATE);
END;
$$ LANGUAGE plpgsql;

-- Example:
--   CALL finsight.sp_update_daily_summary();
--   SELECT * FROM finsight.daily_fraud_summary ORDER BY summary_date DESC;
