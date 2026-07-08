-- ============================================================================
-- FinSight AI - Amazon Athena Exploration Queries  (REAL ULB dataset)
-- LKS NASIONAL 2026 - Cloud Computing - Module C (Cloud AI, Data & Analytics)
-- ----------------------------------------------------------------------------
-- Workgroup : finsight-workgroup     Database : finsight_fraud_db
-- Run AFTER the Glue ETL job succeeds, against the processed_transactions table
-- (Parquet in s3://finsight-datalake-<name>-2026/processed/) registered by the
-- Glue crawler. These validate the data BEFORE launching the SageMaker pipeline.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- Query 1: Record count and column completeness
--   Expected: ~283,726 rows after de-duplication (raw file has 284,807 rows
--   with 1,081 exact duplicates), no nulls in key columns.
-- ---------------------------------------------------------------------------
SELECT COUNT(*)            AS total_records,
       COUNT(amount)       AS amount_non_null,
       COUNT(is_fraud)     AS class_non_null,
       COUNT(DISTINCT txn_id) AS distinct_ids
FROM finsight_fraud_db.processed_transactions;

-- ---------------------------------------------------------------------------
-- Query 2: Class distribution (extreme imbalance is the core challenge)
--   Expected: is_fraud=0 ~99.83%, is_fraud=1 ~0.17%
-- ---------------------------------------------------------------------------
SELECT is_fraud,
       COUNT(*) AS count,
       ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 4) AS pct
FROM finsight_fraud_db.processed_transactions
GROUP BY is_fraud;

-- ---------------------------------------------------------------------------
-- Query 3: Transaction-amount profile by class
--   Fraudulent transactions have a very different amount distribution.
-- ---------------------------------------------------------------------------
SELECT is_fraud,
       COUNT(*)                         AS n,
       ROUND(AVG(amount), 2)            AS avg_amount,
       ROUND(MIN(amount), 2)            AS min_amount,
       ROUND(MAX(amount), 2)            AS max_amount,
       ROUND(APPROX_PERCENTILE(amount, 0.5), 2) AS median_amount
FROM finsight_fraud_db.processed_transactions
GROUP BY is_fraud;

-- ---------------------------------------------------------------------------
-- Query 4: Fraud rate by engineered amount bucket
-- ---------------------------------------------------------------------------
SELECT amount_bucket,
       COUNT(*)                                   AS total_tx,
       SUM(is_fraud)                              AS fraud_tx,
       ROUND(100.0 * SUM(is_fraud) / COUNT(*), 4) AS fraud_rate_pct
FROM finsight_fraud_db.processed_transactions
GROUP BY amount_bucket
ORDER BY fraud_rate_pct DESC;

-- ---------------------------------------------------------------------------
-- Query 5: Hourly transaction volume and fraud count (from Time -> hour_of_day)
-- ---------------------------------------------------------------------------
SELECT hour_of_day,
       COUNT(*)      AS total_tx,
       SUM(is_fraud) AS fraud_tx,
       ROUND(100.0 * SUM(is_fraud) / COUNT(*), 4) AS fraud_rate_pct
FROM finsight_fraud_db.processed_transactions
GROUP BY hour_of_day
ORDER BY hour_of_day;

-- ---------------------------------------------------------------------------
-- Query 6: Most discriminative PCA components (mean by class)
--   V14, V17, V12, V10 are the strongest fraud separators in this dataset.
-- ---------------------------------------------------------------------------
SELECT is_fraud,
       ROUND(AVG(v14), 4) AS avg_v14,
       ROUND(AVG(v17), 4) AS avg_v17,
       ROUND(AVG(v12), 4) AS avg_v12,
       ROUND(AVG(v10), 4) AS avg_v10,
       ROUND(AVG(v4),  4) AS avg_v4
FROM finsight_fraud_db.processed_transactions
GROUP BY is_fraud
ORDER BY is_fraud;

-- ---------------------------------------------------------------------------
-- Query 7: Post-prediction risk distribution
--   Run after the /score API has written rows to the prediction_results table
--   (Parquet in s3://finsight-datalake-<name>-2026/predictions/results/).
-- ---------------------------------------------------------------------------
SELECT risk_level,
       COUNT(*)                               AS total,
       ROUND(AVG(CAST(fraud_score AS DOUBLE)), 4) AS avg_score
FROM finsight_fraud_db.prediction_results
GROUP BY risk_level
ORDER BY risk_level;
