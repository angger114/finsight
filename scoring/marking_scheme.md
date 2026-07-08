# FinSight AI — Marking Scheme (Module C · Cloud AI, Data & Analytics)

**LKS NASIONAL 2026 · Cloud Computing** — Module C total weight: **40 marks**
Method: **Measurement (M)** — objective yes/no or measured-against-spec.
Judges only review resources prefixed `finsight-` and created with role `LabRole`.

> Scoring convention (from the Technical Description): each aspect is scored
> against the industry standard. For measured aspects the mark is awarded fully
> when the specification is met, zero when it is not (partial marks only where a
> sub-count is stated).

---

## A. Networking & Data Lake — 7.0

| ID | Aspect | Type | Max |
|----|--------|:----:|:---:|
| A1 | `finsight-vpc` exists with CIDR `10.30.0.0/16`, DNS hostnames + support enabled | M | 0.5 |
| A2 | 2 public + 2 private subnets with correct AZs and CIDRs | M | 1.0 |
| A3 | Internet Gateway + NAT Gateway + public/private route tables correct | M | 1.0 |
| A4 | Security groups `-sg-lambda / -sg-sagemaker / -sg-redshift / -sg-endpoint` correct | M | 1.0 |
| A5 | VPC endpoints (S3 + DynamoDB gateway; ≥4 interface endpoints) | M | 1.0 |
| A6 | 4 S3 buckets (datalake / models / predictions / glue) with AES-256 + block public | M | 1.5 |
| A7 | S3 lifecycle policies configured on datalake + predictions buckets | M | 1.0 |

## B. Ingestion (Real Dataset + Streaming) — 4.0

| ID | Aspect | Type | Max |
|----|--------|:----:|:---:|
| B1 | REAL `creditcard.csv` (284,807 rows) uploaded to `raw/` prefix | M | 1.0 |
| B2 | Kinesis Data Stream `finsight-transaction-stream` active | M | 1.0 |
| B3 | Kinesis Firehose `finsight-firehose` delivering to `raw/stream/` | M | 1.0 |
| B4 | Producer streams records; objects land in `raw/stream/` | M | 1.0 |

## C. Catalog, Secrets & Warehouse Setup — 5.0

| ID | Aspect | Type | Max |
|----|--------|:----:|:---:|
| C1 | Glue database `finsight_fraud_db` created | M | 0.5 |
| C2 | Glue crawler(s) for `raw/` and `processed/` with `LabRole` | M | 1.0 |
| C3 | Secrets Manager `finsight/redshift/credentials` with valid JSON (host/username/password/port) | M | 1.0 |
| C4 | Redshift `finsight-redshift` in private subnets, encrypted, not publicly accessible | M | 1.5 |
| C5 | `redshift_schema.sql` executed: schema + 4 tables + 3 views + procedure | M | 1.0 |

## D. ETL Pipeline (AWS Glue) — 5.0

| ID | Aspect | Type | Max |
|----|--------|:----:|:---:|
| D1 | Glue job `finsight-glue-etl` (Glue 4.0, LabRole, correct job params) | M | 1.5 |
| D2 | ETL run status **Succeeded** | M | 1.0 |
| D3 | `processed/` Parquet output present with engineered columns | M | 1.0 |
| D4 | `train/` + `validation/` + `validation-features/` in XGBoost layout | M | 1.0 |
| D5 | `curated/feature_stats.json` written (Amount/Time mean+std) | M | 0.5 |

## E. Analytics (Athena + Redshift) — 4.0

| ID | Aspect | Type | Max |
|----|--------|:----:|:---:|
| E1 | Athena workgroup `finsight-workgroup` (result location + 1 GB scan limit) | M | 1.0 |
| E2 | Query 1 + 2 return ≈283k rows and ≈0.17% fraud rate | M | 1.0 |
| E3 | Query 4/5/6 (amount-bucket, hourly, PCA-signal) execute correctly | M | 1.0 |
| E4 | Redshift views (`v_amount_risk`, `v_fraud_stats`) return rows | M | 1.0 |

## F. ML Pipeline & Governance (SageMaker) — 7.0

| ID | Aspect | Type | Max |
|----|--------|:----:|:---:|
| F1 | SageMaker Studio / notebook running with LabRole | M | 0.5 |
| F2 | Pipeline `finsight-training-pipeline` registered | M | 1.0 |
| F3 | ProcessingStep Succeeded → train/validation produced | M | 1.0 |
| F4 | TrainingStep uses XGBoost with `scale_pos_weight` + `eval_metric=aucpr` | M | 1.5 |
| F5 | Model version created in `finsight-model-group` (PendingManualApproval) | M | 1.0 |
| F6 | Model manually **Approved** in the Model Registry (approval gate) | M | 1.0 |
| F7 | Validation AUC-PR reported and ≥ 0.70 | M | 1.0 |

## G. Inference (Real-Time + Batch) — 4.0

| ID | Aspect | Type | Max |
|----|--------|:----:|:---:|
| G1 | Endpoint `finsight-endpoint-fraud` reaches **InService** | M | 1.5 |
| G2 | Endpoint returns a valid probability (0–1) for the sample payload | M | 1.0 |
| G3 | Batch Transform Succeeded; output in `predictions/batch/` (one score/line) | M | 1.5 |

## H. Serving, Orchestration & Notification — 4.0

| ID | Aspect | Type | Max |
|----|--------|:----:|:---:|
| H1 | DynamoDB `finsight-predictions` (PK txn_id, SK prediction_timestamp, TTL, on-demand) | M | 0.5 |
| H2 | 3 Lambdas (`score`/`history`/`health`) + API Gateway with API key & usage plan | M | 1.0 |
| H3 | `POST /score` returns risk band and writes a DynamoDB record | M | 1.0 |
| H4 | `GET /history` (+analytics) and `GET /health` respond correctly | M | 0.5 |
| H5 | SNS `finsight-sns-alerts` publishes on HIGH-risk prediction | M | 0.5 |
| H6 | EventBridge `finsight-weekly-trigger` (cron, ENABLED) targets the pipeline via LabRole | M | 0.5 |

---

## Totals

| Section | Marks |
|---------|:-----:|
| A. Networking & Data Lake | 7.0 |
| B. Ingestion | 4.0 |
| C. Catalog / Secrets / Warehouse | 5.0 |
| D. ETL Pipeline | 5.0 |
| E. Analytics | 4.0 |
| F. ML Pipeline & Governance | 7.0 |
| G. Inference | 4.0 |
| H. Serving / Orchestration / Notification | 4.0 |
| **TOTAL (Module C)** | **40.0** |

### Bonus (not counted toward the 40; for extra practice depth)
- AWS Amplify analyst dashboard deployed and calling the live API.
- Self-hosted LLM (Ollama) on EC2 producing a natural-language fraud briefing.
- Provisioning any of the above via CloudFormation / Terraform instead of console.
