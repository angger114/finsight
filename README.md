# FinSight AI — Real-Time Transaction Analytics & Fraud Detection

**LKS NASIONAL 2026 · Cloud Computing · Module C — Cloud AI, Data & Analytics**
Platform: **AWS Academy Learner Lab** · Region: **us-east-1 (N. Virginia)** · Weight: **40%**

This repository is the code base for the FinSight AI practice module. It builds an
end-to-end, cloud-native fraud-detection platform on AWS: streaming + batch
ingestion into a governed S3 data lake, SQL analytics on Athena + Redshift, a
governed SageMaker training pipeline (with Model Registry approval gate),
real-time + batch inference, a dual-write operational/analytics store, automated
weekly retraining, and an analyst dashboard.

---

## ⚠️ Dataset — REAL, not synthetic

This module uses the **real** *Credit Card Fraud Detection* dataset released by
**Worldline and the ULB (Université Libre de Bruxelles) Machine Learning Group**.

| | |
|---|---|
| Source | https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud |
| Content | 284,807 real European card-holder transactions (Sept 2013) |
| Fraud | 492 frauds — **0.172%** (extreme class imbalance) |
| Columns | `Time`, `V1..V28` (PCA components), `Amount`, `Class` (1=fraud) |
| License | Open Database License (ODbL) 1.0 |
| Also on | Google BigQuery public data: `bigquery-public-data.ml_datasets.ulb_fraud_detection` |

**Citation:** A. Dal Pozzolo, O. Caelen, R. A. Johnson, G. Bontempi.
*Calibrating Probability with Undersampling for Unbalanced Classification.*
IEEE Symposium on Computational Intelligence and Data Mining (CIDM), 2015.

### Get the real data
```bash
pip install -r requirements.txt
python data/download_dataset.py                 # via kagglehub / kaggle CLI
# or, if you already downloaded creditcard.csv from Kaggle:
python data/download_dataset.py --local /path/to/creditcard.csv
```
This writes `data/output/creditcard.csv` (upload it to the S3 `raw/` prefix),
`creditcard_sample.csv` (a real stratified sample), and `sample_score_payload.json`.

> `data/sample/_SCHEMA_SAMPLE_placeholder.csv` is a tiny **format placeholder only**
> for smoke-testing the code offline — it is NOT real data; do not train on it.

---

## Repository layout

```
finsight/
├── data/
│   ├── download_dataset.py        # fetch + prepare the REAL ULB dataset
│   └── sample/                     # format placeholder + warning README
├── streaming/
│   └── transaction_producer.py     # Kinesis Data Streams producer (live path)
├── glue/
│   └── finsight_etl.py             # PySpark ETL: clean, engineer, scale, split, load Redshift
├── redshift/
│   └── redshift_schema.sql         # 4 tables, 3 views, 1 stored procedure
├── athena/
│   └── exploration_queries.sql     # 7 validation / analytics queries
├── sagemaker/
│   ├── processing_script.py        # Pipeline Step 1 (SKLearnProcessor)
│   ├── sagemaker_pipeline.py       # 3-step pipeline: Process → Train → Register
│   ├── deploy_endpoint.py          # deploy approved model to real-time endpoint
│   ├── batch_transform.py          # bulk scoring of the validation set
│   └── train_local.py              # OPTIONAL offline practice trainer (consistent contract)
├── lambda/
│   ├── score/score.py              # POST /score — invoke endpoint + dual-write + SNS
│   ├── history/history.py          # GET /history, /transaction/{id} (+Redshift analytics)
│   └── health/health.py            # GET /health
├── frontend/
│   ├── index.html                  # analyst scoring page
│   ├── history.html                # history + warehouse analytics
│   └── config.js                   # API base URL + API key
├── scoring/
│   └── marking_scheme.md           # grading rubric (measurement-based)
├── requirements.txt
└── README.md
```

---

## The feature contract (keep it consistent!)

Every component trains/serves the **same 30 features in the same order**:

```
V1, V2, ..., V28, amount_scaled, time_scaled
```

* `V1..V28` are the dataset's pre-computed PCA components — used **as-is**.
* `amount_scaled = (Amount − mean) / std` and `time_scaled = (Time − mean) / std`.
* The Glue ETL **prints** the `mean`/`std` and writes them to
  `s3://<datalake>/curated/feature_stats.json`. Paste those exact values into the
  `/score` Lambda env var `FEATURE_STATS_JSON` so inference scaling == training scaling.

Because frauds are only 0.172% of rows, the model uses
`scale_pos_weight ≈ 580` and is evaluated with **AUC-PR** (not plain accuracy).

---

## End-to-end run order (summary)

1. `download_dataset.py` → upload `creditcard.csv` to S3 `raw/`.
2. Create VPC, S3 buckets, Kinesis, Secrets Manager, Redshift (see the module PDF).
3. Run `redshift_schema.sql` in Query Editor v2.
4. Run the Glue Crawler, then the `finsight-glue-etl` job.
5. Validate with the Athena queries in `athena/exploration_queries.sql`.
6. In SageMaker Studio: `python sagemaker/sagemaker_pipeline.py`, then start it.
7. Approve the model in the Model Registry → `python sagemaker/deploy_endpoint.py`.
8. `python sagemaker/batch_transform.py` for bulk scoring.
9. Deploy the three Lambdas + API Gateway; test `/score`, `/history`, `/health`.
10. Create the EventBridge weekly retrain rule.
11. (Bonus) Deploy `frontend/` to AWS Amplify.

Full, graded specifications are in the module document PDF.

---

## Notes for AWS Academy
* Use the **`LabRole`** IAM role for every service (do not create new roles).
  For EC2, use **`LabInstanceProfile`**.
* Prefix **every** resource with `finsight-` — judges only review prefixed resources.
* Delete the SageMaker endpoint immediately after testing to avoid idle charges.
