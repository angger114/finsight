#!/usr/bin/env python3
"""
FinSight AI - AWS Glue ETL Job  (finsight-glue-etl)
===================================================
Glue 4.0 / PySpark.  REAL dataset: ULB / Worldline Credit Card Fraud
(Time, V1..V28, Amount, Class).

Nine sequential steps:
  1. Read raw creditcard.csv from S3 (Glue DynamicFrame -> Spark DF)
  2. Data-quality audit: null counts, exact-duplicate rows, zero-amount rows
  3. Clean: drop exact duplicates and null rows, cast types, assign a synthetic
     platform txn_id (the raw ULB rows are anonymous / have no id)
  4. Feature engineering: hour_of_day (from Time), amount_log, amount_bucket,
     is_night  (V1..V28 are already PCA components -> kept as-is)
  5. z-score normalization of Amount and Time -> amount_scaled, time_scaled
     (stats printed + written to S3 for the Lambda scorer)
  6. 80/20 stratified split on Class (fixed seed)
  7. Write full processed dataset -> processed/ (Parquet)
  8. Write XGBoost train/validation CSVs (label 'Class' first, no header)
     Feature order: V1..V28, amount_scaled, time_scaled  (30 features)
  9. Load processed rows into Redshift finsight.transactions_processed

Job parameters:
  --SOURCE_BUCKET  finsight-datalake-<name>-2026
  --SOURCE_KEY     raw/creditcard.csv
  --DEST_BUCKET    finsight-datalake-<name>-2026
  --SECRETS_ARN    arn:aws:secretsmanager:us-east-1:<acct>:secret:finsight/redshift/credentials
  --REDSHIFT_DB    fraud_db
  --REDSHIFT_TABLE finsight.transactions_processed
  --TEMP_DIR       s3://finsight-datalake-<name>-2026/temp/
"""

import sys
import json

from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql import types as T

import boto3

ARGS = getResolvedOptions(sys.argv, [
    "JOB_NAME", "SOURCE_BUCKET", "SOURCE_KEY", "DEST_BUCKET",
    "SECRETS_ARN", "REDSHIFT_DB", "REDSHIFT_TABLE", "TEMP_DIR",
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.start(ARGS["JOB_NAME"], ARGS)

SRC = f"s3://{ARGS['SOURCE_BUCKET']}/{ARGS['SOURCE_KEY']}"
DEST = ARGS["DEST_BUCKET"]

V_COLS = [f"v{i}" for i in range(1, 29)]
# Final model feature order (must match the Lambda scorer + Batch Transform input)
MODEL_FEATURES = V_COLS + ["amount_scaled", "time_scaled"]


def log(msg):
    print(f"[finsight-etl] {msg}")


# ---------------------------------------------------------------- Step 1: read
log(f"Reading raw source: {SRC}")
raw_dyf = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [SRC]},
    format="csv",
    format_options={"withHeader": True, "separator": ","},
)
df = raw_dyf.toDF()
df = df.toDF(*[c.lower().strip() for c in df.columns])   # Time->time, V1->v1, Class->class
initial = df.count()
log(f"Rows read: {initial}")

# cast every column to double, class/target to int
for c in df.columns:
    df = df.withColumn(c, F.col(c).cast(T.DoubleType()))
df = df.withColumnRenamed("class", "is_fraud")
df = df.withColumn("is_fraud", F.col("is_fraud").cast(T.IntegerType()))


# ------------------------------------------------------- Step 2: quality audit
null_audit = {c: df.filter(F.col(c).isNull()).count() for c in ["time", "amount", "is_fraud"]}
dup_count = initial - df.dropDuplicates().count()
zero_amount = df.filter(F.col("amount") == 0).count()
frauds = df.filter(F.col("is_fraud") == 1).count()
log(f"Null audit (key cols): {json.dumps(null_audit)}")
log(f"Exact duplicate rows: {dup_count} | zero-amount rows: {zero_amount}")
log(f"Frauds: {frauds} ({100.0 * frauds / initial:.3f}%) -- expect ~0.172%")


# --------------------------------------------------------- Step 3: clean + id
df = df.dropDuplicates()
df = df.filter(F.col("amount").isNotNull() & F.col("is_fraud").isNotNull())
# the platform assigns its own transaction id (raw ULB rows are anonymous)
df = df.withColumn("txn_id", F.concat(F.lit("TX"), F.expr("uuid()")))
clean = df.count()
log(f"Rows after dedup/clean: {clean}")


# ------------------------------------------------------ Step 4: engineered cols
df = df.withColumn("hour_of_day", (F.floor(F.col("time") / 3600) % 24).cast(T.IntegerType()))
df = df.withColumn("amount_log", F.log1p(F.col("amount")))
df = df.withColumn(
    "amount_bucket",
    F.when(F.col("amount") < 10, "micro")
     .when(F.col("amount") < 100, "low")
     .when(F.col("amount") < 500, "medium")
     .when(F.col("amount") < 2000, "high")
     .otherwise("very_high"),
)
df = df.withColumn(
    "is_night",
    F.when((F.col("hour_of_day") >= 23) | (F.col("hour_of_day") < 6), 1).otherwise(0),
)


# -------------------------------------------- Step 5: z-score Amount + Time
stats = {}
for col in ["amount", "time"]:
    row = df.select(F.mean(col).alias("m"), F.stddev(col).alias("s")).collect()[0]
    mean_v = float(row["m"]) if row["m"] is not None else 0.0
    std_v = float(row["s"]) if row["s"] not in (None, 0.0) else 1.0
    stats[col] = {"mean": round(mean_v, 6), "std": round(std_v, 6)}
    df = df.withColumn(f"{col}_scaled", (F.col(col) - F.lit(mean_v)) / F.lit(std_v))

log("Scaling stats (copy into Lambda FEATURE_STATS):")
log(json.dumps(stats))

feature_meta = {
    "model_features": MODEL_FEATURES,
    "stats": stats,
    "note": "V1..V28 are pre-computed PCA components (kept unscaled). "
            "Only Amount and Time are z-scored.",
}
boto3.client("s3").put_object(
    Bucket=DEST, Key="curated/feature_stats.json",
    Body=json.dumps(feature_meta, indent=2).encode("utf-8"),
    ContentType="application/json",
)


# ------------------------------------------------ Step 6: stratified 80/20 split
train_df = df.sampleBy("is_fraud", fractions={0: 0.8, 1: 0.8}, seed=42)
valid_df = df.subtract(train_df)
log(f"Train rows: {train_df.count()} | Validation rows: {valid_df.count()}")


# ------------------------------------------------ Step 7: processed Parquet
processed_path = f"s3://{DEST}/processed/"
log(f"Writing processed Parquet -> {processed_path}")
df.write.mode("overwrite").parquet(processed_path)


# ------------------------------------------------ Step 8: XGBoost CSVs
ordered = ["is_fraud"] + MODEL_FEATURES


def write_xgb(frame, prefix):
    out = frame.select(*ordered)
    path = f"s3://{DEST}/{prefix}/"
    log(f"Writing XGBoost CSV -> {path}")
    (out.coalesce(1).write.mode("overwrite").option("header", "false").csv(path))


write_xgb(train_df, "train")
write_xgb(valid_df, "validation")
# validation features only (label-less) for Batch Transform
(valid_df.select(*MODEL_FEATURES).coalesce(1)
    .write.mode("overwrite").option("header", "false")
    .csv(f"s3://{DEST}/validation-features/"))


# ------------------------------------------------ Step 9: load Redshift
def get_secret(arn):
    resp = boto3.client("secretsmanager").get_secret_value(SecretId=arn)
    return json.loads(resp["SecretString"])


try:
    creds = get_secret(ARGS["SECRETS_ARN"])
    jdbc = f"jdbc:redshift://{creds['host']}:{creds.get('port', 5439)}/{ARGS['REDSHIFT_DB']}"
    redshift_cols = ["txn_id", "time", "amount", "amount_log", "amount_scaled",
                     "time_scaled", "hour_of_day", "amount_bucket", "is_night",
                     "is_fraud"] + V_COLS
    redshift_df = df.select(*[c for c in redshift_cols if c in df.columns])
    log(f"Loading {redshift_df.count()} rows -> {ARGS['REDSHIFT_TABLE']} ...")
    glueContext.write_dynamic_frame.from_options(
        frame=DynamicFrame.fromDF(redshift_df, glueContext, "redshift_dyf"),
        connection_type="redshift",
        connection_options={
            "url": jdbc,
            "user": creds["username"],
            "password": creds["password"],
            "dbtable": ARGS["REDSHIFT_TABLE"],
            "redshiftTmpDir": ARGS["TEMP_DIR"],
            "preactions": f"TRUNCATE TABLE {ARGS['REDSHIFT_TABLE']};",
        },
    )
    log("Redshift load complete.")
except Exception as exc:
    log(f"[WARN] Redshift load failed: {exc}")
    log("Processed Parquet + train/validation CSVs were still written to S3.")


job.commit()
log("Job finished successfully.")
