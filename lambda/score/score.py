"""
FinSight AI - Lambda: finsight-lambda-score
===========================================
Handles POST /score. Scores a single transaction for fraud.

Flow:
  1. Validate the input JSON (Time, V1..V28, Amount).
  2. z-score Amount and Time using FEATURE_STATS (copy the exact values printed
     by the Glue ETL job into the env var FEATURE_STATS_JSON, or S3).
  3. Assemble the 30-feature CSV row: V1..V28, amount_scaled, time_scaled.
  4. Invoke the SageMaker endpoint (retry + backoff) -> fraud probability.
  5. Classify LOW (<0.3) / MEDIUM (0.3-0.7) / HIGH (>=0.7).
  6. Dual-write: DynamoDB (synchronous, primary) + Redshift (async, best-effort)
     + append a JSON record to the predictions/results/ S3 prefix for Athena.
  7. If HIGH -> publish an alert to SNS.

Runtime: Python 3.12   Memory: 512 MB   Timeout: 30 s   Role: LabRole
Env vars:
  SAGEMAKER_ENDPOINT_NAME  finsight-endpoint-fraud
  DYNAMODB_TABLE_NAME      finsight-predictions
  SNS_TOPIC_ARN            arn:aws:sns:...:finsight-sns-alerts
  PREDICTIONS_BUCKET       finsight-predictions-<name>-2026
  REDSHIFT_CLUSTER_ID      finsight-redshift
  REDSHIFT_DATABASE        fraud_db
  REDSHIFT_SECRET_ARN      arn:aws:secretsmanager:...:finsight/redshift/credentials
  RISK_THRESHOLD_HIGH      0.7
  RISK_THRESHOLD_LOW       0.3
  FEATURE_STATS_JSON       {"amount":{"mean":88.349619,"std":250.120109},
                            "time":{"mean":94813.859575,"std":47488.145955}}
"""

import json
import os
import time
import uuid
from datetime import datetime, timezone, timedelta

import boto3

RUNTIME = boto3.client("sagemaker-runtime")
DDB = boto3.resource("dynamodb")
SNS = boto3.client("sns")
S3 = boto3.client("s3")
REDSHIFT_DATA = boto3.client("redshift-data")

V_COLS = [f"V{i}" for i in range(1, 29)]

DEFAULT_STATS = {
    "amount": {"mean": 88.349619, "std": 250.120109},
    "time": {"mean": 94813.859575, "std": 47488.145955},
}


def _stats():
    raw = os.environ.get("FEATURE_STATS_JSON")
    if raw:
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            pass
    return DEFAULT_STATS


def _classify(score):
    hi = float(os.environ.get("RISK_THRESHOLD_HIGH", "0.7"))
    lo = float(os.environ.get("RISK_THRESHOLD_LOW", "0.3"))
    if score >= hi:
        return "HIGH"
    if score >= lo:
        return "MEDIUM"
    return "LOW"


def _validate(body):
    missing = [c for c in (["Time", "Amount"] + V_COLS) if c not in body]
    if missing:
        raise ValueError(f"Missing required fields: {missing}")
    try:
        return {k: float(body[k]) for k in (["Time", "Amount"] + V_COLS)}
    except (TypeError, ValueError):
        raise ValueError("All feature fields must be numeric.")


def _feature_row(tx, stats):
    amt = (tx["Amount"] - stats["amount"]["mean"]) / (stats["amount"]["std"] or 1.0)
    tim = (tx["Time"] - stats["time"]["mean"]) / (stats["time"]["std"] or 1.0)
    values = [tx[c] for c in V_COLS] + [amt, tim]
    return ",".join(f"{v:.8f}" for v in values)


def _invoke_endpoint(csv_row):
    endpoint = os.environ["SAGEMAKER_ENDPOINT_NAME"]
    last = None
    for attempt in range(3):
        try:
            resp = RUNTIME.invoke_endpoint(
                EndpointName=endpoint, ContentType="text/csv", Body=csv_row
            )
            return float(resp["Body"].read().decode("utf-8").strip().split(",")[0])
        except Exception as exc:  # noqa
            last = exc
            time.sleep(0.4 * (2 ** attempt))
    raise RuntimeError(f"Endpoint invocation failed after retries: {last}")


def _write_dynamo(record):
    table = DDB.Table(os.environ["DYNAMODB_TABLE_NAME"])
    table.put_item(Item=record)


def _write_redshift(record):
    sql = (
        "INSERT INTO finsight.fraud_prediction_log "
        "(txn_id, prediction_timestamp, amount, hour_of_day, fraud_score, "
        " risk_level, model_version) VALUES "
        f"('{record['txn_id']}', '{record['prediction_timestamp']}', "
        f"{record['amount']}, {record['hour_of_day']}, {record['fraud_score']}, "
        f"'{record['risk_level']}', '{record['model_version']}');"
    )
    REDSHIFT_DATA.execute_statement(
        ClusterIdentifier=os.environ["REDSHIFT_CLUSTER_ID"],
        Database=os.environ["REDSHIFT_DATABASE"],
        SecretArn=os.environ["REDSHIFT_SECRET_ARN"],
        Sql=sql,
    )


def _write_s3_result(record):
    bucket = os.environ.get("PREDICTIONS_BUCKET")
    if not bucket:
        return
    key = f"results/{record['prediction_timestamp'][:10]}/{record['txn_id']}.json"
    S3.put_object(
        Bucket=bucket, Key=key,
        Body=json.dumps(record).encode("utf-8"),
        ContentType="application/json",
    )


def _publish_alert(record):
    arn = os.environ.get("SNS_TOPIC_ARN")
    if not arn:
        return
    SNS.publish(
        TopicArn=arn,
        Subject="[FinSight] HIGH fraud risk detected",
        Message=json.dumps({
            "txn_id": record["txn_id"],
            "fraud_score": record["fraud_score"],
            "amount": record["amount"],
            "timestamp": record["prediction_timestamp"],
        }, indent=2),
    )


def lambda_handler(event, context):
    try:
        body = event.get("body", event)
        if isinstance(body, str):
            body = json.loads(body)

        tx = _validate(body)
        stats = _stats()
        csv_row = _feature_row(tx, stats)

        score = _invoke_endpoint(csv_row)
        risk = _classify(score)

        now = datetime.now(timezone.utc)
        ts = now.strftime("%Y-%m-%dT%H:%M:%SZ")
        txn_id = body.get("txn_id") or f"TX{uuid.uuid4()}"
        hour_of_day = int((tx["Time"] // 3600) % 24)

        record = {
            "txn_id": txn_id,
            "prediction_timestamp": ts,
            "amount": round(tx["Amount"], 2),
            "hour_of_day": hour_of_day,
            "fraud_score": round(score, 6),
            "risk_level": risk,
            "model_version": os.environ.get("SAGEMAKER_ENDPOINT_NAME", "unknown"),
            "expiry_time": int((now + timedelta(days=730)).timestamp()),
        }

        # DynamoDB is the PRIMARY write -- if it fails, the request fails.
        _write_dynamo(record)

        # Redshift + S3 are best-effort (analytics availability must not break API).
        try:
            _write_redshift(record)
        except Exception as exc:  # noqa
            print(f"[warn] redshift write failed: {exc}")
        try:
            _write_s3_result(record)
        except Exception as exc:  # noqa
            print(f"[warn] s3 result write failed: {exc}")

        if risk == "HIGH":
            try:
                _publish_alert(record)
            except Exception as exc:  # noqa
                print(f"[warn] sns publish failed: {exc}")

        return {
            "statusCode": 200,
            "headers": {"Content-Type": "application/json",
                        "Access-Control-Allow-Origin": "*"},
            "body": json.dumps({
                "txn_id": txn_id, "fraud_score": record["fraud_score"],
                "risk_level": risk, "timestamp": ts,
            }),
        }
    except ValueError as ve:
        return {"statusCode": 400,
                "headers": {"Access-Control-Allow-Origin": "*"},
                "body": json.dumps({"error": str(ve)})}
    except Exception as exc:  # noqa
        print(f"[error] {exc}")
        return {"statusCode": 500,
                "headers": {"Access-Control-Allow-Origin": "*"},
                "body": json.dumps({"error": "internal error"})}
