"""
FinSight AI - Lambda: finsight-lambda-history
=============================================
Serves:
  GET /transaction/{txn_id}   -> the prediction record for one transaction
  GET /history                -> the most recent prediction records
  GET /history?analytics=true -> also merges Redshift warehouse insights
                                 (v_fraud_stats, v_hourly_fraud_trend, v_amount_risk)

Runtime: Python 3.12   Memory: 256 MB   Timeout: 15 s   Role: LabRole
Env vars:
  DYNAMODB_TABLE_NAME   finsight-predictions
  REDSHIFT_CLUSTER_ID   finsight-redshift
  REDSHIFT_DATABASE     fraud_db
  REDSHIFT_SECRET_ARN   arn:aws:secretsmanager:...:finsight/redshift/credentials
"""

import json
import os
import time
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key

DDB = boto3.resource("dynamodb")
REDSHIFT_DATA = boto3.client("redshift-data")


def _json_default(o):
    if isinstance(o, Decimal):
        return float(o)
    return str(o)


def _get_one(txn_id):
    table = DDB.Table(os.environ["DYNAMODB_TABLE_NAME"])
    resp = table.query(
        KeyConditionExpression=Key("txn_id").eq(txn_id),
        ScanIndexForward=False,
    )
    return resp.get("Items", [])


def _recent(limit=25):
    table = DDB.Table(os.environ["DYNAMODB_TABLE_NAME"])
    resp = table.scan(Limit=limit)
    items = resp.get("Items", [])
    items.sort(key=lambda x: x.get("prediction_timestamp", ""), reverse=True)
    return items[:limit]


def _run_sql(sql):
    r = REDSHIFT_DATA.execute_statement(
        ClusterIdentifier=os.environ["REDSHIFT_CLUSTER_ID"],
        Database=os.environ["REDSHIFT_DATABASE"],
        SecretArn=os.environ["REDSHIFT_SECRET_ARN"],
        Sql=sql,
    )
    sid = r["Id"]
    for _ in range(30):
        desc = REDSHIFT_DATA.describe_statement(Id=sid)
        if desc["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(0.4)
    if desc["Status"] != "FINISHED":
        return {"error": desc.get("Error", desc["Status"])}
    if not desc.get("HasResultSet"):
        return []
    res = REDSHIFT_DATA.get_statement_result(Id=sid)
    cols = [c["name"] for c in res["ColumnMetadata"]]
    rows = []
    for rec in res["Records"]:
        row = {}
        for col, cell in zip(cols, rec):
            row[col] = list(cell.values())[0] if cell else None
        rows.append(row)
    return rows


def _analytics():
    return {
        "fraud_stats": _run_sql("SELECT * FROM finsight.v_fraud_stats;"),
        "amount_risk": _run_sql("SELECT * FROM finsight.v_amount_risk;"),
        "daily_trend": _run_sql(
            "SELECT * FROM finsight.v_hourly_fraud_trend LIMIT 30;"),
    }


def lambda_handler(event, context):
    try:
        params = event.get("pathParameters") or {}
        qs = event.get("queryStringParameters") or {}
        txn_id = params.get("txn_id")

        if txn_id:
            items = _get_one(txn_id)
            return _ok({"txn_id": txn_id, "records": items})

        payload = {"records": _recent(int(qs.get("limit", 25)))}
        if str(qs.get("analytics", "")).lower() == "true":
            try:
                payload["analytics"] = _analytics()
            except Exception as exc:  # noqa
                payload["analytics_error"] = str(exc)
        return _ok(payload)
    except Exception as exc:  # noqa
        print(f"[error] {exc}")
        return {"statusCode": 500,
                "headers": {"Access-Control-Allow-Origin": "*"},
                "body": json.dumps({"error": "internal error"})}


def _ok(body):
    return {
        "statusCode": 200,
        "headers": {"Content-Type": "application/json",
                    "Access-Control-Allow-Origin": "*"},
        "body": json.dumps(body, default=_json_default),
    }
