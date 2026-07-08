"""
FinSight AI - Lambda: finsight-lambda-health
============================================
Serves GET /health. Lightweight readiness probe that reports whether the
SageMaker endpoint is InService and the DynamoDB table is ACTIVE.

Runtime: Python 3.12   Memory: 128 MB   Timeout: 10 s   Role: LabRole
Env vars:
  SAGEMAKER_ENDPOINT_NAME  finsight-endpoint-fraud
  DYNAMODB_TABLE_NAME      finsight-predictions
"""

import json
import os

import boto3

SM = boto3.client("sagemaker")
DDB = boto3.client("dynamodb")


def lambda_handler(event, context):
    status = {"service": "finsight-fraud-api", "status": "ok", "checks": {}}

    try:
        ep = os.environ.get("SAGEMAKER_ENDPOINT_NAME")
        if ep:
            d = SM.describe_endpoint(EndpointName=ep)
            status["checks"]["endpoint"] = d["EndpointStatus"]
            if d["EndpointStatus"] != "InService":
                status["status"] = "degraded"
    except Exception as exc:  # noqa
        status["checks"]["endpoint"] = f"error: {exc}"
        status["status"] = "degraded"

    try:
        t = os.environ.get("DYNAMODB_TABLE_NAME")
        if t:
            d = DDB.describe_table(TableName=t)
            status["checks"]["dynamodb"] = d["Table"]["TableStatus"]
            if d["Table"]["TableStatus"] != "ACTIVE":
                status["status"] = "degraded"
    except Exception as exc:  # noqa
        status["checks"]["dynamodb"] = f"error: {exc}"
        status["status"] = "degraded"

    return {
        "statusCode": 200 if status["status"] == "ok" else 503,
        "headers": {"Content-Type": "application/json",
                    "Access-Control-Allow-Origin": "*"},
        "body": json.dumps(status),
    }
