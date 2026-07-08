#!/usr/bin/env python3
"""
FinSight AI - Deploy Real-Time Endpoint  (deploy_endpoint.py)
============================================================
Deploys the latest APPROVED model version from the finsight-model-group model
package group to a real-time SageMaker endpoint.

    python deploy_endpoint.py

Delete the endpoint immediately after testing to avoid idle charges:
    aws sagemaker delete-endpoint --endpoint-name finsight-endpoint-fraud
"""

import time
import boto3
import sagemaker
from sagemaker import ModelPackage

REGION = "us-east-1"
ROLE = "arn:aws:iam::{ACCOUNT_ID}:role/LabRole"
MODEL_PACKAGE_GROUP = "finsight-model-group"
ENDPOINT_NAME = "finsight-endpoint-fraud"
INSTANCE_TYPE = "ml.t2.medium"


def latest_approved(sm):
    resp = sm.list_model_packages(
        ModelPackageGroupName=MODEL_PACKAGE_GROUP,
        ModelApprovalStatus="Approved",
        SortBy="CreationTime",
        SortOrder="Descending",
        MaxResults=1,
    )
    pkgs = resp.get("ModelPackageSummaryList", [])
    if not pkgs:
        raise RuntimeError(
            "No APPROVED model found in finsight-model-group. "
            "Approve a version in the SageMaker Model Registry first."
        )
    return pkgs[0]["ModelPackageArn"]


def main():
    sm = boto3.client("sagemaker", region_name=REGION)
    sess = sagemaker.Session()

    arn = latest_approved(sm)
    print(f"[+] Deploying approved package: {arn}")

    model = ModelPackage(role=ROLE, model_package_arn=arn, sagemaker_session=sess)
    model.deploy(
        initial_instance_count=1,
        instance_type=INSTANCE_TYPE,
        endpoint_name=ENDPOINT_NAME,
    )

    # wait for InService
    while True:
        status = sm.describe_endpoint(EndpointName=ENDPOINT_NAME)["EndpointStatus"]
        print(f"    endpoint status: {status}")
        if status in ("InService", "Failed"):
            break
        time.sleep(20)

    print(f"[OK] Endpoint '{ENDPOINT_NAME}' -> {status}")


if __name__ == "__main__":
    main()
