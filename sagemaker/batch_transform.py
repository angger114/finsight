#!/usr/bin/env python3
"""
FinSight AI - Batch Transform  (batch_transform.py)
==================================================
Runs bulk fraud scoring over the label-less validation feature set produced by
the Glue ETL job (validation-features/), using the latest APPROVED model.
One score per input line is written to the predictions bucket.

    python batch_transform.py

Input  : s3://finsight-datalake-<name>-2026/validation-features/  (CSV, no header)
Output : s3://finsight-predictions-<name>-2026/batch/
"""

import time
import boto3
import sagemaker
from sagemaker import ModelPackage

REGION = "us-east-1"
ROLE = "arn:aws:iam::{ACCOUNT_ID}:role/LabRole"
MODEL_PACKAGE_GROUP = "finsight-model-group"
INPUT_S3 = "s3://finsight-datalake-<name>-2026/validation-features/"
OUTPUT_S3 = "s3://finsight-predictions-<name>-2026/batch/"
INSTANCE_TYPE = "ml.m5.large"


def latest_approved(sm):
    resp = sm.list_model_packages(
        ModelPackageGroupName=MODEL_PACKAGE_GROUP,
        ModelApprovalStatus="Approved",
        SortBy="CreationTime", SortOrder="Descending", MaxResults=1,
    )
    pkgs = resp.get("ModelPackageSummaryList", [])
    if not pkgs:
        raise RuntimeError("No APPROVED model in finsight-model-group.")
    return pkgs[0]["ModelPackageArn"]


def main():
    sm = boto3.client("sagemaker", region_name=REGION)
    sess = sagemaker.Session()

    arn = latest_approved(sm)
    model = ModelPackage(role=ROLE, model_package_arn=arn, sagemaker_session=sess)

    job_name = f"finsight-batch-transform-{int(time.time())}"
    transformer = model.transformer(
        instance_count=1,
        instance_type=INSTANCE_TYPE,
        output_path=OUTPUT_S3,
        assemble_with="Line",
        accept="text/csv",
        max_payload=6,
        max_concurrent_transforms=4,
    )
    transformer.transform(
        data=INPUT_S3,
        content_type="text/csv",
        split_type="Line",
        job_name=job_name,
    )
    transformer.wait()
    print(f"[OK] Batch Transform '{job_name}' complete -> {OUTPUT_S3}")


if __name__ == "__main__":
    main()
