#!/usr/bin/env python3
"""
FinSight AI - SageMaker Pipeline definition  (sagemaker_pipeline.py)
===================================================================
Registers the three-step  finsight-training-pipeline :

  Step 1  ProcessingStep   (SKLearnProcessor)  -> train.csv / validation.csv
  Step 2  TrainingStep     (XGBoost 1.7-1)     -> model.tar.gz
  Step 3  RegisterModel    -> finsight-model-group (PendingManualApproval)

Run this ONCE from the SageMaker Studio terminal to register the pipeline
definition (it does NOT start training):

    python sagemaker_pipeline.py

Then start / monitor it from Studio or with:

    aws sagemaker start-pipeline-execution \
        --pipeline-name finsight-training-pipeline
"""

import sagemaker
from sagemaker.workflow.pipeline_context import PipelineSession
from sagemaker.sklearn.processing import SKLearnProcessor
from sagemaker.processing import ProcessingInput, ProcessingOutput
from sagemaker.inputs import TrainingInput
from sagemaker.estimator import Estimator
from sagemaker.workflow.steps import ProcessingStep, TrainingStep
from sagemaker.workflow.step_collections import RegisterModel
from sagemaker.workflow.pipeline import Pipeline
from sagemaker.workflow.parameters import ParameterString

# ---------------------------------------------------------------- configuration
REGION = "us-east-1"
ROLE = "arn:aws:iam::{ACCOUNT_ID}:role/LabRole"          # <-- set your account id
BUCKET = "finsight-datalake-<name>-2026"                  # <-- set your bucket
PREFIX = "s3://" + BUCKET
PIPELINE_NAME = "finsight-training-pipeline"
MODEL_PACKAGE_GROUP = "finsight-model-group"

session = PipelineSession()

processed_uri = ParameterString("ProcessedDataUri", default_value=f"{PREFIX}/processed/")

# ------------------------------------------------------------- Step 1: Processing
sklearn_processor = SKLearnProcessor(
    framework_version="1.2-1",
    role=ROLE,
    instance_type="ml.t3.medium",
    instance_count=1,
    base_job_name="finsight-processing",
    sagemaker_session=session,
)

processing_step = ProcessingStep(
    name="FinSightProcessing",
    processor=sklearn_processor,
    inputs=[ProcessingInput(source=processed_uri, destination="/opt/ml/processing/input")],
    outputs=[
        ProcessingOutput(output_name="train",
                         source="/opt/ml/processing/train",
                         destination=f"{PREFIX}/pipeline/train/"),
        ProcessingOutput(output_name="validation",
                         source="/opt/ml/processing/validation",
                         destination=f"{PREFIX}/pipeline/validation/"),
        ProcessingOutput(output_name="meta",
                         source="/opt/ml/processing/meta",
                         destination=f"{PREFIX}/pipeline/meta/"),
    ],
    code="processing_script.py",
)

# --------------------------------------------------------------- Step 2: Training
xgb_image = sagemaker.image_uris.retrieve("xgboost", REGION, version="1.7-1")

xgb = Estimator(
    image_uri=xgb_image,
    role=ROLE,
    instance_type="ml.m5.large",
    instance_count=1,
    output_path=f"{PREFIX}/models/",
    base_job_name="finsight-xgboost",
    sagemaker_session=session,
)
# scale_pos_weight ~ 580 counters the extreme imbalance in the ULB dataset;
# eval_metric=aucpr is the right metric for such a rare positive class.
xgb.set_hyperparameters(
    objective="binary:logistic",
    eval_metric="aucpr",
    num_round=200,
    max_depth=5,
    eta=0.2,
    subsample=0.8,
    colsample_bytree=0.8,
    min_child_weight=3,
    scale_pos_weight=580,
    early_stopping_rounds=20,
    seed=42,
)

training_step = TrainingStep(
    name="FinSightTraining",
    estimator=xgb,
    inputs={
        "train": TrainingInput(
            s3_data=processing_step.properties.ProcessingOutputConfig
                    .Outputs["train"].S3Output.S3Uri,
            content_type="text/csv",
        ),
        "validation": TrainingInput(
            s3_data=processing_step.properties.ProcessingOutputConfig
                    .Outputs["validation"].S3Output.S3Uri,
            content_type="text/csv",
        ),
    },
)

# --------------------------------------------------------------- Step 3: Register
register_step = RegisterModel(
    name="FinSightRegister",
    estimator=xgb,
    model_data=training_step.properties.ModelArtifacts.S3ModelArtifacts,
    content_types=["text/csv"],
    response_types=["text/csv"],
    inference_instances=["ml.t2.medium", "ml.m5.large"],
    transform_instances=["ml.m5.large"],
    model_package_group_name=MODEL_PACKAGE_GROUP,
    approval_status="PendingManualApproval",
)

# --------------------------------------------------------------------- Pipeline
pipeline = Pipeline(
    name=PIPELINE_NAME,
    parameters=[processed_uri],
    steps=[processing_step, training_step, register_step],
    sagemaker_session=session,
)


if __name__ == "__main__":
    pipeline.upsert(role_arn=ROLE)
    print(f"[OK] Registered pipeline '{PIPELINE_NAME}'.")
    print("     Start it from SageMaker Studio, or:")
    print(f"     aws sagemaker start-pipeline-execution --pipeline-name {PIPELINE_NAME}")
