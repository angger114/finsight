#!/usr/bin/env python3
"""
FinSight AI - SageMaker Processing Step script  (processing_script.py)
=====================================================================
Runs inside an SKLearnProcessor container as the first step of the
finsight-training-pipeline. It reads the Glue-produced processed Parquet,
performs a final versioned stratified split, writes XGBoost-format
train.csv / validation.csv, and emits the scale_pos_weight needed to counter
the extreme class imbalance (~1 fraud per ~580 genuine transactions).

Container layout (SageMaker Processing):
  input  : /opt/ml/processing/input        <- processed Parquet from S3
  output : /opt/ml/processing/train/train.csv
           /opt/ml/processing/validation/validation.csv
           /opt/ml/processing/meta/scale_pos_weight.json
"""

import glob
import json
import os

import pandas as pd
from sklearn.model_selection import train_test_split

INPUT_DIR = "/opt/ml/processing/input"
TRAIN_DIR = "/opt/ml/processing/train"
VALID_DIR = "/opt/ml/processing/validation"
META_DIR = "/opt/ml/processing/meta"

V_COLS = [f"v{i}" for i in range(1, 29)]
MODEL_FEATURES = V_COLS + ["amount_scaled", "time_scaled"]


def load_parquet(path):
    files = glob.glob(os.path.join(path, "**", "*.parquet"), recursive=True)
    if not files:
        raise FileNotFoundError(f"No parquet files under {path}")
    return pd.concat((pd.read_parquet(f) for f in files), ignore_index=True)


def main():
    for d in (TRAIN_DIR, VALID_DIR, META_DIR):
        os.makedirs(d, exist_ok=True)

    df = load_parquet(INPUT_DIR)
    df.columns = [c.lower() for c in df.columns]
    print(f"[processing] rows={len(df):,} frauds={int(df['is_fraud'].sum())}")

    X = df[MODEL_FEATURES]
    y = df["is_fraud"].astype(int)

    X_tr, X_va, y_tr, y_va = train_test_split(
        X, y, test_size=0.20, stratify=y, random_state=42
    )

    # XGBoost CSV layout: label first column, NO header
    train = pd.concat([y_tr.reset_index(drop=True), X_tr.reset_index(drop=True)], axis=1)
    valid = pd.concat([y_va.reset_index(drop=True), X_va.reset_index(drop=True)], axis=1)
    train.to_csv(os.path.join(TRAIN_DIR, "train.csv"), index=False, header=False)
    valid.to_csv(os.path.join(VALID_DIR, "validation.csv"), index=False, header=False)

    neg = int((y_tr == 0).sum())
    pos = int((y_tr == 1).sum())
    scale_pos_weight = round(neg / max(pos, 1), 4)
    with open(os.path.join(META_DIR, "scale_pos_weight.json"), "w") as f:
        json.dump({"neg": neg, "pos": pos, "scale_pos_weight": scale_pos_weight}, f)

    print(f"[processing] train={len(train):,} valid={len(valid):,} "
          f"scale_pos_weight={scale_pos_weight}")


if __name__ == "__main__":
    main()
