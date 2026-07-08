#!/usr/bin/env python3
"""
FinSight AI - REAL Dataset Downloader & Preparer
================================================
LKS NASIONAL 2026 - Cloud Computing - Module C (Cloud AI, Data & Analytics)

Dataset : Credit Card Fraud Detection (REAL data)
Source  : Worldline & ULB (Universite Libre de Bruxelles) Machine Learning Group
Kaggle  : https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud
License : Open Database License (ODbL) 1.0
Cite    : A. Dal Pozzolo, O. Caelen, R. A. Johnson, G. Bontempi.
          "Calibrating Probability with Undersampling for Unbalanced
          Classification." IEEE Symposium on Computational Intelligence and
          Data Mining (CIDM), 2015.

Content : 284,807 REAL European card-holder transactions (Sept 2013),
          492 frauds (0.172%). Columns: Time, V1..V28 (PCA components),
          Amount, Class (1 = fraud, 0 = genuine).

This script fetches the REAL file (NOT synthetic) and prepares the artifacts
the rest of the pipeline expects. It tries, in order:
  1. kagglehub          (pip install kagglehub)   -- recommended
  2. kaggle CLI/API     (pip install kaggle + ~/.kaggle/kaggle.json)
  3. a local path you pass with --local /path/to/creditcard.csv
  4. AWS Open Data / BigQuery public mirror hint (printed, manual)

Outputs (./output/):
  creditcard.csv                the full real dataset (kept as-is) -> upload to S3 raw/
  creditcard_sample.csv         2,000-row stratified REAL sample (all frauds kept)
  sample_score_payload.json     one real transaction as an API /score body

NOTE: The canonical train/validation splits (with Amount+Time scaled and the
feature order V1..V28, amount_scaled, time_scaled) are produced by the Glue ETL
job and the SageMaker Processing step -- NOT here -- so the model the judges
score is trained on exactly the features the Lambda serves. For offline practice
use  train_local.py , which reproduces that exact scaling + layout.

Usage:
  pip install kagglehub pandas scikit-learn
  python download_dataset.py
  # or, if you already downloaded it:
  python download_dataset.py --local ~/Downloads/creditcard.csv
"""

import argparse
import json
import os
import shutil
import sys

RAW_COLUMNS = ["Time"] + [f"V{i}" for i in range(1, 29)] + ["Amount", "Class"]
EXPECTED_ROWS = 284_807
EXPECTED_FRAUD = 492


def _via_kagglehub():
    import kagglehub  # noqa
    print("[1] Trying kagglehub ...")
    path = kagglehub.dataset_download("mlg-ulb/creditcardfraud")
    for root, _, files in os.walk(path):
        for f in files:
            if f.lower() == "creditcard.csv":
                return os.path.join(root, f)
    raise FileNotFoundError("creditcard.csv not found in kagglehub cache")


def _via_kaggle_cli(workdir):
    print("[2] Trying kaggle CLI/API ...")
    from kaggle.api.kaggle_api_extended import KaggleApi  # noqa
    api = KaggleApi()
    api.authenticate()
    api.dataset_download_files("mlg-ulb/creditcardfraud", path=workdir, unzip=True)
    csv = os.path.join(workdir, "creditcard.csv")
    if not os.path.exists(csv):
        raise FileNotFoundError("creditcard.csv not produced by kaggle CLI")
    return csv


def resolve_source(args, outdir):
    if args.local:
        if not os.path.exists(args.local):
            sys.exit(f"--local path does not exist: {args.local}")
        print(f"[0] Using local file: {args.local}")
        return args.local
    for fn in (_via_kagglehub, lambda: _via_kaggle_cli(outdir)):
        try:
            return fn()
        except Exception as exc:  # noqa
            print(f"    ... failed: {exc}")
    print(
        "\n[!] Automatic download failed.\n"
        "    Get the REAL dataset one of these ways, then re-run with --local:\n"
        "      A) Kaggle  : https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud\n"
        "                   (Download -> unzip -> creditcard.csv)\n"
        "      B) kaggle CLI : pip install kaggle ; place kaggle.json in ~/.kaggle/ ;\n"
        "                      kaggle datasets download -d mlg-ulb/creditcardfraud --unzip\n"
        "      C) BigQuery public mirror (same data):\n"
        "                   bigquery-public-data.ml_datasets.ulb_fraud_detection\n"
        "    Then:  python download_dataset.py --local /path/to/creditcard.csv\n"
    )
    sys.exit(2)


def prepare(csv_path, outdir, sample_rows, seed):
    import pandas as pd

    print(f"[+] Loading {csv_path} ...")
    df = pd.read_csv(csv_path)

    # sanity-check that this really is the ULB dataset
    missing = [c for c in RAW_COLUMNS if c not in df.columns]
    if missing:
        sys.exit(f"[X] Unexpected columns; missing {missing}. Is this the real creditcard.csv?")
    n, frauds = len(df), int(df["Class"].sum())
    print(f"[+] Rows: {n:,}  Frauds: {frauds:,}  Fraud rate: {frauds / n:.3%}")
    if abs(n - EXPECTED_ROWS) > 5:
        print(f"[!] Warning: expected ~{EXPECTED_ROWS:,} rows (got {n:,}).")

    # keep a canonical copy
    os.makedirs(outdir, exist_ok=True)
    canonical = os.path.join(outdir, "creditcard.csv")
    if os.path.abspath(csv_path) != os.path.abspath(canonical):
        shutil.copy(csv_path, canonical)

    feature_cols = ["Time"] + [f"V{i}" for i in range(1, 29)] + ["Amount"]

    # stratified REAL sample: keep ALL frauds + fill with genuine up to sample_rows
    fraud_df = df[df["Class"] == 1]
    genuine_df = df[df["Class"] == 0].sample(
        n=max(0, sample_rows - len(fraud_df)), random_state=seed
    )
    sample = (
        pd.concat([fraud_df, genuine_df])
        .sample(frac=1.0, random_state=seed)
        .reset_index(drop=True)
    )
    sample.to_csv(os.path.join(outdir, "creditcard_sample.csv"), index=False)
    print(f"[+] creditcard_sample.csv={len(sample):,} (all {len(fraud_df)} frauds kept) [REAL]")

    # one real transaction as an API payload (features only)
    payload = df[feature_cols].iloc[0].to_dict()
    with open(os.path.join(outdir, "sample_score_payload.json"), "w") as f:
        json.dump({k: float(v) for k, v in payload.items()}, f, indent=2)
    print("[+] sample_score_payload.json written")
    print("\n[OK] Real dataset prepared. Upload creditcard.csv to the S3 raw/ prefix next.")


def main():
    ap = argparse.ArgumentParser(description="FinSight real dataset downloader/preparer")
    ap.add_argument("--local", help="Path to an already-downloaded creditcard.csv")
    ap.add_argument("--out", default="output")
    ap.add_argument("--sample-rows", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)
    csv_path = resolve_source(args, args.out)
    prepare(csv_path, args.out, args.sample_rows, args.seed)


if __name__ == "__main__":
    main()
