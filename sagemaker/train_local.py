#!/usr/bin/env python3
"""
FinSight AI - Local XGBoost trainer  (train_local.py)  [OPTIONAL / PRACTICE]
==========================================================================
Reproduces the EXACT feature contract used by the Glue ETL + SageMaker
Pipeline + Lambda scorer, so you can practise and sanity-check offline before
touching AWS:

  feature order  : V1..V28, amount_scaled, time_scaled   (30 features)
  scaling        : z-score Amount and Time; V1..V28 kept as-is (already PCA)
  imbalance       : scale_pos_weight = n_negative / n_positive
  metric         : AUC + AUC-PR (PR is what matters for a 0.17% positive rate)

It also PRINTS the feature_stats you must paste into the Lambda env var
FEATURE_STATS_JSON so inference-time scaling matches training-time scaling.

    pip install pandas scikit-learn xgboost
    python train_local.py --csv output/creditcard.csv
"""

import argparse
import json

import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.metrics import roc_auc_score, average_precision_score

V_COLS = [f"V{i}" for i in range(1, 29)]
MODEL_FEATURES = V_COLS + ["amount_scaled", "time_scaled"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default="output/creditcard.csv")
    ap.add_argument("--rounds", type=int, default=200)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    try:
        import xgboost as xgb
    except ImportError:
        raise SystemExit("Please: pip install xgboost")

    df = pd.read_csv(args.csv)
    df.columns = [c if c in (["Time", "Amount", "Class"] + V_COLS) else c for c in df.columns]

    # z-score Amount and Time; keep the stats for the Lambda
    stats = {}
    for col in ["Amount", "Time"]:
        mean_v, std_v = float(df[col].mean()), float(df[col].std() or 1.0)
        stats[col.lower()] = {"mean": round(mean_v, 6), "std": round(std_v, 6)}
    df["amount_scaled"] = (df["Amount"] - df["Amount"].mean()) / (df["Amount"].std() or 1.0)
    df["time_scaled"] = (df["Time"] - df["Time"].mean()) / (df["Time"].std() or 1.0)

    X, y = df[MODEL_FEATURES], df["Class"].astype(int)
    X_tr, X_va, y_tr, y_va = train_test_split(
        X, y, test_size=0.20, stratify=y, random_state=args.seed
    )

    neg, pos = int((y_tr == 0).sum()), int((y_tr == 1).sum())
    spw = neg / max(pos, 1)
    print(f"[+] train={len(X_tr):,} valid={len(X_va):,} scale_pos_weight={spw:.1f}")

    model = xgb.XGBClassifier(
        objective="binary:logistic", eval_metric="aucpr",
        n_estimators=args.rounds, max_depth=5, learning_rate=0.2,
        subsample=0.8, colsample_bytree=0.8, min_child_weight=3,
        scale_pos_weight=spw, random_state=args.seed, n_jobs=4,
    )
    model.fit(X_tr, y_tr, eval_set=[(X_va, y_va)], verbose=False)

    proba = model.predict_proba(X_va)[:, 1]
    print(f"[+] Validation ROC-AUC : {roc_auc_score(y_va, proba):.4f}")
    print(f"[+] Validation AUC-PR  : {average_precision_score(y_va, proba):.4f}")

    imp = sorted(zip(MODEL_FEATURES, model.feature_importances_),
                 key=lambda kv: kv[1], reverse=True)[:8]
    print("[+] Top features:", ", ".join(f"{k}={v:.3f}" for k, v in imp))

    print("\n[Lambda] Paste this into FEATURE_STATS_JSON:")
    print(json.dumps(stats))


if __name__ == "__main__":
    main()
