#!/usr/bin/env python3
"""
FinSight AI - Kinesis Transaction Producer
==========================================
Streams transaction events into the Kinesis Data Stream
'finsight-transaction-stream'. A Kinesis Data Firehose delivery stream
('finsight-firehose') is expected to consume the stream and land the records
as JSON/Parquet into  s3://finsight-datalake-<name>-2026/raw/stream/ .

This simulates the live ingestion path of the platform. The historical bulk
dataset (generate_dataset.py) is used for model TRAINING; this producer feeds
the LIVE scoring / near-real-time analytics path.

Prereqs:
  pip install boto3
  AWS credentials available (AWS Academy Learner Lab session).

Usage:
  python transaction_producer.py \
      --stream finsight-transaction-stream \
      --region us-east-1 \
      --file ../data/output/transactions_stream.csv \
      --rate 5           # records per second
"""

import argparse
import csv
import json
import random
import sys
import time
from datetime import datetime, timezone

try:
    import boto3
except ImportError:
    print("boto3 is required: pip install boto3", file=sys.stderr)
    raise


NUMERIC_FIELDS = {
    "amount", "card_present", "is_foreign", "customer_age", "account_age_days",
    "distance_from_home_km", "num_tx_last_hour", "avg_amount_7d",
    "time_since_last_tx_min", "amount_to_avg_ratio", "hour", "day_of_week",
    "is_weekend", "is_night",
}


def coerce(row):
    """Cast numeric columns, drop the training-only label, refresh timestamp."""
    out = {}
    for k, v in row.items():
        if k == "is_fraud":
            continue  # never stream the ground-truth label
        if k in NUMERIC_FIELDS:
            try:
                out[k] = float(v) if ("." in v or k in {"amount", "avg_amount_7d",
                        "distance_from_home_km", "amount_to_avg_ratio",
                        "time_since_last_tx_min"}) else int(v)
            except (ValueError, TypeError):
                out[k] = v
        else:
            out[k] = v
    out["timestamp"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    out["ingest_source"] = "kinesis-producer"
    return out


def load_rows(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def main():
    ap = argparse.ArgumentParser(description="FinSight Kinesis producer")
    ap.add_argument("--stream", default="finsight-transaction-stream")
    ap.add_argument("--region", default="us-east-1")
    ap.add_argument("--file", default="../data/output/transactions_stream.csv")
    ap.add_argument("--rate", type=float, default=5.0, help="records/second")
    ap.add_argument("--loop", action="store_true", help="repeat forever")
    args = ap.parse_args()

    rows = load_rows(args.file)
    if not rows:
        print("No rows found in", args.file, file=sys.stderr)
        sys.exit(1)

    client = boto3.client("kinesis", region_name=args.region)
    interval = 1.0 / args.rate if args.rate > 0 else 0
    sent = 0

    print(f"[FinSight] Streaming to {args.stream} ({args.region}) at {args.rate}/s ...")
    try:
        while True:
            for row in rows:
                payload = coerce(row)
                client.put_record(
                    StreamName=args.stream,
                    Data=(json.dumps(payload) + "\n").encode("utf-8"),
                    PartitionKey=payload.get("customer_id", str(random.random())),
                )
                sent += 1
                if sent % 25 == 0:
                    print(f"  sent={sent}")
                if interval:
                    time.sleep(interval)
            if not args.loop:
                break
    except KeyboardInterrupt:
        print("\nInterrupted by user.")

    print(f"[FinSight] Done. Total records sent: {sent}")


if __name__ == "__main__":
    main()
