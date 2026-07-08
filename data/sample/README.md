# ⚠️ Placeholder sample — NOT the real dataset

`_SCHEMA_SAMPLE_placeholder.csv` is a **200-line format placeholder** with the
exact column schema of the real ULB dataset (`Time, V1..V28, Amount, Class`).
Its ONLY purpose is to let you smoke-test the ETL / SageMaker / Lambda code
offline before you have the real file.

**It is NOT real data. Do NOT train your competition model on it.**

Get the REAL dataset (284,807 real transactions, 492 real frauds) with:

    pip install kagglehub pandas scikit-learn
    python ../download_dataset.py

Real dataset: https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud
License: Open Database License (ODbL) 1.0
