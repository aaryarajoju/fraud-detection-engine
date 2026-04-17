import json
import os

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report
from sklearn.model_selection import train_test_split

SEED = 42
N_SAMPLES = 50_000
FRAUD_RATE = 0.02

FEATURE_COLUMNS = [
    "amount",
    "hour_of_day",
    "txn_velocity_1min",
    "txn_velocity_10min",
    "merchant_risk_score",
    "amount_vs_avg_ratio",
    "is_international",
]


def generate_dataset(n_samples: int = N_SAMPLES, fraud_rate: float = FRAUD_RATE, seed: int = SEED) -> pd.DataFrame:
    rng = np.random.default_rng(seed)

    n_fraud = int(n_samples * fraud_rate)
    n_legit = n_samples - n_fraud

    legit = {
        "amount":               rng.normal(180,  180,  n_legit),
        "hour_of_day":          rng.choice(np.arange(24), n_legit, p=_hour_weights(fraud=False)).astype(float),
        "txn_velocity_1min":    rng.normal(1.5,  2.0,  n_legit),
        "txn_velocity_10min":   rng.normal(4.0,  4.5,  n_legit),
        "merchant_risk_score":  rng.normal(0.38, 0.20, n_legit),
        "amount_vs_avg_ratio":  rng.normal(1.05, 0.55, n_legit),
        "is_international":     rng.choice([0, 1], n_legit, p=[0.85, 0.15]).astype(float),
        "is_fraud":             np.zeros(n_legit, dtype=int),
    }

    fraud = {
        "amount":               rng.normal(540,  380,  n_fraud),
        "hour_of_day":          rng.choice(np.arange(24), n_fraud, p=_hour_weights(fraud=True)).astype(float),
        "txn_velocity_1min":    rng.normal(4.2,  2.5,  n_fraud),
        "txn_velocity_10min":   rng.normal(11.0, 6.0,  n_fraud),
        "merchant_risk_score":  rng.normal(0.62, 0.22, n_fraud),
        "amount_vs_avg_ratio":  rng.normal(2.85, 1.40, n_fraud),
        "is_international":     rng.choice([0, 1], n_fraud, p=[0.50, 0.50]).astype(float),
        "is_fraud":             np.ones(n_fraud, dtype=int),
    }

    df = pd.concat(
        [pd.DataFrame(legit), pd.DataFrame(fraud)],
        ignore_index=True,
    )

    noise_sigma = {
        "amount":              120.0,
        "hour_of_day":           3.0,
        "txn_velocity_1min":     1.8,
        "txn_velocity_10min":    4.0,
        "merchant_risk_score":   0.15,
        "amount_vs_avg_ratio":   0.70,
    }
    noise_rng = np.random.default_rng(seed + 1)   
    for col, sigma in noise_sigma.items():
        df[col] = df[col] + noise_rng.normal(0, sigma, size=len(df))

    df["amount"]               = df["amount"].clip(lower=1.0)
    df["hour_of_day"]          = df["hour_of_day"].clip(0, 23).round().astype(int)
    df["txn_velocity_1min"]    = df["txn_velocity_1min"].clip(lower=0).round().astype(int)
    df["txn_velocity_10min"]   = df["txn_velocity_10min"].clip(lower=0).round().astype(int)
    df["merchant_risk_score"]  = df["merchant_risk_score"].clip(0.0, 1.0)
    df["amount_vs_avg_ratio"]  = df["amount_vs_avg_ratio"].clip(lower=0.05)
    df["is_international"]     = df["is_international"].astype(int)

    return df.sample(frac=1, random_state=seed).reset_index(drop=True)


def _hour_weights(fraud: bool) -> np.ndarray:
    """Return a 24-element probability distribution over hours 0-23."""
    weights = np.ones(24)
    if fraud:
        weights[2:6] = 4.0     
    else:
        weights[2:6] = 0.5     
        weights[9:21] = 2.0
    return weights / weights.sum()


def train(df: pd.DataFrame) -> RandomForestClassifier:
    X = df[FEATURE_COLUMNS]
    y = df["is_fraud"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=SEED, stratify=y
    )

    clf = RandomForestClassifier(
        n_estimators=100,
        class_weight="balanced",
        random_state=SEED,
        n_jobs=-1,
    )
    clf.fit(X_train, y_train)

    y_pred = clf.predict(X_test)
    print("\n=== Classification Report (test set) ===")
    print(classification_report(y_test, y_pred, target_names=["legit", "fraud"]))

    importances = pd.Series(clf.feature_importances_, index=FEATURE_COLUMNS).sort_values(ascending=False)
    print("=== Feature Importances ===")
    print(importances.to_string())
    print()

    return clf


def main() -> None:
    out_dir = os.path.dirname(os.path.abspath(__file__))

    print(f"Generating {N_SAMPLES:,} synthetic transactions ({FRAUD_RATE:.0%} fraud) …")
    df = generate_dataset()
    print(f"  Fraud rows : {df['is_fraud'].sum():,}")
    print(f"  Legit rows : {(df['is_fraud'] == 0).sum():,}")

    clf = train(df)

    model_path = os.path.join(out_dir, "model.pkl")
    joblib.dump(clf, model_path)
    print(f"Model saved → {model_path}")

    features_path = os.path.join(out_dir, "feature_columns.json")
    with open(features_path, "w") as fh:
        json.dump(FEATURE_COLUMNS, fh, indent=2)
    print(f"Feature columns saved → {features_path}")


if __name__ == "__main__":
    main()
