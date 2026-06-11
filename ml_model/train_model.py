"""
Train an XGBoost classifier on synthetic labeled transaction data and save to model.pkl.
Also writes docs/model_evaluation.md (classification report + feature importances).

Feature vector (9 features, matching stream_processor/feature_engineering.py):
  0  amount           - transaction amount (INR)
  1  hour_of_day      - 0-23 IST
  2  txn_count        - transactions for this user in the trailing 2-minute window
  3  time_since_last  - seconds since that user's previous transaction (capped 9999)
  4  travel_speed     - km/h between consecutive cities (capped 3000)
  5  is_new_merchant  - 0/1 first-ever merchant for this user
  6  merchant_risk    - 0/1 transaction at a flagged high-risk merchant
  7  distinct_locs    - 1 = home city, 2 = away from home
  8  amount_ratio     - amount / user's baseline average (capped 100)

Labels: 0 = normal, 1 = fraud

Production context (matches data_generator + stream_processor):
  - TXN_RATE=20/s over 500 users picked at random -> each user transacts
    every ~25 s, so the 2-minute velocity window holds ~5 txns normally
  - rapid_fire emits a burst of 8-12 back-to-back txns -> velocity window 11+
  - Users have a fixed home city -> distinct_locs=1 for normal txns
  - 50 merchants, 5 flagged high-risk; fraud txns use a high-risk merchant
    ~55% of the time (50% targeted + chance), normal txns ~10% by chance
  - Unusual hour = 0-4 AM IST (late night local time)
"""
import logging
import os

import joblib
import numpy as np
from sklearn.metrics import classification_report, confusion_matrix
from sklearn.model_selection import train_test_split

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

MODEL_PATH = os.path.join(os.path.dirname(__file__), "model.pkl")
EVAL_PATH = os.getenv(
    "MODEL_EVAL_PATH",
    os.path.join(os.path.dirname(__file__), "..", "docs", "model_evaluation.md"),
)

FEATURE_NAMES = [
    "amount", "hour", "txn_count", "time_since_last",
    "travel_speed", "new_merchant", "merchant_risk",
    "distinct_locs", "amount_ratio",
]

NORMAL_MERCHANT_RISK_P = 0.10  # 5 of 50 merchants hit by chance
FRAUD_MERCHANT_RISK_P = 0.55   # 50% targeted + 10% of the remaining half

np.random.seed(42)


def _txn_count_normal(n: int) -> np.ndarray:
    """Txns in the trailing 2-min window for normal cadence (~25 s apart)."""
    return np.random.poisson(5, n).clip(1, 9).astype(float)


def _normal(n: int) -> np.ndarray:
    amount = np.random.exponential(3000, n).clip(10, 30000)
    avg = amount * np.random.uniform(0.7, 1.4, n)
    return np.column_stack([
        amount,
        np.random.randint(6, 23, n).astype(float),   # IST daytime hours 6 AM-10 PM
        _txn_count_normal(n),
        np.random.uniform(5, 90, n),                  # normal cadence between txns
        np.zeros(n),                                  # no travel anomaly
        (np.random.random(n) < 0.25).astype(float),  # ~25% new merchant (rotating through 50)
        (np.random.random(n) < NORMAL_MERCHANT_RISK_P).astype(float),
        np.ones(n),                                   # home city
        (amount / avg).clip(0.1, 3.0),               # amount ratio near 1
    ])


def _rapid_fire(n: int) -> np.ndarray:
    """Burst of 8-12 back-to-back transactions for the same user."""
    amount = np.random.exponential(2000, n).clip(10, 20000)
    avg = amount * np.random.uniform(0.8, 1.2, n)
    return np.column_stack([
        amount,
        np.random.randint(6, 23, n).astype(float),
        np.random.randint(11, 26, n).astype(float),  # velocity window count (key signal)
        np.random.uniform(0.2, 3, n),                 # sub-second to 3 s gaps (burst)
        np.zeros(n),
        (np.random.random(n) < 0.25).astype(float),
        (np.random.random(n) < FRAUD_MERCHANT_RISK_P).astype(float),
        np.ones(n),
        (amount / avg).clip(0.5, 2.0),
    ])


def _high_value(n: int) -> np.ndarray:
    """Amount >> 10x user's normal average."""
    avg = np.random.uniform(500, 5000, n)
    amount = np.random.uniform(50000, 200000, n)
    return np.column_stack([
        amount,
        np.random.randint(6, 23, n).astype(float),
        _txn_count_normal(n),
        np.random.uniform(5, 90, n),
        np.zeros(n),
        (np.random.random(n) < 0.25).astype(float),
        (np.random.random(n) < FRAUD_MERCHANT_RISK_P).astype(float),
        np.ones(n),
        (amount / avg).clip(10, 100),                # very high ratio (key signal)
    ])


def _location_hop(n: int) -> np.ndarray:
    """User appears in a distant city: impossible travel."""
    amount = np.random.exponential(3000, n).clip(10, 20000)
    avg = amount * np.random.uniform(0.7, 1.4, n)
    return np.column_stack([
        amount,
        np.random.randint(6, 23, n).astype(float),
        _txn_count_normal(n),
        np.random.uniform(5, 90, n),
        np.random.uniform(900, 3000, n),             # impossible travel speed (key signal)
        (np.random.random(n) < 0.25).astype(float),
        (np.random.random(n) < FRAUD_MERCHANT_RISK_P).astype(float),
        np.full(n, 2.0),                             # away from home city (key signal)
        (amount / avg).clip(0.3, 3.0),
    ])


def _unusual_hour(n: int) -> np.ndarray:
    """Transaction at 0-4 AM IST."""
    amount = np.random.exponential(3000, n).clip(10, 20000)
    avg = amount * np.random.uniform(0.7, 1.3, n)
    return np.column_stack([
        amount,
        np.random.choice([0, 1, 2, 3, 4], n).astype(float),  # 0-4 AM IST (key signal)
        _txn_count_normal(n),
        np.random.uniform(5, 90, n),
        np.zeros(n),
        (np.random.random(n) < 0.25).astype(float),
        (np.random.random(n) < FRAUD_MERCHANT_RISK_P).astype(float),
        np.ones(n),
        (amount / avg).clip(0.3, 2.0),
    ])


def generate_training_data(n_normal: int = 15000, n_per_fraud_type: int = 1000):
    X_normal = _normal(n_normal)
    y_normal = np.zeros(n_normal, dtype=np.int32)

    fraud_blocks = [_rapid_fire, _high_value, _location_hop, _unusual_hour]
    X_fraud = np.vstack([fn(n_per_fraud_type) for fn in fraud_blocks])
    y_fraud = np.ones(len(X_fraud), dtype=np.int32)

    X = np.vstack([X_normal, X_fraud]).astype(np.float32)
    y = np.concatenate([y_normal, y_fraud])

    shuffle = np.random.permutation(len(X))
    return X[shuffle], y[shuffle]


def _write_evaluation_report(model, report_text: str, cm) -> None:
    try:
        os.makedirs(os.path.dirname(os.path.abspath(EVAL_PATH)), exist_ok=True)
        importances = model.feature_importances_
        ranked = sorted(zip(FEATURE_NAMES, importances), key=lambda p: p[1], reverse=True)
        lines = [
            "# Model Evaluation",
            "",
            "Generated by `ml_model/train_model.py` on each training run.",
            "",
            "## Test-set classification report (20% holdout, stratified)",
            "",
            "```",
            report_text.rstrip(),
            "```",
            "",
            "## Confusion matrix",
            "",
            "| | predicted normal | predicted fraud |",
            "|---|---|---|",
            f"| actual normal | {cm[0][0]} | {cm[0][1]} |",
            f"| actual fraud | {cm[1][0]} | {cm[1][1]} |",
            "",
            "## Feature importances (XGBoost gain)",
            "",
            "| Feature | Importance |",
            "|---|---|",
        ]
        lines += [f"| {name} | {imp:.4f} |" for name, imp in ranked]
        lines.append("")
        with open(EVAL_PATH, "w") as fh:
            fh.write("\n".join(lines))
        log.info("Evaluation report written to %s", os.path.abspath(EVAL_PATH))
    except Exception as exc:
        log.warning("Could not write evaluation report: %s", exc)


def train_and_save():
    from xgboost import XGBClassifier

    log.info("Generating training data...")
    X, y = generate_training_data()
    n_fraud = int(y.sum())
    n_normal = len(y) - n_fraud
    log.info("Dataset: %d normal, %d fraud (ratio 1:%.1f)", n_normal, n_fraud, n_normal / n_fraud)

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    model = XGBClassifier(
        n_estimators=300,
        max_depth=5,
        learning_rate=0.08,
        scale_pos_weight=n_normal / n_fraud,
        subsample=0.8,
        colsample_bytree=0.8,
        random_state=42,
        n_jobs=-1,
    )

    log.info("Training XGBoost classifier...")
    model.fit(X_train, y_train)

    y_pred = model.predict(X_test)
    report = classification_report(y_test, y_pred, target_names=["normal", "fraud"])
    cm = confusion_matrix(y_test, y_pred)
    log.info("Test-set results:\n%s", report)

    _write_evaluation_report(model, report, cm)

    joblib.dump(model, MODEL_PATH)
    log.info("Model saved to %s", MODEL_PATH)
    return model


if __name__ == "__main__":
    train_and_save()
