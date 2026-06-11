"""
Loads the pre-trained XGBoost model and exposes a .score() method
returning a fraud probability in [0.0, 1.0].

Feature vector expected (9 features — must match train_model.py):
  [amount, hour, txn_count, time_since_last_s, travel_speed_kmh,
   is_new_merchant, merchant_risk, distinct_locs, amount_ratio]
"""
import logging
import os

import joblib
import numpy as np

log = logging.getLogger(__name__)

DEFAULT_MODEL_PATH = os.path.join(
    os.path.dirname(__file__), "..", "ml_model", "model.pkl"
)


class FraudMLModel:
    def __init__(self, model_path: str = DEFAULT_MODEL_PATH):
        self._model_path = model_path
        self._model = None
        self._load()

    def _load(self):
        if not os.path.exists(self._model_path):
            log.warning(
                "model.pkl not found at %s — ML scores will return 0.0", self._model_path
            )
            return
        try:
            self._model = joblib.load(self._model_path)
            log.info(
                "Model loaded from %s (%s)",
                self._model_path,
                type(self._model).__name__,
            )
        except Exception as exc:
            log.error("Failed to load model: %s", exc)

    def score(self, features: np.ndarray) -> float:
        """Return fraud probability in [0.0, 1.0]. features: shape (1, 9)."""
        if self._model is None:
            return 0.0
        try:
            return float(self._model.predict_proba(features)[0][1])
        except Exception as exc:
            log.warning("ML scoring failed: %s", exc)
            return 0.0

    def predict(self, features: np.ndarray) -> int:
        """Return predicted class: 1 (fraud) or 0 (normal)."""
        if self._model is None:
            return 0
        try:
            return int(self._model.predict(features)[0])
        except Exception:
            return 0
