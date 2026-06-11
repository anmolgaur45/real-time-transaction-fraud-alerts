"""
Feature engineering for fraud scoring.

Pure-Python module: no Spark imports, so it is unit-testable on any machine
and shipped to the Spark driver via --py-files. The Spark job feeds it one
transaction at a time; rolling per-user state lives in UserStateStore and
persists across micro-batches on the driver.

Feature vector (9 features, order must match ml_model/train_model.py):
  0  amount           - transaction amount (INR)
  1  hour_of_day      - 0-23 IST
  2  txn_count        - transactions for this user in the trailing 2-minute
                        event-time window (anchored at the txn's own timestamp,
                        so checkpoint-replay backlogs do not inflate it)
  3  time_since_last  - seconds since this user's previous transaction (cap 9999)
  4  travel_speed     - km/h between consecutive cities (cap 3000)
  5  is_new_merchant  - 0/1 first-ever merchant for this user (post cold-start)
  6  merchant_risk    - 0/1 merchant is in the high-risk flagged set
  7  distinct_locs    - 1 = user's home city, 2 = away from home
  8  amount_ratio     - amount / user's baseline average (cap 100)
"""
from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

# ── Shared constants (single source of truth for detector side) ──────────────

CITY_COORDS: dict[str, tuple[float, float]] = {
    "Mumbai":    (19.0760, 72.8777),
    "Delhi":     (28.7041, 77.1025),
    "Bangalore": (12.9716, 77.5946),
    "Chennai":   (13.0827, 80.2707),
    "Hyderabad": (17.3850, 78.4867),
    "Kolkata":   (22.5726, 88.3639),
    "Pune":      (18.5204, 73.8567),
    "Ahmedabad": (23.0225, 72.5714),
    "Jaipur":    (26.9124, 75.7873),
    "Surat":     (21.1702, 72.8311),
    "Lucknow":   (26.8467, 80.9462),
    "Kanpur":    (26.4499, 80.3319),
    "Nagpur":    (21.1458, 79.0882),
    "Indore":    (22.7196, 75.8577),
    "Bhopal":    (23.2599, 77.4126),
}

MERCHANTS: list[str] = [f"merch_{i:03d}" for i in range(1, 51)]

# 5 of 50 merchants (10%) are flagged high-risk. Must match data_generator.
HIGH_RISK_MERCHANTS: frozenset[str] = frozenset(f"merch_{i:03d}" for i in range(46, 51))

STATE_WINDOW = timedelta(minutes=5)       # rolling state retention per user
VELOCITY_WINDOW = timedelta(minutes=2)    # event-time window for the velocity rule
COLD_START_SECONDS = 120                  # suppress new-merchant flag for new users
IST_OFFSET = timedelta(hours=5, minutes=30)

TIME_SINCE_LAST_CAP_S = 9999.0
TRAVEL_SPEED_CAP_KMH = 3000.0
AMOUNT_RATIO_CAP = 100.0

FEATURE_NAMES = [
    "amount", "hour", "txn_count", "time_since_last",
    "travel_speed", "new_merchant", "merchant_risk",
    "distinct_locs", "amount_ratio",
]


def haversine_km(c1: tuple[float, float] | None, c2: tuple[float, float] | None) -> float:
    """Great-circle distance in km between two (lat, lon) pairs."""
    if not c1 or not c2:
        return 0.0
    lat1, lon1 = c1
    lat2, lon2 = c2
    radius = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (math.sin(dlat / 2) ** 2
         + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2))
         * math.sin(dlon / 2) ** 2)
    return radius * 2 * math.asin(math.sqrt(max(0.0, min(1.0, a))))


def _as_utc(ts: datetime) -> datetime:
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts


@dataclass
class TxnFeatures:
    """Output of compute_features: rule context + ML feature vector."""
    rule_ctx: dict
    vector: list[float]  # order matches FEATURE_NAMES


class UserStateStore:
    """
    Rolling per-user state kept on the Spark driver across micro-batches.

    Holds the last STATE_WINDOW of transactions per user, the set of merchants
    each user has ever transacted with, first-seen timestamps, and seeded
    baseline profiles (home city + average amount) written by the generator.
    """

    def __init__(self, profiles: dict | None = None):
        self.profiles: dict = profiles or {}
        self._txns: dict[str, list] = defaultdict(list)   # uid -> [(ts, amount, city, merchant)]
        self._merchants: dict[str, set] = defaultdict(set)
        self._first_seen: dict[str, datetime] = {}

    def snapshot_known_merchants(self) -> dict[str, frozenset]:
        """Freeze merchant sets BEFORE recording a batch so the new-merchant
        flag is computed against history, not against the current batch."""
        return {uid: frozenset(s) for uid, s in self._merchants.items()}

    def record(self, uid: str, ts: datetime, amount: float, city: str, merchant: str) -> None:
        ts = _as_utc(ts)
        self._txns[uid].append((ts, amount, city, merchant))
        self._merchants[uid].add(merchant)
        self._first_seen.setdefault(uid, ts)

    def evict(self, cutoff: datetime) -> None:
        """Drop transactions older than cutoff (merchant sets are kept)."""
        for uid in list(self._txns.keys()):
            kept = [e for e in self._txns[uid] if e[0] >= cutoff]
            if kept:
                self._txns[uid] = kept
            else:
                del self._txns[uid]

    def window_for(self, uid: str) -> list:
        return self._txns.get(uid, [])

    def count_in_velocity_window(self, uid: str, anchor: datetime) -> int:
        """Transactions for uid with timestamp in (anchor - 2min, anchor].

        Anchoring at the transaction's own event time means a replayed backlog
        after restart sees its true historical neighbourhood instead of one
        giant batch, so velocity does not false-positive on recovery.
        """
        anchor = _as_utc(anchor)
        lo = anchor - VELOCITY_WINDOW
        return sum(1 for ts, *_ in self._txns.get(uid, []) if lo < ts <= anchor)

    def first_seen(self, uid: str) -> datetime | None:
        return self._first_seen.get(uid)


def compute_features(
    txn: dict,
    store: UserStateStore,
    now_utc: datetime,
    known_merchants: dict[str, frozenset],
) -> TxnFeatures:
    """
    Build the rule context and ML feature vector for one transaction.

    txn keys: user_id, amount, location, merchant_id, timestamp (datetime|None).
    Must be called AFTER store.record() for this batch (the rolling window
    includes the current transaction, matching how the model was trained).
    """
    uid = txn["user_id"]
    amount = txn.get("amount") or 0.0
    curr_city = txn.get("location") or ""
    merchant = txn.get("merchant_id") or ""
    ts = txn.get("timestamp")
    ts = _as_utc(ts) if ts is not None else now_utc

    window = store.window_for(uid) or [(now_utc, amount, curr_city, merchant)]
    profile = store.profiles.get(uid, {})

    # Binary home-city check: a rolling distinct-city count would let a
    # location_hop city linger in the window and inflate scores for the
    # user's next normal transactions. Anchoring to the seeded home city
    # avoids that false-positive cascade.
    home_city = profile.get("home_city", curr_city)
    distinct_locs = 1 if (not curr_city or curr_city == home_city) else 2

    # Amount baseline: seeded profile first, rolling average as fallback
    amounts = [a for _, a, _, _ in window]
    seeded_avg = float(profile.get("avg_amount", 0))
    rolling_avg = sum(amounts) / len(amounts) if amounts else amount
    avg_amount = seeded_avg if seeded_avg > 0 else rolling_avg

    hour_of_day = (ts + IST_OFFSET).hour

    # Previous transaction: timing + city for travel-speed
    if len(window) >= 2:
        ordered = sorted(window, key=lambda e: e[0])
        prev_ts, _, prev_city, _ = ordered[-2]
        time_since_last_s = max(0.0, (ts - prev_ts).total_seconds())
    else:
        prev_city = curr_city
        time_since_last_s = TIME_SINCE_LAST_CAP_S

    travel_speed_kmh = 0.0
    if prev_city and curr_city and prev_city != curr_city and time_since_last_s > 0:
        dist_km = haversine_km(CITY_COORDS.get(prev_city), CITY_COORDS.get(curr_city))
        hours = time_since_last_s / 3600.0
        if hours > 0:
            travel_speed_kmh = min(dist_km / hours, TRAVEL_SPEED_CAP_KMH)

    # New-merchant flag, suppressed during the user's cold-start period
    first_seen = store.first_seen(uid)
    cold_start = (
        first_seen is None
        or (now_utc - first_seen).total_seconds() < COLD_START_SECONDS
    )
    is_new_merchant = (not cold_start) and (merchant not in known_merchants.get(uid, frozenset()))

    merchant_risk = 1.0 if merchant in HIGH_RISK_MERCHANTS else 0.0
    amount_ratio = min(amount / avg_amount, AMOUNT_RATIO_CAP) if avg_amount > 0 else 1.0
    txns_2min = store.count_in_velocity_window(uid, ts)

    rule_ctx = {
        "amount": amount,
        "avg_amount": avg_amount,
        "txn_count": txns_2min,
        "distinct_locs": distinct_locs,
        "travel_speed_kmh": travel_speed_kmh,
        "prev_city": prev_city,
        "curr_city": curr_city,
        "is_new_merchant": is_new_merchant,
        "merchant_risk": merchant_risk,
        "merchant_id": merchant,
        "hour": hour_of_day,
    }

    vector = [
        amount,
        float(hour_of_day),
        float(txns_2min),
        min(time_since_last_s, TIME_SINCE_LAST_CAP_S),
        min(travel_speed_kmh, TRAVEL_SPEED_CAP_KMH),
        1.0 if is_new_merchant else 0.0,
        merchant_risk,
        float(distinct_locs),
        amount_ratio,
    ]

    return TxnFeatures(rule_ctx=rule_ctx, vector=vector)
