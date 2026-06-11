"""
Transaction scenario generation: normal traffic plus four injected fraud patterns.

A scenario pick returns a LIST of transaction dicts so that rapid_fire can
emit a genuine burst (8-12 back-to-back transactions) rather than a single
labelled row; the velocity rule needs an actual burst to detect.

With TXN_RATE=20/s spread over 500 users picked at random, a normal user
transacts every ~25 s (~5 txns per 2-minute window), so the velocity
threshold of 10 in 2 minutes only trips on bursts.
"""
from __future__ import annotations

import random

# City name -> (latitude, longitude); must match stream_processor coordinates
INDIAN_CITIES = {
    "Mumbai":    (19.0760,  72.8777),
    "Delhi":     (28.7041,  77.1025),
    "Bangalore": (12.9716,  77.5946),
    "Chennai":   (13.0827,  80.2707),
    "Hyderabad": (17.3850,  78.4867),
    "Kolkata":   (22.5726,  88.3639),
    "Pune":      (18.5204,  73.8567),
    "Ahmedabad": (23.0225,  72.5714),
    "Jaipur":    (26.9124,  75.7873),
    "Surat":     (21.1702,  72.8311),
    "Lucknow":   (26.8467,  80.9462),
    "Kanpur":    (26.4499,  80.3319),
    "Nagpur":    (21.1458,  79.0882),
    "Indore":    (22.7196,  75.8577),
    "Bhopal":    (23.2599,  77.4126),
}

CITY_NAMES = list(INDIAN_CITIES)

MERCHANTS = [f"merch_{i:03d}" for i in range(1, 51)]

# 5 of 50 merchants (10%) are high-risk; must match stream_processor/feature_engineering.py
HIGH_RISK_MERCHANTS = sorted(f"merch_{i:03d}" for i in range(46, 51))

# Probability that a fraud transaction uses a high-risk merchant (normal
# traffic hits one ~10% of the time by chance), making merchant_risk a
# genuinely predictive feature rather than noise.
FRAUD_HIGH_RISK_MERCHANT_P = 0.5

USERS = [f"user_{i:03d}" for i in range(1, 501)]

RAPID_FIRE_BURST_MIN = 8
RAPID_FIRE_BURST_MAX = 12

_user_locations: dict[str, str] = {}
_user_avg_amount: dict[str, float] = {}
_user_home_city: dict[str, str] = {}


def get_user_normal_amount(user_id: str) -> float:
    if user_id not in _user_avg_amount:
        _user_avg_amount[user_id] = random.uniform(500, 5000)
    return _user_avg_amount[user_id]


def get_user_home_city(user_id: str) -> str:
    """Each user has a fixed home city so normal transactions don't trigger the location rule."""
    if user_id not in _user_home_city:
        _user_home_city[user_id] = random.choice(CITY_NAMES)
    return _user_home_city[user_id]


def _pick_merchant(fraud: bool) -> str:
    if fraud and random.random() < FRAUD_HIGH_RISK_MERCHANT_P:
        return random.choice(HIGH_RISK_MERCHANTS)
    return random.choice(MERCHANTS)


def normal_transaction(user_id: str) -> list[dict]:
    normal_avg = get_user_normal_amount(user_id)
    amount = max(10.0, random.gauss(normal_avg, normal_avg * 0.3))
    city = get_user_home_city(user_id)  # always home city, no false location signals
    _user_locations[user_id] = city
    return [{
        "amount": round(amount, 2),
        "location": city,
        "transaction_type": random.choice(["purchase", "withdrawal", "transfer", "refund"]),
        "card_type": random.choice(["credit", "debit", "upi"]),
        "merchant_id": _pick_merchant(fraud=False),
        "is_fraud_scenario": False,
        "fraud_type": None,
    }]


def rapid_fire_scenario(user_id: str) -> list[dict]:
    """Burst of 8-12 transactions for one user, sent back-to-back (velocity fraud)."""
    normal_avg = get_user_normal_amount(user_id)
    city = get_user_home_city(user_id)  # home city, location anomaly isolated to location_hop
    burst_size = random.randint(RAPID_FIRE_BURST_MIN, RAPID_FIRE_BURST_MAX)
    return [{
        "amount": round(random.uniform(normal_avg * 0.5, normal_avg * 1.5), 2),
        "location": city,
        "transaction_type": "purchase",
        "card_type": random.choice(["credit", "debit"]),
        "merchant_id": _pick_merchant(fraud=True),
        "is_fraud_scenario": True,
        "fraud_type": "rapid_fire",
    } for _ in range(burst_size)]


def high_value_scenario(user_id: str) -> list[dict]:
    """Amount >> 10x the user's normal average (amount anomaly fraud)."""
    normal_avg = get_user_normal_amount(user_id)
    amount = round(random.uniform(max(50000, normal_avg * 10), max(100000, normal_avg * 20)), 2)
    city = get_user_home_city(user_id)
    return [{
        "amount": amount,
        "location": city,
        "transaction_type": random.choice(["purchase", "withdrawal"]),
        "card_type": "credit",
        "merchant_id": _pick_merchant(fraud=True),
        "is_fraud_scenario": True,
        "fraud_type": "high_value",
    }]


def location_hop_scenario(user_id: str) -> list[dict]:
    """User last seen in city A, now appears in a different city (impossible travel)."""
    last_city = _user_locations.get(user_id, random.choice(CITY_NAMES))
    other_cities = [c for c in CITY_NAMES if c != last_city]
    new_city = random.choice(other_cities)
    _user_locations[user_id] = new_city
    normal_avg = get_user_normal_amount(user_id)
    return [{
        "amount": round(random.uniform(normal_avg * 0.5, normal_avg * 2), 2),
        "location": new_city,
        "transaction_type": "purchase",
        "card_type": random.choice(["credit", "debit"]),
        "merchant_id": _pick_merchant(fraud=True),
        "is_fraud_scenario": True,
        "fraud_type": "location_hop",
    }]


def unusual_hour_scenario(user_id: str) -> list[dict]:
    """Transaction injected with a 2-3 AM IST timestamp."""
    normal_avg = get_user_normal_amount(user_id)
    city = get_user_home_city(user_id)
    return [{
        "amount": round(random.uniform(normal_avg * 0.3, normal_avg * 1.5), 2),
        "location": city,
        "transaction_type": random.choice(["purchase", "withdrawal"]),
        "card_type": random.choice(["credit", "debit"]),
        "merchant_id": _pick_merchant(fraud=True),
        "is_fraud_scenario": True,
        "fraud_type": "unusual_hour",
        "_override_hour": random.randint(2, 3),
    }]


# Weights control the alert severity distribution: unusual_hour -> LOW,
# high_value -> MEDIUM, rapid_fire -> LOW/MEDIUM, location_hop -> HIGH.
# rapid_fire is down-weighted because each pick emits a burst of 8-12 txns.
FRAUD_SCENARIOS = [
    rapid_fire_scenario,
    high_value_scenario,
    location_hop_scenario,
    unusual_hour_scenario,
]
FRAUD_SCENARIO_WEIGHTS = [0.5, 2.0, 0.5, 6.5]  # rapid_fire, high_value, location_hop, unusual_hour


def pick_scenario(user_id: str, fraud_rate: float) -> list[dict]:
    """Return a list of transaction dicts (usually one; 8-12 for rapid_fire)."""
    if random.random() < fraud_rate:
        scenario_fn = random.choices(FRAUD_SCENARIOS, weights=FRAUD_SCENARIO_WEIGHTS, k=1)[0]
        return scenario_fn(user_id)
    return normal_transaction(user_id)
