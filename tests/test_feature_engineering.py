from datetime import datetime, timedelta, timezone

import feature_engineering as fe


NOW = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)


def _txn(uid="user_001", amount=1000.0, city="Mumbai", merchant="merch_001", ts=NOW):
    return {
        "user_id": uid,
        "amount": amount,
        "location": city,
        "merchant_id": merchant,
        "timestamp": ts,
    }


def _store_with(profile_city="Mumbai", avg_amount=1000.0):
    return fe.UserStateStore(
        profiles={"user_001": {"home_city": profile_city, "avg_amount": avg_amount}}
    )


# ── haversine ─────────────────────────────────────────────────────────────────

def test_haversine_mumbai_delhi():
    dist = fe.haversine_km(fe.CITY_COORDS["Mumbai"], fe.CITY_COORDS["Delhi"])
    assert 1100 < dist < 1200  # great-circle distance ~1150 km


def test_haversine_same_point_is_zero():
    assert fe.haversine_km(fe.CITY_COORDS["Pune"], fe.CITY_COORDS["Pune"]) == 0.0


def test_haversine_handles_missing_coords():
    assert fe.haversine_km(None, fe.CITY_COORDS["Delhi"]) == 0.0


# ── UserStateStore ────────────────────────────────────────────────────────────

def test_eviction_drops_old_transactions():
    store = fe.UserStateStore()
    store.record("u1", NOW - timedelta(minutes=10), 100.0, "Mumbai", "merch_001")
    store.record("u1", NOW, 200.0, "Mumbai", "merch_002")
    store.evict(NOW - fe.STATE_WINDOW)
    window = store.window_for("u1")
    assert len(window) == 1
    assert window[0][1] == 200.0


def test_merchant_history_survives_eviction():
    store = fe.UserStateStore()
    store.record("u1", NOW - timedelta(minutes=10), 100.0, "Mumbai", "merch_001")
    store.evict(NOW - fe.STATE_WINDOW)
    assert "merch_001" in store.snapshot_known_merchants()["u1"]


def test_velocity_window_anchored_at_event_time():
    store = fe.UserStateStore()
    # 5 txns around the anchor, 3 old txns outside the 2-min window
    for i in range(5):
        store.record("u1", NOW - timedelta(seconds=20 * i), 100.0, "Mumbai", "m")
    for i in range(3):
        store.record("u1", NOW - timedelta(minutes=3, seconds=10 * i), 100.0, "Mumbai", "m")
    assert store.count_in_velocity_window("u1", NOW) == 5


def test_velocity_window_ignores_future_events():
    store = fe.UserStateStore()
    store.record("u1", NOW + timedelta(minutes=1), 100.0, "Mumbai", "m")
    store.record("u1", NOW, 100.0, "Mumbai", "m")
    assert store.count_in_velocity_window("u1", NOW) == 1


# ── compute_features ──────────────────────────────────────────────────────────

def _record_and_compute(store, txn, now=NOW, known=None):
    known = known if known is not None else store.snapshot_known_merchants()
    store.record(txn["user_id"], txn["timestamp"], txn["amount"],
                 txn["location"], txn["merchant_id"])
    return fe.compute_features(txn, store, now, known)


def test_home_city_distinct_locs():
    store = _store_with(profile_city="Mumbai")
    feats = _record_and_compute(store, _txn(city="Mumbai"))
    assert feats.rule_ctx["distinct_locs"] == 1


def test_away_from_home_distinct_locs():
    store = _store_with(profile_city="Mumbai")
    feats = _record_and_compute(store, _txn(city="Delhi"))
    assert feats.rule_ctx["distinct_locs"] == 2


def test_seeded_profile_average_preferred_over_rolling():
    store = _store_with(avg_amount=500.0)
    feats = _record_and_compute(store, _txn(amount=5000.0))
    assert feats.rule_ctx["avg_amount"] == 500.0
    assert feats.rule_ctx["amount"] / feats.rule_ctx["avg_amount"] == 10.0


def test_amount_ratio_capped_at_100():
    store = _store_with(avg_amount=1.0)
    feats = _record_and_compute(store, _txn(amount=10_000_000.0))
    ratio = feats.vector[fe.FEATURE_NAMES.index("amount_ratio")]
    assert ratio == 100.0


def test_first_transaction_time_since_last_capped():
    store = _store_with()
    feats = _record_and_compute(store, _txn())
    assert feats.vector[fe.FEATURE_NAMES.index("time_since_last")] == fe.TIME_SINCE_LAST_CAP_S


def test_travel_speed_between_cities():
    store = _store_with(profile_city="Mumbai")
    known = store.snapshot_known_merchants()
    store.record("user_001", NOW - timedelta(hours=1), 100.0, "Mumbai", "m1")
    txn = _txn(city="Delhi", ts=NOW)
    store.record("user_001", NOW, txn["amount"], "Delhi", "m1")
    feats = fe.compute_features(txn, store, NOW, known)
    # ~1150 km in 1 hour -> ~1150 km/h
    assert 1100 < feats.rule_ctx["travel_speed_kmh"] < 1200


def test_travel_speed_capped():
    store = _store_with(profile_city="Mumbai")
    known = store.snapshot_known_merchants()
    store.record("user_001", NOW - timedelta(seconds=10), 100.0, "Mumbai", "m1")
    txn = _txn(city="Delhi", ts=NOW)
    store.record("user_001", NOW, txn["amount"], "Delhi", "m1")
    feats = fe.compute_features(txn, store, NOW, known)
    assert feats.rule_ctx["travel_speed_kmh"] == fe.TRAVEL_SPEED_CAP_KMH


def test_new_merchant_suppressed_during_cold_start():
    store = _store_with()
    feats = _record_and_compute(store, _txn(merchant="merch_009"))  # first txn ever
    assert feats.rule_ctx["is_new_merchant"] is False


def test_new_merchant_detected_after_cold_start():
    store = _store_with()
    old_ts = NOW - timedelta(minutes=4)
    store.record("user_001", old_ts, 100.0, "Mumbai", "merch_001")
    known = store.snapshot_known_merchants()
    txn = _txn(merchant="merch_002", ts=NOW)
    store.record("user_001", NOW, txn["amount"], "Mumbai", "merch_002")
    feats = fe.compute_features(txn, store, NOW, known)
    assert feats.rule_ctx["is_new_merchant"] is True


def test_known_merchant_not_flagged():
    store = _store_with()
    old_ts = NOW - timedelta(minutes=4)
    store.record("user_001", old_ts, 100.0, "Mumbai", "merch_001")
    known = store.snapshot_known_merchants()
    txn = _txn(merchant="merch_001", ts=NOW)
    store.record("user_001", NOW, txn["amount"], "Mumbai", "merch_001")
    feats = fe.compute_features(txn, store, NOW, known)
    assert feats.rule_ctx["is_new_merchant"] is False


def test_high_risk_merchant_flag():
    store = _store_with()
    feats = _record_and_compute(store, _txn(merchant="merch_046"))
    assert feats.rule_ctx["merchant_risk"] == 1.0
    feats = _record_and_compute(store, _txn(merchant="merch_001"))
    assert feats.rule_ctx["merchant_risk"] == 0.0


def test_burst_raises_velocity_count():
    store = _store_with()
    known = store.snapshot_known_merchants()
    for i in range(12):
        ts = NOW - timedelta(seconds=i)
        store.record("user_001", ts, 100.0, "Mumbai", "m1")
    txn = _txn(ts=NOW)
    feats = fe.compute_features(txn, store, NOW, known)
    assert feats.rule_ctx["txn_count"] == 12


def test_vector_matches_feature_names_length():
    store = _store_with()
    feats = _record_and_compute(store, _txn())
    assert len(feats.vector) == len(fe.FEATURE_NAMES) == 9


def test_ist_hour_conversion():
    # 22:00 UTC = 03:30 IST next day
    ts = datetime(2026, 6, 1, 22, 0, 0, tzinfo=timezone.utc)
    store = _store_with()
    feats = _record_and_compute(store, _txn(ts=ts), now=ts)
    assert feats.rule_ctx["hour"] == 3
