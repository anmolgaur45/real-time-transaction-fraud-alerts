import random

import feature_engineering as fe
import fraud_scenarios as fs


REQUIRED_KEYS = {
    "amount", "location", "transaction_type", "card_type",
    "merchant_id", "is_fraud_scenario", "fraud_type",
}


def setup_function(_):
    random.seed(42)


def test_constants_match_stream_processor():
    """Generator and detector must agree on cities and high-risk merchants."""
    assert set(fs.HIGH_RISK_MERCHANTS) == set(fe.HIGH_RISK_MERCHANTS)
    assert fs.INDIAN_CITIES == fe.CITY_COORDS
    assert fs.MERCHANTS == fe.MERCHANTS


def test_normal_transaction_schema_and_label():
    txns = fs.normal_transaction("user_001")
    assert len(txns) == 1
    assert REQUIRED_KEYS <= set(txns[0])
    assert txns[0]["is_fraud_scenario"] is False
    assert txns[0]["fraud_type"] is None
    assert txns[0]["amount"] >= 10.0


def test_normal_transaction_uses_home_city():
    home = fs.get_user_home_city("user_002")
    for _ in range(20):
        assert fs.normal_transaction("user_002")[0]["location"] == home


def test_rapid_fire_emits_burst():
    txns = fs.rapid_fire_scenario("user_003")
    assert fs.RAPID_FIRE_BURST_MIN <= len(txns) <= fs.RAPID_FIRE_BURST_MAX
    home = fs.get_user_home_city("user_003")
    for t in txns:
        assert t["fraud_type"] == "rapid_fire"
        assert t["is_fraud_scenario"] is True
        assert t["location"] == home


def test_high_value_is_anomalous():
    avg = fs.get_user_normal_amount("user_004")
    for _ in range(20):
        txn = fs.high_value_scenario("user_004")[0]
        assert txn["amount"] >= max(50000, avg * 10)
        assert txn["fraud_type"] == "high_value"


def test_location_hop_changes_city():
    fs.normal_transaction("user_005")  # seed last-seen city
    last = fs._user_locations["user_005"]
    txn = fs.location_hop_scenario("user_005")[0]
    assert txn["location"] != last
    assert txn["fraud_type"] == "location_hop"


def test_unusual_hour_override():
    txn = fs.unusual_hour_scenario("user_006")[0]
    assert txn["fraud_type"] == "unusual_hour"
    assert txn["_override_hour"] in (2, 3)


def test_pick_scenario_rate_zero_is_always_normal():
    for _ in range(200):
        txns = fs.pick_scenario("user_007", fraud_rate=0.0)
        assert len(txns) == 1
        assert txns[0]["is_fraud_scenario"] is False


def test_pick_scenario_rate_one_is_always_fraud():
    for _ in range(200):
        for txn in fs.pick_scenario("user_008", fraud_rate=1.0):
            assert txn["is_fraud_scenario"] is True


def test_pick_scenario_fraud_rate_statistics():
    picks = 5000
    fraud_picks = sum(
        1 for _ in range(picks)
        if fs.pick_scenario("user_009", fraud_rate=0.1)[0]["is_fraud_scenario"]
    )
    assert 0.07 < fraud_picks / picks < 0.13


def test_fraud_prefers_high_risk_merchants():
    """~55% of fraud txns hit high-risk merchants vs ~10% of normal txns."""
    high_risk = set(fs.HIGH_RISK_MERCHANTS)

    fraud_merchants = [
        t["merchant_id"]
        for _ in range(500)
        for t in fs.high_value_scenario("user_010")
    ]
    fraud_share = sum(m in high_risk for m in fraud_merchants) / len(fraud_merchants)
    assert fraud_share > 0.40

    normal_merchants = [
        fs.normal_transaction("user_010")[0]["merchant_id"] for _ in range(500)
    ]
    normal_share = sum(m in high_risk for m in normal_merchants) / len(normal_merchants)
    assert normal_share < 0.20


def test_user_pool_size():
    assert len(fs.USERS) == 500
