import fraud_rules as fr


def test_velocity_rule_below_threshold():
    score, reasons = fr.velocity_rule(fr.VELOCITY_THRESHOLD)
    assert score == 0.0
    assert reasons == []


def test_velocity_rule_above_threshold():
    score, reasons = fr.velocity_rule(fr.VELOCITY_THRESHOLD + 1)
    assert score == 0.40
    assert len(reasons) == 1
    assert "2 minutes" in reasons[0]


def test_amount_rule_triggers_above_multiplier():
    score, reasons = fr.amount_rule(amount=3001.0, avg_amount=1000.0)
    assert score == 0.30
    assert len(reasons) == 1


def test_amount_rule_not_triggered_at_exact_multiple():
    score, _ = fr.amount_rule(amount=3000.0, avg_amount=1000.0)
    assert score == 0.0


def test_amount_rule_ignores_zero_baseline():
    score, _ = fr.amount_rule(amount=99999.0, avg_amount=0.0)
    assert score == 0.0


def test_location_rule_home_city():
    assert fr.location_rule(1) == (0.0, [])


def test_location_rule_away_from_home():
    score, reasons = fr.location_rule(2)
    assert score == 0.30
    assert "home city" in reasons[0]


def test_travel_speed_rule_boundary():
    assert fr.travel_speed_rule(800.0)[0] == 0.0
    score, reasons = fr.travel_speed_rule(801.0, "Mumbai", "Delhi")
    assert score == 0.35
    assert "Mumbai" in reasons[0] and "Delhi" in reasons[0]


def test_new_merchant_rule():
    assert fr.new_merchant_rule(False)[0] == 0.0
    score, reasons = fr.new_merchant_rule(True, "merch_001")
    assert score == 0.10
    assert "merch_001" in reasons[0]


def test_merchant_risk_rule():
    assert fr.merchant_risk_rule(0.0)[0] == 0.0
    assert fr.merchant_risk_rule(1.0, "merch_046")[0] == 0.10


def test_off_hours_rule():
    for hour in range(0, 6):
        assert fr.off_hours_rule(hour)[0] == 0.20
    for hour in (6, 12, 23):
        assert fr.off_hours_rule(hour)[0] == 0.0


def test_apply_rules_empty_context_scores_zero():
    score, reasons = fr.apply_rules({})
    assert score == 0.0
    assert reasons == []


def test_apply_rules_sums_and_caps_at_one():
    ctx = {
        "amount": 100000.0,
        "avg_amount": 1000.0,        # amount rule          +0.30
        "txn_count": 50,             # velocity rule        +0.40
        "distinct_locs": 2,          # location rule        +0.30
        "travel_speed_kmh": 2000.0,  # travel speed rule    +0.35
        "prev_city": "Mumbai",
        "curr_city": "Delhi",
        "is_new_merchant": True,     # new merchant rule    +0.10
        "merchant_risk": 1.0,        # merchant risk rule   +0.10
        "merchant_id": "merch_046",
        "hour": 3,                   # off hours rule       +0.20
    }
    score, reasons = fr.apply_rules(ctx)
    assert score == 1.0  # raw sum 1.75 capped
    assert len(reasons) == 7
