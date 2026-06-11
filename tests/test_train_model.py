import numpy as np

import feature_engineering as fe
import train_model as tm


def test_feature_names_match_stream_processor():
    assert tm.FEATURE_NAMES == fe.FEATURE_NAMES


def test_training_data_shape_and_labels():
    X, y = tm.generate_training_data(n_normal=1000, n_per_fraud_type=100)
    assert X.shape == (1400, 9)
    assert y.shape == (1400,)
    assert int(y.sum()) == 400
    assert not np.isnan(X).any()


def test_normal_velocity_stays_below_threshold():
    X = tm._normal(500)
    txn_count = X[:, tm.FEATURE_NAMES.index("txn_count")]
    assert txn_count.max() <= 9


def test_rapid_fire_velocity_exceeds_threshold():
    X = tm._rapid_fire(500)
    txn_count = X[:, tm.FEATURE_NAMES.index("txn_count")]
    assert txn_count.min() >= 11
    gaps = X[:, tm.FEATURE_NAMES.index("time_since_last")]
    assert gaps.max() <= 3.0


def test_high_value_amount_ratio_is_high():
    X = tm._high_value(500)
    ratio = X[:, tm.FEATURE_NAMES.index("amount_ratio")]
    assert ratio.min() >= 10


def test_location_hop_signals():
    X = tm._location_hop(500)
    speed = X[:, tm.FEATURE_NAMES.index("travel_speed")]
    locs = X[:, tm.FEATURE_NAMES.index("distinct_locs")]
    assert speed.min() >= 900
    assert (locs == 2.0).all()


def test_unusual_hour_signals():
    X = tm._unusual_hour(500)
    hours = X[:, tm.FEATURE_NAMES.index("hour")]
    assert hours.max() <= 4


def test_merchant_risk_correlates_with_fraud():
    normal_risk = tm._normal(2000)[:, tm.FEATURE_NAMES.index("merchant_risk")].mean()
    fraud_risk = tm._high_value(2000)[:, tm.FEATURE_NAMES.index("merchant_risk")].mean()
    assert normal_risk < 0.2
    assert fraud_risk > 0.4
