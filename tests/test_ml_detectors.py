"""ML detectors, metrics and the pyfunc wrapper. Pure pandas/numpy, no Spark needed."""

import numpy as np
import pandas as pd
import pytest

from medallion.ml.detectors import RobustZScore, make_detectors
from medallion.ml.evaluation import alert_threshold, evaluate, recall_by_type
from medallion.ml.features import FEATURES
from medallion.ml.model import AnomalyModel


def _normal(n, rng):
    """Order lines that look like TPC-H: list price ratio exactly 1, discount up to 10%."""
    return pd.DataFrame(
        {
            "quantity": rng.integers(1, 51, n).astype(float),
            "unit_price_to_list_ratio": np.ones(n),
            "discount_rate": rng.integers(0, 11, n) / 100,
            "unit_cost_to_price_ratio": rng.uniform(0.0, 1.0, n),
            "gross_margin_rate": rng.uniform(-0.1, 1.0, n),
            "log_extended_price": rng.uniform(7, 11.5, n),
            "days_order_to_ship": rng.integers(1, 122, n).astype(float),
            "days_ship_to_receipt": rng.integers(1, 31, n).astype(float),
        }
    )[list(FEATURES)]


@pytest.fixture
def data():
    rng = np.random.default_rng(0)
    train = _normal(5000, rng)
    normal = _normal(2000, rng)
    anomalies = _normal(40, rng)
    anomalies.loc[:9, "unit_price_to_list_ratio"] = 2.5
    anomalies.loc[10:19, "discount_rate"] = 0.7
    anomalies.loc[20:29, "unit_cost_to_price_ratio"] = 2.0
    anomalies.loc[30:39, "quantity"] = 3000.0
    types = ["price_inflation"] * 10 + ["extreme_discount"] * 10 + ["cost_above_price"] * 10 + ["quantity_spike"] * 10
    X_eval = pd.concat([normal, anomalies], ignore_index=True)
    y = np.r_[np.zeros(len(normal)), np.ones(len(anomalies))].astype(bool)
    anomaly_type = pd.Series([None] * len(normal) + types)
    return train, X_eval, y, anomaly_type


def _average_precision(detector, data):
    train, X_eval, y, _ = data
    detector.fit(train)
    return evaluate(y, detector.score(X_eval), alert_threshold(detector.score(train), 0.01))["average_precision"]


@pytest.mark.parametrize("index", [0, 2], ids=["robust_zscore", "local_outlier_factor"])
def test_distance_based_detectors_rank_injected_anomalies_first(index, data):
    # A random ranking would give average precision ~= anomaly rate (2%)
    assert _average_precision(make_detectors(seed=1)[index], data) > 0.6


def test_isolation_forest_misses_out_of_range_anomalies(data):
    """Documents a known limitation rather than a bug.

    Isolation Forest only draws splits inside the range seen in training, so a value
    far outside that range (a 70% discount when training saw 0-10%) lands in the same
    leaf as the most extreme normal value. With uniformly distributed TPC-H features,
    every injected anomaly here is out of range, so the forest barely beats random.
    The champion selection in ml_train picks a better detector on the evaluation set.
    """
    ap = _average_precision(make_detectors(seed=1)[1], data)
    assert 0.02 < ap < 0.6


def test_robust_zscore_handles_constant_feature(data):
    train, _, _, _ = data
    z = RobustZScore().fit(train)
    row = train.head(1).copy()
    assert np.isfinite(z.score(row)).all()
    row["unit_price_to_list_ratio"] = 1.5
    assert z.top_feature(row).iloc[0] == "unit_price_to_list_ratio"


def test_evaluate_known_values():
    y = np.array([1, 1, 0, 0, 0, 0, 0, 0, 0, 0], dtype=bool)
    scores = np.array([9, 1, 8, 0, 0, 0, 0, 0, 0, 0], dtype=float)
    m = evaluate(y, scores, threshold=5)
    assert m["precision_at_k"] == 0.5  # top 2 = rows 0 and 2, one hit
    assert m["precision_at_threshold"] == 0.5
    assert m["recall_at_threshold"] == 0.5
    assert m["flag_rate"] == pytest.approx(0.2)


def test_evaluate_needs_both_classes():
    with pytest.raises(ValueError):
        evaluate(np.zeros(5, dtype=bool), np.arange(5.0), 1.0)


def test_alert_threshold_flags_the_alert_rate():
    scores = np.arange(1000.0)
    t = alert_threshold(scores, 0.01)
    assert (scores >= t).mean() == pytest.approx(0.01, abs=0.002)


def test_recall_by_type():
    types = pd.Series([None, "a", "a", "b"])
    r = recall_by_type(types, np.array([0.0, 5.0, 0.0, 5.0]), threshold=1.0)
    assert r == {"recall__a": 0.5, "recall__b": 1.0}


def test_pyfunc_contract(data):
    train, X_eval, _, _ = data
    detector = make_detectors(seed=1)[1].fit(train)
    explainer = RobustZScore().fit(train)
    model = AnomalyModel(detector, explainer, FEATURES, threshold=alert_threshold(detector.score(train), 0.01))
    out = model.predict(None, X_eval.assign(extra_column=1))
    assert list(out.columns) == ["anomaly_score", "is_anomaly", "top_feature"]
    assert len(out) == len(X_eval)
    assert out["is_anomaly"].dtype == bool
    assert set(out["top_feature"]) <= set(FEATURES)
