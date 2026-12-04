"""ML feature engineering and anomaly injection on a local SparkSession."""

import datetime as dt
from decimal import Decimal

import pytest

from medallion.ml.features import FEATURES, order_line_base, order_line_features
from medallion.ml.injection import ANOMALY_TYPES, inject_anomalies

FCT_SCHEMA = (
    "order_line_id STRING, part_id BIGINT, quantity DECIMAL(12,2), extended_price DECIMAL(12,2), "
    "supply_cost_total DECIMAL(12,2), discount_rate DECIMAL(5,4), order_date DATE, ship_date DATE, "
    "receipt_date DATE"
)


@pytest.fixture
def base(spark):
    rows = [
        (
            f"{i}-1",
            1,
            Decimal("10"),
            Decimal("1000.00"),  # 10 units at list price 100
            Decimal("400.00"),  # unit cost 40
            Decimal("0.05"),
            dt.date(1995, 1, 1),
            dt.date(1995, 1, 11),
            dt.date(1995, 1, 15),
        )
        for i in range(20000)
    ]
    fct = spark.createDataFrame(rows, FCT_SCHEMA)
    part = spark.createDataFrame([(1, Decimal("100.00"))], "part_id BIGINT, retail_price DECIMAL(12,2)")
    return order_line_base(fct, part)


def test_features_of_a_clean_line(base):
    row = order_line_features(base.limit(1)).collect()[0]
    assert row.unit_price_to_list_ratio == pytest.approx(1.0)
    assert row.unit_cost_to_price_ratio == pytest.approx(0.4)
    assert row.gross_margin_rate == pytest.approx((950 - 400) / 950)
    assert row.days_order_to_ship == 10
    assert row.days_ship_to_receipt == 4


def test_feature_columns_and_types(base):
    df = order_line_features(base)
    assert tuple(df.columns) == ("order_line_id",) + FEATURES
    assert all(t == "double" for name, t in df.dtypes if name != "order_line_id")


def test_injection_rate_and_types(base):
    injected = inject_anomalies(base, anomaly_rate=0.1, seed=7)
    n_injected = injected.where("is_injected").count()
    assert 1600 < n_injected < 2400  # ~10% of 20 000
    seen = {r.anomaly_type for r in injected.where("is_injected").select("anomaly_type").distinct().collect()}
    assert seen == set(ANOMALY_TYPES)


def test_injected_rows_break_the_expected_rule(base):
    feats = order_line_features(inject_anomalies(base, anomaly_rate=0.2, seed=3), keep=("anomaly_type",))
    by_type = {t: feats.where(f"anomaly_type = '{t}'") for t in ANOMALY_TYPES}
    assert by_type["price_inflation"].where("unit_price_to_list_ratio < 1.5").count() == 0
    assert by_type["extreme_discount"].where("discount_rate < 0.3").count() == 0
    assert by_type["cost_above_price"].where("unit_cost_to_price_ratio < 1.5").count() == 0
    assert by_type["quantity_spike"].where("quantity < 200 OR abs(unit_price_to_list_ratio - 1) > 1e-6").count() == 0
    assert by_type["backdated_shipment"].where("days_order_to_ship >= 0").count() == 0
    clean = feats.where("anomaly_type IS NULL")
    assert clean.where("abs(unit_price_to_list_ratio - 1) > 1e-9").count() == 0


def test_bad_anomaly_rate(base):
    with pytest.raises(ValueError):
        inject_anomalies(base, anomaly_rate=0.9)
