"""Order-line features for anomaly detection.

The features are built in two steps so that injected anomalies go through exactly
the same code as real data:

1. ``order_line_base`` takes the raw quantities from Gold (price, cost, discount, dates).
2. ``order_line_features`` turns a base frame into model features.

``injection.inject_anomalies`` perturbs a base frame between the two steps.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# The model input, in this order. Every feature is a double.
FEATURES = (
    "quantity",
    "unit_price_to_list_ratio",
    "discount_rate",
    "unit_cost_to_price_ratio",
    "gross_margin_rate",
    "log_extended_price",
    "days_order_to_ship",
    "days_ship_to_receipt",
)

BASE_COLUMNS = (
    "order_line_id",
    "quantity",
    "extended_price",
    "retail_price",
    "unit_supply_cost",
    "discount_rate",
    "order_date",
    "ship_date",
    "receipt_date",
)


def order_line_base(fct_order_lines: DataFrame, dim_part: DataFrame) -> DataFrame:
    """Raw per-line quantities from Gold. One row per order line."""
    f, p = fct_order_lines.alias("f"), dim_part.alias("p")
    return f.join(p, F.col("f.part_id") == F.col("p.part_id")).select(
        "f.order_line_id",
        F.col("f.quantity").cast("double").alias("quantity"),
        F.col("f.extended_price").cast("double").alias("extended_price"),
        F.col("p.retail_price").cast("double").alias("retail_price"),
        F.try_divide(F.col("f.supply_cost_total"), F.col("f.quantity")).cast("double").alias("unit_supply_cost"),
        F.col("f.discount_rate").cast("double").alias("discount_rate"),
        "f.order_date",
        "f.ship_date",
        "f.receipt_date",
    )


def order_line_features(base: DataFrame, keep: tuple[str, ...] = ()) -> DataFrame:
    """Model features from a base frame. ``keep`` passes extra columns through (labels)."""
    unit_price = F.try_divide(F.col("extended_price"), F.col("quantity"))
    net_revenue = F.col("extended_price") * (1 - F.col("discount_rate"))
    total_cost = F.col("unit_supply_cost") * F.col("quantity")
    features = {
        "quantity": F.col("quantity"),
        # TPC-H prices every line at list price, so this is 1.0 for every real line
        "unit_price_to_list_ratio": F.try_divide(unit_price, F.col("retail_price")),
        "discount_rate": F.col("discount_rate"),
        # Above 1 means the part costs more than it is sold for
        "unit_cost_to_price_ratio": F.try_divide(F.col("unit_supply_cost"), unit_price),
        "gross_margin_rate": F.try_divide(net_revenue - total_cost, net_revenue),
        "log_extended_price": F.log1p(F.col("extended_price")),
        "days_order_to_ship": F.datediff("ship_date", "order_date"),
        "days_ship_to_receipt": F.datediff("receipt_date", "ship_date"),
    }
    assert tuple(features) == FEATURES
    return base.select(
        "order_line_id",
        *[F.coalesce(expr.cast("double"), F.lit(0.0)).alias(name) for name, expr in features.items()],
        *keep,
    )
