"""Inject labelled anomalies into a sample of real order lines.

TPC-H has no real fraud, so there is nothing to measure a detector against. We take
a sample of real lines, perturb a small share of them in known ways, and keep the
label. Precision and recall are then measured on this labelled set. The injected
rows only ever live in ``ml.anomaly_eval_set``; Gold is never modified.

Each anomaly type mimics a real control failure:

- ``price_inflation``: billed at 1.5x to 3x the list price (overbilling).
- ``extreme_discount``: 30% to 90% discount, far above the 10% policy limit.
- ``cost_above_price``: unit supply cost 1.5x to 3x the selling price (sold at a loss).
- ``quantity_spike``: 20x to 100x the usual quantity at a consistent unit price
  (keying error or a fake bulk order).
- ``backdated_shipment``: shipped 1 to 30 days *before* the order was placed.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

ANOMALY_TYPES = (
    "price_inflation",
    "extreme_discount",
    "cost_above_price",
    "quantity_spike",
    "backdated_shipment",
)


def inject_anomalies(base: DataFrame, anomaly_rate: float = 0.01, seed: int = 42) -> DataFrame:
    """Return ``base`` with ``is_injected`` and ``anomaly_type`` columns.

    About ``anomaly_rate`` of the rows are perturbed, split evenly across the types.
    """
    if not 0 < anomaly_rate < 0.5:
        raise ValueError(f"anomaly_rate must be between 0 and 0.5, got {anomaly_rate}")

    types = F.array(*[F.lit(t) for t in ANOMALY_TYPES])
    df = base.select(
        "*",
        F.rand(seed).alias("_u"),
        F.rand(seed + 1).alias("_pick"),
        F.rand(seed + 2).alias("_mag"),
    )
    df = df.withColumn(
        "anomaly_type",
        F.when(
            F.col("_u") < anomaly_rate,
            F.element_at(types, (F.floor(F.col("_pick") * len(ANOMALY_TYPES)) + 1).cast("int")),
        ),
    )
    kind, mag = F.col("anomaly_type"), F.col("_mag")
    spike = 20 + 80 * mag
    unit_price = F.col("extended_price") / F.col("quantity")

    return df.select(
        "order_line_id",
        F.when(kind == "quantity_spike", F.col("quantity") * spike).otherwise(F.col("quantity")).alias("quantity"),
        F.when(kind == "price_inflation", F.col("extended_price") * (1.5 + 1.5 * mag))
        .when(kind == "quantity_spike", F.col("extended_price") * spike)
        .otherwise(F.col("extended_price"))
        .alias("extended_price"),
        "retail_price",
        F.when(kind == "cost_above_price", unit_price * (1.5 + 1.5 * mag))
        .otherwise(F.col("unit_supply_cost"))
        .alias("unit_supply_cost"),
        F.when(kind == "extreme_discount", 0.3 + 0.6 * mag).otherwise(F.col("discount_rate")).alias("discount_rate"),
        "order_date",
        F.when(
            kind == "backdated_shipment",
            F.date_sub(F.col("order_date"), (1 + F.floor(mag * 30)).cast("int")),
        )
        .otherwise(F.col("ship_date"))
        .alias("ship_date"),
        "receipt_date",
        kind.isNotNull().alias("is_injected"),
        kind.alias("anomaly_type"),
    )
