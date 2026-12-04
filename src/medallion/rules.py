"""Row-level quality rules for order lines.

One function decides why a Bronze order line is rejected. ``stg_lineitem`` keeps
the rows where it returns null and ``rej_lineitem`` keeps the others, so the two
tables always partition Bronze (checked by the reconciliation check).
"""

from decimal import Decimal, InvalidOperation

from pyspark.sql import Column
from pyspark.sql import functions as F

DEFAULT_MAX_DISCOUNT = "0.10"

REJECT_REASONS = (
    "discount out of range",
    "receipt before ship",
    "non-positive quantity",
)


def lineitem_reject_reason(max_discount: str = DEFAULT_MAX_DISCOUNT) -> Column:
    """Return the first rule a raw ``lineitem`` row breaks, or null if it is valid.

    ``max_discount`` is a string (it arrives as a job parameter) and is compared as a
    decimal, so 0.10 means exactly 0.10 and not a binary float.
    """
    try:
        valid = Decimal("0") <= Decimal(max_discount) <= Decimal("1")
    except InvalidOperation:
        valid = False
    if not valid:
        # A bad value would cast to null in Spark and silently disable the rule
        raise ValueError(f"max_discount must be a number between 0 and 1, got {max_discount!r}")
    limit = F.lit(max_discount).cast("decimal(5,4)")
    return (
        F.when(
            (F.col("l_discount") < 0) | (F.col("l_discount") > limit),
            F.lit(REJECT_REASONS[0]),
        )
        .when(F.col("l_receiptdate") < F.col("l_shipdate"), F.lit(REJECT_REASONS[1]))
        .when(F.col("l_quantity") <= 0, F.lit(REJECT_REASONS[2]))
    )
