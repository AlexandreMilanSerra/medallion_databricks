"""Pure DataFrame transformations for Silver and Gold.

Every function takes DataFrames and returns a DataFrame, with no reads or writes,
so it can be unit tested on a local SparkSession. Row-level logic belongs in
Silver; anything that needs several rows or several tables belongs in Gold.
"""

import datetime as dt

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medallion.rules import DEFAULT_MAX_DISCOUNT, lineitem_reject_reason

# --------------------------------------------------------------------------- #
# Bronze
# --------------------------------------------------------------------------- #


def bronze_copy(source: DataFrame, source_name: str) -> DataFrame:
    """Raw copy of a source table plus load metadata. No business logic."""
    return source.select(
        "*",
        F.current_timestamp().alias("_loaded_at"),
        F.lit(source_name).alias("_source"),
    )


# --------------------------------------------------------------------------- #
# Silver
# --------------------------------------------------------------------------- #


def stg_geography(nation: DataFrame, region: DataFrame) -> DataFrame:
    """Nation joined to its region. One row per nation."""
    n, r = nation.alias("n"), region.alias("r")
    return n.join(r, F.col("n.n_regionkey") == F.col("r.r_regionkey")).select(
        F.col("n.n_nationkey").alias("nation_id"),
        F.trim("n.n_name").alias("nation_name"),
        F.col("r.r_regionkey").alias("region_id"),
        F.trim("r.r_name").alias("region_name"),
    )


def stg_customer(customer: DataFrame) -> DataFrame:
    return customer.select(
        F.col("c_custkey").alias("customer_id"),
        F.trim("c_name").alias("customer_name"),
        F.trim("c_address").alias("address"),
        F.col("c_nationkey").alias("nation_id"),
        F.trim("c_phone").alias("phone"),
        F.col("c_acctbal").cast("decimal(12,2)").alias("account_balance"),
        F.trim("c_mktsegment").alias("market_segment"),
    )


def stg_supplier(supplier: DataFrame) -> DataFrame:
    return supplier.select(
        F.col("s_suppkey").alias("supplier_id"),
        F.trim("s_name").alias("supplier_name"),
        F.trim("s_address").alias("address"),
        F.col("s_nationkey").alias("nation_id"),
        F.trim("s_phone").alias("phone"),
        F.col("s_acctbal").cast("decimal(12,2)").alias("account_balance"),
    )


def stg_orders(orders: DataFrame) -> DataFrame:
    # o_orderpriority looks like "1-URGENT" or "4-NOT SPECIFIED"
    priority = F.split(F.col("o_orderpriority"), "-", 2)
    return orders.select(
        F.col("o_orderkey").alias("order_id"),
        F.col("o_custkey").alias("customer_id"),
        F.when(F.col("o_orderstatus") == "O", "Open")
        .when(F.col("o_orderstatus") == "F", "Fulfilled")
        .when(F.col("o_orderstatus") == "P", "Partially fulfilled")
        .otherwise("Unknown")
        .alias("order_status"),
        F.col("o_totalprice").cast("decimal(12,2)").alias("total_price"),
        F.col("o_orderdate").cast("date").alias("order_date"),
        priority.getItem(0).cast("int").alias("order_priority_code"),
        F.initcap(F.trim(priority.getItem(1))).alias("order_priority"),
        F.trim("o_clerk").alias("clerk"),
    )


def stg_part(part: DataFrame) -> DataFrame:
    return part.select(
        F.col("p_partkey").alias("part_id"),
        F.trim("p_name").alias("part_name"),
        F.trim("p_mfgr").alias("manufacturer"),
        F.trim("p_brand").alias("brand"),
        F.trim("p_type").alias("part_type"),
        F.col("p_size").alias("part_size"),
        F.trim("p_container").alias("container"),
        F.col("p_retailprice").cast("decimal(12,2)").alias("retail_price"),
    )


def stg_partsupp(partsupp: DataFrame) -> DataFrame:
    return partsupp.select(
        F.col("ps_partkey").alias("part_id"),
        F.col("ps_suppkey").alias("supplier_id"),
        F.col("ps_availqty").alias("available_quantity"),
        F.col("ps_supplycost").cast("decimal(12,2)").alias("supply_cost"),
    )


def stg_lineitem(lineitem: DataFrame, max_discount: str = DEFAULT_MAX_DISCOUNT) -> DataFrame:
    """Valid order lines with labels and line-level metrics."""
    base = lineitem.where(lineitem_reject_reason(max_discount).isNull()).select(
        F.col("l_orderkey").alias("order_id"),
        F.col("l_linenumber").alias("line_number"),
        F.col("l_partkey").alias("part_id"),
        F.col("l_suppkey").alias("supplier_id"),
        F.col("l_quantity").cast("decimal(12,2)").alias("quantity"),
        F.col("l_extendedprice").cast("decimal(12,2)").alias("extended_price"),
        F.col("l_discount").cast("decimal(5,4)").alias("discount_rate"),
        F.col("l_tax").cast("decimal(5,4)").alias("tax_rate"),
        F.when(F.col("l_returnflag") == "R", "Returned")
        .when(F.col("l_returnflag") == "A", "Accepted")
        .when(F.col("l_returnflag") == "N", "Not yet received")
        .otherwise("Unknown")
        .alias("return_status"),
        F.when(F.col("l_linestatus") == "O", "Open")
        .when(F.col("l_linestatus") == "F", "Fulfilled")
        .otherwise("Unknown")
        .alias("line_status"),
        F.col("l_shipdate").cast("date").alias("ship_date"),
        F.col("l_commitdate").cast("date").alias("commit_date"),
        F.col("l_receiptdate").cast("date").alias("receipt_date"),
        F.trim("l_shipmode").alias("ship_mode"),
    )
    net_revenue = F.col("extended_price") * (1 - F.col("discount_rate"))
    return base.select(
        F.concat_ws("-", F.col("order_id").cast("string"), F.col("line_number").cast("string")).alias("order_line_id"),
        "*",
        F.round(net_revenue, 2).alias("net_revenue"),
        F.round(net_revenue * (1 + F.col("tax_rate")), 2).alias("net_revenue_with_tax"),
        F.datediff("receipt_date", "ship_date").alias("days_ship_to_receipt"),
        (F.col("receipt_date") > F.col("commit_date")).alias("is_late_delivery"),
        F.greatest(F.datediff("receipt_date", "commit_date"), F.lit(0)).alias("days_late"),
    )


def rej_lineitem(lineitem: DataFrame, max_discount: str = DEFAULT_MAX_DISCOUNT) -> DataFrame:
    """Quarantine: raw order lines that broke a rule, with the reason."""
    reason = lineitem_reject_reason(max_discount)
    return lineitem.where(reason.isNotNull()).select(
        "*",
        reason.alias("reject_reason"),
        F.current_timestamp().alias("_rejected_at"),
    )


# --------------------------------------------------------------------------- #
# Gold
# --------------------------------------------------------------------------- #


def dim_customer(customer: DataFrame, geography: DataFrame) -> DataFrame:
    c, g = customer.alias("c"), geography.alias("g")
    return c.join(g, F.col("c.nation_id") == F.col("g.nation_id"), "left").select(
        "c.customer_id",
        "c.customer_name",
        "c.market_segment",
        "c.account_balance",
        "g.nation_name",
        "g.region_name",
    )


def dim_supplier(supplier: DataFrame, geography: DataFrame) -> DataFrame:
    s, g = supplier.alias("s"), geography.alias("g")
    return s.join(g, F.col("s.nation_id") == F.col("g.nation_id"), "left").select(
        "s.supplier_id",
        "s.supplier_name",
        "s.account_balance",
        "g.nation_name",
        "g.region_name",
    )


def dim_part(part: DataFrame) -> DataFrame:
    return part.select(
        "part_id",
        "part_name",
        "manufacturer",
        "brand",
        "part_type",
        "part_size",
        "container",
        "retail_price",
    )


def dim_date(spark: SparkSession, start: dt.date, end: dt.date) -> DataFrame:
    """Calendar dimension, one row per day between ``start`` and ``end``."""
    days = spark.range(1).select(
        F.explode(F.sequence(F.lit(start), F.lit(end), F.expr("INTERVAL 1 DAY"))).alias("date_day")
    )
    # dayofweek() is 1 = Sunday ... 7 = Saturday; convert to ISO (1 = Monday ... 7 = Sunday)
    iso_dow = ((F.dayofweek("date_day") + 5) % 7) + 1
    return days.select(
        "date_day",
        F.year("date_day").alias("year"),
        F.quarter("date_day").alias("quarter"),
        F.month("date_day").alias("month_number"),
        F.date_format("date_day", "MMMM").alias("month_name"),
        F.date_format("date_day", "yyyy-MM").alias("year_month"),
        F.dayofmonth("date_day").alias("day_of_month"),
        iso_dow.alias("day_of_week_number"),
        F.date_format("date_day", "EEEE").alias("day_name"),
        (iso_dow >= 6).alias("is_weekend"),
    )


def fct_order_lines(lines: DataFrame, orders: DataFrame, partsupp: DataFrame) -> DataFrame:
    """Fact table at order-line grain."""
    lo = lines.alias("l").join(orders.alias("o"), F.col("l.order_id") == F.col("o.order_id"))
    full = lo.join(
        partsupp.alias("ps"),
        (F.col("l.part_id") == F.col("ps.part_id")) & (F.col("l.supplier_id") == F.col("ps.supplier_id")),
        "left",
    )
    supply_cost_total = F.col("ps.supply_cost") * F.col("l.quantity")
    return full.select(
        # keys
        "l.order_line_id",
        "l.order_id",
        "l.line_number",
        "o.customer_id",
        "l.part_id",
        "l.supplier_id",
        # dates
        "o.order_date",
        "l.ship_date",
        "l.commit_date",
        "l.receipt_date",
        # descriptive attributes
        "o.order_status",
        "o.order_priority",
        "l.line_status",
        "l.return_status",
        "l.ship_mode",
        # measures
        "l.quantity",
        "l.extended_price",
        "l.discount_rate",
        F.round(F.col("l.extended_price") * F.col("l.discount_rate"), 2).alias("discount_amount"),
        "l.net_revenue",
        "l.net_revenue_with_tax",
        F.round(supply_cost_total, 2).alias("supply_cost_total"),
        F.round(F.col("l.net_revenue") - supply_cost_total, 2).alias("gross_margin"),
        # delivery performance
        "l.days_ship_to_receipt",
        "l.is_late_delivery",
        "l.days_late",
    )
