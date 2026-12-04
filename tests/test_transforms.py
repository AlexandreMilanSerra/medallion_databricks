"""Transform tests on a local SparkSession (skipped without Java)."""

import datetime as dt
from decimal import Decimal

import pytest

from medallion import transforms as T
from medallion.metadata import get_table
from medallion.rules import lineitem_reject_reason

LINEITEM_SCHEMA = (
    "l_orderkey BIGINT, l_partkey BIGINT, l_suppkey BIGINT, l_linenumber INT, "
    "l_quantity DECIMAL(18,2), l_extendedprice DECIMAL(18,2), l_discount DECIMAL(18,2), "
    "l_tax DECIMAL(18,2), l_returnflag STRING, l_linestatus STRING, l_shipdate DATE, "
    "l_commitdate DATE, l_receiptdate DATE, l_shipinstruct STRING, l_shipmode STRING, "
    "l_comment STRING"
)


def _line(
    orderkey=1,
    linenumber=1,
    qty="10",
    price="100.00",
    discount="0.05",
    tax="0.08",
    ship=dt.date(1995, 1, 1),
    commit=dt.date(1995, 1, 5),
    receipt=dt.date(1995, 1, 7),
):
    return (
        orderkey,
        10,
        20,
        linenumber,
        Decimal(qty),
        Decimal(price),
        Decimal(discount),
        Decimal(tax),
        "N",
        "O",
        ship,
        commit,
        receipt,
        "NONE",
        "AIR ",
        "c",
    )


@pytest.fixture
def lineitem(spark):
    rows = [
        _line(1, 1),  # valid, 2 days late
        _line(1, 2, discount="0.20"),  # discount out of range
        _line(2, 1, receipt=dt.date(1994, 12, 31)),  # receipt before ship
        _line(3, 1, qty="0"),  # non-positive quantity
    ]
    return spark.createDataFrame(rows, LINEITEM_SCHEMA)


def _documented(name):
    return [c.name for c in get_table(name).columns]


def test_reject_reason_order(lineitem):
    reasons = [r[0] for r in lineitem.select(lineitem_reject_reason()).collect()]
    assert reasons == [None, "discount out of range", "receipt before ship", "non-positive quantity"]


def test_max_discount_is_a_parameter(lineitem):
    reasons = [r[0] for r in lineitem.select(lineitem_reject_reason("0.25")).collect()]
    assert reasons[1] is None


@pytest.mark.parametrize("bad", ["abc", "1.5", "-0.1"])
def test_bad_max_discount_is_rejected(bad):
    with pytest.raises(ValueError):
        lineitem_reject_reason(bad)


def test_stg_and_rej_partition_bronze(lineitem):
    stg = T.stg_lineitem(lineitem)
    rej = T.rej_lineitem(lineitem)
    assert stg.count() + rej.count() == lineitem.count()
    assert stg.count() == 1


def test_stg_lineitem_metrics(lineitem):
    row = T.stg_lineitem(lineitem).collect()[0]
    assert row.order_line_id == "1-1"
    assert row.net_revenue == Decimal("95.00")
    assert row.net_revenue_with_tax == Decimal("102.60")
    assert row.days_ship_to_receipt == 6
    assert row.is_late_delivery is True
    assert row.days_late == 2
    assert row.ship_mode == "AIR"
    assert row.return_status == "Not yet received"


def test_stg_lineitem_columns_match_metadata(lineitem):
    assert T.stg_lineitem(lineitem).columns == _documented("stg_lineitem")


def test_stg_orders_priority(spark):
    orders = spark.createDataFrame(
        [(1, 7, "F", Decimal("10.00"), dt.date(1995, 3, 1), "4-NOT SPECIFIED", "Clerk#1 ", 0, "c")],
        "o_orderkey BIGINT, o_custkey BIGINT, o_orderstatus STRING, o_totalprice DECIMAL(18,2), "
        "o_orderdate DATE, o_orderpriority STRING, o_clerk STRING, o_shippriority INT, o_comment STRING",
    )
    out = T.stg_orders(orders)
    row = out.collect()[0]
    assert (row.order_priority_code, row.order_priority, row.order_status) == (4, "Not Specified", "Fulfilled")
    assert out.columns == _documented("stg_orders")


def test_dim_date(spark):
    df = T.dim_date(spark, dt.date(1995, 1, 1), dt.date(1995, 1, 31))
    assert df.count() == 31
    sunday = df.where("date_day = '1995-01-01'").collect()[0]
    assert (sunday.day_of_week_number, sunday.day_name, sunday.is_weekend) == (7, "Sunday", True)
    assert sunday.year_month == "1995-01"
    assert df.columns == _documented("dim_date")


def test_fct_order_lines(spark, lineitem):
    lines = T.stg_lineitem(lineitem)
    orders = spark.createDataFrame(
        [(1, 7, "Open", dt.date(1994, 12, 20), "Urgent")],
        "order_id BIGINT, customer_id BIGINT, order_status STRING, order_date DATE, order_priority STRING",
    )
    partsupp = spark.createDataFrame(
        [(10, 20, Decimal("6.00"))], "part_id BIGINT, supplier_id BIGINT, supply_cost DECIMAL(12,2)"
    )
    fct = T.fct_order_lines(lines, orders, partsupp)
    row = fct.collect()[0]
    assert row.discount_amount == Decimal("5.00")
    assert row.supply_cost_total == Decimal("60.00")
    assert row.gross_margin == Decimal("35.00")
    assert fct.columns == _documented("fct_order_lines")
