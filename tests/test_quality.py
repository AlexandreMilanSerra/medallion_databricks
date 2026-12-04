import pytest

from medallion.params import identifier
from medallion.quality import (
    accepted_values,
    custom,
    not_null,
    relationships,
    unique,
    unique_combination,
)


def test_check_names_are_stable():
    assert unique("order_id").name == "unique__order_id"
    assert unique_combination(["part_id", "supplier_id"]).name == ("unique_combination__part_id__supplier_id")
    assert custom("assert_lineitem_reconciles", "SELECT 1").name == "assert_lineitem_reconciles"


def test_relationships_sql_resolves_parent_in_run_catalog():
    sql = relationships("customer_id", "gold.dim_customer", "customer_id").failing_rows_sql(
        "tpch_ci.gold.fct_order_lines", "tpch_ci"
    )
    assert "LEFT ANTI JOIN tpch_ci.gold.dim_customer" in sql


def test_accepted_values_sql_lists_values():
    sql = accepted_values("line_status", ["Open", "Fulfilled"]).failing_rows_sql("t", "c")
    assert "NOT IN ('Open', 'Fulfilled')" in sql


def test_custom_sql_formats_catalog():
    sql = custom("x", "SELECT * FROM {catalog}.silver.t").failing_rows_sql("t", "tpch_dev")
    assert sql == "SELECT * FROM tpch_dev.silver.t"


def test_not_null_sql():
    assert not_null("a").failing_rows_sql("t", "c") == "SELECT * FROM t WHERE `a` IS NULL"


@pytest.mark.parametrize("bad", ["tpch; DROP", "a-b", "", "x y"])
def test_identifier_rejects_unsafe_names(bad):
    with pytest.raises(ValueError):
        identifier(bad)


def test_checks_find_failures_on_spark(spark):
    df = spark.createDataFrame([(1, "Open"), (1, "Bad"), (None, "Open")], "id INT, status STRING")
    df.createOrReplaceTempView("t")
    assert spark.sql(unique("id").failing_rows_sql("t", "c")).count() == 1
    assert spark.sql(not_null("id").failing_rows_sql("t", "c")).count() == 1
    assert spark.sql(accepted_values("status", ["Open"]).failing_rows_sql("t", "c")).count() == 1
