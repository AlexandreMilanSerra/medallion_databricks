"""Checks on the table registry that need no Spark."""

import pytest

from medallion.governance import governance_statements, mask_function_sql, sql_string
from medallion.metadata import TABLES, get_table, tables_in_layer


def test_every_column_and_table_is_described():
    for table in TABLES.values():
        assert table.description, table.name
        for col in table.columns:
            assert col.description.strip(), f"{table.name}.{col.name}"


def test_column_names_are_unique_per_table():
    for table in TABLES.values():
        names = [c.name for c in table.columns]
        assert len(names) == len(set(names)), table.name


def test_checks_only_reference_documented_columns():
    for table in TABLES.values():
        documented = {c.name for c in table.columns}
        for check in table.checks:
            if check.kind == "custom":
                continue
            missing = set(check.columns) - documented
            assert not missing, f"{table.name}.{check.name} uses undocumented {missing}"


def test_relationships_point_to_documented_columns():
    for table in TABLES.values():
        for check in table.checks:
            if check.kind != "relationships":
                continue
            _, parent_name = check.to_table.split(".")
            parent = get_table(parent_name)
            assert check.to_column in {c.name for c in parent.columns}


def test_layers_have_expected_tables():
    assert len(tables_in_layer("bronze")) == 8
    assert {t.name for t in tables_in_layer("gold")} == {
        "fct_order_lines",
        "dim_customer",
        "dim_supplier",
        "dim_part",
        "dim_date",
    }


@pytest.mark.parametrize("name", ["stg_customer", "stg_supplier"])
def test_pii_is_masked_in_silver(name):
    table = get_table(name)
    assert set(table.pii_columns) == {"address", "phone"}
    assert table.masks_pii


def test_pii_is_tagged_but_not_masked_in_bronze():
    table = get_table("brz_customer")
    assert set(table.pii_columns) == {"c_address", "c_phone"}
    assert not table.masks_pii


def test_gold_has_no_pii_and_is_certified():
    for table in tables_in_layer("gold"):
        assert not table.pii_columns, table.name
        assert table.tags["certified"] == "true"


def test_governance_statements_tag_and_mask_pii_columns():
    table = get_table("stg_customer")
    statements = governance_statements(table, "tpch_dev", [c.name for c in table.columns])
    joined = "\n".join(statements)
    assert "COMMENT ON TABLE tpch_dev.silver.stg_customer" in joined
    assert "SET TAGS ('layer' = 'silver'" in joined
    assert "ALTER COLUMN `address` SET MASK tpch_dev.governance.mask_pii" in joined
    assert "ALTER COLUMN `phone` SET TAGS ('pii' = 'true')" in joined
    assert "ALTER COLUMN `customer_id` SET MASK" not in joined


def test_governance_skips_columns_missing_from_the_table():
    table = get_table("stg_customer")
    statements = governance_statements(table, "tpch_dev", ["customer_id"])
    assert not any("`address`" in s for s in statements)


def test_sql_string_escapes_quotes():
    assert sql_string("it's") == "'it\\'s'"


def test_mask_function_uses_group():
    sql = mask_function_sql("tpch_dev", "data_engineers")
    assert "is_account_group_member('data_engineers')" in sql
    assert "tpch_dev.governance.mask_pii" in sql
