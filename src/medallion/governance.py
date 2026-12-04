"""Unity Catalog governance: comments, tags and column masks.

These statements are idempotent, so they run after every write. That keeps the
catalog in step with ``metadata.py`` even when a table is fully replaced.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from medallion import SCHEMAS

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession

    from medallion.metadata import Table

log = logging.getLogger(__name__)

MASK_FUNCTION = "governance.mask_pii"
MASKED_VALUE = "*** MASKED ***"


def sql_string(value: str) -> str:
    """Quote a Python string as a SQL string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def create_schemas(spark: SparkSession, catalog: str) -> None:
    for schema, comment in SCHEMAS.items():
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT {sql_string(comment)}")


def mask_function_sql(catalog: str, pii_reader_group: str) -> str:
    return f"""
CREATE OR REPLACE FUNCTION {catalog}.{MASK_FUNCTION}(value STRING)
RETURNS STRING
COMMENT 'Column mask for PII. Members of {pii_reader_group} see the real value.'
RETURN CASE
  WHEN is_account_group_member({sql_string(pii_reader_group)}) THEN value
  ELSE {sql_string(MASKED_VALUE)}
END
"""


def governance_statements(table: Table, catalog: str, existing_columns: list[str]) -> list[str]:
    """Build the SQL that documents, tags and masks one table."""
    fqn = table.fqn(catalog)
    existing = {c.lower() for c in existing_columns}
    statements = [f"COMMENT ON TABLE {fqn} IS {sql_string(table.description)}"]

    tags = ", ".join(f"{sql_string(k)} = {sql_string(v)}" for k, v in table.tags.items())
    statements.append(f"ALTER TABLE {fqn} SET TAGS ({tags})")

    for col in table.columns:
        if col.name.lower() not in existing:
            log.warning("Column %s is documented but not in %s, skipped", col.name, fqn)
            continue
        statements.append(f"ALTER TABLE {fqn} ALTER COLUMN `{col.name}` COMMENT {sql_string(col.description)}")
        if col.pii:
            statements.append(f"ALTER TABLE {fqn} ALTER COLUMN `{col.name}` SET TAGS ('pii' = 'true')")
            if table.masks_pii:
                statements.append(f"ALTER TABLE {fqn} ALTER COLUMN `{col.name}` SET MASK {catalog}.{MASK_FUNCTION}")
    return statements


def apply_governance(spark: SparkSession, table: Table, catalog: str) -> None:
    existing = spark.table(table.fqn(catalog)).columns
    for statement in governance_statements(table, catalog, existing):
        spark.sql(statement)
