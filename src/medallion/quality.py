"""Declarative data-quality checks, in the spirit of dbt tests.

Each check compiles to a SQL query that returns the *failing* rows. A check passes
when the query returns nothing. Failing rows are stored in
``<catalog>.dq_failures.<table>__<check>`` and every result is appended to
``<catalog>.dq_failures.dq_results``, so failures can be investigated after the run.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession

    from medallion.metadata import Table


@dataclass(frozen=True)
class Check:
    kind: str  # unique | not_null | accepted_values | relationships | unique_combination | custom
    columns: tuple[str, ...] = ()
    values: tuple[str, ...] = ()
    to_table: str | None = None  # "<schema>.<table>", resolved against the run catalog
    to_column: str | None = None
    sql: str | None = None  # custom checks only; may use {catalog}
    label: str | None = None  # custom checks only

    @property
    def name(self) -> str:
        if self.kind == "custom":
            return self.label or "custom"
        return f"{self.kind}__{'__'.join(self.columns)}"

    def failing_rows_sql(self, table_fqn: str, catalog: str) -> str:
        cols = ", ".join(f"`{c}`" for c in self.columns)
        first = f"`{self.columns[0]}`" if self.columns else None

        if self.kind == "unique":
            return (
                f"SELECT {first}, COUNT(*) AS n_rows FROM {table_fqn} "
                f"WHERE {first} IS NOT NULL GROUP BY {first} HAVING COUNT(*) > 1"
            )
        if self.kind == "not_null":
            return f"SELECT * FROM {table_fqn} WHERE {first} IS NULL"
        if self.kind == "accepted_values":
            allowed = ", ".join("'" + v.replace("'", "\\'") + "'" for v in self.values)
            return (
                f"SELECT {first}, COUNT(*) AS n_rows FROM {table_fqn} "
                f"WHERE {first} IS NOT NULL AND {first} NOT IN ({allowed}) GROUP BY {first}"
            )
        if self.kind == "relationships":
            parent = f"{catalog}.{self.to_table}"
            return (
                f"SELECT child.{first}, COUNT(*) AS n_rows FROM {table_fqn} AS child "
                f"LEFT ANTI JOIN {parent} AS parent ON child.{first} = parent.`{self.to_column}` "
                f"WHERE child.{first} IS NOT NULL GROUP BY child.{first}"
            )
        if self.kind == "unique_combination":
            return f"SELECT {cols}, COUNT(*) AS n_rows FROM {table_fqn} GROUP BY {cols} HAVING COUNT(*) > 1"
        if self.kind == "custom":
            return self.sql.format(catalog=catalog)
        raise ValueError(f"Unknown check kind: {self.kind}")


# Constructors, so the metadata reads like a dbt schema.yml
def unique(column: str) -> Check:
    return Check("unique", (column,))


def not_null(column: str) -> Check:
    return Check("not_null", (column,))


def accepted_values(column: str, values: list[str] | tuple[str, ...]) -> Check:
    return Check("accepted_values", (column,), values=tuple(values))


def relationships(column: str, to_table: str, to_column: str) -> Check:
    return Check("relationships", (column,), to_table=to_table, to_column=to_column)


def unique_combination(columns: list[str] | tuple[str, ...]) -> Check:
    return Check("unique_combination", tuple(columns))


def custom(label: str, sql: str) -> Check:
    return Check("custom", sql=sql, label=label)


# --------------------------------------------------------------------------- #
# Runner
# --------------------------------------------------------------------------- #

RESULTS_TABLE = "dq_results"


def run_checks(spark: SparkSession, catalog: str, tables: list[Table], run_id: str) -> list[dict]:
    """Run every check of ``tables``, store failing rows and log the results.

    Returns one dict per check. The caller decides whether to fail the task.
    """
    results = []
    checked_at = dt.datetime.now(dt.UTC)
    for table in tables:
        table_fqn = table.fqn(catalog)
        for check in table.checks:
            failures_fqn = f"{catalog}.dq_failures.{table.name}__{check.name}"
            failing = spark.sql(check.failing_rows_sql(table_fqn, catalog))
            n_failures = failing.count()
            if n_failures:
                (
                    failing.write.format("delta")
                    .mode("overwrite")
                    .option("overwriteSchema", "true")
                    .saveAsTable(failures_fqn)
                )
            else:
                # Remove failures from an earlier run so the schema only shows current problems
                spark.sql(f"DROP TABLE IF EXISTS {failures_fqn}")
            results.append(
                {
                    "run_id": run_id,
                    "checked_at": checked_at,
                    "layer": table.layer,
                    "table_name": table.name,
                    "check_name": check.name,
                    "check_kind": check.kind,
                    "failing_rows": n_failures,
                    "status": "fail" if n_failures else "pass",
                    "failures_table": failures_fqn if n_failures else None,
                }
            )

    if results:
        fields = list(results[0])
        schema = (
            "run_id STRING, checked_at TIMESTAMP, layer STRING, table_name STRING, "
            "check_name STRING, check_kind STRING, failing_rows BIGINT, status STRING, "
            "failures_table STRING"
        )
        rows = [tuple(r[f] for f in fields) for r in results]
        (
            spark.createDataFrame(rows, schema)
            .write.format("delta")
            .mode("append")
            .saveAsTable(f"{catalog}.dq_failures.{RESULTS_TABLE}")
        )
    return results
