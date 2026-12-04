"""Write a DataFrame as a managed Delta table and govern it."""

from __future__ import annotations

from typing import TYPE_CHECKING

from medallion.governance import apply_governance
from medallion.metadata import get_table

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame


def write_table(df: DataFrame, table_name: str, catalog: str, mode: str = "overwrite") -> str:
    """Write ``df`` to ``table_name``, then apply comments, tags and masks.

    By default the table is fully rebuilt, so re-running gives the same data. Delta
    keeps each overwrite as a new version, so ``DESCRIBE HISTORY`` and time travel
    still show earlier runs. ``mode="append"`` is for run logs such as model metrics.
    Always writing by table name (never by path) is what lets Unity Catalog record
    lineage.
    """
    if mode not in ("overwrite", "append"):
        raise ValueError(f"mode must be overwrite or append, got {mode!r}")
    table = get_table(table_name)
    fqn = table.fqn(catalog)
    writer = df.write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.saveAsTable(fqn)
    apply_governance(df.sparkSession, table, catalog)
    return fqn
