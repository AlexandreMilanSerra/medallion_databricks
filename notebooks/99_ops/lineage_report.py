# Databricks notebook source
# MAGIC %md
# MAGIC # Lineage report
# MAGIC Unity Catalog records table and column lineage automatically for every notebook
# MAGIC that reads and writes tables **by name** (`spark.table`, `saveAsTable`). Nothing has
# MAGIC to be configured in the pipeline; this notebook only reads what UC captured.
# MAGIC
# MAGIC - **UI:** Catalog Explorer → any table → **Lineage** tab → *See lineage graph*.
# MAGIC - **System tables:** `system.access.table_lineage` and `system.access.column_lineage`.
# MAGIC   They must be enabled by an account admin, and rows can take a while to appear.
# MAGIC
# MAGIC Not part of the scheduled job.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../../src"))

from medallion.params import get_param, identifier

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))
days = int(get_param(dbutils, "days", "7"))

# COMMAND ----------

# MAGIC %md ## Table-level lineage (source table → target table)

# COMMAND ----------

display(
    spark.sql(f"""
    SELECT DISTINCT
      source_table_full_name,
      target_table_full_name,
      entity_type,
      entity_id
    FROM system.access.table_lineage
    WHERE target_table_catalog = '{catalog}'
      AND source_table_full_name IS NOT NULL
      AND event_date >= current_date() - INTERVAL {days} DAYS
    ORDER BY target_table_full_name, source_table_full_name
    """)
)

# COMMAND ----------

# MAGIC %md ## Column-level lineage into Gold

# COMMAND ----------

display(
    spark.sql(f"""
    SELECT DISTINCT
      target_table_name,
      target_column_name,
      source_table_full_name,
      source_column_name
    FROM system.access.column_lineage
    WHERE target_table_catalog = '{catalog}'
      AND target_table_schema = 'gold'
      AND event_date >= current_date() - INTERVAL {days} DAYS
    ORDER BY target_table_name, target_column_name
    """)
)
