# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze copy
# MAGIC Copies one `samples.tpch` table into `bronze.brz_<table>` and adds `_loaded_at` and
# MAGIC `_source`. The job runs this notebook once per source table with a `for_each` task.

# COMMAND ----------

import os
import sys

# Make the shared package in src/ importable (the notebook runs from its own folder)
sys.path.append(os.path.abspath("../../src"))

from medallion.params import get_param, identifier
from medallion.transforms import bronze_copy
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))
source_table = get_param(dbutils, "source_table", "customer")

from medallion import SOURCE_CATALOG, SOURCE_SCHEMA, SOURCE_TABLES

if source_table not in SOURCE_TABLES:
    raise ValueError(f"Unknown source table {source_table!r}, expected one of {SOURCE_TABLES}")

# COMMAND ----------

source_name = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{source_table}"
df = bronze_copy(spark.table(source_name), source_name)
write_table(df, f"brz_{source_table}", catalog)
