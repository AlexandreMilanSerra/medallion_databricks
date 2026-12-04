# Databricks notebook source
# MAGIC %md
# MAGIC # stg_geography
# MAGIC Silver: nation joined to its region. One row per nation.

# COMMAND ----------

import os
import sys

# Make the shared package in src/ importable (the notebook runs from its own folder)
sys.path.append(os.path.abspath("../../src"))

from medallion.params import get_param, identifier
from medallion.transforms import stg_geography
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))

# COMMAND ----------

df = stg_geography(
    spark.table(f"{catalog}.bronze.brz_nation"),
    spark.table(f"{catalog}.bronze.brz_region"),
)
write_table(df, "stg_geography", catalog)
