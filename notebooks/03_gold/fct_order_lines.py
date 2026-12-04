# Databricks notebook source
# MAGIC %md
# MAGIC # fct_order_lines
# MAGIC Gold: fact table at order-line grain with revenue, discount, margin proxy and delivery performance.

# COMMAND ----------

import os
import sys

# Make the shared package in src/ importable (the notebook runs from its own folder)
sys.path.append(os.path.abspath("../../src"))

from medallion.params import get_param, identifier
from medallion.transforms import fct_order_lines
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))

# COMMAND ----------

df = fct_order_lines(
    spark.table(f"{catalog}.silver.stg_lineitem"),
    spark.table(f"{catalog}.silver.stg_orders"),
    spark.table(f"{catalog}.silver.stg_partsupp"),
)
write_table(df, "fct_order_lines", catalog)
