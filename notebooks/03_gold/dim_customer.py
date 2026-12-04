# Databricks notebook source
# MAGIC %md
# MAGIC # dim_customer
# MAGIC Gold: customer dimension with nation and region folded in.

# COMMAND ----------

import os
import sys

# Make the shared package in src/ importable (the notebook runs from its own folder)
sys.path.append(os.path.abspath("../../src"))

from medallion.params import get_param, identifier
from medallion.transforms import dim_customer
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))

# COMMAND ----------

df = dim_customer(
    spark.table(f"{catalog}.silver.stg_customer"),
    spark.table(f"{catalog}.silver.stg_geography"),
)
write_table(df, "dim_customer", catalog)
