# Databricks notebook source
# MAGIC %md
# MAGIC # stg_orders
# MAGIC Silver: cleaned orders with readable status and priority labels.

# COMMAND ----------

import os
import sys

# Make the shared package in src/ importable (the notebook runs from its own folder)
sys.path.append(os.path.abspath("../../src"))

from medallion.params import get_param, identifier
from medallion.transforms import stg_orders
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))

# COMMAND ----------

df = stg_orders(spark.table(f"{catalog}.bronze.brz_orders"))
write_table(df, "stg_orders", catalog)
