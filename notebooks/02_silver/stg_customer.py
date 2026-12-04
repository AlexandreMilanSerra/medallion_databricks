# Databricks notebook source
# MAGIC %md
# MAGIC # stg_customer
# MAGIC Silver: cleaned customers. `address` and `phone` are PII and get the `governance.mask_pii` column mask.

# COMMAND ----------

import os
import sys

# Make the shared package in src/ importable (the notebook runs from its own folder)
sys.path.append(os.path.abspath("../../src"))

from medallion.params import get_param, identifier
from medallion.transforms import stg_customer
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))

# COMMAND ----------

df = stg_customer(spark.table(f"{catalog}.bronze.brz_customer"))
write_table(df, "stg_customer", catalog)
