# Databricks notebook source
# MAGIC %md
# MAGIC # stg_lineitem + rej_lineitem
# MAGIC Silver: valid order lines go to `stg_lineitem`, rows that break a rule go to the
# MAGIC `rej_lineitem` quarantine with the reason. The rules live in `medallion.rules`;
# MAGIC the discount limit comes from the `max_discount` job parameter (default 0.10).

# COMMAND ----------

import os
import sys

# Make the shared package in src/ importable (the notebook runs from its own folder)
sys.path.append(os.path.abspath("../../src"))

from medallion.params import get_param, identifier
from medallion.transforms import rej_lineitem, stg_lineitem
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))
max_discount = get_param(dbutils, "max_discount", "0.10")

# COMMAND ----------

brz_lineitem = spark.table(f"{catalog}.bronze.brz_lineitem")

write_table(stg_lineitem(brz_lineitem, max_discount), "stg_lineitem", catalog)
write_table(rej_lineitem(brz_lineitem, max_discount), "rej_lineitem", catalog)

rejected = spark.table(f"{catalog}.silver.rej_lineitem").count()
print(f"max_discount={max_discount}: {rejected} order lines quarantined")
