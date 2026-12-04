# Databricks notebook source
# MAGIC %md
# MAGIC # stg_partsupp
# MAGIC Silver: part and supplier pairs with supply cost.

# COMMAND ----------

import os
import sys

# Make the shared package in src/ importable (the notebook runs from its own folder)
sys.path.append(os.path.abspath("../../src"))

from medallion.params import get_param, identifier
from medallion.transforms import stg_partsupp
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))

# COMMAND ----------

df = stg_partsupp(spark.table(f"{catalog}.bronze.brz_partsupp"))
write_table(df, "stg_partsupp", catalog)
