# Databricks notebook source
# MAGIC %md
# MAGIC # dim_date
# MAGIC Gold: calendar dimension, one row per day from 1992-01-01 to 1998-12-31 (the TPC-H date range).

# COMMAND ----------

import os
import sys

# Make the shared package in src/ importable (the notebook runs from its own folder)
sys.path.append(os.path.abspath("../../src"))

from medallion.params import get_param, identifier
from medallion.transforms import dim_date
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))

# COMMAND ----------

import datetime as dt

df = dim_date(spark, dt.date(1992, 1, 1), dt.date(1998, 12, 31))
write_table(df, "dim_date", catalog)
