# Databricks notebook source
# MAGIC %md
# MAGIC # Metric view `semantic.mv_sales_fulfilment`
# MAGIC Creates the Unity Catalog metric view from `semantic/mv_sales_fulfilment.yaml`.
# MAGIC Query it with `MEASURE()`, for example:
# MAGIC ```sql
# MAGIC SELECT customer_region, MEASURE(total_revenue)
# MAGIC FROM tpch_dev.semantic.mv_sales_fulfilment
# MAGIC GROUP BY ALL
# MAGIC ```
# MAGIC A Genie space or an AI/BI dashboard can use the view directly.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../../src"))

from medallion.governance import sql_string
from medallion.params import get_param, identifier

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))

# COMMAND ----------

with open(os.path.abspath("../../semantic/mv_sales_fulfilment.yaml")) as f:
    definition = f.read().replace("{catalog}", catalog)

view = f"{catalog}.semantic.mv_sales_fulfilment"
spark.sql(f"CREATE OR REPLACE VIEW {view}\nWITH METRICS\nLANGUAGE YAML\nAS $$\n{definition}\n$$")

tags = {"layer": "semantic", "domain": "sales", "owner": "data_engineering", "certified": "true"}
tag_list = ", ".join(f"{sql_string(k)} = {sql_string(v)}" for k, v in tags.items())
spark.sql(f"ALTER VIEW {view} SET TAGS ({tag_list})")

# Smoke test: the view must answer a query
display(spark.sql(f"SELECT customer_region, MEASURE(total_revenue) AS total_revenue FROM {view} GROUP BY ALL"))
