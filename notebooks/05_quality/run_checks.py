# Databricks notebook source
# MAGIC %md
# MAGIC # Data-quality checks
# MAGIC Runs every check declared in `medallion.metadata` for one layer. Failing rows go to
# MAGIC `dq_failures.<table>__<check>`, every result is appended to `dq_failures.dq_results`,
# MAGIC and the task fails if any check fails, so the job does not build the next layer on
# MAGIC bad data.

# COMMAND ----------

import os
import sys

import pandas as pd

sys.path.append(os.path.abspath("../../src"))

from medallion.metadata import tables_in_layer
from medallion.params import get_param, identifier
from medallion.quality import run_checks

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))
layer = identifier(get_param(dbutils, "layer", "silver"))
run_id = get_param(dbutils, "run_id", "interactive")

# COMMAND ----------

results = run_checks(spark, catalog, tables_in_layer(layer), run_id)
display(pd.DataFrame(results))

failed = [r for r in results if r["status"] == "fail"]
print(f"{len(results)} checks on layer {layer}, {len(failed)} failed")
if failed:
    lines = "\n".join(f"- {r['table_name']}.{r['check_name']}: {r['failing_rows']} rows" for r in failed)
    raise AssertionError(f"Data-quality checks failed on layer {layer}:\n{lines}")
