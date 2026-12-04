# Databricks notebook source
# MAGIC %md
# MAGIC # ML features and labelled evaluation set
# MAGIC 1. `ml.order_line_features`: model features for **every real order line**, computed
# MAGIC    from Gold. This is what the champion model scores.
# MAGIC 2. `ml.anomaly_eval_set`: a **sample** of real lines in which about `anomaly_rate` of the
# MAGIC    rows are perturbed into known anomalies (see `medallion.ml.injection`). The labels
# MAGIC    let us measure precision and recall. Gold is never modified.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../../src"))

from medallion.ml.features import order_line_base, order_line_features
from medallion.ml.injection import inject_anomalies
from medallion.params import get_param, identifier
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))
anomaly_rate = float(get_param(dbutils, "anomaly_rate", "0.01"))
eval_sample_size = int(get_param(dbutils, "eval_sample_size", "300000"))
seed = int(get_param(dbutils, "seed", "42"))

# COMMAND ----------

base = order_line_base(
    spark.table(f"{catalog}.gold.fct_order_lines"),
    spark.table(f"{catalog}.gold.dim_part"),
)
write_table(order_line_features(base), "order_line_features", catalog)

# COMMAND ----------

n_lines = spark.table(f"{catalog}.ml.order_line_features").count()
fraction = min(1.0, eval_sample_size / n_lines)
eval_base = base.sample(fraction=fraction, seed=seed)
injected = inject_anomalies(eval_base, anomaly_rate=anomaly_rate, seed=seed)
write_table(order_line_features(injected, keep=("is_injected", "anomaly_type")), "anomaly_eval_set", catalog)

display(spark.table(f"{catalog}.ml.anomaly_eval_set").groupBy("anomaly_type").count().orderBy("anomaly_type"))
