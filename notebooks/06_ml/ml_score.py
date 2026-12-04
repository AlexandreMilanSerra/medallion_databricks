# Databricks notebook source
# MAGIC %md
# MAGIC # Score every order line with the champion model
# MAGIC Loads `<catalog>.ml.order_line_anomaly_detector@champion` from Unity Catalog, scores all
# MAGIC rows of `ml.order_line_features` in parallel with an MLflow Spark UDF, and writes
# MAGIC `ml.order_line_anomaly_scores`. The view `ml.v_anomaly_review` lists the flagged lines with
# MAGIC their business context: the review queue for finance or audit.

# COMMAND ----------

# MAGIC %pip install -q "scikit-learn>=1.4,<1.7" "mlflow>=2.16"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../../src"))

import mlflow
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType

from medallion.governance import sql_string
from medallion.ml import CHAMPION_ALIAS, registered_model_name
from medallion.ml.features import FEATURES
from medallion.params import get_param, identifier
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))
model_name = registered_model_name(catalog)

mlflow.set_registry_uri("databricks-uc")

# COMMAND ----------

version = MlflowClient().get_model_version_by_alias(model_name, CHAMPION_ALIAS)
model_uri = f"models:/{model_name}@{CHAMPION_ALIAS}"
print(f"Scoring with {model_name} version {version.version}")

result_type = StructType(
    [
        StructField("anomaly_score", DoubleType()),
        StructField("is_anomaly", BooleanType()),
        StructField("top_feature", StringType()),
    ]
)
predict = mlflow.pyfunc.spark_udf(spark, model_uri, result_type=result_type, env_manager="local")

scored = (
    spark.table(f"{catalog}.ml.order_line_features")
    .withColumn("prediction", predict(F.struct(*FEATURES)))
    .select(
        "order_line_id",
        "prediction.anomaly_score",
        "prediction.is_anomaly",
        "prediction.top_feature",
        F.lit(model_name).alias("model_name"),
        F.lit(str(version.version)).alias("model_version"),
        F.current_timestamp().alias("scored_at"),
    )
)
write_table(scored, "order_line_anomaly_scores", catalog)

# COMMAND ----------

# MAGIC %md ## Review queue

# COMMAND ----------

review_view = f"{catalog}.ml.v_anomaly_review"
spark.sql(f"""
CREATE OR REPLACE VIEW {review_view}
COMMENT 'Order lines flagged by the champion anomaly model, with business context, most unusual first.'
AS
SELECT
  s.order_line_id,
  s.anomaly_score,
  s.top_feature,
  f.order_id,
  f.order_date,
  f.ship_date,
  c.customer_name,
  c.region_name   AS customer_region,
  sp.supplier_name,
  p.part_name,
  f.quantity,
  f.extended_price,
  f.discount_rate,
  f.net_revenue,
  f.gross_margin,
  s.model_version,
  s.scored_at
FROM {catalog}.ml.order_line_anomaly_scores s
JOIN {catalog}.gold.fct_order_lines f ON s.order_line_id = f.order_line_id
JOIN {catalog}.gold.dim_customer c    ON f.customer_id = c.customer_id
JOIN {catalog}.gold.dim_supplier sp   ON f.supplier_id = sp.supplier_id
JOIN {catalog}.gold.dim_part p        ON f.part_id = p.part_id
WHERE s.is_anomaly
""")
tags = {"layer": "ml", "domain": "sales", "owner": "data_engineering", "certified": "false"}
spark.sql(
    f"ALTER VIEW {review_view} SET TAGS ({', '.join(f'{sql_string(k)} = {sql_string(v)}' for k, v in tags.items())})"
)

display(spark.sql(f"SELECT * FROM {review_view} ORDER BY anomaly_score DESC LIMIT 20"))
