# Databricks notebook source
# MAGIC %md
# MAGIC # Train, evaluate and register the anomaly detector
# MAGIC - Trains three detectors on a sample of **real** order lines (not in the evaluation set):
# MAGIC   robust z-score, Isolation Forest and Local Outlier Factor.
# MAGIC - Sets each detector's alert threshold so that `alert_rate` of normal lines are flagged
# MAGIC   (the review budget).
# MAGIC - Evaluates each one on the labelled `ml.anomaly_eval_set` and logs parameters, metrics
# MAGIC   and the model to MLflow (one parent run, one child run per detector).
# MAGIC - Registers the detector with the best **average precision** in Unity Catalog as
# MAGIC   `<catalog>.ml.order_line_anomaly_detector` and points the `champion` alias at it, but
# MAGIC   only if it reaches `min_average_precision`. Otherwise the task fails and the current
# MAGIC   champion stays in place.

# COMMAND ----------

# MAGIC %pip install -q "scikit-learn>=1.4,<1.7" "mlflow>=2.16"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../../src"))

import datetime as dt

import mlflow
import numpy as np
import pandas as pd
import sklearn
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient

from medallion.ml import CHAMPION_ALIAS, registered_model_name
from medallion.ml.detectors import RobustZScore, make_detectors
from medallion.ml.evaluation import alert_threshold, evaluate, recall_by_type
from medallion.ml.features import FEATURES
from medallion.ml.model import AnomalyModel
from medallion.params import get_param, identifier
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))
alert_rate = float(get_param(dbutils, "alert_rate", "0.005"))
min_average_precision = float(get_param(dbutils, "min_average_precision", "0.5"))
train_sample_size = int(get_param(dbutils, "train_sample_size", "200000"))
seed = int(get_param(dbutils, "seed", "42"))
job_run_id = get_param(dbutils, "run_id", "interactive")
experiment_path = get_param(dbutils, "experiment_path", "") or f"/Shared/tpch_medallion_anomaly_detection_{catalog}"

model_name = registered_model_name(catalog)
code_path = os.path.abspath("../../src/medallion")

mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment(experiment_path)

# COMMAND ----------

# MAGIC %md ## Data

# COMMAND ----------

features = spark.table(f"{catalog}.ml.order_line_features")
eval_set = spark.table(f"{catalog}.ml.anomaly_eval_set")

# Train only on real lines that are not in the evaluation set
train_sdf = features.join(eval_set.select("order_line_id"), "order_line_id", "left_anti")
fraction = min(1.0, train_sample_size / train_sdf.count())
train = train_sdf.sample(fraction=fraction, seed=seed).limit(train_sample_size).toPandas()
evaluation = eval_set.toPandas()

X_train = train[list(FEATURES)].astype(float)
X_eval = evaluation[list(FEATURES)].astype(float)
y_eval = evaluation["is_injected"].astype(bool).to_numpy()
print(f"train rows: {len(X_train)}, eval rows: {len(X_eval)}, injected: {int(y_eval.sum())}")

# The robust z-scores also explain every detector's alerts (top_feature)
explainer = RobustZScore().fit(X_train)

# COMMAND ----------

# MAGIC %md ## Train and evaluate every detector

# COMMAND ----------

pip_requirements = [
    f"mlflow=={mlflow.__version__}",
    f"scikit-learn=={sklearn.__version__}",
    f"pandas=={pd.__version__}",
    f"numpy=={np.__version__}",
]
signature_sample = X_train.head(100)
results = []

with mlflow.start_run(run_name=f"train_{job_run_id}") as parent:
    mlflow.log_params(
        {
            "catalog": catalog,
            "alert_rate": alert_rate,
            "min_average_precision": min_average_precision,
            "train_rows": len(X_train),
            "eval_rows": len(X_eval),
            "features": ",".join(FEATURES),
            "job_run_id": job_run_id,
        }
    )
    for detector in make_detectors(seed):
        with mlflow.start_run(run_name=detector.name, nested=True) as run:
            detector.fit(X_train)
            threshold = alert_threshold(detector.score(X_train), alert_rate)
            eval_scores = detector.score(X_eval)
            metrics = evaluate(y_eval, eval_scores, threshold)
            metrics |= recall_by_type(evaluation["anomaly_type"], eval_scores, threshold)

            model = AnomalyModel(detector, explainer, FEATURES, threshold)
            mlflow.log_params({"detector": detector.name, "alert_threshold": threshold, **detector.params})
            mlflow.log_metrics(metrics)
            info = mlflow.pyfunc.log_model(
                artifact_path="model",
                python_model=model,
                code_paths=[code_path],
                signature=infer_signature(signature_sample, model.predict(None, signature_sample)),
                input_example=signature_sample.head(5),
                pip_requirements=pip_requirements,
            )
            results.append(
                {
                    "detector": detector.name,
                    "mlflow_run_id": run.info.run_id,
                    "model_uri": info.model_uri,
                    "threshold": threshold,
                    "metrics": metrics,
                    "scores": eval_scores,
                }
            )

    champion = max(results, key=lambda r: r["metrics"]["average_precision"])
    mlflow.log_params({"champion": champion["detector"]})
    mlflow.log_metric("champion_average_precision", champion["metrics"]["average_precision"])

summary = pd.DataFrame([{"detector": r["detector"], **r["metrics"]} for r in results])
display(summary)

# COMMAND ----------

# MAGIC %md ## Save evaluation results to Unity Catalog

# COMMAND ----------

trained_at = dt.datetime.now(dt.UTC)

eval_scores_pdf = pd.concat(
    [
        pd.DataFrame(
            {
                "order_line_id": evaluation["order_line_id"],
                "is_injected": evaluation["is_injected"].astype(bool),
                "anomaly_type": evaluation["anomaly_type"]
                .astype(object)
                .where(evaluation["anomaly_type"].notna(), None),
                "detector": r["detector"],
                "anomaly_score": r["scores"].astype(float),
                "is_flagged": r["scores"] >= r["threshold"],
            }
        )
        for r in results
    ],
    ignore_index=True,
)
write_table(
    spark.createDataFrame(
        eval_scores_pdf,
        "order_line_id STRING, is_injected BOOLEAN, anomaly_type STRING, detector STRING, "
        "anomaly_score DOUBLE, is_flagged BOOLEAN",
    ),
    "anomaly_eval_scores",
    catalog,
)

metric_rows = [
    (job_run_id, trained_at, r["detector"], r["mlflow_run_id"], name, float(value), r is champion)
    for r in results
    for name, value in r["metrics"].items()
]
write_table(
    spark.createDataFrame(
        metric_rows,
        "job_run_id STRING, trained_at TIMESTAMP, detector STRING, mlflow_run_id STRING, "
        "metric STRING, value DOUBLE, is_champion BOOLEAN",
    ),
    "anomaly_model_metrics",
    catalog,
    mode="append",
)

# COMMAND ----------

# MAGIC %md ## Quality gate and registration

# COMMAND ----------

best_ap = champion["metrics"]["average_precision"]
if best_ap < min_average_precision:
    raise AssertionError(
        f"Best detector {champion['detector']} has average precision {best_ap:.3f}, below "
        f"min_average_precision={min_average_precision}. The champion alias was not moved."
    )

version = mlflow.register_model(champion["model_uri"], model_name)
client = MlflowClient()
client.set_registered_model_alias(model_name, CHAMPION_ALIAS, version.version)
client.set_model_version_tag(model_name, version.version, "detector", champion["detector"])
client.set_model_version_tag(model_name, version.version, "average_precision", f"{best_ap:.4f}")
client.set_model_version_tag(model_name, version.version, "job_run_id", job_run_id)
print(f"Registered {model_name} version {version.version} ({champion['detector']}) as @{CHAMPION_ALIAS}")
