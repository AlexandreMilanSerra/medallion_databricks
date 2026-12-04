"""Transaction anomaly detection on order lines.

- ``features``: order-line features computed from the Gold star schema (Spark).
- ``injection``: labelled synthetic anomalies for evaluation (Spark).
- ``detectors``: robust z-score, Isolation Forest and Local Outlier Factor (pandas).
- ``evaluation``: precision, recall and ranking metrics against the injected labels.
- ``model``: the MLflow pyfunc wrapper that is registered in Unity Catalog.
"""

MODEL_NAME = "order_line_anomaly_detector"
CHAMPION_ALIAS = "champion"


def registered_model_name(catalog: str) -> str:
    return f"{catalog}.ml.{MODEL_NAME}"
