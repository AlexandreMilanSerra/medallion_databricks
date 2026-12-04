"""MLflow pyfunc wrapper registered in Unity Catalog.

Whichever detector wins, the registered model has the same contract:

- input: a DataFrame with the columns in ``features.FEATURES`` (doubles);
- output: ``anomaly_score`` (higher is more unusual), ``is_anomaly`` (score at or
  above the alert threshold) and ``top_feature`` (the feature that deviates most from
  normal, from the robust z-scores, as the reason shown to reviewers).

So the scoring task never changes when the champion changes.
"""

from __future__ import annotations

import mlflow
import pandas as pd

from medallion.ml.detectors import RobustZScore


class AnomalyModel(mlflow.pyfunc.PythonModel):
    def __init__(self, detector, explainer: RobustZScore, features: tuple[str, ...], threshold: float):
        self.detector = detector
        self.explainer = explainer
        self.features = list(features)
        self.threshold = float(threshold)

    def predict(self, context, model_input: pd.DataFrame, params=None) -> pd.DataFrame:
        X = model_input[self.features].astype(float)
        scores = self.detector.score(X)
        return pd.DataFrame(
            {
                "anomaly_score": scores.astype(float),
                "is_anomaly": scores >= self.threshold,
                "top_feature": self.explainer.top_feature(X).astype(str).to_numpy(),
            }
        )
