"""Unsupervised anomaly detectors with one interface.

Every detector has ``fit(X)`` and ``score(X)``, where ``X`` is a pandas DataFrame of
the model features and a higher score means more anomalous. They are trained on real
order lines only, which we assume are (almost all) normal.

- ``RobustZScore``: per-feature distance from the median in MAD units; the score is
  the largest one. No model, fully explainable, the baseline to beat.
- ``IsolationForestDetector``: random trees isolate rare points in few splits.
  Scales well and catches combinations of features.
- ``LocalOutlierFactorDetector``: compares each point's local density with its
  neighbours'. Good for local outliers, but memory grows with the training set, so
  it is trained on a subsample.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.neighbors import LocalOutlierFactor
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import RobustScaler

MAD_TO_SIGMA = 1.4826  # makes the MAD comparable to a standard deviation for normal data
Z_CAP = 1e6


class RobustZScore:
    name = "robust_zscore"

    def fit(self, X: pd.DataFrame) -> RobustZScore:
        self.median_ = X.median()
        mad = (X - self.median_).abs().median() * MAD_TO_SIGMA
        # A constant feature (MAD = 0) would divide by zero. Use a small floor relative to
        # the median, so any real deviation from the constant still stands out.
        floor = np.maximum(self.median_.abs() * 1e-3, 1e-9)
        self.scale_ = mad.where(mad > 0, floor)
        return self

    def zscores(self, X: pd.DataFrame) -> pd.DataFrame:
        return ((X - self.median_) / self.scale_).abs().clip(upper=Z_CAP)

    def score(self, X: pd.DataFrame) -> np.ndarray:
        return self.zscores(X).max(axis=1).to_numpy()

    def top_feature(self, X: pd.DataFrame) -> pd.Series:
        """The feature that deviates most, used as the reason shown to reviewers."""
        return self.zscores(X).idxmax(axis=1)

    @property
    def params(self) -> dict:
        return {}


class IsolationForestDetector:
    name = "isolation_forest"

    def __init__(self, n_estimators: int = 200, max_samples: int = 256, random_state: int = 42):
        self._params = {"n_estimators": n_estimators, "max_samples": max_samples, "random_state": random_state}
        self.pipeline = make_pipeline(RobustScaler(), IsolationForest(**self._params, n_jobs=-1))

    def fit(self, X: pd.DataFrame) -> IsolationForestDetector:
        self.pipeline.fit(X.to_numpy())
        return self

    def score(self, X: pd.DataFrame) -> np.ndarray:
        # score_samples is higher for normal points, so flip the sign
        return -self.pipeline.score_samples(X.to_numpy())

    @property
    def params(self) -> dict:
        return dict(self._params)


class LocalOutlierFactorDetector:
    name = "local_outlier_factor"

    def __init__(self, n_neighbors: int = 35, max_train_rows: int = 20_000, random_state: int = 42):
        self._params = {"n_neighbors": n_neighbors, "max_train_rows": max_train_rows, "random_state": random_state}
        self.pipeline = make_pipeline(RobustScaler(), LocalOutlierFactor(n_neighbors=n_neighbors, novelty=True))

    def fit(self, X: pd.DataFrame) -> LocalOutlierFactorDetector:
        if len(X) > self._params["max_train_rows"]:
            X = X.sample(self._params["max_train_rows"], random_state=self._params["random_state"])
        self.pipeline.fit(X.to_numpy())
        return self

    def score(self, X: pd.DataFrame) -> np.ndarray:
        return -self.pipeline.score_samples(X.to_numpy())

    @property
    def params(self) -> dict:
        return dict(self._params)


def make_detectors(seed: int = 42) -> list:
    return [
        RobustZScore(),
        IsolationForestDetector(random_state=seed),
        LocalOutlierFactorDetector(random_state=seed),
    ]
