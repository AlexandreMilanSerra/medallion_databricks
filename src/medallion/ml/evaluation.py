"""Metrics for anomaly scores against the injected labels.

Two views of quality:

- **Ranking** (threshold-free): average precision (area under the precision-recall
  curve) and ROC AUC; precision in the top *k*, where *k* is the number of injected
  anomalies (with that *k*, precision and recall are the same number).
- **Operating point**: precision and recall at the alert threshold actually used in
  production (the score above which a line goes to the review queue).

Average precision is the headline metric. With ~1% positives, ROC AUC looks good
even for weak detectors, while a random detector's average precision equals the
anomaly rate.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, roc_auc_score


def alert_threshold(train_scores: np.ndarray, alert_rate: float) -> float:
    """Score above which a line is flagged, so that ``alert_rate`` of normal lines are."""
    if not 0 < alert_rate < 1:
        raise ValueError(f"alert_rate must be between 0 and 1, got {alert_rate}")
    return float(np.quantile(train_scores, 1 - alert_rate))


def evaluate(y_true: np.ndarray, scores: np.ndarray, threshold: float) -> dict[str, float]:
    y_true = np.asarray(y_true).astype(bool)
    scores = np.asarray(scores, dtype=float)
    n_pos = int(y_true.sum())
    if n_pos == 0 or n_pos == len(y_true):
        raise ValueError("Evaluation needs both injected and normal rows")

    top_k = np.argsort(-scores, kind="stable")[:n_pos]
    hits_at_k = int(y_true[top_k].sum())

    flagged = scores >= threshold
    true_flags = int((flagged & y_true).sum())
    n_flagged = int(flagged.sum())

    return {
        "average_precision": float(average_precision_score(y_true, scores)),
        "roc_auc": float(roc_auc_score(y_true, scores)),
        "precision_at_k": hits_at_k / n_pos,
        "precision_at_threshold": true_flags / n_flagged if n_flagged else 0.0,
        "recall_at_threshold": true_flags / n_pos,
        "flag_rate": n_flagged / len(y_true),
        "anomaly_rate": n_pos / len(y_true),
    }


def recall_by_type(anomaly_type: pd.Series, scores: np.ndarray, threshold: float) -> dict[str, float]:
    """Share of each injected anomaly type that is flagged at ``threshold``."""
    flagged = pd.Series(np.asarray(scores) >= threshold, index=anomaly_type.index)
    injected = anomaly_type.notna()
    return {
        f"recall__{kind}": float(flagged[anomaly_type == kind].mean())
        for kind in sorted(anomaly_type[injected].unique())
    }
