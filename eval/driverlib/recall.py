"""Recall for the driver: re-exports M8's definition. There is exactly one in the project
(M9 brief, measurement rule 4); this module adds only the per-query form ADR-006 records."""

from __future__ import annotations

import os
import sys

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "baselines"))
from common import K, read_gt, recall_at_k  # noqa: E402

__all__ = ["K", "read_gt", "recall_at_k", "query_recall"]


def query_recall(ids: list[int], truth_row: np.ndarray, k: int = K) -> float | None:
    """One query's recall@k, or None when its ground truth is empty (nothing to find)."""
    if not (truth_row[:k] >= 0).any():
        return None
    return recall_at_k([ids], truth_row[None, :], k)
