"""Shared feature helpers used by both training jobs and live scoring.

For UC3 the feature rows are produced by
:class:`seismic_pulse.core.uc3_profiles.Uc3Engine` at every slot tick; training
and live both call ``features_for_cell``/``process_slot`` and convert the row
with :func:`uc3_feature_map`, so the feature definitions exist in one place.
UC4 per-station P-wave features are added here when the UC4 job is built.
"""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

from seismic_pulse.core.uc3_profiles import FEATURE_NAMES as UC3_FEATURES

__all__ = ["UC3_FEATURES", "uc3_feature_map", "UC4_FEATURES"]

UC4_FEATURES: tuple[str, ...] = ("mean_log_pd", "mean_tau_c", "mean_log_dist")


def uc3_feature_map(row: Mapping[str, Any]) -> dict[str, float]:
    """Project an engine feature row onto the model feature mapping."""
    return {name: float(row[name]) for name in UC3_FEATURES}


def uc4_feature_map(
    log_pd_values: list[float],
    tau_c_values: list[float],
    distances_km: list[float],
) -> dict[str, float]:
    """Reference UC4 features from the first three stations (trigger order).

    ``log_pd_values`` and ``tau_c_values`` have one entry per station (the
    first three), ``distances_km`` holds the distances from the first station
    to stations 2 and 3.
    """
    if not log_pd_values or len(log_pd_values) != len(tau_c_values):
        raise ValueError("log_pd_values and tau_c_values must be non-empty and aligned")
    mean_log_dist = (
        sum(math.log10(1.0 + float(d)) for d in distances_km) / len(distances_km)
        if distances_km
        else 0.0
    )
    return {
        "mean_log_pd": sum(float(v) for v in log_pd_values) / len(log_pd_values),
        "mean_tau_c": sum(float(v) for v in tau_c_values) / len(tau_c_values),
        "mean_log_dist": mean_log_dist,
    }
