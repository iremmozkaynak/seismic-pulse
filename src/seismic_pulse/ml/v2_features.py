"""Extra feature used by the UC4 model v2 (reprocessing / model evolution).

Experiment 3 changes one detector rule (STA/LTA ``TRIGGER_ON`` ratio 4.0 -> 3.5)
and trains ``eew_magnitude`` v2 with one new, defaulted feature:
``max_log_pd`` = the largest ``log10(Pd)`` among the first three stations.

The same function is used by the training job (from the per-station feature
dict returned by :func:`seismic_pulse.core.uc4_features.candidate_features`)
and by the streaming scorer (from the per-station columns it already emits).
Legacy v1 feature maps that do not carry the per-station columns can still be
scored by the v2 model: the model JSON lists a ``defaults`` value for the new
field, which the shared :func:`seismic_pulse.ml.model.score_model` applies.
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

UC4_V2_FEATURE_VERSION = "uc4_v2"
UC4_V2_MODEL_FEATURES = [
    "mean_log_pd",
    "mean_tau_c",
    "mean_log_dist",
    "max_log_pd",
]
UC4_V2_EXTRA_FEATURES = ["max_log_pd"]
UC4_V2_DEFAULTS = {"max_log_pd": -4.0}


def uc4_v2_extra_features(features: Mapping[str, Any]) -> dict[str, float]:
    """Return the v2 extra feature(s) derivable from a UC4 feature map.

    Returns an empty dict when no per-station log10(Pd) value is available, so
    the model's default applies.
    """
    if features.get("max_log_pd") is not None:
        return {"max_log_pd": float(features["max_log_pd"])}
    values = []
    for key in ("log_pd_1", "log_pd_2", "log_pd_3"):
        value = features.get(key)
        if value is not None:
            values.append(float(value))
    if not values:
        return {}
    return {"max_log_pd": max(values)}
