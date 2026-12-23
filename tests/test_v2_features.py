"""Tests for the v2 UC4 extra feature and model-default scoring."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from seismic_pulse.ml.model import score_model  # noqa: E402
from seismic_pulse.ml.v2_features import (  # noqa: E402
    UC4_V2_DEFAULTS,
    UC4_V2_MODEL_FEATURES,
    uc4_v2_extra_features,
)


def test_extra_feature_from_per_station_columns():
    features = {
        "mean_log_pd": -3.0,
        "mean_tau_c": 0.2,
        "mean_log_dist": 1.1,
        "log_pd_1": -3.2,
        "log_pd_2": -2.4,
        "log_pd_3": -2.9,
    }
    assert uc4_v2_extra_features(features) == {"max_log_pd": -2.4}


def test_extra_feature_missing_returns_empty_for_default():
    assert uc4_v2_extra_features({"mean_log_pd": -3.0}) == {}
    assert uc4_v2_extra_features({"log_pd_1": None, "log_pd_2": None}) == {}


def test_v2_model_uses_default_for_absent_field():
    model = {
        "model_name": "eew_magnitude",
        "model_version": "v2",
        "type": "linear",
        "feature_version": "uc4_v2",
        "features": list(UC4_V2_MODEL_FEATURES),
        "coefficients": {
            "intercept": 5.0,
            "mean_log_pd": 0.5,
            "mean_tau_c": 0.1,
            "mean_log_dist": 0.8,
            "max_log_pd": 0.2,
        },
        "defaults": dict(UC4_V2_DEFAULTS),
    }
    legacy = {"mean_log_pd": -3.0, "mean_tau_c": 0.2, "mean_log_dist": 1.1}
    # 5.0 + 0.5*(-3.0) + 0.1*0.2 + 0.8*1.1 + 0.2*(-4.0) = 3.6
    assert abs(score_model(model, legacy) - 3.6) < 1e-12
    with_max = dict(legacy, max_log_pd=-2.4)
    assert abs(score_model(model, with_max) - 3.92) < 1e-12
