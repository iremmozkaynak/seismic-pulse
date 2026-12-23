"""The shared model format and the one scoring function used by every track.

A model is a small JSON document with the keys

``model_name``
    contract model name (``forecast_m3_7d`` for UC3, ``eew_magnitude`` for UC4)
``model_version``
    version tag (``v1``, ``v2``, ...), a partition column of predictions
``type``
    ``linear`` (returns a real value) or ``logistic`` (returns a probability)
``feature_version``
    version tag of the feature definitions shared by training and live
``features``
    ordered list of feature names
``coefficients``
    either a mapping ``{"intercept": b, "feature": weight, ...}`` or a list
    of weights aligned with ``features`` (with a separate ``intercept`` key)

Optional keys understood by the scorer: ``defaults`` (default value for a
feature absent from a row, used by v2 reprocessing) and any metadata such as
``climatology``, ``trained_at_ms`` or ``metrics``.
"""
from __future__ import annotations

import json
import math
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Iterable

MODEL_REQUIRED_KEYS = (
    "model_name",
    "model_version",
    "type",
    "feature_version",
    "features",
    "coefficients",
)
MODEL_TYPES = ("linear", "logistic")


def validate_model(model: Mapping[str, Any]) -> None:
    if not isinstance(model, Mapping):
        raise ValueError("model must be a JSON object")
    missing = [key for key in MODEL_REQUIRED_KEYS if key not in model]
    if missing:
        raise ValueError(f"model is missing required keys: {missing}")
    if model["type"] not in MODEL_TYPES:
        raise ValueError(
            f"unknown model type {model['type']!r}; expected one of {MODEL_TYPES}"
        )
    features = model["features"]
    if not isinstance(features, list) or not all(isinstance(f, str) for f in features):
        raise ValueError("model features must be a list of strings")
    coefficients = model["coefficients"]
    if isinstance(coefficients, Mapping):
        unknown = set(coefficients) - set(features) - {"intercept"}
        if unknown:
            raise ValueError(f"coefficients for unknown features: {sorted(unknown)}")
        for key, value in coefficients.items():
            if not isinstance(value, (int, float)) or not math.isfinite(float(value)):
                raise ValueError(f"coefficient {key!r} is not a finite number")
    elif isinstance(coefficients, list):
        if len(coefficients) != len(features):
            raise ValueError(
                "coefficients list must be aligned with features "
                f"({len(coefficients)} != {len(features)})"
            )
        if not all(
            isinstance(v, (int, float)) and math.isfinite(float(v))
            for v in coefficients
        ):
            raise ValueError("coefficients must be finite numbers")
    else:
        raise ValueError("coefficients must be a mapping or a list")


def _split_coefficients(model: Mapping[str, Any]) -> tuple[float, dict[str, float]]:
    features = list(model["features"])
    coefficients = model["coefficients"]
    if isinstance(coefficients, Mapping):
        intercept = float(coefficients.get("intercept", 0.0))
        weights = {name: float(coefficients.get(name, 0.0)) for name in features}
    else:
        intercept = float(model.get("intercept", 0.0))
        weights = {name: float(w) for name, w in zip(features, coefficients)}
    return intercept, weights


def sigmoid(value: float) -> float:
    """Numerically stable logistic function."""
    if value >= 0.0:
        return 1.0 / (1.0 + math.exp(-value))
    exp_v = math.exp(value)
    return exp_v / (1.0 + exp_v)


def score_model(model: Mapping[str, Any], feature_values: Mapping[str, Any]) -> float:
    """Return the linear value or logistic probability of one feature row."""
    validate_model(model)
    intercept, weights = _split_coefficients(model)
    defaults = model.get("defaults") or {}
    total = intercept
    for name in model["features"]:
        value = feature_values.get(name)
        if value is None:
            if name in defaults:
                value = defaults[name]
            else:
                raise KeyError(f"missing feature {name!r}")
        value = float(value)
        if not math.isfinite(value):
            raise ValueError(f"feature {name!r} is not finite: {value!r}")
        total += weights[name] * value
    if model["type"] == "linear":
        return total
    return sigmoid(total)


def score_rows(
    model: Mapping[str, Any], rows: Iterable[Mapping[str, Any]]
) -> list[float]:
    validate_model(model)
    intercept, weights = _split_coefficients(model)
    defaults = model.get("defaults") or {}
    out: list[float] = []
    for row in rows:
        total = intercept
        for name in model["features"]:
            value = row.get(name)
            if value is None:
                if name in defaults:
                    value = defaults[name]
                else:
                    raise KeyError(f"missing feature {name!r}")
            value = float(value)
            if not math.isfinite(value):
                raise ValueError(f"feature {name!r} is not finite: {value!r}")
            total += weights[name] * value
        out.append(total if model["type"] == "linear" else sigmoid(total))
    return out


def load_model(source: str | Path | Mapping[str, Any]) -> dict[str, Any]:
    """Load a model JSON file (or validate an already loaded mapping)."""
    if isinstance(source, Mapping):
        model = dict(source)
    else:
        with open(source, encoding="utf-8") as fh:
            model = json.load(fh)
    validate_model(model)
    return model


def save_model(model: Mapping[str, Any], path: str | Path) -> None:
    validate_model(model)
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with open(destination, "w", encoding="utf-8") as fh:
        json.dump(model, fh, indent=2, sort_keys=False)
        fh.write("\n")
