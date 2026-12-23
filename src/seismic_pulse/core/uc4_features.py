"""Feature helpers shared by UC4 training and the live/bounded UC4 job.

UC4 estimates magnitude from the first 3 s of the P wave on the first three
stations of a PRELIMINARY candidate.  A station's 3 s window starts at its own
trigger event time and is made of raw counts chunks; the window is converted to
velocity with the station sensitivity and passed to the reference
``pd_tauc`` helper.  The same functions are used when replaying the training
windows and inside the streaming stateful processor, so training and live
features cannot drift apart.
"""
from __future__ import annotations

import math
from typing import Any, Iterable, Sequence

from seismohelpers import counts_to_velocity, pd_tauc

from seismic_pulse.ml.features import uc4_feature_map

WINDOW_MS = 3000
DEFAULT_SAMPLING_RATE = 100.0


def window_counts(
    chunks: Iterable[dict[str, Any]],
    trigger_ms: int,
    *,
    sampling_rate: float = DEFAULT_SAMPLING_RATE,
    duration_ms: int = WINDOW_MS,
) -> dict[str, Any] | None:
    """Collect the samples of ``[trigger_ms, trigger_ms + duration_ms)``.

    ``chunks`` are the raw chunk dictionaries of one station
    (``start_event_ms``, ``sampling_rate``, ``samples`` and, in the streaming
    job, ``arrival_wall_ms``).  Returns ``None`` when the window is not fully
    covered by contiguous chunks.  On success returns the sample counts and
    the arrival wall time of the chunk that completed the window (the chunk
    holding the last sample), when arrival times are available.
    """
    if duration_ms <= 0 or sampling_rate <= 0:
        raise ValueError("duration_ms and sampling_rate must be positive")
    n_expected = int(round(duration_ms * sampling_rate / 1000.0))
    end_ms = int(trigger_ms) + int(duration_ms)
    ordered = sorted(
        (c for c in chunks if c.get("samples")),
        key=lambda c: int(c["start_event_ms"]),
    )
    if not ordered:
        return None

    out: list[float] = []
    expected_ms: float | None = None
    completion_arrival: int | None = None
    last_sample_time: float | None = None
    for chunk in ordered:
        fs = float(chunk.get("sampling_rate") or sampling_rate)
        start_ms = float(chunk["start_event_ms"])
        samples = chunk["samples"]
        n = len(samples)
        if n == 0:
            continue
        chunk_end_ms = start_ms + n * 1000.0 / fs
        if chunk_end_ms <= trigger_ms or start_ms >= end_ms:
            continue
        if expected_ms is None:
            # The trigger time must fall on a sample of this first chunk.
            offset_samples = (float(trigger_ms) - start_ms) * fs / 1000.0
            idx = int(round(offset_samples))
            if abs(idx - offset_samples) > 1e-3 or idx < 0 or idx >= n:
                return None
            expected_ms = float(trigger_ms)
        elif abs(start_ms - expected_ms) > 1.0:
            # Gap or overlap between consecutive chunks covering the window.
            return None
        sample_idx = int(round((expected_ms - start_ms) * fs / 1000.0))
        while sample_idx < n:
            sample_time = start_ms + sample_idx * 1000.0 / fs
            if sample_time >= end_ms:
                break
            out.append(samples[sample_idx])
            last_sample_time = sample_time
            sample_idx += 1
        expected_ms = start_ms + n * 1000.0 / fs
        if last_sample_time is not None and last_sample_time + 1000.0 / fs >= end_ms - 0.5:
            arrival = chunk.get("arrival_wall_ms")
            completion_arrival = None if arrival is None else int(arrival)
            break
        if len(out) > n_expected:
            return None

    if len(out) != n_expected:
        return None
    return {
        "counts": out,
        "completion_arrival_wall_ms": completion_arrival,
        "samples": len(out),
    }


def station_window_features(
    counts: Sequence[float],
    sensitivity_counts_per_m_s: float,
    *,
    sampling_rate: float = DEFAULT_SAMPLING_RATE,
) -> tuple[float, float] | None:
    """Return ``(log10(Pd), tau_c)`` for a station window, or ``None``."""
    if not counts or not sensitivity_counts_per_m_s or sensitivity_counts_per_m_s <= 0:
        return None
    try:
        velocity = counts_to_velocity(list(counts), float(sensitivity_counts_per_m_s))
        pd, tau_c = pd_tauc(velocity, float(sampling_rate))
    except (ValueError, ZeroDivisionError, OverflowError):
        return None
    if not (math.isfinite(pd) and math.isfinite(tau_c)) or pd <= 0.0 or tau_c <= 0.0:
        return None
    return math.log10(float(pd)), float(tau_c)


def candidate_features(
    station_windows: Sequence[dict[str, Any]],
    sensitivities: dict[str, float],
    station_coords: dict[str, tuple[float, float]],
    *,
    sampling_rate: float = DEFAULT_SAMPLING_RATE,
) -> dict[str, Any] | None:
    """Compute the UC4 reference feature vector from three station windows.

    ``station_windows`` is in trigger order and each entry has ``seed_id``,
    ``trigger_event_ms`` and ``counts``.  Distances are measured from the first
    station to stations 2 and 3 with the reference haversine ``distance_km``.
    """
    from seismohelpers import distance_km

    if len(station_windows) < 3:
        return None
    log_pds: list[float] = []
    tau_cs: list[float] = []
    for window in station_windows[:3]:
        seed_id = str(window["seed_id"])
        sensitivity = sensitivities.get(seed_id)
        if sensitivity is None:
            return None
        pair = station_window_features(
            window["counts"], float(sensitivity), sampling_rate=sampling_rate
        )
        if pair is None:
            return None
        log_pds.append(pair[0])
        tau_cs.append(pair[1])
    first = str(station_windows[0]["seed_id"])
    if first not in station_coords:
        return None
    lat0, lon0 = station_coords[first]
    distances: list[float] = []
    for window in station_windows[1:3]:
        seed_id = str(window["seed_id"])
        if seed_id not in station_coords:
            return None
        lat, lon = station_coords[seed_id]
        distances.append(distance_km(lat0, lon0, lat, lon))
    features = uc4_feature_map(log_pds, tau_cs, distances)
    features["log_pd_1"] = log_pds[0]
    features["log_pd_2"] = log_pds[1]
    features["log_pd_3"] = log_pds[2]
    features["tau_c_1"] = tau_cs[0]
    features["tau_c_2"] = tau_cs[1]
    features["tau_c_3"] = tau_cs[2]
    features["dist_12_km"] = distances[0]
    features["dist_13_km"] = distances[1]
    return features
