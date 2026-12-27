"""Delayed-label join for the shared ML platform.

One join serves both models.  It takes

* the predictions table (all runs with ``model_name``, ``model_version``,
  ``run_id``, ``entity_id``, ``event_ms``, ``prediction``, ``baseline``), and
* *label observations* ``(model_name, entity_id, event_ms, label,
  label_status, label_available_ms, label_source, label_version)`` ordered by
  the time the label became known,

and produces

* ``model_labels`` - the label history seen for each prediction key
  (a ``PENDING_LABEL`` row before the label is decidable, then one row per
  mature label version), and
* ``model_evaluations`` - one row when the label first arrives
  (``evaluation_reason = "label_arrived"``) and again whenever a later
  revision changes the label value (``"label_changed"``, carrying the
  previous value and both label versions).  Each evaluation scores every
  prediction (run/model version) made for that key: squared error of the
  prediction and of the baseline.

The two models only differ in how their label observations are produced:

``forecast_m3_7d`` (UC3)
    The label of cell ``c`` at slot ``t`` is 1 if an M >= 3 event has its
    origin in ``(t, t + 7 days]`` in that cell, decided at
    ``label_cutoff = t + 14 days``.  Every final catalog version arrives by
    ``origin + 7 days <= t + 14 days``, so the label is computed from the
    final catalog version and becomes mature at ``t + 14 days``.

``eew_magnitude`` (UC4)
    A prediction (PRELIMINARY candidate) is matched to a catalog event with
    the same greedy rule as the official scorer (first station within
    150 km, first trigger in ``[origin, origin + 30 s]``).  The label arrives
    with the first catalog version of the event (noisy magnitude) and
    changes every time a revision publishes a different magnitude
    (``label_version = v1, v2, ...``).

The join runs as a bounded Spark job over the prediction tables and the
catalog feed; ``jobs/ml_delayed_join.py`` is the CLI entry point.
"""
from __future__ import annotations

import bisect
import math
from typing import Any, Iterable

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from seismic_pulse.ml.tables import (
    MODEL_EVALUATION_SCHEMA,
    MODEL_LABEL_SCHEMA,
)

DAY_MS = 86_400_000
UC3_MODEL_NAME = "forecast_m3_7d"
UC4_MODEL_NAME = "eew_magnitude"

# Same ranking as the official scorer.
STATE_RANK = {
    "PRELIMINARY": 0,
    "CONFIRMED": 1,
    "PENDING_VALIDATION": 2,
    "UNMATCHED": 3,
    "MATCHED": 4,
    "REVISED": 5,
    "DISCARDED": 6,
}


# --------------------------------------------------------------------- helpers
def iso_to_ms_expr(column: str):
    """Parse ``YYYY-MM-DDTHH:MM:SS.mmmZ`` (catalog feed format) to epoch ms."""
    stripped = F.regexp_replace(F.col(column), "Z$", "")
    return F.unix_millis(
        F.to_timestamp(stripped, "yyyy-MM-dd'T'HH:mm:ss.SSS")
    ).cast("long")


def final_catalog_versions(catalog: DataFrame) -> DataFrame:
    """Latest version of every event with parsed event/availability times."""
    events = catalog.filter(F.col("is_slot_tick") == "false")
    parsed = events.select(
        F.col("event_id").cast("string").alias("event_id"),
        F.col("version").cast("int").alias("version"),
        iso_to_ms_expr("origin_time").alias("origin_ms"),
        F.col("lat").cast("double").alias("lat"),
        F.col("lon").cast("double").alias("lon"),
        F.col("magnitude").cast("double").alias("magnitude"),
        iso_to_ms_expr("available_at").alias("available_ms"),
    )
    window = Window.partitionBy("event_id").orderBy(
        F.col("version").desc(), F.col("available_ms").desc()
    )
    return (
        parsed.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def normalize_iso_to_ms(column: str):
    """ISO timestamp parser that accepts with or without milliseconds."""
    stripped = F.regexp_replace(F.col(column), "Z$", "")
    return F.unix_millis(
        F.to_timestamp(stripped, "yyyy-MM-dd'T'HH:mm:ss.SSS")
    ).cast("long")


def cell_id_expr(lat_col: str = "lat", lon_col: str = "lon"):
    """0.5 degree cell id (south-west corner) matching regions.geojson."""
    lat = F.col(lat_col)
    lon = F.col(lon_col)
    inside = (
        (lat >= F.lit(32.0))
        & (lat < F.lit(37.0))
        & (lon >= F.lit(-121.0))
        & (lon < F.lit(-114.0))
    )
    lat0 = F.lit(32.0) + F.floor((lat - F.lit(32.0)) / F.lit(0.5)) * F.lit(0.5)
    lon0 = F.lit(-121.0) + F.floor((lon + F.lit(121.0)) / F.lit(0.5)) * F.lit(0.5)
    return F.when(
        inside, F.concat(F.format_string("%.1f", lat0), F.lit("_"), F.format_string("%.1f", lon0))
    )


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def match_candidate_events(
    candidates: Iterable[dict[str, Any]],
    events_sorted: list[dict[str, Any]],
    stations: dict[str, tuple[float, float]],
) -> dict[str, str]:
    """Greedy candidate -> catalog event match (same rule as the scorer).

    ``candidates`` have ``candidate_id``, ``first_trigger_event_ms`` and
    ``stations`` (trigger-order seed ids).  ``events_sorted`` is sorted by
    ``origin_ms`` and has ``event_id``, ``origin_ms``, ``lat``, ``lon``.
    """
    origins = [e["origin_ms"] for e in events_sorted]
    pairs: list[tuple[float, str, str]] = []
    for cand in candidates:
        station_list = cand.get("stations") or []
        if not station_list:
            continue
        coords = stations.get(str(station_list[0]))
        if coords is None:
            continue
        t = int(cand["first_trigger_event_ms"])
        lo = bisect.bisect_left(origins, t - 30_000)
        hi = bisect.bisect_right(origins, t)
        for event in events_sorted[lo:hi]:
            dt = t - int(event["origin_ms"])
            if not (0 <= dt <= 30_000):
                continue
            d = _haversine_km(coords[0], coords[1], float(event["lat"]), float(event["lon"]))
            if d <= 150.0:
                pairs.append((dt / 30_000.0 + d / 150.0, str(event["event_id"]), str(cand["candidate_id"])))
    pairs.sort(key=lambda item: (item[0], item[1], item[2]))
    used_events: set[str] = set()
    used_cands: set[str] = set()
    matches: dict[str, str] = {}
    for _score, event_id, candidate_id in pairs:
        if event_id in used_events or candidate_id in used_cands:
            continue
        used_events.add(event_id)
        used_cands.add(candidate_id)
        matches[candidate_id] = event_id
    return matches


def final_candidate_rows(candidates: DataFrame) -> DataFrame:
    """One row per (run_id, candidate_id): highest-progress state row."""
    rank_expr = F.lit(-1)
    for state, rank in STATE_RANK.items():
        rank_expr = F.when(F.col("state") == F.lit(state), F.lit(rank)).otherwise(rank_expr)
    ranked = candidates.withColumn("_state_rank", rank_expr)
    window = Window.partitionBy("run_id", "candidate_id").orderBy(
        F.col("_state_rank").desc(),
        F.coalesce(F.col("catalog_version"), F.lit(0)).desc(),
    )
    return (
        ranked.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_state_rank")
    )


# ------------------------------------------------------------------- label streams
def build_uc3_label_observations(
    pred_keys: DataFrame,
    catalog: DataFrame,
    as_of_ms: int,
) -> DataFrame:
    """Label observations for the forecasting model's (cell, slot) keys."""
    final_events = final_catalog_versions(catalog).withColumn(
        "cell", cell_id_expr("lat", "lon")
    )
    qualifying = (
        final_events.filter(
            (F.col("magnitude") >= F.lit(3.0)) & F.col("cell").isNotNull()
        )
        .select(F.col("cell").alias("entity_id"), F.col("origin_ms"))
        .distinct()
    )

    keys = pred_keys.select("model_name", "entity_id", "event_ms").distinct()
    hits = (
        keys.join(qualifying, on="entity_id", how="inner")
        .filter(
            (F.col("origin_ms") > F.col("event_ms"))
            & (F.col("origin_ms") <= F.col("event_ms") + F.lit(7 * DAY_MS))
        )
        .select("model_name", "entity_id", "event_ms")
        .distinct()
        .withColumn("_has_event", F.lit(1.0))
    )
    cutoff = F.col("event_ms") + F.lit(14 * DAY_MS)
    joined = (
        keys.join(hits, on=["model_name", "entity_id", "event_ms"], how="left")
        .withColumn("_label", F.coalesce(F.col("_has_event"), F.lit(0.0)))
        .withColumn("_cutoff", cutoff)
        .withColumn(
            "label_status",
            F.when(F.lit(as_of_ms) >= F.col("_cutoff"), F.lit("MATURE")).otherwise(
                F.lit("PENDING_LABEL")
            ),
        )
    )
    return joined.select(
        "model_name",
        "entity_id",
        "event_ms",
        F.when(F.col("label_status") == F.lit("MATURE"), F.col("_label"))
        .cast("double")
        .alias("label"),
        F.col("label_status"),
        F.when(F.col("label_status") == F.lit("MATURE"), F.col("_cutoff"))
        .cast("long")
        .alias("label_available_ms"),
        F.lit("catalog_feed_final").alias("label_source"),
        F.lit("label_v1").alias("label_version"),
        F.lit(1).alias("_version_order"),
    )


def build_uc4_label_observations(
    predictions: DataFrame,
    candidates: DataFrame,
    catalog: DataFrame,
    stations: dict[str, tuple[float, float]],
) -> tuple[DataFrame, dict[str, Any]]:
    """Label observations for early-magnitude predictions (catalog revisions).

    Returns the observations dataframe and a small dict with matching stats.
    """
    final_cands = final_candidate_rows(candidates)
    usable = final_cands.filter(
        (F.col("state") != F.lit("DISCARDED"))
        & F.col("stations").isNotNull()
        & (F.size(F.col("stations")) > 0)
    ).select("run_id", "candidate_id", "first_trigger_event_ms", "stations")

    cand_rows = [row.asDict() for row in usable.collect()]
    stats: dict[str, Any] = {
        "final_candidates": int(final_cands.count()),
        "matching_candidates": len(cand_rows),
    }
    if not cand_rows:
        empty = predictions.limit(0).select(
            F.lit(UC4_MODEL_NAME).alias("model_name"),
            F.col("entity_id"),
            F.col("event_ms"),
            F.lit(None).cast("double").alias("label"),
            F.lit("NO_LABEL").alias("label_status"),
            F.lit(None).cast("long").alias("label_available_ms"),
            F.lit("catalog_feed").alias("label_source"),
            F.lit(None).cast("string").alias("label_version"),
            F.lit(0).alias("_version_order"),
        )
        return empty, stats

    final_events = final_catalog_versions(catalog)
    min_t = min(int(r["first_trigger_event_ms"]) for r in cand_rows)
    max_t = max(int(r["first_trigger_event_ms"]) for r in cand_rows)
    near_events = (
        final_events.filter(
            (F.col("origin_ms") >= F.lit(min_t - 30_000))
            & (F.col("origin_ms") <= F.lit(max_t))
        )
        .select("event_id", "origin_ms", "lat", "lon")
        .orderBy("origin_ms")
        .collect()
    )
    events_sorted = [
        {
            "event_id": str(r["event_id"]),
            "origin_ms": int(r["origin_ms"]),
            "lat": float(r["lat"]),
            "lon": float(r["lon"]),
        }
        for r in near_events
    ]

    runs = sorted({str(r["run_id"]) for r in cand_rows})
    match_rows: list[tuple[str, str, str]] = []
    totals: dict[str, int] = {}
    for run_id in runs:
        run_cands = [r for r in cand_rows if str(r["run_id"]) == run_id]
        matches = match_candidate_events(run_cands, events_sorted, stations)
        totals[run_id] = len(matches)
        for candidate_id, event_id in matches.items():
            match_rows.append((run_id, candidate_id, event_id))
    stats["matches_per_run"] = totals
    stats["matched_candidates"] = len(match_rows)
    if not match_rows:
        empty = predictions.limit(0).select(
            F.lit(UC4_MODEL_NAME).alias("model_name"),
            F.col("entity_id"),
            F.col("event_ms"),
            F.lit(None).cast("double").alias("label"),
            F.lit("NO_LABEL").alias("label_status"),
            F.lit(None).cast("long").alias("label_available_ms"),
            F.lit("catalog_feed").alias("label_source"),
            F.lit(None).cast("string").alias("label_version"),
            F.lit(0).alias("_version_order"),
        )
        return empty, stats

    spark = predictions.sparkSession
    match_df = spark.createDataFrame(
        match_rows, schema=["run_id", "candidate_id", "event_id"]
    )
    pred_keys = predictions.select(
        F.col("run_id").alias("_pred_run_id"),
        F.col("entity_id"),
        F.col("event_ms"),
        F.col("entity_id").alias("_pred_candidate_id"),
    )
    keys = (
        pred_keys.join(
            match_df,
            (pred_keys["_pred_run_id"] == match_df["run_id"])
            & (pred_keys["_pred_candidate_id"] == match_df["candidate_id"]),
            how="inner",
        )
        .select(
            match_df["run_id"].alias("_run_id"),
            pred_keys["entity_id"],
            pred_keys["event_ms"],
            match_df["event_id"],
        )
        .distinct()
    )
    versions = catalog.filter(F.col("is_slot_tick") == "false").select(
        F.col("event_id").cast("string").alias("event_id"),
        F.col("version").cast("int").alias("_version_order"),
        F.col("magnitude").cast("double").alias("label"),
        iso_to_ms_expr("available_at").alias("label_available_ms"),
    )
    obs = (
        keys.join(versions, on="event_id", how="inner")
        .select(
            F.lit(UC4_MODEL_NAME).alias("model_name"),
            F.col("entity_id"),
            F.col("event_ms"),
            F.col("label"),
            F.lit("MATURE").alias("label_status"),
            F.col("label_available_ms"),
            F.lit("catalog_feed").alias("label_source"),
            F.concat(F.lit("v"), F.col("_version_order")).alias("label_version"),
            F.col("_version_order"),
        )
    )
    matched_keys = keys.select("entity_id", "event_ms").distinct()
    stats["prediction_keys_with_label"] = int(matched_keys.count())
    stats["matched_predictions"] = int(
        predictions.select("entity_id", "event_ms")
        .distinct()
        .join(matched_keys, on=["entity_id", "event_ms"], how="inner")
        .count()
    )
    return obs, stats


# ------------------------------------------------------------------------ join
def evaluate_observations(
    predictions: DataFrame,
    observations: DataFrame,
    evaluated_at_ms: int,
) -> tuple[DataFrame, DataFrame]:
    """Join predictions with label observations (the delayed-label join).

    Returns ``(label_rows, evaluation_rows)``.
    """
    label_rows = observations.select(
        "model_name",
        "entity_id",
        "event_ms",
        "label",
        "label_status",
        "label_available_ms",
        "label_source",
        "label_version",
    ).dropDuplicates(
        ["model_name", "entity_id", "event_ms", "label_version", "label_available_ms", "label_status"]
    )

    mature = observations.filter(F.col("label_status") == F.lit("MATURE"))
    window = Window.partitionBy("model_name", "entity_id", "event_ms").orderBy(
        F.col("label_available_ms").asc(), F.col("_version_order").asc()
    )
    sequenced = (
        mature.withColumn("_rn", F.row_number().over(window))
        .withColumn("_prev_label", F.lag("label").over(window))
        .withColumn("_prev_version", F.lag("label_version").over(window))
    )
    triggers = sequenced.filter(
        (F.col("_rn") == F.lit(1))
        | (F.abs(F.col("label") - F.col("_prev_label")) > F.lit(1e-9))
    ).select(
        "model_name",
        "entity_id",
        "event_ms",
        F.col("label").alias("_obs_label"),
        F.col("label_available_ms"),
        F.col("label_version").alias("label_version_after"),
        F.col("_prev_version").alias("label_version_before"),
        F.col("_prev_label").alias("previous_label"),
        F.when(F.col("_rn") == F.lit(1), F.lit("label_arrived"))
        .otherwise(F.lit("label_changed"))
        .alias("evaluation_reason"),
    )

    joined = predictions.select(
        "model_name", "model_version", "run_id", "entity_id", "event_ms", "prediction", "baseline"
    ).join(triggers, on=["model_name", "entity_id", "event_ms"], how="inner")

    evaluations = joined.select(
        F.col("model_name"),
        F.col("model_version"),
        F.col("run_id"),
        F.col("entity_id"),
        F.col("event_ms"),
        F.col("prediction").cast("double").alias("prediction"),
        F.col("baseline").cast("double").alias("baseline"),
        F.col("_obs_label").cast("double").alias("label"),
        F.col("evaluation_reason"),
        F.col("label_available_ms").cast("long").alias("label_available_ms"),
        F.col("previous_label").cast("double").alias("previous_label"),
        F.col("label_version_before"),
        F.col("label_version_after"),
        F.pow(F.col("prediction").cast("double") - F.col("_obs_label").cast("double"), 2).alias(
            "squared_error"
        ),
        F.when(
            F.col("baseline").isNotNull(),
            F.pow(F.col("baseline").cast("double") - F.col("_obs_label").cast("double"), 2),
        )
        .cast("double")
        .alias("baseline_squared_error"),
        F.lit(int(evaluated_at_ms)).cast("long").alias("evaluated_at_ms"),
    )

    labels = label_rows.select(
        [F.col(field.name).cast(field.dataType).alias(field.name) for field in MODEL_LABEL_SCHEMA.fields]
    )
    evals = evaluations.select(
        [F.col(field.name).cast(field.dataType).alias(field.name) for field in MODEL_EVALUATION_SCHEMA.fields]
    )
    return labels, evals
