"""UC4 bounded training job: reference early-magnitude model.

Training rows (one per candidate)
---------------------------------
The ``training_windows`` index lists, for every catalog event of 2010-2018,
one 70 s miniSEED window per station available that year.  Each event is
replayed through the reference UC1 + UC2 code as a small bounded run:

* every usable station window is converted to 2 s chunks with
  ``seismohelpers.miniseed_to_chunks`` and fed in global event-time order to
  :class:`seismic_pulse.core.uc1_triggers.Uc1Processor`, which buffers,
  filters, runs the recursive STA/LTA and emits triggers,
* the TRIGGER_ON records are fed in event-time order to
  :class:`seismic_pulse.core.uc2_engine.Uc2Engine`, which associates them into
  a PRELIMINARY candidate at the 3rd station,
* the candidate matched to the catalog event (first trigger 0..30 s after
  origin and first station within 150 km) gives the first three stations in
  trigger order.  Each station's 3 s window from its own trigger is turned into
  ``log10(Pd)`` and ``tau_c`` by the same helpers the streaming job uses
  (:mod:`seismic_pulse.core.uc4_features`), plus ``mean_log_dist``.

Picks only confirm the P wave; the label is the catalog magnitude.  Excluded
events/stations (status gap/no_file/unreadable, fewer than three stations, no
PRELIMINARY candidate, incomplete 3 s window) are written to a JSON report.

The feature table goes to the shared ``ml/training_sets`` table (partitioned by
``model_name``, ``feature_version``, ``split``); the reference linear model
``Mhat = a + b*mean_log_pd + c*mean_tau_c + d*mean_log_dist`` is fitted with
Spark MLlib ``LinearRegression`` on 2010-2017 and evaluated on 2018.
"""
from __future__ import annotations

import argparse
import collections
import csv
import json
import math
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_SRC_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _SRC_DIR.parent
_HELPERS_DIR = _REPO_ROOT / "course-assets-v1" / "seismohelpers" / "python"
for _path in (str(_SRC_DIR), str(_HELPERS_DIR)):
    if _path not in sys.path:
        sys.path.insert(0, _path)

from seismic_pulse.provenance import utc_now  # noqa: E402

DEFAULT_DATA_DIR = "course-assets-v1/data"
DEFAULT_STATIONS = "course-assets-v1/data/stations.csv"
DEFAULT_OUTPUT_BASE = "hdfs://namenode:8020/seismic"
DEFAULT_MODEL_DIR = "configs/models"
DEFAULT_EXCLUSIONS = "reports/data/uc4_training_exclusions.json"
ROCKSDB_STATE_STORE = (
    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
)

MODEL_NAME = "eew_magnitude"
FEATURE_VERSION = "uc4_v1"
ALERT_THRESHOLD = 4.0
UC4_MODEL_FEATURES = ["mean_log_pd", "mean_tau_c", "mean_log_dist"]

TRAINING_ROW_COLUMNS = [
    "entity_id",
    "event_ms",
    "candidate_id",
    "origin_ms",
    "year",
    "magnitude",
    "label",
    "label_status",
    "label_cutoff_ms",
    "mean_log_pd",
    "mean_tau_c",
    "mean_log_dist",
    "max_log_pd",
    "n_stations_ok",
    "n_stations_excluded",
]


# ------------------------------------------------------------------ replay
def extract_event(payload: dict[str, Any]) -> dict[str, Any]:
    """Replay one event's training windows through UC1 + UC2 and extract features."""
    from seismohelpers import miniseed_to_chunks

    from seismic_pulse.core.uc1_triggers import ChannelState, Uc1Processor
    from seismic_pulse.core.uc2_engine import Uc2Engine, make_candidate_id
    from seismic_pulse.core.uc4_features import candidate_features, window_counts
    from seismohelpers import distance_km

    event_id = str(payload["event_id"])
    year = int(payload["year"])
    rows = payload["rows"]
    stations: dict[str, tuple[float, float]] = payload["stations"]
    sensitivities: dict[str, float] = payload["sensitivities"]
    data_root = Path(payload["data_root"])
    lateness_ms = int(payload.get("lateness_ms", 1000))
    trigger_on_ratio = float(payload.get("trigger_on_ratio", 4.0))
    trigger_off_ratio = float(payload.get("trigger_off_ratio", 1.5))
    feature_version = str(payload.get("feature_version", FEATURE_VERSION))

    mag = float(rows[0]["magnitude"])
    origin_ms = int(rows[0]["origin_ms"])
    event_lat = float(rows[0]["event_lat"])
    event_lon = float(rows[0]["event_lon"])

    excluded_stations: list[dict[str, str]] = []
    usable: list[dict[str, Any]] = []
    for row in rows:
        seed_id = str(row["seed_id"])
        status = str(row.get("status") or "")
        rel_path = str(row.get("path") or "")
        if status != "ok":
            excluded_stations.append({"seed_id": seed_id, "status": status or "unknown"})
            continue
        if not rel_path or not (data_root / rel_path).exists():
            excluded_stations.append({"seed_id": seed_id, "status": "missing_file"})
            continue
        if seed_id not in stations:
            excluded_stations.append({"seed_id": seed_id, "status": "unknown_station"})
            continue
        usable.append(row)

    def excluded(reason: str, extra: dict[str, Any] | None = None) -> dict[str, Any]:
        detail = {
            "event_id": event_id,
            "year": year,
            "magnitude": mag,
            "origin_ms": origin_ms,
            "reason": reason,
            "stations_ok": len(usable),
            "stations_excluded": excluded_stations,
        }
        if extra:
            detail.update(extra)
        return {"row": None, "excluded": detail}

    if len(usable) < 3:
        return excluded("fewer_than_3_usable_stations")

    chunks_by_station: dict[str, list[dict[str, Any]]] = {}
    for row in usable:
        seed_id = str(row["seed_id"])
        try:
            chunks = list(miniseed_to_chunks(str(data_root / row["path"])))
        except Exception as exc:  # unreadable miniSEED
            excluded_stations.append(
                {"seed_id": seed_id, "status": "unreadable", "error": str(exc)[:120]}
            )
            continue
        if not chunks:
            excluded_stations.append({"seed_id": seed_id, "status": "empty"})
            continue
        chunks_by_station[seed_id] = chunks

    if len(chunks_by_station) < 3:
        return excluded("fewer_than_3_readable_stations")

    # --- UC1 bounded replay: chunks in global start-event order, then flush.
    processor = Uc1Processor(
        lateness_ms=lateness_ms,
        trigger_on_ratio=trigger_on_ratio,
        trigger_off_ratio=trigger_off_ratio,
    )
    states: dict[str, Any] = {}
    all_chunks: list[tuple[int, str, dict[str, Any]]] = []
    for seed_id, chunks in chunks_by_station.items():
        states[seed_id] = ChannelState(
            seed_id=seed_id, sensitivity=float(sensitivities[seed_id])
        )
        for chunk in chunks:
            all_chunks.append((int(chunk["start_event_ms"]), seed_id, chunk))
    all_chunks.sort(key=lambda item: (item[0], item[1]))

    triggers: list[dict[str, Any]] = []
    for _start, seed_id, chunk in all_chunks:
        out = processor.process_record(states[seed_id], chunk, "uc4-train")
        for trigger in out.triggers:
            if trigger["kind"] == "TRIGGER_ON":
                trigger["_source_order"] = len(triggers)
                triggers.append(trigger)
    for seed_id, state in states.items():
        out = processor.flush(state, "uc4-train")
        for trigger in out.triggers:
            if trigger["kind"] == "TRIGGER_ON":
                trigger["_source_order"] = len(triggers)
                triggers.append(trigger)

    # Deterministic UC2 trigger order: trigger_event_ms, then trigger_id.
    triggers.sort(
        key=lambda t: (
            int(t["trigger_event_ms"]),
            f"{t['seed_id']}:TRIGGER_ON:{int(t['trigger_event_ms'])}",
        )
    )

    # --- UC2 association (no catalog events: only PRELIMINARY is needed).
    engine = Uc2Engine(run_id="uc4-train", stations=stations)
    preliminary: list[dict[str, Any]] = []
    station_triggers: dict[str, list[tuple[str, int]]] = {}
    for trigger in triggers:
        trigger_ms = int(trigger["trigger_event_ms"])
        event = {
            "run_id": "uc4-train",
            "trigger_id": f"{trigger['seed_id']}:TRIGGER_ON:{trigger_ms}",
            "seed_id": str(trigger["seed_id"]),
            "kind": "TRIGGER_ON",
            "trigger_event_ms": trigger_ms,
            "peak_ratio": float(trigger["peak_ratio"]),
        }
        for row in engine.process_trigger(event):
            if row.get("state") == "PRELIMINARY" and len(row.get("stations") or []) >= 3:
                preliminary.append(dict(row))
        # Record the trigger event time at which each station joined a candidate.
        for candidate_id, candidate in engine.candidates.items():
            joined = station_triggers.setdefault(
                candidate_id,
                [(str(candidate["first_station"]), int(candidate["first_trigger_event_ms"]))],
            )
            while len(joined) < len(candidate["stations"]):
                joined.append((str(candidate["stations"][len(joined)]), trigger_ms))

    if not preliminary:
        return excluded("no_preliminary_candidate", {"triggers": len(triggers)})

    # Pick the PRELIMINARY candidate that matches this catalog event under the
    # reference UC2 match condition (0..30 s after origin, first station <=150 km).
    matching: list[dict[str, Any]] = []
    for row in preliminary:
        first_ms = int(row["first_trigger_event_ms"])
        dt = first_ms - origin_ms
        if dt < 0 or dt > 30_000:
            continue
        first_station = row["stations"][0]
        if first_station not in stations:
            continue
        lat, lon = stations[first_station]
        if distance_km(lat, lon, event_lat, event_lon) > 150.0:
            continue
        matching.append(row)
    if not matching:
        return excluded(
            "no_matching_preliminary_candidate",
            {
                "triggers": len(triggers),
                "preliminary": [
                    {
                        "candidate_id": row["candidate_id"],
                        "first_trigger_event_ms": row["first_trigger_event_ms"],
                        "stations": row["stations"][:3],
                    }
                    for row in preliminary[:5]
                ],
            },
        )
    candidate = min(
        matching,
        key=lambda r: (int(r["first_trigger_event_ms"]), str(r["candidate_id"])),
    )

    # Trigger time of each of the first three stations (trigger order).
    station_sequence = list(candidate["stations"][:3])
    station_times = list(station_triggers.get(str(candidate["candidate_id"]), []))[:3]
    if len(station_times) != 3 or [s for s, _ in station_times] != station_sequence:
        return excluded(
            "missing_station_trigger_time",
            {"candidate_id": candidate["candidate_id"], "stations": station_sequence},
        )

    station_windows: list[dict[str, Any]] = []
    for seed_id, trigger_ms in station_times:
        chunks = chunks_by_station.get(seed_id)
        if not chunks:
            return excluded(
                "missing_station_chunks",
                {"candidate_id": candidate["candidate_id"], "station": seed_id},
            )
        fs = float(chunks[0].get("sampling_rate") or 100.0)
        window = window_counts(chunks, trigger_ms, sampling_rate=fs, duration_ms=3000)
        if window is None:
            return excluded(
                "incomplete_3s_window",
                {
                    "candidate_id": candidate["candidate_id"],
                    "station": seed_id,
                    "trigger_event_ms": trigger_ms,
                },
            )
        station_windows.append(
            {
                "seed_id": seed_id,
                "trigger_event_ms": trigger_ms,
                "counts": window["counts"],
            }
        )

    features = candidate_features(
        station_windows,
        sensitivities,
        stations,
        sampling_rate=float(chunks_by_station[station_sequence[0]][0].get("sampling_rate") or 100.0),
    )
    if features is None:
        return excluded(
            "non_finite_or_flat_window",
            {"candidate_id": candidate["candidate_id"], "stations": station_sequence},
        )

    max_log_pd = None
    if feature_version == "uc4_v2":
        from seismic_pulse.ml.v2_features import uc4_v2_extra_features

        extra = uc4_v2_extra_features(features)
        if extra:
            max_log_pd = float(extra["max_log_pd"])
    row = {
        "entity_id": event_id,
        "event_ms": int(candidate["first_trigger_event_ms"]),
        "candidate_id": str(candidate["candidate_id"]),
        "origin_ms": origin_ms,
        "year": year,
        "magnitude": mag,
        "label": 1 if mag >= ALERT_THRESHOLD else 0,
        "label_status": "MATURE",
        "label_cutoff_ms": origin_ms,
        "mean_log_pd": float(features["mean_log_pd"]),
        "mean_tau_c": float(features["mean_tau_c"]),
        "mean_log_dist": float(features["mean_log_dist"]),
        "max_log_pd": max_log_pd,
        "n_stations_ok": len(chunks_by_station),
        "n_stations_excluded": len(excluded_stations),
    }
    return {
        "row": row,
        "excluded": None,
        "diag": {
            "stations": station_sequence,
            "trigger_deltas_ms": [
                trigger_ms - int(candidate["first_trigger_event_ms"])
                for _, trigger_ms in station_times
            ],
            "log_pd": [features["log_pd_1"], features["log_pd_2"], features["log_pd_3"]],
            "tau_c": [features["tau_c_1"], features["tau_c_2"], features["tau_c_3"]],
            "distances_km": [features["dist_12_km"], features["dist_13_km"]],
            "max_log_pd": max_log_pd,
        },
    }


def _worker(payload: dict[str, Any]) -> dict[str, Any]:
    try:
        return extract_event(payload)
    except Exception as exc:  # never let one event abort the training job
        name = "worker_error"
        return {
            "row": None,
            "excluded": {
                "event_id": str(payload.get("event_id")),
                "year": int(payload.get("year", 0)),
                "magnitude": float(payload["rows"][0]["magnitude"])
                if payload.get("rows")
                else None,
                "reason": f"{name}:{type(exc).__name__}: {str(exc)[:160]}",
                "stations_ok": 0,
                "stations_excluded": [],
            },
        }


# --------------------------------------------------------------------- spark
def _python_path_for_workers() -> str:
    parts = [str(_SRC_DIR), str(_HELPERS_DIR)]
    existing = os.environ.get("PYTHONPATH")
    if existing:
        parts.append(existing)
    return os.pathsep.join(parts)


def build_spark(args: argparse.Namespace):
    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    builder = (
        SparkSession.builder.appName(f"seismic-pulse-uc4-train-{args.run_id}")
        .master(args.master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.parquet.outputTimestampType", "INT96")
        .config("spark.sql.streaming.stateStore.providerClass", ROCKSDB_STATE_STORE)
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.executorEnv.PYTHONPATH", _python_path_for_workers())
    )
    if args.driver_memory:
        builder = builder.config("spark.driver.memory", args.driver_memory)
    if args.output_base.rstrip("/").startswith("hdfs://"):
        scheme_authority = "/".join(args.output_base.split("/")[:3])
        builder = (
            builder.config("spark.hadoop.fs.defaultFS", scheme_authority)
            .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
            .config("spark.hadoop.dfs.replication", "1")
        )
    spark = builder.getOrCreate()
    if args.output_base.rstrip("/").startswith("hdfs://"):
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        scheme_authority = "/".join(args.output_base.split("/")[:3])
        hadoop_conf.set("fs.defaultFS", scheme_authority)
        hadoop_conf.set("dfs.client.use.datanode.hostname", "true")
        hadoop_conf.set("dfs.replication", "1")
    spark.sparkContext.setLogLevel(args.log_level)
    return spark


def copy_local_to_hdfs(spark, local_path: str | Path, destination: str) -> None:
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(conf)
    dst = jvm.org.apache.hadoop.fs.Path(destination)
    fs.mkdirs(dst.getParent())
    fs.copyFromLocalFile(False, False, jvm.org.apache.hadoop.fs.Path(str(local_path)), dst)


def delete_hdfs_path(spark, path: str) -> None:
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(conf)
    fs.delete(jvm.org.apache.hadoop.fs.Path(path), True)


# --------------------------------------------------------------------- metrics
def _score_rows_linear(model: dict[str, Any], rows: list[dict[str, Any]]) -> list[float]:
    from seismic_pulse.ml.model import score_model

    return [float(score_model(model, row)) for row in rows]


def evaluate_split(
    model: dict[str, Any], rows: list[dict[str, Any]], threshold: float
) -> dict[str, Any]:
    import statistics

    if not rows:
        return {"rows": 0}
    preds = _score_rows_linear(model, rows)
    mags = [float(r["magnitude"]) for r in rows]
    errors = [abs(p - m) for p, m in zip(preds, mags)]
    mae = sum(errors) / len(errors)
    median_ae = statistics.median(errors)
    rmse = math.sqrt(sum(e * e for e in errors) / len(errors))
    alerts = [p >= threshold for p in preds]
    big = [m >= ALERT_THRESHOLD for m in mags]
    hits = sum(1 for a, b in zip(alerts, big) if a and b)
    false_alarms = sum(1 for a, b in zip(alerts, big) if a and not b)
    misses = sum(1 for a, b in zip(alerts, big) if not a and b)
    true_neg = sum(1 for a, b in zip(alerts, big) if not a and not b)
    high = [abs(p - m) for p, m in zip(preds, mags) if m >= 5.0]
    return {
        "rows": len(rows),
        "mae": mae,
        "median_abs_error": median_ae,
        "rmse": rmse,
        "alerts": int(sum(alerts)),
        "hits": int(hits),
        "misses": int(misses),
        "false_alarms": int(false_alarms),
        "true_negatives": int(true_neg),
        "mean_prediction": sum(preds) / len(preds),
        "mean_magnitude": sum(mags) / len(mags),
        "mean_error_magnitude_minus_prediction": sum(m - p for m, p in zip(mags, preds)) / len(preds),
        "mae_magnitude_ge_5": (sum(high) / len(high)) if high else None,
        "alert_threshold": threshold,
    }


# ------------------------------------------------------------------------- run
def load_training_events(data_dir: Path):
    index_path = data_dir / "training_windows" / "index.csv"
    rows = list(csv.DictReader(open(index_path, newline="", encoding="utf-8")))
    by_event: dict[str, list[dict[str, str]]] = collections.OrderedDict()
    for row in rows:
        by_event.setdefault(str(row["event_id"]), []).append(row)
    return rows, by_event


def event_year(rows: list[dict[str, str]]) -> int:
    for row in rows:
        path = str(row.get("path") or "")
        parts = path.split("/")
        if len(parts) > 2:
            try:
                return int(parts[1])
            except ValueError:
                pass
    pick_ms = int(rows[0]["pick_ms"])
    return datetime.fromtimestamp(pick_ms / 1000, tz=timezone.utc).year


def split_for_year(year: int, args: argparse.Namespace) -> str | None:
    if args.train_start_year <= year < args.train_end_year:
        return "train"
    if args.validation_start_year <= year < args.validation_end_year:
        return "validation"
    return None


def run(args: argparse.Namespace) -> None:
    from seismic_pulse.ml.v2_features import (
        UC4_V2_DEFAULTS,
        UC4_V2_MODEL_FEATURES,
    )

    started_wall = utc_now()
    started_ts = time.time()
    data_dir = Path(args.data_dir)
    feature_version = str(args.feature_version)
    if feature_version == "uc4_v2":
        model_features = list(UC4_V2_MODEL_FEATURES)
    else:
        model_features = list(UC4_MODEL_FEATURES)
    rows, by_event = load_training_events(data_dir)

    stations: dict[str, tuple[float, float]] = {}
    sensitivities: dict[str, float] = {}
    with open(args.stations, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            stations[str(row["seed_id"])] = (float(row["lat"]), float(row["lon"]))
            sensitivities[str(row["seed_id"])] = float(row["sensitivity_counts_per_m_s"])

    available: dict[tuple[str, int], bool] = {}
    with open(data_dir / "stations_by_year.csv", newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            available[(str(row["seed_id"]), int(row["year"]))] = (
                str(row["available"]).lower() == "yes"
            )

    status_counts = collections.Counter(str(r["status"]) for r in rows)
    print(
        "[uc4-train] "
        + json.dumps(
            {
                "run_id": args.run_id,
                "events": len(by_event),
                "index_rows": len(rows),
                "status_counts": dict(status_counts),
                "workers": args.workers,
                "feature_version": feature_version,
                "model_features": model_features,
                "trigger_on_ratio": float(args.trigger_on_ratio),
                "trigger_off_ratio": float(args.trigger_off_ratio),
            },
            sort_keys=True,
        ),
        flush=True,
    )

    # Build one payload per event; filter station-years not available that year.
    payloads: list[dict[str, Any]] = []
    pre_excluded: list[dict[str, Any]] = []
    unavailable_rows = 0
    for event_id, event_rows in by_event.items():
        year = event_year(event_rows)
        filtered_rows: list[dict[str, Any]] = []
        for row in event_rows:
            seed_id = str(row["seed_id"])
            if seed_id in stations and not available.get((seed_id, year), False):
                unavailable_rows += 1
                continue
            filtered_rows.append(row)
        payloads.append(
            {
                "event_id": event_id,
                "year": year,
                "rows": filtered_rows,
                "stations": stations,
                "sensitivities": sensitivities,
                "data_root": str(data_dir),
                "lateness_ms": int(args.lateness_ms),
                "trigger_on_ratio": float(args.trigger_on_ratio),
                "trigger_off_ratio": float(args.trigger_off_ratio),
                "feature_version": feature_version,
            }
        )
    if args.events_limit:
        payloads = payloads[: int(args.events_limit)]
    print(
        f"[uc4-train] prepared {len(payloads)} event payloads "
        f"(unavailable station-year rows skipped: {unavailable_rows})",
        flush=True,
    )

    results: list[dict[str, Any]] = []
    t0 = time.time()
    if args.workers and args.workers > 1:
        with ProcessPoolExecutor(max_workers=int(args.workers)) as pool:
            futures = [pool.submit(_worker, payload) for payload in payloads]
            done = 0
            for future in as_completed(futures):
                results.append(future.result())
                done += 1
                if done % 50 == 0 or done == len(payloads):
                    print(
                        f"[uc4-train] extracted {done}/{len(payloads)} events "
                        f"elapsed={time.time() - t0:.1f}s",
                        flush=True,
                    )
    else:
        for index, payload in enumerate(payloads):
            results.append(_worker(payload))
            if (index + 1) % 50 == 0 or index + 1 == len(payloads):
                print(
                    f"[uc4-train] extracted {index + 1}/{len(payloads)} events "
                    f"elapsed={time.time() - t0:.1f}s",
                    flush=True,
                )

    feature_rows: list[dict[str, Any]] = []
    excluded_events: list[dict[str, Any]] = []
    diagnostics: list[dict[str, Any]] = []
    for result in results:
        if result.get("row") is not None:
            feature_rows.append(result["row"])
            if result.get("diag"):
                diagnostics.append(
                    {"event_id": result["row"]["entity_id"], **result["diag"]}
                )
        elif result.get("excluded") is not None:
            excluded_events.append(result["excluded"])

    excluded_events.sort(key=lambda e: (str(e.get("year")), str(e.get("event_id"))))
    feature_rows.sort(key=lambda r: (int(r["year"]), int(r["event_ms"]), str(r["entity_id"])))
    print(
        f"[uc4-train] feature rows={len(feature_rows)} excluded_events={len(excluded_events)} "
        f"elapsed={time.time() - t0:.1f}s",
        flush=True,
    )

    # exclusions report (local + HDFS copy later)
    exclusion_summary = {
        "run_id": args.run_id,
        "index_rows": len(rows),
        "events": len(by_event),
        "status_counts": dict(status_counts),
        "unavailable_station_year_rows_skipped": unavailable_rows,
        "feature_rows": len(feature_rows),
        "excluded_events": len(excluded_events),
        "excluded_by_reason": dict(
            collections.Counter(str(e["reason"]).split(":")[0] for e in excluded_events)
        ),
        "excluded_event_details": excluded_events,
        "excluded_station_status_counts": dict(
            collections.Counter(
                st["status"]
                for e in excluded_events
                for st in (e.get("stations_excluded") or [])
            )
        ),
    }
    exclusions_path = Path(args.exclusions_out)
    exclusions_path.parent.mkdir(parents=True, exist_ok=True)
    exclusions_path.write_text(json.dumps(exclusion_summary, indent=2), encoding="utf-8")
    if args.diagnostics_out:
        diag_path = Path(args.diagnostics_out)
        diag_path.parent.mkdir(parents=True, exist_ok=True)
        diag_path.write_text(json.dumps(diagnostics), encoding="utf-8")

    # Split by year (time split: 2010-2017 train, 2018 validation).
    train_rows = [
        r
        for r in feature_rows
        if split_for_year(int(r["year"]), args) == "train"
    ]
    validation_rows = [
        r
        for r in feature_rows
        if split_for_year(int(r["year"]), args) == "validation"
    ]
    print(
        f"[uc4-train] splits: train={len(train_rows)} validation={len(validation_rows)}",
        flush=True,
    )
    if len(train_rows) < 5:
        raise SystemExit("Not enough training rows to fit the UC4 model")

    spark = build_spark(args)
    try:
        from pyspark.ml.feature import VectorAssembler
        from pyspark.ml.regression import LinearRegression
        from pyspark.sql import functions as F
        from pyspark.sql.types import (
            DoubleType,
            IntegerType,
            LongType,
            StringType,
            StructField,
            StructType,
        )

        schema = StructType(
            [
                StructField("entity_id", StringType(), False),
                StructField("event_ms", LongType(), False),
                StructField("candidate_id", StringType(), False),
                StructField("origin_ms", LongType(), False),
                StructField("year", IntegerType(), False),
                StructField("magnitude", DoubleType(), False),
                StructField("label", IntegerType(), False),
                StructField("label_status", StringType(), False),
                StructField("label_cutoff_ms", LongType(), False),
                StructField("mean_log_pd", DoubleType(), False),
                StructField("mean_tau_c", DoubleType(), False),
                StructField("mean_log_dist", DoubleType(), False),
                StructField("max_log_pd", DoubleType(), True),
                StructField("n_stations_ok", IntegerType(), False),
                StructField("n_stations_excluded", IntegerType(), False),
                StructField("model_name", StringType(), False),
                StructField("feature_version", StringType(), False),
                StructField("split", StringType(), False),
            ]
        )
        all_rows = []
        for split_name, split_rows in (
            ("train", train_rows),
            ("validation", validation_rows),
        ):
            for row in split_rows:
                all_rows.append(
                    {
                        **row,
                        "model_name": MODEL_NAME,
                        "feature_version": feature_version,
                        "split": split_name,
                    }
                )
        frame = spark.createDataFrame(all_rows, schema=schema)
        training_table = f"{args.output_base.rstrip('/')}/ml/training_sets"
        for split_name in ("train", "validation"):
            partition_uri = (
                f"{training_table}/model_name={MODEL_NAME}"
                f"/feature_version={feature_version}/split={split_name}"
            )
            if args.output_base.rstrip("/").startswith("hdfs://"):
                delete_hdfs_path(spark, partition_uri)
        (
            frame.write.mode("append")
            .partitionBy("model_name", "feature_version", "split")
            .parquet(training_table)
        )
        print(f"[uc4-train] wrote {training_table}", flush=True)

        base = (
            f"{training_table}/model_name={MODEL_NAME}"
            f"/feature_version={feature_version}"
        )
        train_df = spark.read.parquet(f"{base}/split=train")
        validation_df = spark.read.parquet(f"{base}/split=validation")
        for column in model_features:
            train_df = train_df.withColumn(column, F.col(column).cast("double"))
            validation_df = validation_df.withColumn(
                column, F.col(column).cast("double")
            )
        train_df = train_df.withColumn("label_magnitude", F.col("magnitude").cast("double"))
        assembler = VectorAssembler(
            inputCols=list(model_features), outputCol="features_vec"
        )
        train_vec = assembler.transform(
            train_df.select("label_magnitude", *model_features)
        )
        lr = LinearRegression(
            featuresCol="features_vec",
            labelCol="label_magnitude",
            predictionCol="prediction",
            regParam=float(args.reg_param),
            elasticNetParam=0.0,
            maxIter=int(args.max_iter),
            tol=1e-8,
            standardization=False,
            fitIntercept=True,
        )
        t_fit = time.time()
        lr_model = lr.fit(train_vec)
        print(
            f"[uc4-train] Spark MLlib LinearRegression fitted in "
            f"{time.time() - t_fit:.1f}s",
            flush=True,
        )
        weights = [float(v) for v in lr_model.coefficients.toArray().tolist()]
        intercept = float(lr_model.intercept)
        coefficients: dict[str, float] = {"intercept": intercept}
        for name, weight in zip(model_features, weights):
            coefficients[name] = weight

        now_ms = int(time.time() * 1000)
        model: dict[str, Any] = {
            "model_name": MODEL_NAME,
            "model_version": args.model_version,
            "type": "linear",
            "feature_version": feature_version,
            "features": list(model_features),
            "coefficients": coefficients,
            "alert_threshold": ALERT_THRESHOLD,
            "target": "catalog magnitude",
            "trained_at_ms": now_ms,
            "train_window": {
                "start_year": int(args.train_start_year),
                "end_year": int(args.train_end_year),
                "rows": len(train_rows),
            },
            "validation_window": {
                "start_year": int(args.validation_start_year),
                "end_year": int(args.validation_end_year),
                "rows": len(validation_rows),
            },
            "training": {
                "engine": "spark.ml.regression.LinearRegression",
                "reg_param": float(args.reg_param),
                "max_iter": int(args.max_iter),
                "run_id": args.run_id,
                "lateness_ms": int(args.lateness_ms),
                "feature_version": feature_version,
                "trigger_on_ratio": float(args.trigger_on_ratio),
                "trigger_off_ratio": float(args.trigger_off_ratio),
            },
        }
        if feature_version == "uc4_v2":
            model["defaults"] = dict(UC4_V2_DEFAULTS)
            model["v2_changes"] = {
                "detector_rule": "STA/LTA TRIGGER_ON ratio 4.0 -> 3.5",
                "new_feature": "max_log_pd",
                "default": dict(UC4_V2_DEFAULTS),
            }
        train_metrics = evaluate_split(model, train_rows, ALERT_THRESHOLD)
        validation_metrics = evaluate_split(model, validation_rows, ALERT_THRESHOLD)
        model["metrics"] = {
            "train_2010_2017": train_metrics,
            "validation_2018": validation_metrics,
        }
        from seismic_pulse.ml.model import save_model, validate_model

        validate_model(model)
        model_path = Path(args.model_dir) / f"{MODEL_NAME}_{args.model_version}.json"
        save_model(model, model_path)
        hdfs_model_path = (
            f"{args.output_base.rstrip('/')}/ml/models/{MODEL_NAME}/"
            f"{args.model_version}/model.json"
        )
        if args.output_base.rstrip("/").startswith("hdfs://"):
            copy_local_to_hdfs(spark, model_path, hdfs_model_path)
            copy_local_to_hdfs(
                spark,
                exclusions_path,
                f"{args.output_base.rstrip('/')}/ml/{MODEL_NAME}/"
                f"{args.model_version}/training_exclusions.json",
            )
        print(
            f"[uc4-train] model saved to {model_path} and {hdfs_model_path}",
            flush=True,
        )

        from seismic_pulse.ml.tables import append_model_registry

        append_model_registry(
            spark,
            args.output_base,
            {
                "model_name": MODEL_NAME,
                "model_version": args.model_version,
                "type": "linear",
                "feature_version": feature_version,
                "features": list(model_features),
                "coefficients": coefficients,
                "model_path": hdfs_model_path,
                "run_id": args.run_id,
                "trained_at_ms": now_ms,
                "train_start_ms": int(
                    datetime(
                        int(args.train_start_year), 1, 1, tzinfo=timezone.utc
                    ).timestamp()
                    * 1000
                ),
                "train_end_ms": int(
                    datetime(
                        int(args.train_end_year), 1, 1, tzinfo=timezone.utc
                    ).timestamp()
                    * 1000
                ),
                "train_rows": len(train_rows),
                "validation_rows": len(validation_rows),
            },
        )

        from seismic_pulse.provenance import append_experiment_run, build_experiment_run

        run_row = build_experiment_run(
            run_id=args.run_id,
            run_kind="train",
            rule_version="v2" if feature_version == "uc4_v2" else "v1",
            feature_version=feature_version,
            model_versions=f"{MODEL_NAME}:{args.model_version}",
            source_offsets={
                "training_windows": {
                    "index_rows": len(rows),
                    "events": len(by_event),
                    "feature_rows": len(feature_rows),
                    "excluded_events": len(excluded_events),
                    "train_rows": len(train_rows),
                    "validation_rows": len(validation_rows),
                }
            },
            code_commit=args.code_commit,
            start_time=started_wall,
            end_time=utc_now(),
        )
        append_experiment_run(spark, args.output_base, run_row)
        print(
            "[uc4-train] metrics "
            + json.dumps(
                {
                    "coefficients": coefficients,
                    "train_mae": train_metrics.get("mae"),
                    "validation_mae": validation_metrics.get("mae"),
                    "validation_alerts": validation_metrics.get("alerts"),
                    "validation_hits": validation_metrics.get("hits"),
                    "validation_false_alarms": validation_metrics.get("false_alarms"),
                }
            ),
            flush=True,
        )
        print(
            f"[uc4-train] done run_id={args.run_id} elapsed={time.time() - started_ts:.1f}s",
            flush=True,
        )
    finally:
        spark.stop()


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Seismic Pulse UC4 training job.")
    parser.add_argument("--run-id", default="uc4-train-v1-a")
    parser.add_argument("--data-dir", default=DEFAULT_DATA_DIR)
    parser.add_argument("--stations", default=DEFAULT_STATIONS)
    parser.add_argument("--output-base", default=DEFAULT_OUTPUT_BASE)
    parser.add_argument("--model-dir", default=DEFAULT_MODEL_DIR)
    parser.add_argument("--model-version", default="v1")
    parser.add_argument("--feature-version", default=FEATURE_VERSION)
    parser.add_argument("--trigger-on-ratio", type=float, default=4.0)
    parser.add_argument("--trigger-off-ratio", type=float, default=1.5)
    parser.add_argument("--exclusions-out", default=DEFAULT_EXCLUSIONS)
    parser.add_argument("--diagnostics-out", default="reports/data/uc4_training_rows.json")
    parser.add_argument("--train-start-year", type=int, default=2010)
    parser.add_argument("--train-end-year", type=int, default=2018)
    parser.add_argument("--validation-start-year", type=int, default=2018)
    parser.add_argument("--validation-end-year", type=int, default=2019)
    parser.add_argument("--lateness-ms", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--events-limit", type=int, default=None)
    parser.add_argument("--reg-param", type=float, default=0.0)
    parser.add_argument("--max-iter", type=int, default=100)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--driver-memory", default=None)
    parser.add_argument("--shuffle-partitions", type=int, default=4)
    parser.add_argument("--code-commit", default=None)
    parser.add_argument("--log-level", default="WARN")
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_arg_parser().parse_args(argv)
    run(args)


if __name__ == "__main__":
    main()
