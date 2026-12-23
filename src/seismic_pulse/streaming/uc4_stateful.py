"""Spark Structured Streaming stateful processor for UC4 early magnitude.

One global key carries the whole early-warning state machine so waveform
chunks, heartbeats and derived triggers are processed in deterministic event
time order:

* per-station UC1 state (:class:`seismic_pulse.core.uc1_triggers.ChannelState`
  plus the unmodified :class:`Uc1Processor`) turns raw counts chunks into
  TRIGGER_ON records after the allowed lateness release,
* a short per-station ring buffer of the last chunks supplies the first 3 s of
  P wave when a candidate is PRELIMINARY,
* :class:`seismic_pulse.core.uc2_engine.Uc2Engine` associates the triggers
  (PRELIMINARY / CONFIRMED / PENDING_VALIDATION / DISCARDED / UNMATCHED
  candidate rows); waveform heartbeats act as its event-time clock,
* on PRELIMINARY the station trigger times of the first three stations are
  taken from the engine's own association decisions; once the chunk that
  completes the 3rd station's 3 s window has been buffered, the shared feature
  helper (:func:`seismic_pulse.core.uc4_features.candidate_features`) computes
  ``mean_log_pd``, ``mean_tau_c`` and ``mean_log_dist`` and the shared model
  scorer produces ``prediction`` and ``alerted``.

Ordering inside a micro-batch
-----------------------------
The batch is processed in event-time order, chunks (event time = chunk end)
before heartbeats at the same millisecond.  Every distinct heartbeat second
advances the UC1 watermark of every station (releasing buffered chunks whose
allowed lateness expired and emitting their triggers) *before* the engine
clock advances to that second.  This reproduces the UC1 event-time timer
semantics inside one operator (a chunk's trigger is available before the
association window can expire) and keeps the engine clock strictly monotonic.
Duplicate heartbeats (the producer sends every heartbeat to all partitions)
are counted but applied once per event-time second.

The output is one unified row stream with ``record_type`` ``candidate`` or
``prediction``; the job routes each type to ``candidates_avro`` /
``predictions_avro``.  Wall-clock timing fields are recorded when the chunk
is ingested (``third_chunk_arrival_wall_ms``: processing wall clock when the
microbatch reads the chunk), when the window is found complete
(``ready_wall_ms``) and when the alert row is produced (``emitted_wall_ms``).

The state JSON is stored as chunked ``ListState`` strings (the same Spark
4.0.1 state-server transport workaround as UC2/UC3).
"""
from __future__ import annotations

import json
import time
from typing import Any, Iterable

import pandas as pd
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.streaming.stateful_processor import ExpiredTimerInfo, TimerValues
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from seismic_pulse.core.uc1_triggers import ChannelState, Uc1Output, Uc1Processor
from seismic_pulse.core.uc2_engine import Uc2Engine
from seismic_pulse.core.uc4_features import candidate_features, window_counts
from seismic_pulse.ml.model import score_model
from seismic_pulse.ml.v2_features import uc4_v2_extra_features

GLOBAL_KEY = "__uc4_global__"
STATE_CHUNK_CHARS = 1_048_576

RECORD_CANDIDATE = "candidate"
RECORD_PREDICTION = "prediction"

# Feature map columns of the prediction rows: the three model features plus
# per-station diagnostics of the 3 s windows (all MAP<STRING,DOUBLE> values).
FEATURE_COLUMNS = [
    "mean_log_pd",
    "mean_tau_c",
    "mean_log_dist",
    "log_pd_1",
    "log_pd_2",
    "log_pd_3",
    "tau_c_1",
    "tau_c_2",
    "tau_c_3",
    "dist_12_km",
    "dist_13_km",
]

PREDICTION_WINDOW_MS = 3000
# Raw chunk buffer retention (event time) once a window completed or waiters
# are older than this; covers 3 s window + reordering lateness comfortably.
BUFFER_RETENTION_MS = 30_000
# A pending 3 s window that did not complete within this event-time span is
# abandoned (data gap); the candidate never gets a prediction row.
PENDING_EXPIRY_MS = 300_000
# Sentinel for the new v2 prediction field in the non-nullable unified output;
# the sink turns it back into NULL, so v1 rows keep the field NULL (its
# default in the Avro/Parquet schema) while v2 rows carry the value.
UNSET_MAX_LOG_PD = 1.0e308
SEEN_STARTS_PRUNE_THRESHOLD = 4096
SEEN_STARTS_RETENTION_MS = 3_600_000


def _field(name: str, data_type: Any) -> StructField:
    # Sentinel values (empty strings, 0 / -1) keep every output column
    # non-nullable; the sink converts sentinels back to null before writing
    # the contract tables.
    return StructField(name, data_type, nullable=False)


OUTPUT_SCHEMA = StructType(
    [
        _field("record_type", StringType()),
        _field("run_id", StringType()),
        _field("candidate_id", StringType()),
        _field("state", StringType()),
        _field("first_trigger_event_ms", LongType()),
        _field("stations", ArrayType(StringType(), containsNull=False)),
        _field("catalog_event_id", StringType()),
        _field("catalog_version", IntegerType()),
        _field("entity_id", StringType()),
        _field("mean_log_pd", DoubleType()),
        _field("mean_tau_c", DoubleType()),
        _field("mean_log_dist", DoubleType()),
        _field("log_pd_1", DoubleType()),
        _field("log_pd_2", DoubleType()),
        _field("log_pd_3", DoubleType()),
        _field("tau_c_1", DoubleType()),
        _field("tau_c_2", DoubleType()),
        _field("tau_c_3", DoubleType()),
        _field("dist_12_km", DoubleType()),
        _field("dist_13_km", DoubleType()),
        _field("prediction", DoubleType()),
        _field("alerted", BooleanType()),
        _field("is_warmup", BooleanType()),
        _field("event_ms", LongType()),
        _field("third_chunk_arrival_wall_ms", LongType()),
        _field("ready_wall_ms", LongType()),
        _field("emitted_wall_ms", LongType()),
        _field("max_log_pd", DoubleType()),
    ]
)

OUTPUT_COLUMNS = [field.name for field in OUTPUT_SCHEMA.fields]


def _empty_row(record_type: str) -> dict[str, Any]:
    row: dict[str, Any] = {
        "record_type": record_type,
        "run_id": "",
        "candidate_id": "",
        "state": "",
        "first_trigger_event_ms": 0,
        "stations": [],
        "catalog_event_id": "",
        "catalog_version": 0,
        "entity_id": "",
        "prediction": 0.0,
        "alerted": False,
        "is_warmup": False,
        "event_ms": 0,
        "third_chunk_arrival_wall_ms": -1,
        "ready_wall_ms": -1,
        "emitted_wall_ms": 0,
    }
    for column in FEATURE_COLUMNS:
        row[column] = 0.0
    row["max_log_pd"] = UNSET_MAX_LOG_PD
    return row


class Uc4StatefulProcessor(StatefulProcessor):
    """Single-key stateful UC4 processor (UC1 + UC2 + early magnitude)."""

    def __init__(
        self,
        *,
        run_id: str,
        sensitivities: dict[str, float],
        stations: dict[str, tuple[float, float]],
        model: dict[str, Any],
        lateness_ms: int = 1000,
        trigger_on_ratio: float = 4.0,
        trigger_off_ratio: float = 1.5,
        alert_threshold: float = 4.0,
        use_kafka_timestamp: bool = False,
        state_chunk_chars: int = STATE_CHUNK_CHARS,
    ) -> None:
        self.run_id = str(run_id)
        self.sensitivities = {str(k): float(v) for k, v in sensitivities.items()}
        self.stations = {
            str(k): (float(v[0]), float(v[1])) for k, v in stations.items()
        }
        self.model = dict(model)
        self.alert_threshold = float(alert_threshold)
        self.trigger_on_ratio = float(trigger_on_ratio)
        self.trigger_off_ratio = float(trigger_off_ratio)
        self.use_kafka_timestamp = bool(use_kafka_timestamp)
        self.state_chunk_chars = int(state_chunk_chars)
        self.uc1 = Uc1Processor(
            lateness_ms=int(lateness_ms),
            trigger_on_ratio=self.trigger_on_ratio,
            trigger_off_ratio=self.trigger_off_ratio,
        )
        self._handle: StatefulProcessorHandle | None = None
        self._state: Any = None

    # ------------------------------------------------------------------ init
    def init(self, handle: StatefulProcessorHandle) -> None:
        self._handle = handle
        self._state = handle.getListState("uc4_state_chunks", "value STRING")

    # -------------------------------------------------------------- state io
    def _new_state(self) -> dict[str, Any]:
        return {
            "uc1": {},
            "buffers": {},
            "uc2": None,
            "pending": {},
            "cand_station_times": {},
            "wm_ms": None,
            "clock_ms": None,
            "counters": {
                "chunks": 0,
                "heartbeats": 0,
                "clock_ticks": 0,
                "triggers": 0,
                "preliminary": 0,
                "predictions": 0,
                "alerts": 0,
                "failed_features": 0,
            },
        }

    def _load(self) -> dict[str, Any]:
        chunks = [str(row[0]) for row in self._state.get()]
        state = self._new_state()
        if not chunks:
            state["uc2"] = Uc2Engine(self.run_id, self.stations)
            return state
        payload = json.loads("".join(chunks))
        state["uc1"] = {
            str(seed_id): ChannelState.from_dict(blob)
            for seed_id, blob in (payload.get("uc1") or {}).items()
        }
        state["buffers"] = payload.get("buffers") or {}
        uc2_blob = payload.get("uc2")
        if uc2_blob:
            state["uc2"] = Uc2Engine.from_dict(
                uc2_blob, run_id=self.run_id, stations=self.stations
            )
        else:
            state["uc2"] = Uc2Engine(self.run_id, self.stations)
        state["pending"] = payload.get("pending") or {}
        state["cand_station_times"] = payload.get("cand_station_times") or {}
        state["wm_ms"] = payload.get("wm_ms")
        state["clock_ms"] = payload.get("clock_ms")
        counters = payload.get("counters") or {}
        for key in state["counters"]:
            state["counters"][key] = int(counters.get(key, 0))
        return state

    def _save(self, state: dict[str, Any]) -> None:
        blob = {
            "uc1": {
                seed_id: channel.to_dict()
                for seed_id, channel in state["uc1"].items()
            },
            "buffers": state["buffers"],
            "uc2": state["uc2"].to_dict() if state["uc2"] is not None else None,
            "pending": state["pending"],
            "cand_station_times": state["cand_station_times"],
            "wm_ms": state["wm_ms"],
            "clock_ms": state["clock_ms"],
            "counters": state["counters"],
        }
        text = json.dumps(blob, separators=(",", ":"))
        size = self.state_chunk_chars
        chunks = [
            (text[start : start + size],) for start in range(0, len(text), size)
        ]
        self._state.put(chunks if chunks else [("",)])

    # ------------------------------------------------------------- helpers
    @staticmethod
    def _collect_triggers(result: Uc1Output) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for trigger in result.triggers:
            if str(trigger.get("kind")) != "TRIGGER_ON":
                continue
            out.append(
                {
                    "seed_id": str(trigger["seed_id"]),
                    "trigger_event_ms": int(trigger["trigger_event_ms"]),
                    "peak_ratio": float(trigger.get("peak_ratio") or 0.0),
                }
            )
        return out

    @staticmethod
    def _chunk_end_ms(chunk: dict[str, Any]) -> float:
        return float(chunk["start_event_ms"]) + len(chunk["samples"]) * 1000.0 / float(
            chunk["sampling_rate"]
        )

    def _candidate_row(
        self, state: dict[str, Any], row: dict[str, Any], now_ms: int
    ) -> dict[str, Any]:
        out = _empty_row(RECORD_CANDIDATE)
        out["run_id"] = self.run_id
        out["candidate_id"] = str(row["candidate_id"])
        out["state"] = str(row["state"])
        out["first_trigger_event_ms"] = int(row["first_trigger_event_ms"])
        out["stations"] = [str(s) for s in (row.get("stations") or [])]
        out["catalog_event_id"] = (
            "" if row.get("catalog_event_id") is None else str(row["catalog_event_id"])
        )
        out["catalog_version"] = int(row.get("catalog_version") or 0)
        out["event_ms"] = int(row["first_trigger_event_ms"])
        out["emitted_wall_ms"] = now_ms
        return out

    def _handle_engine_rows(
        self,
        state: dict[str, Any],
        rows: list[dict[str, Any]],
        out_rows: list[dict[str, Any]],
        *,
        now_ms: int,
    ) -> None:
        for row in rows:
            out_rows.append(self._candidate_row(state, row, now_ms))
            if str(row.get("state")) != "PRELIMINARY":
                continue
            candidate_id = str(row["candidate_id"])
            if candidate_id in state["pending"]:
                continue
            stations = [str(s) for s in (row.get("stations") or [])][:3]
            if len(stations) < 3:
                continue
            first_ms = int(row["first_trigger_event_ms"])
            station_times = state["cand_station_times"].get(candidate_id) or {}
            trigger_times = [int(station_times.get(s, first_ms)) for s in stations]
            # Station trigger times are non-decreasing in trigger order; a
            # missing entry (should not happen) falls back to the previous one.
            for idx in range(1, 3):
                if trigger_times[idx] < trigger_times[idx - 1]:
                    trigger_times[idx] = trigger_times[idx - 1]
            state["pending"][candidate_id] = {
                "candidate_id": candidate_id,
                "first_trigger_event_ms": first_ms,
                "stations": stations,
                "trigger_times": trigger_times,
                "created_wall_ms": now_ms,
            }
            state["cand_station_times"].pop(candidate_id, None)
            state["counters"]["preliminary"] += 1

    def _feed_trigger(
        self,
        state: dict[str, Any],
        trigger: dict[str, Any],
        out_rows: list[dict[str, Any]],
        now_ms: int,
    ) -> None:
        """Feed one TRIGGER_ON into the UC2 engine and track station joins."""
        engine: Uc2Engine = state["uc2"]
        seed_id = str(trigger["seed_id"])
        trigger_ms = int(trigger["trigger_event_ms"])
        before = {
            cid: len(candidate.get("stations") or [])
            for cid, candidate in engine.candidates.items()
        }
        payload = {
            "run_id": self.run_id,
            "trigger_id": f"{seed_id}:TRIGGER_ON:{trigger_ms}",
            "seed_id": seed_id,
            "kind": "TRIGGER_ON",
            "trigger_event_ms": trigger_ms,
            "peak_ratio": float(trigger.get("peak_ratio") or 0.0),
        }
        rows = engine.process_trigger(payload)
        # Remember the exact trigger time of every station as the engine adds
        # it to a candidate (creation or join); PRELIMINARY needs the trigger
        # time of the first three stations.
        station_times = state["cand_station_times"]
        for cid, candidate in engine.candidates.items():
            stations = candidate.get("stations") or []
            previous_count = before.get(cid, 0)
            if len(stations) <= previous_count:
                continue
            entry = station_times.get(cid)
            if entry is None:
                entry = {}
                station_times[cid] = entry
            if previous_count == 0:
                entry[str(stations[0])] = trigger_ms
            else:
                for station in stations[previous_count:]:
                    entry[str(station)] = trigger_ms
        state["counters"]["triggers"] += 1
        self._handle_engine_rows(state, rows, out_rows, now_ms=now_ms)

    def _advance_clock(
        self,
        state: dict[str, Any],
        event_ms: int,
        out_rows: list[dict[str, Any]],
        now_ms: int,
    ) -> None:
        engine: Uc2Engine = state["uc2"]
        state["clock_ms"] = int(event_ms)
        state["counters"]["clock_ticks"] += 1
        rows = engine.advance_clock(int(event_ms))
        self._handle_engine_rows(state, rows, out_rows, now_ms=now_ms)

    def _check_pending(
        self,
        state: dict[str, Any],
        out_rows: list[dict[str, Any]],
        now_ms: int,
        wm_ms: int | None,
    ) -> None:
        pending = state["pending"]
        if not pending:
            return
        for candidate_id in sorted(
            list(pending),
            key=lambda cid: (
                int(pending[cid]["first_trigger_event_ms"]),
                str(cid),
            ),
        ):
            request = pending[candidate_id]
            stations = list(request["stations"])
            trigger_times = [int(t) for t in request["trigger_times"]]
            windows: list[dict[str, Any]] = []
            complete = True
            for seed_id, trigger_ms in zip(stations, trigger_times):
                buffer = state["buffers"].get(seed_id) or []
                if not buffer:
                    complete = False
                    break
                fs = float(buffer[-1].get("sampling_rate") or 100.0)
                window = window_counts(
                    buffer,
                    trigger_ms,
                    sampling_rate=fs,
                    duration_ms=PREDICTION_WINDOW_MS,
                )
                if window is None:
                    complete = False
                    break
                windows.append(
                    {
                        "seed_id": seed_id,
                        "trigger_event_ms": trigger_ms,
                        "counts": window["counts"],
                        "completion_arrival_wall_ms": window[
                            "completion_arrival_wall_ms"
                        ],
                        "sampling_rate": fs,
                    }
                )
            if not complete:
                if (
                    wm_ms is not None
                    and int(wm_ms) > max(trigger_times) + PENDING_EXPIRY_MS
                ):
                    pending.pop(candidate_id, None)
                    state["counters"]["failed_features"] += 1
                continue
            pending.pop(candidate_id, None)
            features = candidate_features(
                windows,
                self.sensitivities,
                self.stations,
                sampling_rate=float(windows[0]["sampling_rate"]),
            )
            if features is None:
                state["counters"]["failed_features"] += 1
                continue
            feature_values: dict[str, Any] = dict(features)
            extra = uc4_v2_extra_features(features)
            model_features = self.model.get("features") or []
            for name in model_features:
                if name in extra and feature_values.get(name) is None:
                    feature_values[name] = extra[name]
            prediction = float(score_model(self.model, feature_values))
            alerted = bool(prediction >= self.alert_threshold)
            emitted_ms = int(time.time() * 1000)
            if emitted_ms < now_ms:
                emitted_ms = now_ms
            third_arrival = windows[2].get("completion_arrival_wall_ms")
            if third_arrival is None:
                third_arrival = now_ms
            out = _empty_row(RECORD_PREDICTION)
            out["run_id"] = self.run_id
            out["entity_id"] = str(candidate_id)
            out["event_ms"] = int(request["first_trigger_event_ms"])
            out["prediction"] = prediction
            out["alerted"] = alerted
            out["is_warmup"] = False
            out["third_chunk_arrival_wall_ms"] = int(third_arrival)
            out["ready_wall_ms"] = int(now_ms)
            out["emitted_wall_ms"] = int(emitted_ms)
            if "max_log_pd" in model_features and "max_log_pd" in extra:
                out["max_log_pd"] = float(extra["max_log_pd"])
            for column in FEATURE_COLUMNS:
                out[column] = float(features.get(column, 0.0))
            out_rows.append(out)
            state["counters"]["predictions"] += 1
            if alerted:
                state["counters"]["alerts"] += 1

    # ---------------------------------------------------------- input rows
    def handleInputRows(
        self,
        key: Any,
        rows: Iterable[pd.DataFrame],
        timerValues: TimerValues,
    ) -> Iterable[pd.DataFrame]:
        batch: list[dict[str, Any]] = []
        for pdf in rows:
            if pdf is None or pdf.empty:
                continue
            batch.extend(pdf.to_dict("records"))
        if not batch:
            return

        # Event-time order: chunks (end time) before heartbeats at the same
        # millisecond, then deterministic tie-breaks.
        batch.sort(
            key=lambda r: (
                int(r["event_ms"]),
                int(r["kind_priority"]),
                str(r.get("tiebreak") or ""),
            )
        )

        state = self._load()
        now_ms = int(time.time() * 1000)
        out_rows: list[dict[str, Any]] = []
        batch_max_wm: int | None = state.get("wm_ms")
        triggers: list[dict[str, Any]] = []
        heartbeat_times: set[int] = set()

        # Pass 1: feed chunks through the per-station UC1 processors in event
        # time order; collect the emitted TRIGGER_ON records and the distinct
        # heartbeat seconds (the clock ticks of the association engine).
        for row in batch:
            event_ms = int(row["event_ms"])
            if batch_max_wm is None or event_ms > batch_max_wm:
                batch_max_wm = event_ms
            kind = str(row.get("kind") or "")
            if kind == "heartbeat":
                state["counters"]["heartbeats"] += 1
                heartbeat_times.add(event_ms)
                continue

            payload_text = row.get("payload")
            if payload_text is None:
                continue
            try:
                payload = json.loads(str(payload_text))
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            seed_id = payload.get("seed_id")
            if seed_id is None:
                continue
            seed_id = str(seed_id)
            if seed_id not in self.sensitivities:
                continue
            samples = payload.get("samples")
            sampling_rate = payload.get("sampling_rate")
            start_event_ms = payload.get("start_event_ms")
            if samples is None or sampling_rate in (None, 0) or start_event_ms is None:
                continue
            sampling_rate = float(sampling_rate)
            if sampling_rate <= 0:
                continue
            start_event_ms = int(start_event_ms)
            payload["seed_id"] = seed_id
            payload["start_event_ms"] = start_event_ms
            payload["sampling_rate"] = sampling_rate
            payload["samples"] = list(samples)

            # Arrival wall time: processing wall clock when the microbatch
            # ingests the chunk (Kafka record timestamps carry event time in
            # the reference replay, so they cannot be used as wall time).
            raw_ingest = row.get("ingest_wall_ms")
            try:
                ingest_ms = int(raw_ingest)
            except (TypeError, ValueError):
                ingest_ms = 0
            arrival_wall_ms = ingest_ms if ingest_ms > 0 else now_ms
            payload["arrival_wall_ms"] = arrival_wall_ms

            channel = state["uc1"].get(seed_id)
            if channel is None:
                channel = ChannelState(
                    seed_id=seed_id, sensitivity=self.sensitivities[seed_id]
                )
                state["uc1"][seed_id] = channel
            buffer = state["buffers"].setdefault(seed_id, [])
            # Raw chunk buffer for the 3 s P-wave windows; duplicates kept once.
            if not any(int(c["start_event_ms"]) == start_event_ms for c in buffer):
                buffer.append(
                    {
                        "start_event_ms": start_event_ms,
                        "sampling_rate": sampling_rate,
                        "samples": payload["samples"],
                        "arrival_wall_ms": arrival_wall_ms,
                    }
                )
                buffer.sort(key=lambda c: int(c["start_event_ms"]))

            result = self.uc1.process_record(channel, payload, self.run_id)
            triggers.extend(self._collect_triggers(result))
            state["counters"]["chunks"] += 1

        # Release the chunks still buffered behind their allowed lateness at
        # the batch's event-time frontier (mirrors UC1's watermark timer).
        if batch_max_wm is not None:
            frontier = int(batch_max_wm)
            for seed_id in sorted(state["uc1"]):
                channel = state["uc1"][seed_id]
                if channel.watermark_ms is not None and int(channel.watermark_ms) >= frontier:
                    continue
                result = self.uc1.process_record(
                    channel,
                    {"type": "heartbeat", "event_ms": frontier},
                    self.run_id,
                )
                triggers.extend(self._collect_triggers(result))

        # Pass 2: deterministic event-time merge of triggers (before a clock
        # tick at the same millisecond) and distinct heartbeat ticks.  This is
        # the order the reference UC2 job sees on the trigger/catalog topics.
        triggers.sort(
            key=lambda t: (int(t["trigger_event_ms"]), str(t["seed_id"]))
        )
        last_clock = state.get("clock_ms")
        ticks = sorted(
            h
            for h in heartbeat_times
            if last_clock is None or h > int(last_clock)
        )
        trigger_index = 0
        for tick_ms in ticks:
            while (
                trigger_index < len(triggers)
                and int(triggers[trigger_index]["trigger_event_ms"]) <= tick_ms
            ):
                self._feed_trigger(state, triggers[trigger_index], out_rows, now_ms)
                trigger_index += 1
            self._advance_clock(state, tick_ms, out_rows, now_ms)
        while trigger_index < len(triggers):
            self._feed_trigger(state, triggers[trigger_index], out_rows, now_ms)
            trigger_index += 1

        # Complete pending 3 s windows (including candidates created in this batch).
        self._check_pending(state, out_rows, now_ms, batch_max_wm)

        # Prune per-station seen_starts like the UC1 processor does.
        for channel in state["uc1"].values():
            if (
                len(channel.seen_starts) >= SEEN_STARTS_PRUNE_THRESHOLD
                and channel.watermark_ms is not None
            ):
                cutoff = int(channel.watermark_ms) - SEEN_STARTS_RETENTION_MS
                channel.seen_starts = {s for s in channel.seen_starts if s >= cutoff}

        # Drop station-time bookkeeping for candidates that got discarded
        # before reaching PRELIMINARY (or were already consumed).
        engine: Uc2Engine = state["uc2"]
        for cid in list(state["cand_station_times"]):
            if cid not in engine.candidates:
                state["cand_station_times"].pop(cid, None)

        # Prune raw chunk buffers: keep recent data plus whatever pending
        # windows still need.
        if batch_max_wm is not None:
            cutoff = float(batch_max_wm) - BUFFER_RETENTION_MS
            pending = state["pending"]
            if pending:
                min_trigger = min(
                    int(t)
                    for request in pending.values()
                    for t in request["trigger_times"]
                )
                cutoff = min(cutoff, float(min_trigger) - 4000.0)
            for seed_id, buffer in list(state["buffers"].items()):
                kept = [c for c in buffer if self._chunk_end_ms(c) >= cutoff]
                if kept:
                    state["buffers"][seed_id] = kept
                else:
                    state["buffers"].pop(seed_id, None)

        state["wm_ms"] = batch_max_wm
        self._save(state)

        if out_rows:
            yield pd.DataFrame(out_rows, columns=OUTPUT_COLUMNS)

    # ------------------------------------------------------------- timers
    def handleExpiredTimer(
        self,
        key: Any,
        timerValues: TimerValues,
        expiredTimerInfo: ExpiredTimerInfo,
    ) -> Iterable[pd.DataFrame]:
        # No Spark timers are registered: heartbeats/chunks carry the clock and
        # pending windows complete when their chunks are buffered.
        return None

    def close(self) -> None:
        return None
