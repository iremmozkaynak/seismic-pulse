"""Spark Structured Streaming stateful processor for UC2 candidate tracking.

The association and matching rules live in
:class:`seismic_pulse.core.uc2_engine.Uc2Engine` (which mirrors the reference
``AssociationProcessor`` and ``CatalogMatcher``).  Both inputs - UC1 trigger
records and the catalog feed (publications, revisions, slot ticks and
heartbeats) - are routed into a single global key, so the engine state is one
JSON blob in RocksDB keyed state.

Event-time handling uses the same one-day watermark shift as UC1: Spark's
watermark is ``max_event_time - D`` and every timer deadline is registered at
``deadline - D``; inside the processor the core watermark is recovered as
``wm_spark + D``.  This keeps late rows from being dropped by Spark's stateful
operator while preserving exact core event-time semantics.

Two kinds of event-time timers are maintained from the engine state:

* association expiry (``first_trigger + 15 s + 1 ms``) closes candidates that
  never reached four stations as ``DISCARDED``,
* the unmatched deadline (``first_trigger + 24 h``) moves confirmed, still
  unmatched candidates to ``UNMATCHED``.

Timers let both transitions happen on quiet input as well (no trigger or
catalog publication needed to advance the clock).
"""
from __future__ import annotations

import json
import math
import time
from typing import Any, Iterable

import pandas as pd
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.streaming.stateful_processor import ExpiredTimerInfo, TimerValues
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from seismic_pulse.core.uc2_engine import Uc2Engine
from seismic_pulse.streaming.uc1_stateful import WATERMARK_DELAY_MS

# All UC2 records share one key: association is global across stations and the
# catalog matcher is a single state machine.
GLOBAL_KEY = "__uc2_global__"

# The engine state is a JSON document that grows to several megabytes (the
# catalog working set dominates).  Spark 4.0's transformWithState state server
# transports ValueState/MapState updates as one protobuf message and parses it
# with a single socket read, which truncates multi-megabyte values.  ListState
# transfers its rows as an Arrow stream instead, so the blob is stored as a
# list of string chunks and reassembled on load.
STATE_CHUNK_CHARS = 1_048_576


def _field(name: str, data_type: Any, nullable: bool = False) -> StructField:
    return StructField(name, data_type, nullable)


# Candidate contract columns (contract/avro/candidates_avro.avsc).
OUTPUT_SCHEMA = StructType(
    [
        _field("run_id", StringType()),
        _field("candidate_id", StringType()),
        _field("state", StringType()),
        _field("first_trigger_event_ms", LongType()),
        _field("stations", ArrayType(StringType(), containsNull=False)),
        _field("catalog_event_id", StringType(), nullable=True),
        _field("catalog_version", IntegerType(), nullable=True),
    ]
)

OUTPUT_COLUMNS = [f.name for f in OUTPUT_SCHEMA.fields]


class Uc2StatefulProcessor(StatefulProcessor):
    """Single-key stateful UC2 association + catalog matching processor."""

    def __init__(
        self,
        *,
        run_id: str,
        stations: dict[str, tuple[float, float]],
        watermark_shift_ms: int = WATERMARK_DELAY_MS,
        state_chunk_chars: int = STATE_CHUNK_CHARS,
    ) -> None:
        if watermark_shift_ms < 0:
            raise ValueError("watermark_shift_ms cannot be negative")
        if state_chunk_chars <= 0:
            raise ValueError("state_chunk_chars must be positive")
        self.run_id = run_id
        self.stations = {
            str(k): (float(v[0]), float(v[1])) for k, v in stations.items()
        }
        self.watermark_shift_ms = int(watermark_shift_ms)
        self.state_chunk_chars = int(state_chunk_chars)
        self._handle: StatefulProcessorHandle | None = None
        self._state: Any = None

    # ------------------------------------------------------------------ init
    def init(self, handle: StatefulProcessorHandle) -> None:
        self._handle = handle
        self._state = handle.getListState("uc2_state_chunks", "value STRING")

    # ------------------------------------------------------- watermark/timers
    def _core_watermark(self, timerValues: TimerValues) -> int:
        wm_spark = int(timerValues.getCurrentWatermarkInMs())
        if wm_spark <= 0:
            return 0
        return wm_spark + self.watermark_shift_ms

    def _to_expiry(self, deadline_ms: int) -> int:
        return int(deadline_ms) - self.watermark_shift_ms

    def _to_deadline(self, expiry_ms: int) -> int:
        return int(expiry_ms) + self.watermark_shift_ms

    # -------------------------------------------------------------- state io
    def _load(self) -> tuple[Uc2Engine | None, int | None]:
        chunks = [str(row[0]) for row in self._state.get()]
        if not chunks:
            return None, None
        payload = json.loads("".join(chunks))
        engine = Uc2Engine.from_dict(
            payload["engine"],
            run_id=self.run_id,
            stations=self.stations,
        )
        next_timer = payload.get("next_timer_ms")
        return engine, (None if next_timer is None else int(next_timer))

    def _save(self, engine: Uc2Engine, next_timer_ms: int | None) -> None:
        blob = {
            "engine": engine.to_dict(),
            "next_timer_ms": next_timer_ms,
        }
        text = json.dumps(blob, separators=(",", ":"))
        size = self.state_chunk_chars
        chunks = [
            (text[start : start + size],) for start in range(0, len(text), size)
        ]
        self._state.put(chunks if chunks else [("",)])

    def _reschedule_timer(self, previous: int | None, new: int | None) -> None:
        assert self._handle is not None
        if previous is not None and previous != new:
            self._handle.deleteTimer(self._to_expiry(previous))
        if new is not None and new != previous:
            self._handle.registerTimer(self._to_expiry(new))

    # ---------------------------------------------------------------- output
    @staticmethod
    def _rows_to_pandas(rows: list[dict[str, Any]]) -> pd.DataFrame:
        frame = pd.DataFrame(rows, columns=OUTPUT_COLUMNS)
        # Keep nullable columns as object (Python int/None) so Arrow converts
        # them to nullable integer/string instead of float NaN.
        frame["catalog_event_id"] = pd.Series(
            [row["catalog_event_id"] for row in rows],
            index=frame.index,
            dtype=object,
        )
        frame["catalog_version"] = pd.Series(
            [row["catalog_version"] for row in rows],
            index=frame.index,
            dtype=object,
        )
        return frame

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

        # Deterministic event-time order: by event time, triggers before
        # catalog rows at the same millisecond, then deterministic tie-breaks
        # (trigger id for triggers, topic-partition offset for catalog rows).
        batch.sort(
            key=lambda row: (
                int(row["event_ms"]),
                int(row["kind_priority"]),
                str(row["tiebreak"]),
            )
        )

        engine, previous_timer = self._load()
        if engine is None:
            engine = Uc2Engine(self.run_id, self.stations)

        out: list[dict[str, Any]] = []
        for row in batch:
            payload_text = row.get("payload")
            if payload_text is None:
                continue
            try:
                payload = json.loads(str(payload_text))
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue

            event_ms = row.get("event_ms")
            if event_ms is None:
                continue
            try:
                event_ms_int = int(event_ms)
            except (TypeError, ValueError):
                continue
            if isinstance(event_ms, float) and math.isnan(event_ms):
                continue

            record_kind = str(row.get("record_kind") or "")
            if record_kind == "trigger":
                # The derived trigger topic is a transport between jobs; the
                # trigger payload keeps its source run_id in the topic but the
                # UC2 engine tags outputs with the UC2 run_id.
                payload["run_id"] = self.run_id
                payload.setdefault("trigger_event_ms", event_ms_int)
                try:
                    out.extend(engine.process_trigger(payload))
                except ValueError:
                    # Unknown station / malformed trigger: skip the record.
                    continue
            elif record_kind == "catalog":
                message_type = payload.get("type")
                if message_type == "publication":
                    out.extend(
                        engine.process_catalog_publication(
                            payload, event_time_ms=event_ms_int
                        )
                    )
                elif message_type in ("heartbeat", "slot_tick"):
                    out.extend(engine.advance_clock(event_ms_int))
                else:
                    # Unknown catalog record: treat as a clock marker only.
                    out.extend(engine.advance_clock(event_ms_int))

        deadline = engine.next_deadline_ms()
        self._reschedule_timer(previous_timer, deadline)
        self._save(engine, deadline)

        if out:
            yield self._rows_to_pandas(out)

    # ------------------------------------------------------------- timers
    def handleExpiredTimer(
        self,
        key: Any,
        timerValues: TimerValues,
        expiredTimerInfo: ExpiredTimerInfo,
    ) -> Iterable[pd.DataFrame]:
        engine, _previous_timer = self._load()
        if engine is None:
            return

        expiry_ms = int(expiredTimerInfo.getExpiryTimeInMs())
        fired_deadline_ms = self._to_deadline(expiry_ms)
        watermark_ms = self._core_watermark(timerValues)
        target_ms = max(fired_deadline_ms, watermark_ms)

        out = engine.advance_clock(target_ms)

        # Spark deletes the fired timer after this handler returns; the next
        # deadline must be strictly later or it would be deleted with it.
        deadline = engine.next_deadline_ms()
        assert deadline is None or deadline > fired_deadline_ms, (
            f"timer did not advance: fired={fired_deadline_ms} "
            f"deadline={deadline} target={target_ms}"
        )
        assert self._handle is not None
        if deadline is not None:
            self._handle.registerTimer(self._to_expiry(deadline))
        self._save(engine, deadline)

        if out:
            yield self._rows_to_pandas(out)

    def close(self) -> None:
        return None
