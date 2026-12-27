"""Spark Structured Streaming stateful processor for UC1 station triggers.

The signal-processing and event-time ordering logic stays in
:mod:`seismic_pulse.core.uc1_triggers` (``Uc1Processor`` / ``ChannelState``).
This module adapts it to Spark's ``transformWithStateInPandas`` API:

* keyed state is one ``ChannelState`` JSON blob per ``seed_id`` (plus a few
  wrapper fields such as the next timer deadline and a bounded-flush flag),
  stored split across small ``ValueState`` chunks (see ``STATE_CHUNK_*``),
* Spark's global event-time watermark (driven by the record ``event_time``
  column: chunk end for waveforms, ``event_ms`` for heartbeats) is fed to the
  core processor as synthetic heartbeat records,
* one event-time timer per station advances quiet channels, releases buffered
  chunks when their allowed lateness expires and emits per-minute
  station-health rows,
* an optional flush deadline calls ``Uc1Processor.flush`` once when the
  watermark reaches the end of a bounded replay window.

Watermark delay and timer shift
-------------------------------
Spark's stateful operators drop input rows whose event time falls behind the
propagated watermark.  With zero delay that would discard delayed chunks that
the core UC1 processor is supposed to handle itself (duplicates, too-late side
output, buffered reordering) and would break out-of-order replays such as the
``reversed`` ordering fixture.

Instead the query sets a large watermark delay ``D = WATERMARK_DELAY_MS``
(one day, far longer than any replay skew).  Spark's watermark is then
``wm_spark = max_event_time - D``: every row passes the late-row filter, and
Spark's watermark still advances monotonically with the observed event time.
All deadlines are shifted by ``-D`` when registered as Spark timers, and
Spark's watermark (in ``handleInputRows`` and ``handleExpiredTimer``) is
shifted back by ``+D`` to recover the core event-time watermark
``wm_core = max_event_time``.  A timer expiring when ``wm_spark >= deadline -
D`` therefore fires exactly when ``wm_core >= deadline``, matching the core
watermark semantics while keeping the keyed state and timers in Spark.

Input rows passed to :class:`Uc1StatefulProcessor` must have the columns
``payload`` (the raw UTF-8 JSON value from Kafka) and ``order_key`` (Kafka
offset, used to preserve the per-partition arrival order for a station).  The
grouping key is the partition key: the ``seed_id`` for waveform chunks and
``HEARTBEAT_KEY`` for heartbeats (reference heartbeats have no key).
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
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from seismic_pulse.core.uc1_triggers import ChannelState, Uc1Output, Uc1Processor

# Grouping key used for heartbeat records.  Heartbeats have no seed_id; they do
# not create station state, they only advance Spark's global event-time
# watermark, which in turn drives the per-station timers.
HEARTBEAT_KEY = "__heartbeat__"

# Watermark delay D used by the streaming query (see module docstring).
WATERMARK_DELAY_MS = 86_400_000
WATERMARK_DELAY = f"{WATERMARK_DELAY_MS // 1000} seconds"

RECORD_TRIGGER = "trigger"
RECORD_STATION_HEALTH = "station_health"
RECORD_LATE_CHUNK = "late_chunk"

_HEALTH_MINUTE_MS = 60_000

# Spark 4.0.1's TransformWithStateInPandasStateServer reads a state-request
# protobuf message with a single ``inputStream.read(messageBytes)`` call (fixed
# upstream to ``readFully`` in 4.0.2).  For messages of 8 KiB or more the read
# can return short and the zero-padded tail then breaks unpickling on the JVM
# ("invalid pickle opcode: 0" on ValueState.update).  The UC1 JSON blob grows
# with ``seen_starts`` (about 50 KB after one hour at one chunk per second), so
# it is persisted in value states ``channel_state``, ``channel_state_1``, ...:
# chunk 0 carries a ``"<count>:<first piece>"`` header, each piece is at most
# STATE_CHUNK_CHARS characters, which keeps every request well below 8 KiB.
STATE_NAME = "channel_state"
STATE_CHUNK_STATES = 32
STATE_CHUNK_CHARS = 3072


def _field(name: str, data_type: Any) -> StructField:
    # Every row produced by this processor populates every output column (unused
    # contract columns get type-appropriate defaults), so fields are non-null.
    # Non-nullable fields keep Spark's Avro writer schema free of unions and
    # compatible with contract/avro/*.avsc.
    return StructField(name, data_type, nullable=False)


# One unified output schema for all record types; the job routes each
# record_type to its contract table (triggers / station_health) or side output.
OUTPUT_SCHEMA = StructType(
    [
        _field("record_type", StringType()),
        _field("run_id", StringType()),
        _field("seed_id", StringType()),
        _field("trigger_id", StringType()),
        _field("kind", StringType()),
        _field("trigger_event_ms", LongType()),
        _field("peak_ratio", DoubleType()),
        _field("emitted_wall_ms", LongType()),
        _field("minute_event_ms", LongType()),
        _field("chunks", IntegerType()),
        _field("duplicates", IntegerType()),
        _field("chunks_too_late", IntegerType()),
        _field("gap_seconds", DoubleType()),
        _field("mean_delay_ms", LongType()),
        _field("late_start_event_ms", LongType()),
        _field("late_end_event_ms", DoubleType()),
        _field("late_reason", StringType()),
    ]
)

OUTPUT_COLUMNS = [f.name for f in OUTPUT_SCHEMA.fields]


def _key_to_string(key: Any) -> str:
    if isinstance(key, (tuple, list)):
        return str(key[0])
    return str(key)


def make_trigger_id(seed_id: str, kind: str, trigger_event_ms: int) -> str:
    """Deterministic trigger identifier independent of wall-clock time."""
    return f"{seed_id}:{kind}:{int(trigger_event_ms)}"


class Uc1StatefulProcessor(StatefulProcessor):
    """Keyed stateful UC1 processor for ``transformWithStateInPandas``."""

    def __init__(
        self,
        *,
        run_id: str,
        sensitivities: dict[str, float],
        lateness_ms: int = 1000,
        trigger_on_ratio: float = 4.0,
        trigger_off_ratio: float = 1.5,
        flush_at_ms: int | None = None,
        watermark_shift_ms: int = WATERMARK_DELAY_MS,
        seen_retention_ms: int = 3_600_000,
        seen_prune_threshold: int = 4096,
    ) -> None:
        if lateness_ms < 0:
            raise ValueError("lateness_ms cannot be negative")
        if watermark_shift_ms < 0:
            raise ValueError("watermark_shift_ms cannot be negative")
        self.run_id = run_id
        self.sensitivities = {str(k): float(v) for k, v in sensitivities.items()}
        self.lateness_ms = int(lateness_ms)
        self.trigger_on_ratio = float(trigger_on_ratio)
        self.trigger_off_ratio = float(trigger_off_ratio)
        self.flush_at_ms = None if flush_at_ms is None else int(flush_at_ms)
        self.watermark_shift_ms = int(watermark_shift_ms)
        self.seen_retention_ms = int(seen_retention_ms)
        self.seen_prune_threshold = int(seen_prune_threshold)
        self.uc1 = Uc1Processor(
            lateness_ms=self.lateness_ms,
            trigger_on_ratio=self.trigger_on_ratio,
            trigger_off_ratio=self.trigger_off_ratio,
        )
        self._handle: StatefulProcessorHandle | None = None
        self._states: list[Any] = []
        self._chunk_counts: dict[str, int] = {}

    # ------------------------------------------------------------------ init
    def init(self, handle: StatefulProcessorHandle) -> None:
        self._handle = handle
        self._states = [
            handle.getValueState(
                STATE_NAME if i == 0 else f"{STATE_NAME}_{i}", "value STRING"
            )
            for i in range(STATE_CHUNK_STATES)
        ]
        self._chunk_counts = {}

    # ------------------------------------------------------- watermark/timers
    def _core_watermark(self, timerValues: TimerValues) -> int:
        """Convert Spark's (shifted) watermark to the core event-time watermark."""
        wm_spark = int(timerValues.getCurrentWatermarkInMs())
        if wm_spark <= 0:
            return 0
        return wm_spark + self.watermark_shift_ms

    def _to_expiry(self, deadline_ms: int) -> int:
        return int(deadline_ms) - self.watermark_shift_ms

    def _to_deadline(self, expiry_ms: int) -> int:
        return int(expiry_ms) + self.watermark_shift_ms

    # --------------------------------------------------------------- helpers
    def _sensitivity_for(self, seed_id: str) -> float:
        try:
            return self.sensitivities[seed_id]
        except KeyError as exc:
            raise ValueError(
                f"Unknown station {seed_id!r}: no sensitivity in stations.csv"
            ) from exc

    @staticmethod
    def _chunk_end_ms(record: dict[str, Any]) -> float:
        return float(record["start_event_ms"]) + len(record["samples"]) * 1000.0 / float(
            record["sampling_rate"]
        )

    def _load(self) -> tuple[ChannelState, bool, int | None] | None:
        raw = self._states[0].get()
        if raw is None:
            return None
        head = str(raw[0])
        if head.startswith("{"):
            # Single-blob layout (checkpoints written before state chunking).
            text = head
            count = 1
        else:
            count_str, sep, first = head.partition(":")
            if not sep:
                raise ValueError("corrupt UC1 state chunk header")
            count = int(count_str)
            if count < 1 or count > STATE_CHUNK_STATES:
                raise ValueError(f"invalid UC1 state chunk count {count}")
            parts = [first]
            for i in range(1, count):
                chunk = self._states[i].get()
                if chunk is None:
                    raise ValueError(f"missing UC1 state chunk {i} of {count}")
                parts.append(str(chunk[0]))
            text = "".join(parts)
        payload = json.loads(text)
        state = ChannelState.from_dict(payload["channel"])
        self._chunk_counts[state.seed_id] = count
        flushed = bool(payload.get("flushed", False))
        next_timer = payload.get("next_timer_ms")
        return state, flushed, (None if next_timer is None else int(next_timer))

    def _save(
        self,
        state: ChannelState,
        flushed: bool,
        next_timer_ms: int | None,
    ) -> None:
        blob = {
            "channel": state.to_dict(),
            "flushed": bool(flushed),
            "next_timer_ms": next_timer_ms,
        }
        text = json.dumps(blob, separators=(",", ":"))
        count = max(1, (len(text) + STATE_CHUNK_CHARS - 1) // STATE_CHUNK_CHARS)
        if count > STATE_CHUNK_STATES:
            raise RuntimeError(
                f"UC1 state for {state.seed_id} needs {count} chunks "
                f"({len(text)} chars); capacity is "
                f"{STATE_CHUNK_STATES * STATE_CHUNK_CHARS} chars"
            )
        previous = self._chunk_counts.get(state.seed_id, count)
        for i in range(count):
            piece = text[i * STATE_CHUNK_CHARS : (i + 1) * STATE_CHUNK_CHARS]
            value = f"{count}:{piece}" if i == 0 else piece
            self._states[i].update((value,))
        for i in range(count, previous):
            self._states[i].clear()
        self._chunk_counts[state.seed_id] = count

    def _next_deadline(self, state: ChannelState, flushed: bool) -> int | None:
        """Next deadline on the core event-time axis (unshifted)."""
        candidates: list[int] = []

        if state.pending_chunks:
            front_end = self._chunk_end_ms(state.pending_chunks[0])
            candidates.append(int(math.ceil(front_end + self.lateness_ms)))

        if state.health_minute_ms is not None:
            candidates.append(int(state.health_minute_ms) + _HEALTH_MINUTE_MS)

        if self.flush_at_ms is not None and not flushed:
            candidates.append(int(self.flush_at_ms))

        return min(candidates) if candidates else None

    def _reschedule_timer(self, previous: int | None, new: int | None) -> None:
        assert self._handle is not None
        if previous is not None and previous != new:
            self._handle.deleteTimer(self._to_expiry(previous))
        if new is not None and new != previous:
            self._handle.registerTimer(self._to_expiry(new))

    def _prune_seen_starts(self, state: ChannelState) -> None:
        if len(state.seen_starts) < self.seen_prune_threshold:
            return
        if self.seen_retention_ms <= 0 or state.watermark_ms is None:
            return
        cutoff = int(state.watermark_ms) - self.seen_retention_ms
        state.seen_starts = {s for s in state.seen_starts if s >= cutoff}

    def _advance_with_heartbeat(
        self,
        state: ChannelState,
        event_ms: int,
        out: list[dict[str, Any]],
    ) -> None:
        """Apply a synthetic heartbeat at ``event_ms`` via the core processor.

        This mirrors the per-second heartbeats of the reference producer:
        event time (watermark and health minutes) advances for quiet stations,
        ready buffered chunks are released, and health records are emitted for
        every crossed minute.
        """
        if event_ms <= 0:
            return
        result = self.uc1.process_record(
            state,
            {"type": "heartbeat", "event_ms": int(event_ms)},
            self.run_id,
        )
        out.extend(self._convert_output(result))

    def _convert_output(self, result: Uc1Output) -> list[dict[str, Any]]:
        now_ms = int(time.time() * 1000)
        rows: list[dict[str, Any]] = []

        for trigger in result.triggers:
            trigger_event_ms = int(trigger["trigger_event_ms"])
            rows.append(
                {
                    "record_type": RECORD_TRIGGER,
                    "run_id": self.run_id,
                    "seed_id": str(trigger["seed_id"]),
                    "trigger_id": make_trigger_id(
                        str(trigger["seed_id"]),
                        str(trigger["kind"]),
                        trigger_event_ms,
                    ),
                    "kind": str(trigger["kind"]),
                    "trigger_event_ms": trigger_event_ms,
                    "peak_ratio": float(trigger["peak_ratio"]),
                    "emitted_wall_ms": now_ms,
                    "minute_event_ms": 0,
                    "chunks": 0,
                    "duplicates": 0,
                    "chunks_too_late": 0,
                    "gap_seconds": 0.0,
                    "mean_delay_ms": 0,
                    "late_start_event_ms": 0,
                    "late_end_event_ms": 0.0,
                    "late_reason": "",
                }
            )

        for health in result.station_health:
            rows.append(
                {
                    "record_type": RECORD_STATION_HEALTH,
                    "run_id": self.run_id,
                    "seed_id": str(health["seed_id"]),
                    "trigger_id": "",
                    "kind": "",
                    "trigger_event_ms": 0,
                    "peak_ratio": 0.0,
                    "emitted_wall_ms": now_ms,
                    "minute_event_ms": int(health["minute_event_ms"]),
                    "chunks": int(health["chunks"]),
                    "duplicates": int(health["duplicates"]),
                    "chunks_too_late": int(health["chunks_too_late"]),
                    "gap_seconds": float(health["gap_seconds"]),
                    "mean_delay_ms": int(health["mean_delay_ms"]),
                    "late_start_event_ms": 0,
                    "late_end_event_ms": 0.0,
                    "late_reason": "",
                }
            )

        for late in result.late_chunks:
            rows.append(
                {
                    "record_type": RECORD_LATE_CHUNK,
                    "run_id": self.run_id,
                    "seed_id": str(late["seed_id"]),
                    "trigger_id": "",
                    "kind": "",
                    "trigger_event_ms": 0,
                    "peak_ratio": 0.0,
                    "emitted_wall_ms": now_ms,
                    "minute_event_ms": 0,
                    "chunks": 0,
                    "duplicates": 0,
                    "chunks_too_late": 0,
                    "gap_seconds": 0.0,
                    "mean_delay_ms": 0,
                    "late_start_event_ms": int(late["start_event_ms"]),
                    "late_end_event_ms": float(late["end_event_ms"]),
                    "late_reason": str(late["reason"]),
                }
            )

        return rows

    @staticmethod
    def _rows_to_pandas(rows: list[dict[str, Any]]) -> pd.DataFrame:
        return pd.DataFrame(rows, columns=OUTPUT_COLUMNS)

    def _finish(
        self,
        state: ChannelState,
        flushed: bool,
        *,
        watermark_ms: int,
        prune: bool,
    ) -> tuple[list[dict[str, Any]], bool, int | None]:
        """Flush at the bounded end if reached, prune, compute next deadline."""
        extra_rows: list[dict[str, Any]] = []
        if (
            self.flush_at_ms is not None
            and not flushed
            and watermark_ms >= self.flush_at_ms
        ):
            tail = self.uc1.flush(state, self.run_id)
            extra_rows.extend(self._convert_output(tail))
            flushed = True

        if prune:
            self._prune_seen_starts(state)
        deadline = self._next_deadline(state, flushed)
        return extra_rows, flushed, deadline

    # ---------------------------------------------------------- input rows
    def handleInputRows(
        self,
        key: Any,
        rows: Iterable[pd.DataFrame],
        timerValues: TimerValues,
    ) -> Iterable[pd.DataFrame]:
        key_str = _key_to_string(key)

        if key_str == HEARTBEAT_KEY:
            # Heartbeats only drive Spark's global watermark through their
            # event_time column; they never create station state.
            for _ in rows:
                pass
            return

        batch_rows: list[dict[str, Any]] = []
        for pdf in rows:
            if pdf.empty:
                continue
            batch_rows.extend(pdf.to_dict("records"))

        if not batch_rows:
            return

        # Kafka offset preserves per-partition arrival order for a station.
        batch_rows.sort(key=lambda r: int(r["order_key"]))

        loaded = self._load()
        if loaded is None:
            state = ChannelState(
                seed_id=key_str,
                sensitivity=self._sensitivity_for(key_str),
            )
            flushed = False
            previous_timer: int | None = None
        else:
            state, flushed, previous_timer = loaded

        watermark_ms = self._core_watermark(timerValues)
        out: list[dict[str, Any]] = []

        # Apply the global watermark observed at the start of this batch, like
        # heartbeats advancing every station between micro-batches.
        if watermark_ms > 0:
            self._advance_with_heartbeat(state, watermark_ms, out)

        for row in batch_rows:
            record = json.loads(str(row["payload"]))
            record.setdefault("seed_id", key_str)
            result = self.uc1.process_record(state, record, self.run_id)
            out.extend(self._convert_output(result))

        extra, flushed, deadline = self._finish(
            state,
            flushed,
            watermark_ms=watermark_ms,
            prune=True,
        )
        out.extend(extra)
        self._reschedule_timer(previous_timer, deadline)
        self._save(state, flushed, deadline)

        if out:
            yield self._rows_to_pandas(out)

    # ------------------------------------------------------------- timers
    def handleExpiredTimer(
        self,
        key: Any,
        timerValues: TimerValues,
        expiredTimerInfo: ExpiredTimerInfo,
    ) -> Iterable[pd.DataFrame]:
        key_str = _key_to_string(key)
        if key_str == HEARTBEAT_KEY:
            return

        loaded = self._load()
        if loaded is None:
            return

        state, flushed, _previous_timer = loaded
        expiry_ms = int(expiredTimerInfo.getExpiryTimeInMs())
        fired_deadline_ms = self._to_deadline(expiry_ms)
        watermark_ms = self._core_watermark(timerValues)
        target_ms = max(fired_deadline_ms, watermark_ms)

        # Never advance past the bounded end before flushing.
        if self.flush_at_ms is not None and not flushed:
            target_ms = min(target_ms, int(self.flush_at_ms))

        out: list[dict[str, Any]] = []
        self._advance_with_heartbeat(state, target_ms, out)

        extra, flushed, deadline = self._finish(
            state,
            flushed,
            watermark_ms=target_ms,
            prune=True,
        )
        out.extend(extra)

        # Spark deletes the fired timer after this handler returns; the next
        # deadline must be strictly later or it would be deleted with it.
        assert self._handle is not None
        assert deadline is None or deadline > fired_deadline_ms, (
            f"timer did not advance: key={key_str} fired={fired_deadline_ms} "
            f"deadline={deadline} target={target_ms}"
        )
        if deadline is not None:
            self._handle.registerTimer(self._to_expiry(deadline))
        self._save(state, flushed, deadline)

        if out:
            yield self._rows_to_pandas(out)

    def close(self) -> None:
        return None
