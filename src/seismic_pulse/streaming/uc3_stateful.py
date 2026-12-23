"""Spark Structured Streaming stateful processor for UC3 regional profiles.

The latest-version catalog map and the point-in-time feature computation live
in :class:`seismic_pulse.core.uc3_profiles.Uc3Engine`.  Every record - catalog
publications/revisions and the 6-hourly slot ticks - is routed to one global
key, so the engine state is one JSON document stored as chunked ``ListState``
strings (the same transport workaround as UC2: Spark 4.0.1 truncates
multi-megabyte ValueState updates in its state server).

On each ``slot_tick`` the processor computes the UC3 features for all 140
cells, scores them with the shared model JSON through
:func:`seismic_pulse.ml.model.score_rows`, stores the base-rate forecast
``1 - exp(-7 * lambda)`` beside the prediction and tags slots before the live
warm-up boundary with ``is_warmup=True``.  Predictions are never rewritten:
every slot emits exactly one row per cell.

No event-time timers are needed: slot ticks are explicit records in the
catalog feed.  The one-day watermark shift keeps the same event-time semantics
as UC1/UC2 and prevents chronological replay rows from being dropped.
"""
from __future__ import annotations

import json
import math
import time
from typing import Any, Iterable

import pandas as pd
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.streaming.stateful_processor import TimerValues
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from seismic_pulse.core.uc3_profiles import FEATURE_NAMES, Uc3Engine
from seismic_pulse.ml.model import score_rows

GLOBAL_KEY = "__uc3_global__"
STATE_CHUNK_CHARS = 1_048_576


def _field(name: str, data_type: Any, nullable: bool = False) -> StructField:
    return StructField(name, data_type, nullable)


# One row per (cell, slot): features + forecast.  The sink projects this into
# region_profiles_pq and predictions_avro/predictions_pq.
OUTPUT_SCHEMA = StructType(
    [
        _field("cell", StringType()),
        _field("slot_ms", LongType()),
        _field("n_1d", IntegerType()),
        _field("n_7d", IntegerType()),
        _field("n_30d", IntegerType()),
        _field("n_m3_30d", IntegerType()),
        _field("max_mag_7d", DoubleType()),
        _field("hours_since_m3", DoubleType()),
        _field("rate_ratio_7d", DoubleType()),
        _field("fault_km", DoubleType()),
        _field("prediction", DoubleType()),
        _field("baseline", DoubleType()),
        _field("is_warmup", BooleanType()),
        _field("emitted_wall_ms", LongType()),
    ]
)

OUTPUT_COLUMNS = [f.name for f in OUTPUT_SCHEMA.fields]
_INT_COLUMNS = ("n_1d", "n_7d", "n_30d", "n_m3_30d")
_LONG_COLUMNS = ("slot_ms", "emitted_wall_ms")
_FLOAT_COLUMNS = (
    "max_mag_7d",
    "hours_since_m3",
    "rate_ratio_7d",
    "fault_km",
    "prediction",
    "baseline",
)


class Uc3StatefulProcessor(StatefulProcessor):
    """Single-key stateful UC3 regional profile and forecast processor."""

    def __init__(
        self,
        *,
        run_id: str,
        cells: list[str],
        fault_km: dict[str, float],
        climatology_cells: dict[str, dict[str, float]],
        model: dict[str, Any],
        warmup_until_ms: int = 0,
        state_chunk_chars: int = STATE_CHUNK_CHARS,
    ) -> None:
        if state_chunk_chars <= 0:
            raise ValueError("state_chunk_chars must be positive")
        self.run_id = run_id
        self.cells = list(cells)
        self.fault_km = {str(k): float(v) for k, v in fault_km.items()}
        self.climatology_cells = {
            str(k): {
                "weekly_m15": float(v["weekly_m15"]),
                "lambda_daily": float(v["lambda_daily"]),
            }
            for k, v in climatology_cells.items()
        }
        self.model = dict(model)
        self.warmup_until_ms = int(warmup_until_ms)
        self.state_chunk_chars = int(state_chunk_chars)
        self.baselines = {
            cell: 1.0 - math.exp(-7.0 * self.climatology_cells[cell]["lambda_daily"])
            for cell in self.cells
        }
        self._state: Any = None

    def init(self, handle: StatefulProcessorHandle) -> None:
        self._state = handle.getListState("uc3_state_chunks", "value STRING")

    # -------------------------------------------------------------- state io
    def _load(self) -> Uc3Engine:
        chunks = [str(row[0]) for row in self._state.get()]
        if not chunks:
            return Uc3Engine(self.cells, self.fault_km, self.climatology_cells)
        payload = json.loads("".join(chunks))
        return Uc3Engine.from_dict(
            payload, self.cells, self.fault_km, self.climatology_cells
        )

    def _save(self, engine: Uc3Engine) -> None:
        text = json.dumps(engine.to_dict(), separators=(",", ":"))
        size = self.state_chunk_chars
        chunks = [
            (text[start : start + size],) for start in range(0, len(text), size)
        ]
        self._state.put(chunks if chunks else [("",)])

    # --------------------------------------------------------------- output
    @staticmethod
    def _rows_to_pandas(rows: list[dict[str, Any]]) -> pd.DataFrame:
        frame = pd.DataFrame(rows, columns=OUTPUT_COLUMNS)
        for column in _INT_COLUMNS:
            frame[column] = frame[column].astype("int32")
        for column in _LONG_COLUMNS:
            frame[column] = frame[column].astype("int64")
        for column in _FLOAT_COLUMNS:
            frame[column] = frame[column].astype("float64")
        frame["is_warmup"] = frame["is_warmup"].astype("bool")
        frame["cell"] = frame["cell"].astype(object)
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

        batch.sort(key=lambda row: (int(row["event_ms"]), str(row["tiebreak"])))
        engine = self._load()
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

            msg_type = payload.get("type")
            if msg_type == "publication":
                if payload.get("available_at_ms") is None and row.get("event_ms") is not None:
                    payload["available_at_ms"] = int(row["event_ms"])
                engine.process_publication(payload)
            elif msg_type == "slot_tick":
                slot_val = payload.get("slot_ms", row.get("event_ms"))
                try:
                    slot_ms = int(slot_val)
                except (TypeError, ValueError):
                    continue
                feature_rows = engine.process_slot(slot_ms)
                feature_maps = [
                    {name: float(frow[name]) for name in FEATURE_NAMES}
                    for frow in feature_rows
                ]
                predictions = score_rows(self.model, feature_maps)
                emitted_wall_ms = int(time.time() * 1000)
                is_warmup = slot_ms < self.warmup_until_ms
                for frow, prediction in zip(feature_rows, predictions):
                    cell = frow["region_cell"]
                    out.append(
                        {
                            "cell": cell,
                            "slot_ms": slot_ms,
                            "n_1d": int(frow["n_1d"]),
                            "n_7d": int(frow["n_7d"]),
                            "n_30d": int(frow["n_30d"]),
                            "n_m3_30d": int(frow["n_m3_30d"]),
                            "max_mag_7d": float(frow["max_mag_7d"]),
                            "hours_since_m3": float(frow["hours_since_m3"]),
                            "rate_ratio_7d": float(frow["rate_ratio_7d"]),
                            "fault_km": float(frow["fault_km"]),
                            "prediction": float(prediction),
                            "baseline": float(self.baselines[cell]),
                            "is_warmup": bool(is_warmup),
                            "emitted_wall_ms": emitted_wall_ms,
                        }
                    )

        self._save(engine)
        if out:
            yield self._rows_to_pandas(out)

    def handleExpiredTimer(
        self,
        key: Any,
        timerValues: TimerValues,
        expiredTimerInfo: Any,
    ) -> Iterable[pd.DataFrame]:
        # UC3 does not register event-time timers; slot ticks drive the output.
        return

    def close(self) -> None:
        return None
