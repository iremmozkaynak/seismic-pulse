"""UC3 regional profiles: latest-version catalog map and point-in-time features.

The engine keeps the latest known version of every catalog event, keyed by
``event_id`` (highest version wins, duplicate or older publications are
ignored).  A revision replaces the event's cell, origin time and magnitude, so
each earthquake counts exactly once, in its current cell.

At every slot tick (00, 06, 12, 18 UTC) the engine computes the reference
features for all 140 half-degree cells, quiet cells included, using only
events whose latest version has ``available_at <= slot_ms`` and counting by
``origin_ms``:

``n_1d``, ``n_7d``, ``n_30d``
    events with magnitude >= 1.5 whose origin is in ``(t - window, t]``
``n_m3_30d``
    events with magnitude >= 3.0 in ``(t - 30 days, t]``
``max_mag_7d``
    largest magnitude of any event in ``(t - 7 days, t]`` (0.0 if none)
``hours_since_m3``
    hours since the latest M >= 3 origin time, capped at 8760 (8760 if none)
``rate_ratio_7d``
    ``n_7d`` divided by the cell's long-term weekly average of M >= 1.5
    events (climatology from the training period)
``fault_km``
    mapped fault length in the cell (static from ``regions.geojson``)

The core is pure Python and JSON serialisable so the Spark stateful processor
and the bounded training/replay jobs share the same feature functions.
"""
from __future__ import annotations

import bisect
import csv
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator

DAY_MS = 86_400_000
HOUR_MS = 3_600_000
WINDOW_1D_MS = DAY_MS
WINDOW_7D_MS = 7 * DAY_MS
WINDOW_30D_MS = 30 * DAY_MS
LABEL_HORIZON_MS = 7 * DAY_MS
LABEL_MATURITY_MS = 14 * DAY_MS
SLOT_INTERVAL_MS = 6 * HOUR_MS
HOURS_SINCE_M3_CAP = 8760.0
M15_THRESHOLD = 1.5
M3_THRESHOLD = 3.0

CELL_LAT0 = 32.0
CELL_LAT1 = 37.0
CELL_LON0 = -121.0
CELL_LON1 = -114.0
CELL_STEP = 0.5

FEATURE_NAMES: tuple[str, ...] = (
    "n_1d",
    "n_7d",
    "n_30d",
    "n_m3_30d",
    "max_mag_7d",
    "hours_since_m3",
    "rate_ratio_7d",
    "fault_km",
)

# Sort sentinel: larger than any event id string.
_MAX_EID = "\uffff"


def cell_id(lat: float, lon: float) -> str | None:
    """South-west corner id of the 0.5 degree cell, same grid as regions.geojson."""
    if not (CELL_LAT0 <= lat < CELL_LAT1 and CELL_LON0 <= lon < CELL_LON1):
        return None
    lat_i = int((lat - CELL_LAT0) // CELL_STEP)
    lon_i = int((lon - CELL_LON0) // CELL_STEP)
    lat_v = CELL_LAT0 + lat_i * CELL_STEP
    lon_v = CELL_LON0 + lon_i * CELL_STEP
    return f"{lat_v:.1f}_{lon_v:.1f}"


def load_regions(regions_geojson: str | Path) -> dict[str, float]:
    """Return ``{region_cell: fault_km}`` in file order (all 140 cells)."""
    with open(regions_geojson, encoding="utf-8") as fh:
        data = json.load(fh)
    out: dict[str, float] = {}
    for feature in data["features"]:
        props = feature["properties"]
        out[str(props["region_cell"])] = float(props["fault_km"])
    if not out:
        raise ValueError(f"{regions_geojson}: no region cells found")
    return out


def to_epoch_ms(value: Any) -> int:
    """Convert epoch milliseconds (int/float) or an ISO-8601 UTC string to ms."""
    if isinstance(value, bool):
        raise ValueError(f"invalid timestamp: {value!r}")
    if isinstance(value, (int, float)):
        if isinstance(value, float) and math.isnan(value):
            raise ValueError("invalid timestamp: NaN")
        return int(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("invalid timestamp: empty string")
        try:
            return int(text)
        except ValueError:
            pass
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(round(dt.timestamp() * 1000))
    raise ValueError(f"invalid timestamp: {value!r}")


def iso_ms(ms: int) -> str:
    return (
        datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.%f"
        )[:-3]
        + "Z"
    )


def publication_from_csv_row(row: dict[str, str]) -> dict[str, Any]:
    """Convert a catalog_feed.csv / fixture row into a producer-style payload."""
    return {
        "type": "publication",
        "event_id": str(row["event_id"]),
        "version": int(row["version"]),
        "available_at_ms": to_epoch_ms(row["available_at"]),
        "origin_ms": to_epoch_ms(row["origin_time"]),
        "lat": float(row["lat"]),
        "lon": float(row["lon"]),
        "depth_km": float(row["depth_km"]),
        "magnitude": float(row["magnitude"]),
        "mag_type": row.get("mag_type", ""),
    }


def iter_catalog_csv(
    path: str | Path, start_ms: int | None = None, end_ms: int | None = None
) -> Iterator[dict[str, Any]]:
    """Yield producer-style catalog records (publications and slot ticks).

    Rows are read in file order (sorted by ``available_at``).  Heartbeats are
    not present in the CSV; the Spark job filters them from the topic.
    ``start_ms <= available_at < end_ms`` selects a replay window.
    """
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            available = to_epoch_ms(row["available_at"])
            if start_ms is not None and available < start_ms:
                continue
            if end_ms is not None and available >= end_ms:
                break
            if row["is_slot_tick"] == "true":
                yield {"type": "slot_tick", "slot_ms": available}
            else:
                yield publication_from_csv_row(row)


class Uc3Engine:
    """Latest-version map + point-in-time regional feature computation."""

    def __init__(
        self,
        cells: Iterable[str],
        fault_km: dict[str, float],
        climatology: dict[str, dict[str, float]] | None = None,
    ) -> None:
        self.cells: list[str] = list(cells)
        if not self.cells:
            raise ValueError("at least one region cell is required")
        self.fault_km: dict[str, float] = {
            cell: float(fault_km[cell]) for cell in self.cells
        }
        self.climatology: dict[str, dict[str, float]] = {}
        for cell in self.cells:
            entry = (climatology or {}).get(cell, {})
            weekly = float(entry.get("weekly_m15", 1.0))
            lam = float(entry.get("lambda_daily", 0.0))
            self.climatology[cell] = {"weekly_m15": weekly, "lambda_daily": lam}

        # event_id -> [version, available_at_ms, origin_ms, lat, lon, mag, cell]
        self.events: dict[str, list[Any]] = {}
        self._all: dict[str, list[tuple[int, str, int, float]]] = {
            cell: [] for cell in self.cells
        }
        self._m15: dict[str, list[tuple[int, str, int, float]]] = {
            cell: [] for cell in self.cells
        }
        self._m3: dict[str, list[tuple[int, str, int, float]]] = {
            cell: [] for cell in self.cells
        }
        self.updated_publications = 0
        self.ignored_publications = 0

    # ----------------------------------------------------------- serialisation
    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        cells: Iterable[str],
        fault_km: dict[str, float],
        climatology: dict[str, dict[str, float]] | None = None,
    ) -> "Uc3Engine":
        engine = cls(cells, fault_km, climatology)
        for row in data.get("events", []):
            eid = str(row[0])
            rec: list[Any] = [
                int(row[1]),
                int(row[2]),
                int(row[3]),
                float(row[4]),
                float(row[5]),
                float(row[6]),
                row[7],
            ]
            engine.events[eid] = rec
        engine.rebuild_indexes()
        engine.updated_publications = int(data.get("updated_publications", 0))
        engine.ignored_publications = int(data.get("ignored_publications", 0))
        return engine

    def to_dict(self) -> dict[str, Any]:
        return {
            "events": [
                [eid, rec[0], rec[1], rec[2], rec[3], rec[4], rec[5], rec[6]]
                for eid, rec in self.events.items()
            ],
            "updated_publications": self.updated_publications,
            "ignored_publications": self.ignored_publications,
        }

    def rebuild_indexes(self) -> None:
        cells = list(self._all)
        for cell in cells:
            self._all[cell] = []
            self._m15[cell] = []
            self._m3[cell] = []
        for eid, rec in self.events.items():
            cell = rec[6]
            if cell is None or cell not in self._all:
                continue
            key = (rec[2], eid, rec[1], rec[5])
            self._all[cell].append(key)
            if rec[5] >= M15_THRESHOLD:
                self._m15[cell].append(key)
            if rec[5] >= M3_THRESHOLD:
                self._m3[cell].append(key)
        for cell in cells:
            self._all[cell].sort()
            self._m15[cell].sort()
            self._m3[cell].sort()

    # --------------------------------------------------------------- indexing
    def _insert_index(self, eid: str, rec: list[Any]) -> None:
        cell = rec[6]
        if cell is None or cell not in self._all:
            return
        key = (rec[2], eid, rec[1], rec[5])
        bisect.insort(self._all[cell], key)
        if rec[5] >= M15_THRESHOLD:
            bisect.insort(self._m15[cell], key)
        if rec[5] >= M3_THRESHOLD:
            bisect.insort(self._m3[cell], key)

    def _remove_index(self, eid: str, rec: list[Any]) -> None:
        cell = rec[6]
        if cell is None or cell not in self._all:
            return
        key = (rec[2], eid, rec[1], rec[5])
        self._remove_key(self._all[cell], key)
        if rec[5] >= M15_THRESHOLD:
            self._remove_key(self._m15[cell], key)
        if rec[5] >= M3_THRESHOLD:
            self._remove_key(self._m3[cell], key)

    @staticmethod
    def _remove_key(index: list[tuple[int, str, int, float]], key: tuple[int, str, int, float]) -> None:
        pos = bisect.bisect_left(index, key)
        if pos < len(index) and index[pos] == key:
            index.pop(pos)

    # ------------------------------------------------------------ publications
    def process_publication(self, publication: dict[str, Any]) -> bool:
        """Apply a publication/revision.  Returns True if the map changed."""
        try:
            eid = str(publication["event_id"])
            version = int(publication["version"])
            lat = float(publication["lat"])
            lon = float(publication["lon"])
            mag = float(publication["magnitude"])
            origin_ms = to_epoch_ms(publication["origin_ms"])
            if "available_at_ms" in publication and publication["available_at_ms"] is not None:
                available_ms = to_epoch_ms(publication["available_at_ms"])
            else:
                available_ms = origin_ms
            if not (math.isfinite(lat) and math.isfinite(lon) and math.isfinite(mag)):
                raise ValueError("non-finite publication value")
        except (KeyError, TypeError, ValueError):
            self.ignored_publications += 1
            return False

        previous = self.events.get(eid)
        if previous is not None and version <= previous[0]:
            self.ignored_publications += 1
            return False

        new_rec: list[Any] = [
            version,
            available_ms,
            origin_ms,
            lat,
            lon,
            mag,
            cell_id(lat, lon),
        ]
        if previous is not None:
            self._remove_index(eid, previous)
        self.events[eid] = new_rec
        self._insert_index(eid, new_rec)
        self.updated_publications += 1
        return True

    # ---------------------------------------------------------------- features
    def _last_m3_origin(self, cell: str, t: int) -> int | None:
        index = self._m3[cell]
        # all M>=3 events up to t, newest first, with available_at <= t
        pos = bisect.bisect_right(index, (t, _MAX_EID)) - 1
        # any event older than 30 days is still a candidate for "last M >= 3";
        # walk backwards from the newest (fast path: almost always the first).
        while pos >= 0:
            origin, _eid, avail, _mag = index[pos]
            if avail <= t:
                return origin
            pos -= 1
        return None

    def features_for_cell(self, cell: str, slot_ms: int) -> dict[str, float | int]:
        t = int(slot_ms)
        evs = self._all[cell]
        hi = bisect.bisect_right(evs, (t, _MAX_EID))
        lo = bisect.bisect_right(evs, (t - WINDOW_30D_MS, _MAX_EID))
        b1 = bisect.bisect_right(evs, (t - WINDOW_1D_MS, _MAX_EID))
        b7 = bisect.bisect_right(evs, (t - WINDOW_7D_MS, _MAX_EID))

        n1 = 0
        n7 = 0
        n30 = 0
        nm3 = 0
        max7 = 0.0
        for i in range(lo, hi):
            _origin, _eid, avail, mag = evs[i]
            if avail > t:
                continue
            if mag >= M15_THRESHOLD:
                n30 += 1
                if i >= b7:
                    n7 += 1
                    if i >= b1:
                        n1 += 1
                if mag >= M3_THRESHOLD:
                    nm3 += 1
            if i >= b7 and mag > max7:
                max7 = mag

        last_m3 = self._last_m3_origin(cell, t)
        if last_m3 is None:
            hours = HOURS_SINCE_M3_CAP
        else:
            hours = (t - last_m3) / HOUR_MS
            if hours < 0.0:
                hours = 0.0
            elif hours > HOURS_SINCE_M3_CAP:
                hours = HOURS_SINCE_M3_CAP

        weekly = self.climatology[cell]["weekly_m15"]
        rate_ratio = n7 / weekly if weekly > 0 else 0.0
        return {
            "n_1d": int(n1),
            "n_7d": int(n7),
            "n_30d": int(n30),
            "n_m3_30d": int(nm3),
            "max_mag_7d": float(max7),
            "hours_since_m3": float(hours),
            "rate_ratio_7d": float(rate_ratio),
            "fault_km": float(self.fault_km[cell]),
        }

    def process_slot(self, slot_ms: int) -> list[dict[str, Any]]:
        """Compute the feature row of every cell (in region order) at a slot."""
        rows: list[dict[str, Any]] = []
        for cell in self.cells:
            features = self.features_for_cell(cell, slot_ms)
            rows.append({"region_cell": cell, "slot_ms": int(slot_ms), **features})
        return rows

    def baseline_for_cell(self, cell: str) -> float:
        lam = self.climatology[cell]["lambda_daily"]
        return 1.0 - math.exp(-7.0 * lam)

    # ------------------------------------------------------------------ labels
    def has_m3_in_window(self, cell: str, slot_ms: int, horizon_ms: int = LABEL_HORIZON_MS) -> bool:
        """True if the current map has an M>=3 event in ``(slot_ms, slot_ms+horizon]``."""
        index = self._m3[cell]
        lo = bisect.bisect_right(index, (slot_ms, _MAX_EID))
        hi = bisect.bisect_right(index, (slot_ms + horizon_ms, _MAX_EID))
        return lo < hi


def compute_climatology(
    engine: Uc3Engine,
    baseline_start_ms: int,
    baseline_end_ms: int,
) -> dict[str, Any]:
    """Derive long-term cell rates from the latest-version map of the period.

    ``engine`` must hold the latest versions available at the end of the
    baseline period.  Returns the climatology block stored in the model JSON:
    weekly M>=1.5 average (floored at one event per baseline period so
    ``rate_ratio_7d`` is always defined) and daily M>=3 rate ``lambda``.
    """
    days = (baseline_end_ms - baseline_start_ms) / DAY_MS
    if days <= 0:
        raise ValueError("baseline period must be positive")
    weeks = days / 7.0
    m15_counts = {cell: 0 for cell in engine.cells}
    m3_counts = {cell: 0 for cell in engine.cells}
    for eid, rec in engine.events.items():
        _version, avail, origin, _lat, _lon, mag, cell = rec
        if cell not in m15_counts:
            continue
        if avail > baseline_end_ms:
            continue
        if not (baseline_start_ms <= origin < baseline_end_ms):
            continue
        if mag >= M15_THRESHOLD:
            m15_counts[cell] += 1
        if mag >= M3_THRESHOLD:
            m3_counts[cell] += 1
    cells: dict[str, dict[str, float]] = {}
    for cell in engine.cells:
        cells[cell] = {
            "weekly_m15": max(m15_counts[cell], 1) / weeks,
            "lambda_daily": m3_counts[cell] / days,
        }
    return {
        "baseline_start_ms": int(baseline_start_ms),
        "baseline_end_ms": int(baseline_end_ms),
        "days": days,
        "weeks": weeks,
        "m15_total": int(sum(m15_counts.values())),
        "m3_total": int(sum(m3_counts.values())),
        "cells": cells,
    }
