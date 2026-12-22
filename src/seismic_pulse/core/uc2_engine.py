"""Streaming state machine for UC2: association + catalog matching.

The reference pieces live in :mod:`seismic_pulse.core.uc2_association`
(``AssociationProcessor``) and :mod:`seismic_pulse.core.uc2_matching`
(``CatalogMatcher``).  This module composes the same rules into one JSON
serialisable engine that a Spark keyed stateful processor can hold in a single
global state entry:

* the association window (15 s, 150 km, unique station per candidate, 3rd
  station PRELIMINARY, 4th CONFIRMED, expiry DISCARDED) advances with the
  event-time watermark, like the reference ``AssociationProcessor``,
* catalog publications are stored per ``event_id`` (highest version wins) and
  matched greedily one-to-one (0..30 s after origin, <= 150 km, score
  ``dt/30s + d/150km``, ties by event id then candidate id),
* revisions rematch the candidates within +/- 60 s of the old/new origin,
  retract the replaced matches and mark changed candidates ``REVISED``,
* unmatched confirmed candidates become ``PENDING_VALIDATION`` and then
  ``UNMATCHED`` 24 h after their first trigger (advanced by the event-time
  watermark driven by triggers, catalog publications and heartbeats),
* every state change of a candidate emits one contract row tagged with the
  run id; a candidate's deterministic id is ``sha256(first_time|first_station)``.

The event-time watermark is monotonic: trigger records advance it with
``trigger_event_ms``, catalog records with ``available_at_ms`` (or the
heartbeat / slot-tick event time).  With no association lag this reproduces
the reference association + matching rules on an in-order trigger stream;
the Spark stateful processor adds event-time timers for the two deadlines
(association expiry and the 24 h unmatched transition) so quiet periods
settle correctly.

Implementation notes
--------------------
The logical state (candidates, catalog events, matches, emitted signatures,
watermarks) is the only state that is serialised.  Derived lookup structures
(candidate buckets by trigger time, catalog-event buckets by origin time and
the two deadline heaps) are rebuilt in memory from that state.  Matching is
localised in time:

* a new catalog event can only add edges to candidates whose first trigger is
  0..30 s after its origin, so only the connected component of the
  eligibility graph touched by the event is re-matched (greedy matching is
  order-independent across disconnected components),
* a revision only re-matches candidates within +/- 60 s of the old/new origin,
  exactly like the reference ``CatalogMatcher``,
* expired candidates and 24 h deadlines are popped from priority queues, and
  only dirty candidates are checked for output emission.
"""
from __future__ import annotations

import csv
import hashlib
import heapq
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Iterator

from seismohelpers import distance_km

ASSOCIATION_WINDOW_MS = 15_000
ASSOCIATION_MAX_KM = 150.0
MATCH_WINDOW_MS = 30_000
MATCH_MAX_KM = 150.0
REVISION_WINDOW_MS = 60_000
UNMATCHED_AFTER_MS = 24 * 60 * 60 * 1000
_SEEN_TRIGGER_RETENTION_MS = UNMATCHED_AFTER_MS + 60 * 60 * 1000
_EVENT_BUCKET_MS = MATCH_WINDOW_MS

MATCHABLE_STATES = (
    "CONFIRMED",
    "PENDING_VALIDATION",
    "UNMATCHED",
    "MATCHED",
    "REVISED",
)


def load_stations(stations_csv: str | Path) -> dict[str, tuple[float, float]]:
    stations: dict[str, tuple[float, float]] = {}
    with open(stations_csv, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            stations[row["seed_id"]] = (float(row["lat"]), float(row["lon"]))
    return stations


def make_candidate_id(first_trigger_event_ms: int, first_station: str) -> str:
    """Same deterministic id as the reference AssociationProcessor."""
    raw_id = f"{int(first_trigger_event_ms)}|{first_station}"
    return hashlib.sha256(raw_id.encode("utf-8")).hexdigest()


def _to_epoch_ms(value: Any) -> int:
    """Parse epoch milliseconds or an ISO-8601 UTC timestamp."""
    if isinstance(value, bool):
        raise ValueError("boolean is not a timestamp")
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    if not text:
        raise ValueError("empty timestamp")
    if text.lstrip("-").isdigit():
        return int(text)
    timestamp = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return int(timestamp.timestamp() * 1000)


class Uc2Engine:
    """Serialisable UC2 association + matching state machine."""

    def __init__(
        self,
        run_id: str,
        stations: dict[str, tuple[float, float]],
        association_lag_ms: int = 0,
        settle_lag_ms: int = 0,
    ) -> None:
        if association_lag_ms < 0:
            raise ValueError("association_lag_ms cannot be negative")
        if settle_lag_ms < 0:
            raise ValueError("settle_lag_ms cannot be negative")
        self.run_id = run_id
        self.stations = {
            str(k): (float(v[0]), float(v[1])) for k, v in stations.items()
        }
        self.association_lag_ms = int(association_lag_ms)
        # Extra event-time grace before association expiry / UNMATCHED settle.
        # It only delays giving up on a candidate (the 15 s association window
        # check itself stays strict), so a slightly delayed trigger stream can
        # still join the candidate or the catalog can still match it.
        self.settle_lag_ms = int(settle_lag_ms)
        # active candidates only (discarded candidates are emitted then removed)
        self.candidates: dict[str, dict[str, Any]] = {}
        self.catalog_events: dict[str, dict[str, Any]] = {}
        # candidate_id -> {"catalog_event_id", "catalog_version", "score"}
        self.matches: dict[str, dict[str, Any]] = {}
        self.assoc_watermark_ms: int | None = None
        self.current_event_time_ms: int | None = None
        # candidate_id -> last emitted signature (state, event, version)
        self.emitted: dict[str, list[Any]] = {}
        # Idempotence guard: trigger_id -> trigger_event_ms.  A trigger that
        # is delivered twice (at-least-once transport or a topic replay) must
        # not recreate an already expired candidate.
        self.seen_triggers: dict[str, int] = {}

        # ---- derived in-memory indexes (rebuilt by _rebuild_indexes) ----
        self._event_index: dict[int, set[str]] = {}
        self._candidate_buckets: dict[int, set[str]] = {}
        self._expiry_heap: list[tuple[int, str]] = []
        self._unmatched_heap: list[tuple[int, str]] = []
        self._seen_heap: list[tuple[int, str]] = []
        self._dirty: set[str] = set()

    # ------------------------------------------------------------ persistence
    def to_dict(self) -> dict[str, Any]:
        return {
            "version": 1,
            "run_id": self.run_id,
            "association_lag_ms": self.association_lag_ms,
            "settle_lag_ms": self.settle_lag_ms,
            "candidates": self.candidates,
            "catalog_events": self.catalog_events,
            "matches": self.matches,
            "assoc_watermark_ms": self.assoc_watermark_ms,
            "current_event_time_ms": self.current_event_time_ms,
            "emitted": self.emitted,
            "seen_triggers": self.seen_triggers,
        }

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        *,
        run_id: str,
        stations: dict[str, tuple[float, float]],
    ) -> "Uc2Engine":
        engine = cls(
            run_id=run_id,
            stations=stations,
            association_lag_ms=int(data.get("association_lag_ms", 0)),
            settle_lag_ms=int(data.get("settle_lag_ms", 0)),
        )
        engine.candidates = {
            str(k): dict(v) for k, v in (data.get("candidates") or {}).items()
        }
        for candidate in engine.candidates.values():
            candidate["stations"] = list(candidate.get("stations", []))
            candidate["first_trigger_event_ms"] = int(
                candidate["first_trigger_event_ms"]
            )
            candidate["closed"] = bool(candidate.get("closed", False))
        engine.catalog_events = {
            str(k): dict(v) for k, v in (data.get("catalog_events") or {}).items()
        }
        for event in engine.catalog_events.values():
            event["version"] = int(event["version"])
            event["origin_time_ms"] = int(event["origin_time_ms"])
        engine.matches = {
            str(k): dict(v) for k, v in (data.get("matches") or {}).items()
        }
        engine.assoc_watermark_ms = data.get("assoc_watermark_ms")
        engine.current_event_time_ms = data.get("current_event_time_ms")
        engine.emitted = {
            str(k): list(v) for k, v in (data.get("emitted") or {}).items()
        }
        engine.seen_triggers = {
            str(k): int(v) for k, v in (data.get("seen_triggers") or {}).items()
        }
        engine._rebuild_indexes()
        return engine

    def _rebuild_indexes(self) -> None:
        self._event_index = {}
        for event_id, event in self.catalog_events.items():
            bucket = int(event["origin_time_ms"]) // _EVENT_BUCKET_MS
            self._event_index.setdefault(bucket, set()).add(event_id)
        self._candidate_buckets = {}
        self._expiry_heap = []
        self._unmatched_heap = []
        self._seen_heap = [
            (int(event_ms), trigger_id)
            for trigger_id, event_ms in self.seen_triggers.items()
        ]
        heapq.heapify(self._seen_heap)
        self._dirty = set()
        for candidate_id, candidate in self.candidates.items():
            first_ms = int(candidate["first_trigger_event_ms"])
            self._candidate_buckets.setdefault(
                first_ms // _EVENT_BUCKET_MS, set()
            ).add(candidate_id)
            if (
                not candidate.get("closed")
                and candidate.get("assoc_state") != "CONFIRMED"
            ):
                heapq.heappush(
                    self._expiry_heap,
                    (first_ms + ASSOCIATION_WINDOW_MS, candidate_id),
                )
            if candidate.get("assoc_state") == "CONFIRMED":
                heapq.heappush(
                    self._unmatched_heap,
                    (first_ms + UNMATCHED_AFTER_MS, candidate_id),
                )

    # --------------------------------------------------------------- indexes
    def _index_candidate(self, candidate_id: str, first_ms: int) -> None:
        self._candidate_buckets.setdefault(
            int(first_ms) // _EVENT_BUCKET_MS, set()
        ).add(candidate_id)

    def _unindex_candidate(self, candidate_id: str, first_ms: int) -> None:
        bucket = int(first_ms) // _EVENT_BUCKET_MS
        ids = self._candidate_buckets.get(bucket)
        if ids is not None:
            ids.discard(candidate_id)
            if not ids:
                del self._candidate_buckets[bucket]

    def _iter_candidates_in_range(
        self, start_ms: int, end_ms: int
    ) -> Iterator[dict[str, Any]]:
        if end_ms < start_ms:
            return
        low_bucket = int(start_ms) // _EVENT_BUCKET_MS
        high_bucket = int(end_ms) // _EVENT_BUCKET_MS
        for bucket in range(low_bucket, high_bucket + 1):
            ids = self._candidate_buckets.get(bucket)
            if not ids:
                continue
            for candidate_id in sorted(ids):
                candidate = self.candidates.get(candidate_id)
                if candidate is None:
                    continue
                first_ms = int(candidate["first_trigger_event_ms"])
                if start_ms <= first_ms <= end_ms:
                    yield candidate

    def _iter_events_in_range(
        self, start_ms: int, end_ms: int
    ) -> Iterator[dict[str, Any]]:
        if end_ms < start_ms:
            return
        low_bucket = int(start_ms) // _EVENT_BUCKET_MS
        high_bucket = int(end_ms) // _EVENT_BUCKET_MS
        for bucket in range(low_bucket, high_bucket + 1):
            for event_id in sorted(self._event_index.get(bucket, ())):
                event = self.catalog_events.get(event_id)
                if event is not None:
                    yield event

    def _touch(self, candidate_id: str) -> None:
        self._dirty.add(candidate_id)

    # ------------------------------------------------------------- public API
    def process_trigger(self, event: dict[str, Any]) -> list[dict[str, Any]]:
        """Process one UC1 trigger record; return new candidate state rows."""
        out: list[dict[str, Any]] = []
        if event.get("run_id", self.run_id) != self.run_id:
            return out
        if event.get("kind") != "TRIGGER_ON":
            return out
        seed_id = str(event["seed_id"])
        event_time_ms = int(event["trigger_event_ms"])
        if seed_id not in self.stations:
            raise ValueError(f"Unknown station: {seed_id}")
        trigger_id = str(
            event.get("trigger_id") or f"{seed_id}:TRIGGER_ON:{event_time_ms}"
        )
        if trigger_id in self.seen_triggers:
            return out
        self.seen_triggers[trigger_id] = event_time_ms
        heapq.heappush(self._seen_heap, (event_time_ms, trigger_id))

        # The event-time watermark advances with the trigger event time (the
        # reference AssociationProcessor advances it before associating).
        self._advance_assoc_watermark(
            event_time_ms - self.association_lag_ms, out
        )

        candidate = self._find_candidate(seed_id, event_time_ms)
        if candidate is None:
            candidate_id = make_candidate_id(event_time_ms, seed_id)
            self.candidates[candidate_id] = {
                "candidate_id": candidate_id,
                "first_trigger_event_ms": event_time_ms,
                "first_station": seed_id,
                "stations": [seed_id],
                "assoc_state": "COLLECTING",
                "state": "COLLECTING",
                "closed": False,
            }
            self._index_candidate(candidate_id, event_time_ms)
            heapq.heappush(
                self._expiry_heap,
                (event_time_ms + ASSOCIATION_WINDOW_MS, candidate_id),
            )
        elif seed_id not in candidate["stations"]:
            candidate["stations"].append(seed_id)
            count = len(candidate["stations"])
            candidate_id = candidate["candidate_id"]
            if count == 3:
                candidate["assoc_state"] = "PRELIMINARY"
                candidate["state"] = "PRELIMINARY"
                self._touch(candidate_id)
                self._emit_changes(out)
            elif count == 4:
                candidate["assoc_state"] = "CONFIRMED"
                candidate["state"] = "CONFIRMED"
                self._touch(candidate_id)
                self._emit_changes(out)
                heapq.heappush(
                    self._unmatched_heap,
                    (
                        int(candidate["first_trigger_event_ms"])
                        + UNMATCHED_AFTER_MS,
                        candidate_id,
                    ),
                )
                # A newly confirmed candidate may already be matchable with
                # catalog events that arrived earlier; re-match only its
                # connected component of the eligibility graph.
                self._match_component_for_candidate(candidate_id)
                self._emit_changes(out)

        # 24 h unmatched deadline progresses with the association watermark.
        self._advance_time(self.assoc_watermark_ms, out)
        return out

    def process_catalog_publication(
        self,
        payload: dict[str, Any],
        event_time_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Process one catalog publication (new event or revised version).

        ``event_time_ms`` defaults to the payload's ``available_at_ms``.  The
        event-time watermark advances before matching (closing expired
        association candidates) and after matching (settling 24 h unmatched
        deadlines at the same clock).  Slot ticks and heartbeats only advance
        the clock.
        """
        out: list[dict[str, Any]] = []
        if event_time_ms is None:
            for key in ("available_at_ms", "event_ms", "slot_ms"):
                raw_time = payload.get(key)
                if raw_time not in (None, ""):
                    try:
                        event_time_ms = _to_epoch_ms(raw_time)
                    except (TypeError, ValueError):
                        event_time_ms = None
                    break
        if event_time_ms is not None:
            self._advance_assoc_watermark(int(event_time_ms), out)

        if payload.get("type") in ("slot_tick", "heartbeat") or payload.get(
            "is_slot_tick"
        ) in (True, "true", "True", 1, "1"):
            self._advance_time(self.assoc_watermark_ms, out)
            return out

        event_id = payload.get("event_id")
        if event_id in (None, ""):
            self._advance_time(self.assoc_watermark_ms, out)
            return out
        event_id = str(event_id)
        try:
            version = int(payload["version"])
            origin_ms = _to_epoch_ms(
                payload.get("origin_ms", payload.get("origin_time"))
            )
            latitude = float(payload["lat"])
            longitude = float(payload["lon"])
            magnitude = (
                float(payload["magnitude"])
                if payload.get("magnitude") not in (None, "")
                else None
            )
        except (KeyError, TypeError, ValueError):
            self._advance_time(self.assoc_watermark_ms, out)
            return out

        previous = self.catalog_events.get(event_id)
        if previous is not None and version <= int(previous["version"]):
            self._advance_time(self.assoc_watermark_ms, out)
            return out

        new_event = {
            "event_id": event_id,
            "version": version,
            "origin_time_ms": origin_ms,
            "lat": latitude,
            "lon": longitude,
            "magnitude": magnitude,
            "mag_type": payload.get("mag_type"),
        }
        if previous is not None:
            old_bucket = int(previous["origin_time_ms"]) // _EVENT_BUCKET_MS
            ids = self._event_index.get(old_bucket)
            if ids is not None:
                ids.discard(event_id)
                if not ids:
                    del self._event_index[old_bucket]
        self.catalog_events[event_id] = new_event
        bucket = origin_ms // _EVENT_BUCKET_MS
        self._event_index.setdefault(bucket, set()).add(event_id)

        if self.candidates:
            if previous is None:
                self._match_new_event(new_event)
            else:
                self._rematch_revision(event_id, previous, out)
        self._advance_time(self.assoc_watermark_ms, out)
        self._emit_changes(out)
        return out

    def advance_clock(self, event_time_ms: int) -> list[dict[str, Any]]:
        """Advance the event-time clock (catalog heartbeat / timer / slot tick)."""
        out: list[dict[str, Any]] = []
        self._advance_assoc_watermark(int(event_time_ms), out)
        self._advance_time(self.assoc_watermark_ms, out)
        return out

    def drain(self, event_time_ms: int) -> list[dict[str, Any]]:
        """Explicit event-time drain: close collecting candidates, settle 24 h."""
        out: list[dict[str, Any]] = []
        self._advance_assoc_watermark(int(event_time_ms), out)
        self._advance_time(self.assoc_watermark_ms, out)
        self._emit_changes(out)
        return out

    def next_deadline_ms(self) -> int | None:
        """Earliest event-time deadline that can change candidate state.

        Association expiry closes candidates when the watermark is strictly
        greater than ``first_trigger + 15 s + settle_lag`` (deadline
        ``first_trigger + 15 s + 1 ms + settle_lag``).  The unmatched
        transition happens when the watermark reaches
        ``first_trigger + 24 h + settle_lag``.  Both conditions are already
        applied for the current watermark, so every returned deadline lies in
        the future for in-order input.
        """
        deadlines: list[int] = []
        matched_ids = set(self.matches)
        for candidate_id, candidate in self.candidates.items():
            first_ms = int(candidate["first_trigger_event_ms"])
            if (
                not candidate.get("closed")
                and candidate.get("assoc_state") != "CONFIRMED"
            ):
                deadlines.append(
                    first_ms
                    + ASSOCIATION_WINDOW_MS
                    + 1
                    + self.settle_lag_ms
                )
            if (
                candidate_id not in matched_ids
                and candidate.get("state") in ("CONFIRMED", "PENDING_VALIDATION")
            ):
                deadlines.append(
                    first_ms + UNMATCHED_AFTER_MS + self.settle_lag_ms
                )
        return min(deadlines) if deadlines else None

    # ------------------------------------------------------------ association
    def _advance_assoc_watermark(
        self, event_time_ms: int, out: list[dict[str, Any]]
    ) -> None:
        if self.assoc_watermark_ms is None:
            self.assoc_watermark_ms = int(event_time_ms)
        else:
            self.assoc_watermark_ms = max(
                self.assoc_watermark_ms, int(event_time_ms)
            )
        self._close_expired(out)
        # Duplicate protection needs to remember triggers only as long as a
        # duplicate could still be delivered (Spark's watermark lag is one day).
        cutoff = self.assoc_watermark_ms - _SEEN_TRIGGER_RETENTION_MS
        while self._seen_heap and self._seen_heap[0][0] < cutoff:
            _event_ms, trigger_id = heapq.heappop(self._seen_heap)
            self.seen_triggers.pop(trigger_id, None)

    def _close_expired(self, out: list[dict[str, Any]]) -> None:
        if self.assoc_watermark_ms is None:
            return
        # Strict comparison as in the reference: discard when
        # watermark > first + 15 s + settle_lag.
        threshold = self.assoc_watermark_ms - self.settle_lag_ms
        while self._expiry_heap and self._expiry_heap[0][0] < threshold:
            expiry_ms, candidate_id = heapq.heappop(self._expiry_heap)
            candidate = self.candidates.get(candidate_id)
            if candidate is None or candidate.get("closed"):
                continue
            if candidate.get("assoc_state") == "CONFIRMED":
                continue
            first_ms = int(candidate["first_trigger_event_ms"])
            if first_ms + ASSOCIATION_WINDOW_MS != expiry_ms:
                continue
            self.candidates.pop(candidate_id, None)
            self.matches.pop(candidate_id, None)
            self.emitted.pop(candidate_id, None)
            self._dirty.discard(candidate_id)
            self._unindex_candidate(candidate_id, first_ms)
            out.append(self._row(candidate, "DISCARDED", None))

    def _find_candidate(
        self, seed_id: str, event_time_ms: int
    ) -> dict[str, Any] | None:
        station_lat, station_lon = self.stations[seed_id]
        possible: list[dict[str, Any]] = []
        for candidate in self._iter_candidates_in_range(
            event_time_ms - ASSOCIATION_WINDOW_MS, event_time_ms
        ):
            if candidate.get("closed"):
                continue
            first_lat, first_lon = self.stations[candidate["first_station"]]
            if (
                distance_km(first_lat, first_lon, station_lat, station_lon)
                <= ASSOCIATION_MAX_KM
            ):
                possible.append(candidate)
        if not possible:
            return None
        return min(
            possible,
            key=lambda c: (
                int(c["first_trigger_event_ms"]),
                c["first_station"],
            ),
        )

    # --------------------------------------------------------------- matching
    def _score_pair(
        self, candidate: dict[str, Any], event: dict[str, Any]
    ) -> float | None:
        first_station = candidate.get("first_station")
        if first_station is None:
            stations = candidate.get("stations") or []
            if not stations:
                return None
            first_station = stations[0]
        station = self.stations.get(first_station)
        if station is None:
            return None
        trigger_ms = int(candidate["first_trigger_event_ms"])
        dt = trigger_ms - int(event["origin_time_ms"])
        if dt < 0 or dt > MATCH_WINDOW_MS:
            return None
        dist = distance_km(
            station[0], station[1], float(event["lat"]), float(event["lon"])
        )
        if dist > MATCH_MAX_KM:
            return None
        return dt / MATCH_WINDOW_MS + dist / MATCH_MAX_KM

    def _eligible_events(
        self, candidate: dict[str, Any]
    ) -> Iterator[tuple[float, dict[str, Any]]]:
        trigger_ms = int(candidate["first_trigger_event_ms"])
        first_station = candidate.get("first_station")
        if first_station is None:
            stations = candidate.get("stations") or []
            first_station = stations[0] if stations else None
        station = self.stations.get(first_station) if first_station else None
        if station is None:
            return
        for event in self._iter_events_in_range(
            trigger_ms - MATCH_WINDOW_MS, trigger_ms
        ):
            dt = trigger_ms - int(event["origin_time_ms"])
            if dt < 0 or dt > MATCH_WINDOW_MS:
                continue
            dist = distance_km(
                station[0],
                station[1],
                float(event["lat"]),
                float(event["lon"]),
            )
            if dist > MATCH_MAX_KM:
                continue
            yield dt / MATCH_WINDOW_MS + dist / MATCH_MAX_KM, event

    def _candidates_eligible_for_event(
        self, event: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        origin_ms = int(event["origin_time_ms"])
        for candidate in self._iter_candidates_in_range(
            origin_ms, origin_ms + MATCH_WINDOW_MS
        ):
            if candidate.get("state") not in MATCHABLE_STATES:
                continue
            if self._score_pair(candidate, event) is not None:
                yield candidate

    def _greedy_match(
        self,
        candidate_ids: Iterable[str],
        reserved_event_ids: set[str] | None = None,
    ) -> tuple[dict[str, dict[str, Any]], set[str]]:
        reserved = reserved_event_ids or set()
        pairs: list[tuple[float, str, str, int]] = []
        for candidate_id in candidate_ids:
            candidate = self.candidates.get(candidate_id)
            if candidate is None or candidate.get("state") not in MATCHABLE_STATES:
                continue
            for score, event in self._eligible_events(candidate):
                event_id = event["event_id"]
                if event_id in reserved:
                    continue
                pairs.append(
                    (score, event_id, candidate_id, int(event["version"]))
                )
        pairs.sort(key=lambda item: (item[0], item[1], item[2]))
        matched_candidates: set[str] = set()
        matched_events: set[str] = set(reserved)
        new_matches: dict[str, dict[str, Any]] = {}
        for score, event_id, candidate_id, version in pairs:
            if candidate_id in matched_candidates:
                continue
            if event_id in matched_events:
                continue
            matched_candidates.add(candidate_id)
            matched_events.add(event_id)
            new_matches[candidate_id] = {
                "catalog_event_id": event_id,
                "catalog_version": version,
                "score": score,
            }
        return new_matches, matched_candidates

    def _recompute_component(
        self, comp_cands: set[str], comp_events: set[str]
    ) -> None:
        """Re-run greedy matching on one connected component of the graph.

        Greedy matching sorts all eligible pairs by (score, event_id,
        candidate_id).  Pairs from different connected components never share
        a candidate or an event, so the outcome inside a component is
        identical to running greedy matching over the whole state.
        """
        pairs: list[tuple[float, str, str, int]] = []
        for candidate_id in comp_cands:
            candidate = self.candidates.get(candidate_id)
            if candidate is None or candidate.get("state") not in MATCHABLE_STATES:
                continue
            for score, event in self._eligible_events(candidate):
                event_id = event["event_id"]
                if event_id not in comp_events:
                    continue
                pairs.append(
                    (score, event_id, candidate_id, int(event["version"]))
                )
        pairs.sort(key=lambda item: (item[0], item[1], item[2]))
        matched_candidates: set[str] = set()
        matched_events: set[str] = set()
        new_matches: dict[str, dict[str, Any]] = {}
        for score, event_id, candidate_id, version in pairs:
            if candidate_id in matched_candidates:
                continue
            if event_id in matched_events:
                continue
            matched_candidates.add(candidate_id)
            matched_events.add(event_id)
            new_matches[candidate_id] = {
                "catalog_event_id": event_id,
                "catalog_version": version,
                "score": score,
            }
        old_matches = {
            candidate_id: self.matches.get(candidate_id)
            for candidate_id in comp_cands
        }
        for candidate_id in comp_cands:
            self.matches.pop(candidate_id, None)
        self.matches.update(new_matches)
        for candidate_id in comp_cands:
            candidate = self.candidates.get(candidate_id)
            if candidate is None:
                continue
            old_match = old_matches.get(candidate_id)
            new_match = new_matches.get(candidate_id)
            if new_match is not None:
                match_changed = old_match is not None and (
                    old_match["catalog_event_id"] != new_match["catalog_event_id"]
                    or old_match["catalog_version"] != new_match["catalog_version"]
                )
                if match_changed:
                    # A already matched candidate whose match moved to another
                    # catalog event (or version) was revised by the new input.
                    candidate["state"] = "REVISED"
                elif candidate.get("state") != "REVISED":
                    candidate["state"] = "MATCHED"
            elif old_match is not None:
                # The previous match was retracted by the recomputation.
                candidate["state"] = "REVISED"
            elif candidate.get("state") in ("CONFIRMED", "PENDING_VALIDATION"):
                candidate["state"] = "PENDING_VALIDATION"
            self._touch(candidate_id)

    def _match_new_event(self, event: dict[str, Any]) -> None:
        """Re-match the eligibility component touched by a new catalog event."""
        if not any(True for _ in self._candidates_eligible_for_event(event)):
            # No candidate can pair with this event: adding it cannot change
            # the greedy matching of any existing pair.
            return
        comp_events = {event["event_id"]}
        comp_cands: set[str] = set()
        event_stack = [event]
        while event_stack:
            current = event_stack.pop()
            for candidate in self._candidates_eligible_for_event(current):
                candidate_id = candidate["candidate_id"]
                if candidate_id in comp_cands:
                    continue
                comp_cands.add(candidate_id)
                for _score, linked in self._eligible_events(candidate):
                    linked_id = linked["event_id"]
                    if linked_id not in comp_events:
                        comp_events.add(linked_id)
                        event_stack.append(linked)
        self._recompute_component(comp_cands, comp_events)

    def _match_component_for_candidate(self, candidate_id: str) -> None:
        """Re-match the eligibility component touched by a confirmed candidate."""
        comp_cands: set[str] = set()
        comp_events: set[str] = set()
        cand_stack = [candidate_id]
        while cand_stack:
            cid = cand_stack.pop()
            if cid in comp_cands:
                continue
            candidate = self.candidates.get(cid)
            if candidate is None or candidate.get("state") not in MATCHABLE_STATES:
                continue
            comp_cands.add(cid)
            for _score, event in self._eligible_events(candidate):
                event_id = event["event_id"]
                if event_id in comp_events:
                    continue
                comp_events.add(event_id)
                for linked in self._candidates_eligible_for_event(event):
                    linked_id = linked["candidate_id"]
                    if linked_id not in comp_cands:
                        cand_stack.append(linked_id)
        if comp_cands:
            self._recompute_component(comp_cands, comp_events)

    def _rematch_revision(
        self,
        event_id: str,
        previous_event: dict[str, Any],
        out: list[dict[str, Any]],
    ) -> None:
        revised_event = self.catalog_events[event_id]
        old_origin = int(previous_event["origin_time_ms"])
        new_origin = int(revised_event["origin_time_ms"])
        low_ms = min(old_origin, new_origin) - REVISION_WINDOW_MS
        high_ms = max(old_origin, new_origin) + REVISION_WINDOW_MS
        affected: list[str] = []
        for candidate in self._iter_candidates_in_range(low_ms, high_ms):
            if candidate.get("state") in MATCHABLE_STATES:
                affected.append(candidate["candidate_id"])
        affected_set = set(affected)
        old_affected_matches = {
            candidate_id: self.matches[candidate_id]
            for candidate_id in affected
            if candidate_id in self.matches
        }
        unaffected_matches = {
            candidate_id: match
            for candidate_id, match in self.matches.items()
            if candidate_id not in affected_set
        }
        reserved_event_ids = {
            match["catalog_event_id"]
            for match in unaffected_matches.values()
        }
        new_matches, matched_ids = self._greedy_match(
            affected, reserved_event_ids
        )
        new_affected = new_matches

        for candidate_id, old_match in old_affected_matches.items():
            new_match = new_affected.get(candidate_id)
            if (
                new_match is None
                or old_match["catalog_event_id"]
                != new_match["catalog_event_id"]
                or old_match["catalog_version"] != new_match["catalog_version"]
            ):
                candidate = self.candidates.get(candidate_id)
                if candidate is not None:
                    candidate["state"] = "REVISED"

        for candidate_id in affected:
            candidate = self.candidates.get(candidate_id)
            if candidate is None:
                continue
            if candidate_id in matched_ids:
                if candidate.get("state") != "REVISED":
                    candidate["state"] = "MATCHED"
            elif candidate.get("state") in ("CONFIRMED", "PENDING_VALIDATION"):
                candidate["state"] = "PENDING_VALIDATION"

        for candidate_id in affected:
            self._touch(candidate_id)
        self.matches = {**unaffected_matches, **new_affected}

    def _advance_time(
        self, event_time_ms: int | None, out: list[dict[str, Any]]
    ) -> None:
        if event_time_ms is None:
            return
        self.current_event_time_ms = int(event_time_ms)
        threshold = self.current_event_time_ms - self.settle_lag_ms
        while self._unmatched_heap and self._unmatched_heap[0][0] <= threshold:
            _deadline_ms, candidate_id = heapq.heappop(self._unmatched_heap)
            candidate = self.candidates.get(candidate_id)
            if candidate is None:
                continue
            if candidate_id in self.matches:
                continue
            if candidate.get("state") not in (
                "CONFIRMED",
                "PENDING_VALIDATION",
            ):
                continue
            candidate["state"] = "UNMATCHED"
            self._touch(candidate_id)
        self._emit_changes(out)

    # ---------------------------------------------------------------- output
    def _row(
        self,
        candidate: dict[str, Any],
        state: str,
        match: dict[str, Any] | None,
    ) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "candidate_id": candidate["candidate_id"],
            "state": state,
            "first_trigger_event_ms": int(candidate["first_trigger_event_ms"]),
            "stations": list(candidate["stations"]),
            "catalog_event_id": (
                None if match is None else str(match["catalog_event_id"])
            ),
            "catalog_version": (
                None if match is None else int(match["catalog_version"])
            ),
        }

    def _emit_changes(self, out: list[dict[str, Any]]) -> None:
        if not self._dirty:
            return
        pending = []
        for candidate_id in self._dirty:
            candidate = self.candidates.get(candidate_id)
            if candidate is None:
                continue
            pending.append(
                (int(candidate["first_trigger_event_ms"]), candidate_id)
            )
        self._dirty.clear()
        pending.sort()
        for _first_ms, candidate_id in pending:
            candidate = self.candidates.get(candidate_id)
            if candidate is None:
                continue
            state = candidate.get("state")
            if state in (None, "COLLECTING"):
                continue
            match = self.matches.get(candidate_id)
            event_id = None if match is None else match["catalog_event_id"]
            version = None if match is None else match["catalog_version"]
            signature = [state, event_id, version]
            if self.emitted.get(candidate_id) == signature:
                continue
            self.emitted[candidate_id] = signature
            out.append(self._row(candidate, state, match))
