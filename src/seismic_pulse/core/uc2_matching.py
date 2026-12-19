import csv
from datetime import datetime
from pathlib import Path

from seismohelpers import distance_km


class CatalogMatcher:
    """UC2 catalog matching with candidate lifecycle management."""

    REVISION_WINDOW_MS = 60_000

    def __init__(self, stations_csv: str | Path):
        self.stations = self._load_stations(stations_csv)
        self.catalog_events = {}
        self.candidates = {}
        self.matches = []
        self.revisions = []
        self.current_event_time_ms = None

    def _load_stations(self, stations_csv):
        stations = {}

        with open(stations_csv, "r", newline="") as file:
            reader = csv.DictReader(file)
            for row in reader:
                stations[row["seed_id"]] = (
                    float(row["lat"]),
                    float(row["lon"]),
                )

        return stations

    @staticmethod
    def _to_epoch_ms(value):
        timestamp = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )
        return int(timestamp.timestamp() * 1000)

    def process_catalog_event(self, event):
        """Store a catalog publication and update affected matches."""

        if event.get("is_slot_tick") in (True, "true", "True", 1, "1"):
            return False

        event_id = event.get("event_id")
        if not event_id:
            return False

        try:
            version = int(event["version"])
            origin_time_ms = self._to_epoch_ms(event["origin_time"])
            latitude = float(event["lat"])
            longitude = float(event["lon"])
            magnitude = (
                float(event["magnitude"])
                if event.get("magnitude") not in (None, "")
                else None
            )
        except (KeyError, TypeError, ValueError):
            return False

        event_id = str(event_id)
        previous = self.catalog_events.get(event_id)

        if previous is not None and version <= previous["version"]:
            return False

        self.catalog_events[event_id] = {
            "event_id": event_id,
            "version": version,
            "origin_time_ms": origin_time_ms,
            "lat": latitude,
            "lon": longitude,
            "magnitude": magnitude,
            "mag_type": event.get("mag_type"),
        }

        if self.candidates:
            if previous is None:
                self.match()
            else:
                self._rematch_revision(event_id, previous)

        return True

    def _score_pair(self, candidate, catalog_event):
        stations = candidate.get("stations", [])
        if not stations:
            return None

        first_station = stations[0]
        if first_station not in self.stations:
            return None

        first_trigger_ms = int(candidate["first_trigger_event_ms"])
        origin_ms = catalog_event["origin_time_ms"]
        time_difference_ms = first_trigger_ms - origin_ms

        if not 0 <= time_difference_ms <= 30_000:
            return None

        station_lat, station_lon = self.stations[first_station]

        distance = distance_km(
            station_lat,
            station_lon,
            catalog_event["lat"],
            catalog_event["lon"],
        )

        if distance > 150:
            return None

        return time_difference_ms / 30_000 + distance / 150

    def _greedy_match(self, candidates, reserved_event_ids=None):
        """Create one-to-one matches for the supplied candidates."""

        reserved_event_ids = reserved_event_ids or set()
        possible_pairs = []

        for candidate in candidates:
            if candidate.get("state") not in (
                "CONFIRMED",
                "PENDING_VALIDATION",
                "UNMATCHED",
                "MATCHED",
                "REVISED",
            ):
                continue

            for catalog_event in self.catalog_events.values():
                if catalog_event["event_id"] in reserved_event_ids:
                    continue

                score = self._score_pair(candidate, catalog_event)

                if score is not None:
                    possible_pairs.append({
                        "score": score,
                        "event_id": catalog_event["event_id"],
                        "candidate_id": candidate["candidate_id"],
                        "catalog_event": catalog_event,
                    })

        possible_pairs.sort(
            key=lambda pair: (
                pair["score"],
                pair["event_id"],
                pair["candidate_id"],
            )
        )

        matched_candidates = set()
        matched_events = set(reserved_event_ids)
        new_matches = []

        for pair in possible_pairs:
            candidate_id = pair["candidate_id"]
            event_id = pair["event_id"]

            if candidate_id in matched_candidates:
                continue
            if event_id in matched_events:
                continue

            matched_candidates.add(candidate_id)
            matched_events.add(event_id)

            new_matches.append({
                "candidate_id": candidate_id,
                "catalog_event_id": event_id,
                "catalog_version": pair["catalog_event"]["version"],
                "score": pair["score"],
            })

        return new_matches, matched_candidates

    def _rematch_revision(self, event_id, previous_event):
        """Rematch only candidates within the revised event's time window."""

        revised_event = self.catalog_events[event_id]
        old_origin = previous_event["origin_time_ms"]
        new_origin = revised_event["origin_time_ms"]

        affected_candidates = []
        unaffected_matches = []

        for candidate in self.candidates.values():
            trigger_time = int(candidate["first_trigger_event_ms"])

            near_old_time = abs(trigger_time - old_origin) <= self.REVISION_WINDOW_MS
            near_new_time = abs(trigger_time - new_origin) <= self.REVISION_WINDOW_MS

            if near_old_time or near_new_time:
                affected_candidates.append(candidate)
            else:
                unaffected_matches.extend(
                    match for match in self.matches
                    if match["candidate_id"] == candidate["candidate_id"]
                )

        affected_ids = {
            candidate["candidate_id"]
            for candidate in affected_candidates
        }

        old_affected_matches = {
            match["candidate_id"]: match
            for match in self.matches
            if match["candidate_id"] in affected_ids
        }

        reserved_event_ids = {
            match["catalog_event_id"]
            for match in unaffected_matches
        }

        new_matches, matched_ids = self._greedy_match(
            affected_candidates,
            reserved_event_ids,
        )

        new_affected_matches = {
            match["candidate_id"]: match
            for match in new_matches
        }

        for candidate_id, old_match in old_affected_matches.items():
            new_match = new_affected_matches.get(candidate_id)

            if (
                new_match is None
                or old_match["catalog_event_id"] != new_match["catalog_event_id"]
                or old_match["catalog_version"] != new_match["catalog_version"]
            ):
                candidate = self.candidates[candidate_id]
                candidate["state"] = "REVISED"

                self.revisions.append({
                    "candidate_id": candidate_id,
                    "old_catalog_event_id": old_match["catalog_event_id"],
                    "new_catalog_event_id": (
                        new_match["catalog_event_id"] if new_match else None
                    ),
                    "catalog_version": (
                        new_match["catalog_version"] if new_match else None
                    ),
                })

        for candidate in affected_candidates:
            candidate_id = candidate["candidate_id"]

            if candidate_id in matched_ids:
                if candidate.get("state") != "REVISED":
                    candidate["state"] = "MATCHED"
            elif candidate.get("state") in ("CONFIRMED", "PENDING_VALIDATION"):
                candidate["state"] = "PENDING_VALIDATION"

        self.matches = unaffected_matches + new_matches

    def match(self, candidates=None):
        """Greedy one-to-one matching."""

        if candidates is not None:
            self.candidates = {
                candidate["candidate_id"]: candidate
                for candidate in candidates
            }

        self.matches, matched_candidates = self._greedy_match(
            list(self.candidates.values())
        )

        for candidate_id, candidate in self.candidates.items():
            if candidate_id in matched_candidates:
                if candidate.get("state") != "REVISED":
                    candidate["state"] = "MATCHED"
            elif candidate.get("state") in ("CONFIRMED", "PENDING_VALIDATION"):
                candidate["state"] = "PENDING_VALIDATION"

        return self.matches

    def advance_time(self, event_time_ms):
        """Advance event time and mark expired unmatched candidates."""

        self.current_event_time_ms = event_time_ms
        matched_ids = {
            match["candidate_id"]
            for match in self.matches
        }

        for candidate_id, candidate in self.candidates.items():
            if candidate_id in matched_ids:
                continue

            if candidate.get("state") not in (
                "CONFIRMED",
                "PENDING_VALIDATION",
            ):
                continue

            deadline = (
                int(candidate["first_trigger_event_ms"])
                + 24 * 60 * 60 * 1000
            )

            if event_time_ms >= deadline:
                candidate["state"] = "UNMATCHED"
            else:
                candidate["state"] = "PENDING_VALIDATION"
