import csv
import hashlib
from pathlib import Path

from seismohelpers import distance_km


class AssociationProcessor:
    """
    UC2 association:
    Groups station triggers into earthquake candidates.
    """

    def __init__(self, stations_csv: str | Path, run_id: str):
        self.run_id = run_id

        self.max_time_window_ms = 15_000
        self.max_distance_km = 150.0

        self.stations = self._load_stations(stations_csv)
        self.candidates = {}
        self.watermark_ms = None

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

    def _make_candidate_id(self, first_trigger_event_ms, first_station):
        raw_id = f"{first_trigger_event_ms}|{first_station}"
        return hashlib.sha256(raw_id.encode("utf-8")).hexdigest()

    def _emit(self, candidate, state):
        candidate["state"] = state

        return {
            "run_id": self.run_id,
            "candidate_id": candidate["candidate_id"],
            "state": state,
            "first_trigger_event_ms": candidate["first_trigger_event_ms"],
            "stations": list(candidate["stations"]),
            "catalog_event_id": None,
            "catalog_version": None,
        }

    def _close_expired_candidates(self):
        output = []

        if self.watermark_ms is None:
            return output

        for candidate in self.candidates.values():

            # Daha önce kapanmış veya doğrulanmış candidate'ları atla.
            if candidate["closed"]:
                continue

            if candidate["state"] == "CONFIRMED":
                continue

            expiry_ms = (
                candidate["first_trigger_event_ms"]
                + self.max_time_window_ms
            )

            if self.watermark_ms > expiry_ms:
                output.append(self._emit(candidate, "DISCARDED"))
                candidate["closed"] = True

        return output

    def advance_watermark(self, event_time_ms):
        """
        Advances event time and closes expired candidates.

        The watermark is an event-time progress indicator.
        """
        if self.watermark_ms is None:
            self.watermark_ms = event_time_ms
        else:
            self.watermark_ms = max(self.watermark_ms, event_time_ms)

        return self._close_expired_candidates()

    def _find_candidate(self, seed_id, event_time_ms):
        station_lat, station_lon = self.stations[seed_id]

        possible_candidates = []

        for candidate in self.candidates.values():
            if candidate["closed"]:
                continue

            first_time = candidate["first_trigger_event_ms"]
            elapsed_ms = event_time_ms - first_time

            if elapsed_ms < 0 or elapsed_ms > self.max_time_window_ms:
                continue

            first_lat, first_lon = self.stations[
                candidate["first_station"]
            ]

            distance = distance_km(
                first_lat,
                first_lon,
                station_lat,
                station_lon,
            )

            if distance <= self.max_distance_km:
                possible_candidates.append(candidate)

        if not possible_candidates:
            return None

        return min(
            possible_candidates,
            key=lambda candidate: (
                candidate["first_trigger_event_ms"],
                candidate["first_station"],
            ),
        )

    def process_trigger(self, event):
        output = []

        if event.get("run_id", self.run_id) != self.run_id:
            return output

        if event.get("kind") != "TRIGGER_ON":
            return output

        seed_id = event["seed_id"]
        event_time_ms = int(event["trigger_event_ms"])

        if seed_id not in self.stations:
            raise ValueError(f"Unknown station: {seed_id}")

        # UC1 is expected to provide triggers in event-time order.
        output.extend(self.advance_watermark(event_time_ms))

        candidate = self._find_candidate(seed_id, event_time_ms)

        if candidate is None:
            candidate_id = self._make_candidate_id(
                event_time_ms,
                seed_id,
            )

            candidate = {
                "candidate_id": candidate_id,
                "first_trigger_event_ms": event_time_ms,
                "first_station": seed_id,
                "stations": [seed_id],
                "state": "COLLECTING",
                "closed": False,
            }

            self.candidates[candidate_id] = candidate
            return output

        # A station can only count once in a candidate.
        if seed_id in candidate["stations"]:
            return output

        candidate["stations"].append(seed_id)

        station_count = len(candidate["stations"])

        if station_count == 3:
            output.append(self._emit(candidate, "PRELIMINARY"))

        elif station_count == 4:
            output.append(self._emit(candidate, "CONFIRMED"))

        return output
