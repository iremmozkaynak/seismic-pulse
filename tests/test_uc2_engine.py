"""Tests for the serialisable UC2 association + matching engine.

The engine is checked against the reference building blocks
(:class:`AssociationProcessor` and :class:`CatalogMatcher`) on association,
matching, revision and lifecycle scenarios, and for JSON round-tripping.
"""
import copy
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "course-assets-v1" / "seismohelpers" / "python"))

from seismic_pulse.core.uc2_association import AssociationProcessor  # noqa: E402
from seismic_pulse.core.uc2_engine import (  # noqa: E402
    ASSOCIATION_WINDOW_MS,
    UNMATCHED_AFTER_MS,
    Uc2Engine,
    load_stations,
    make_candidate_id,
)
from seismic_pulse.core.uc2_matching import CatalogMatcher  # noqa: E402

STATIONS_CSV = ROOT / "course-assets-v1" / "data" / "stations.csv"
T = 1_562_371_215_000  # 2019-07-06T00:00:15Z
EVENT_LAT, EVENT_LON = 35.77, -117.599
STATIONS = ["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.WRC2..HHZ"]


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.%f"
    )[:-3] + "Z"


def trigger(seed_id, event_ms, kind="TRIGGER_ON", run_id="ref-run"):
    return {
        "run_id": run_id,
        "seed_id": seed_id,
        "kind": kind,
        "trigger_event_ms": int(event_ms),
    }


def publication(
    event_id="ev1",
    version=1,
    origin_ms=T - 5000,
    available_at_ms=T + 60_000,
    lat=EVENT_LAT,
    lon=EVENT_LON,
    magnitude=3.2,
):
    return {
        "type": "publication",
        "event_id": event_id,
        "version": version,
        "available_at_ms": int(available_at_ms),
        "origin_ms": iso(origin_ms),
        "lat": lat,
        "lon": lon,
        "depth_km": 8.0,
        "magnitude": magnitude,
        "mag_type": "l",
    }


def matcher_event(payload):
    return {
        "event_id": payload["event_id"],
        "version": payload["version"],
        "origin_time": payload["origin_ms"],
        "lat": payload["lat"],
        "lon": payload["lon"],
        "magnitude": payload["magnitude"],
        "mag_type": payload["mag_type"],
        "is_slot_tick": False,
    }


def confirm_candidate(engine, first_ms, run_id="ref-run", start_index=0):
    """Feed four station triggers at first_ms + offsets; return candidate id."""
    outputs = []
    for idx, seed in enumerate(STATIONS):
        t = first_ms + idx * 1000
        outputs.extend(
            engine.process_trigger(trigger(seed, t, run_id=run_id))
        )
    candidate_id = make_candidate_id(first_ms, STATIONS[0])
    return candidate_id, outputs


def test_candidate_id_matches_reference():
    ref = AssociationProcessor(STATIONS_CSV, run_id="ref-run")
    assert make_candidate_id(T, "CI.CLC..HHZ") == ref._make_candidate_id(
        T, "CI.CLC..HHZ"
    )


def test_association_states_match_reference():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    ref = AssociationProcessor(STATIONS_CSV, run_id="ref-run")

    rows = []
    for idx, seed in enumerate(STATIONS):
        rows.extend(engine.process_trigger(trigger(seed, T + idx * 1000)))

    ref_states = []
    for idx, seed in enumerate(STATIONS):
        ref_states.extend(
            ref.process_trigger(trigger(seed, T + idx * 1000))
        )

    # Engine states in the association subset, in order.
    engine_states = [
        (r["candidate_id"], r["state"], r["stations"], r["first_trigger_event_ms"])
        for r in rows
        if r["state"] in ("PRELIMINARY", "CONFIRMED", "DISCARDED")
    ]
    ref_view = [
        (r["candidate_id"], r["state"], r["stations"], r["first_trigger_event_ms"])
        for r in ref_states
    ]
    assert engine_states == ref_view
    assert [state for _, state, _, _ in engine_states] == [
        "PRELIMINARY",
        "CONFIRMED",
    ]
    # With no catalog event the confirmed candidate immediately moves on to
    # PENDING_VALIDATION (the lifecycle after CONFIRMED).
    candidate = engine.candidates[make_candidate_id(T, STATIONS[0])]
    assert candidate["state"] == "PENDING_VALIDATION"

    # OFF triggers and repeated stations do not change state.
    assert engine.process_trigger(
        trigger("CI.SLA..HHZ", T + 4000, kind="TRIGGER_OFF")
    ) == []
    assert engine.process_trigger(trigger("CI.CLC..HHZ", T + 4500)) == []
    ref.process_trigger(trigger("CI.SLA..HHZ", T + 4000, kind="TRIGGER_OFF"))
    ref.process_trigger(trigger("CI.CLC..HHZ", T + 4500))
    assert engine.candidates[candidate["candidate_id"]]["stations"] == [
        s
        for s in ref.candidates[candidate["candidate_id"]]["stations"]
    ]


def test_discard_after_15s_matches_reference():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    ref = AssociationProcessor(STATIONS_CSV, run_id="ref-run")

    assert engine.process_trigger(trigger(STATIONS[0], T)) == []
    assert engine.process_trigger(trigger(STATIONS[1], T + 2000)) == []
    ref.process_trigger(trigger(STATIONS[0], T))
    ref.process_trigger(trigger(STATIONS[1], T + 2000))

    # 15 s boundary is strict ('>' in the reference).
    at_boundary = T + ASSOCIATION_WINDOW_MS
    assert engine.advance_clock(at_boundary) == []
    assert ref.advance_watermark(at_boundary) == []

    engine_out = engine.advance_clock(at_boundary + 1)
    ref_out = ref.advance_watermark(at_boundary + 1)
    assert len(engine_out) == len(ref_out) == 1
    assert engine_out[0]["state"] == ref_out[0]["state"] == "DISCARDED"
    assert engine_out[0]["candidate_id"] == ref_out[0]["candidate_id"]
    assert engine_out[0]["stations"] == [STATIONS[0], STATIONS[1]]
    assert engine_out[0]["catalog_event_id"] is None

    # Emitted once only; discarded candidates leave the active state.
    assert engine.advance_clock(at_boundary + 5000) == []
    assert ref.advance_watermark(at_boundary + 5000) == []
    assert engine.candidates == {}


def test_preliminary_candidate_is_discarded_without_fourth_station():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    outputs = []
    for idx in range(3):
        outputs.extend(engine.process_trigger(trigger(STATIONS[idx], T + idx * 1000)))
    assert [r["state"] for r in outputs] == ["PRELIMINARY"]
    discarded = engine.advance_clock(T + ASSOCIATION_WINDOW_MS + 1)
    assert [r["state"] for r in discarded] == ["DISCARDED"]
    assert len(discarded[0]["stations"]) == 3


def test_new_catalog_event_matches_pending_candidate_like_reference():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    candidate_id, _ = confirm_candidate(engine, T)
    assert engine.candidates[candidate_id]["state"] == "PENDING_VALIDATION"

    payload = publication()
    out = engine.process_catalog_publication(payload)
    matched = [r for r in out if r["state"] == "MATCHED"]
    assert len(matched) == 1
    assert matched[0]["candidate_id"] == candidate_id
    assert matched[0]["catalog_event_id"] == "ev1"
    assert matched[0]["catalog_version"] == 1
    assert engine.candidates[candidate_id]["state"] == "MATCHED"

    ref = CatalogMatcher(STATIONS_CSV)
    assert ref.process_catalog_event(matcher_event(payload)) is True
    cand = {
        "candidate_id": candidate_id,
        "state": "PENDING_VALIDATION",
        "first_trigger_event_ms": T,
        "stations": [engine.candidates[candidate_id]["first_station"]]
        + engine.candidates[candidate_id]["stations"][1:],
    }
    ref_matches = ref.match([cand])
    assert len(ref_matches) == 1
    assert ref_matches[0]["catalog_event_id"] == matched[0]["catalog_event_id"]
    assert ref_matches[0]["catalog_version"] == matched[0]["catalog_version"]
    assert engine.matches[candidate_id]["catalog_event_id"] == ref_matches[0]["catalog_event_id"]
    assert engine.matches[candidate_id]["score"] == pytest.approx(
        ref_matches[0]["score"]
    )
    # next deadline: matched candidate has no remaining deadlines.
    assert engine.next_deadline_ms() is None


def test_catalog_revision_marks_revised_and_can_retract_match():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    candidate_id, _ = confirm_candidate(engine, T)
    engine.process_catalog_publication(publication())

    v2 = publication(version=2, origin_ms=T - 4000, available_at_ms=T + 120_000)
    out = engine.process_catalog_publication(v2)
    revised = [r for r in out if r["state"] == "REVISED"]
    assert len(revised) == 1
    assert revised[0]["catalog_event_id"] == "ev1"
    assert revised[0]["catalog_version"] == 2
    assert engine.candidates[candidate_id]["state"] == "REVISED"

    ref = CatalogMatcher(STATIONS_CSV)
    ref.process_catalog_event(matcher_event(v2))
    assert ref.process_catalog_event(matcher_event(v2)) is False  # duplicate
    # Build the reference lifecycle directly.
    ref = CatalogMatcher(STATIONS_CSV)
    ref.process_catalog_event(matcher_event(publication()))
    ref.match([
        {
            "candidate_id": candidate_id,
            "state": "PENDING_VALIDATION",
            "first_trigger_event_ms": T,
            "stations": list(engine.candidates[candidate_id]["stations"]),
        }
    ])
    ref.process_catalog_event(matcher_event(v2))
    assert ref.candidates[candidate_id]["state"] == "REVISED"
    assert ref.matches[0]["catalog_version"] == 2

    # A further revision moving the origin outside the 30 s match window
    # retracts the match but keeps the state REVISED.
    v3 = publication(version=3, origin_ms=T - 120_000, available_at_ms=T + 180_000)
    out = engine.process_catalog_publication(v3)
    assert any(
        r["state"] == "REVISED"
        and r["catalog_event_id"] is None
        and r["catalog_version"] is None
        for r in out
    )
    assert engine.candidates[candidate_id]["state"] == "REVISED"
    assert candidate_id not in engine.matches

    ref.process_catalog_event(matcher_event(v3))
    assert ref.candidates[candidate_id]["state"] == "REVISED"
    assert ref.matches == []


@pytest.mark.parametrize("origin_kind", ["iso", "int"])
def test_greedy_matching_matches_reference(origin_kind):
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    first_a = T
    first_b = T + 20_000
    id_a, _ = confirm_candidate(engine, first_a)
    id_b, _ = confirm_candidate(engine, first_b)

    pubs = [
        publication(
            event_id="ev-a",
            origin_ms=first_a - 2000,
            available_at_ms=first_b + 60_000,
            lat=35.78,
            lon=-117.60,
        ),
        publication(
            event_id="ev-b",
            origin_ms=first_b - 2000,
            available_at_ms=first_b + 60_001,
            lat=35.70,
            lon=-117.75,
        ),
    ]
    for payload in pubs:
        if origin_kind == "int":
            payload = dict(payload)
            payload["origin_ms"] = int(
                datetime.fromisoformat(
                    payload["origin_ms"].replace("Z", "+00:00")
                ).timestamp()
                * 1000
            )
        engine.process_catalog_publication(payload)

    ref = CatalogMatcher(STATIONS_CSV)
    for payload in pubs:
        ref.process_catalog_event(matcher_event(payload))
    ref_candidates = [
        {
            "candidate_id": cid,
            "state": "PENDING_VALIDATION",
            "first_trigger_event_ms": int(engine.candidates[cid]["first_trigger_event_ms"]),
            "stations": list(engine.candidates[cid]["stations"]),
        }
        for cid in (id_a, id_b)
    ]
    ref_matches = ref.match(ref_candidates)
    ref_pairs = {
        m["candidate_id"]: (m["catalog_event_id"], m["catalog_version"])
        for m in ref_matches
    }
    engine_pairs = {
        cid: (m["catalog_event_id"], int(m["catalog_version"]))
        for cid, m in engine.matches.items()
    }
    assert engine_pairs == ref_pairs
    assert len(engine_pairs) == 2
    assert engine.candidates[id_a]["state"] == "MATCHED"
    assert engine.candidates[id_b]["state"] == "MATCHED"


def test_unmatched_after_24h_then_late_catalog_entry_matches():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    candidate_id, _ = confirm_candidate(engine, T)

    before = engine.advance_clock(T + UNMATCHED_AFTER_MS - 1)
    assert not any(r["state"] == "UNMATCHED" for r in before)
    assert engine.candidates[candidate_id]["state"] == "PENDING_VALIDATION"

    settled = engine.advance_clock(T + UNMATCHED_AFTER_MS)
    unmatched = [r for r in settled if r["state"] == "UNMATCHED"]
    assert len(unmatched) == 1
    assert unmatched[0]["catalog_event_id"] is None
    assert engine.candidates[candidate_id]["state"] == "UNMATCHED"
    # No repeated transition.
    assert not any(
        r["state"] == "UNMATCHED"
        for r in engine.advance_clock(T + UNMATCHED_AFTER_MS + 5000)
    )

    ref = CatalogMatcher(STATIONS_CSV)
    ref_cand = {
        "candidate_id": candidate_id,
        "state": "CONFIRMED",
        "first_trigger_event_ms": T,
        "stations": list(engine.candidates[candidate_id]["stations"]),
    }
    ref.match([ref_cand])
    ref.advance_time(T + UNMATCHED_AFTER_MS - 1)
    assert ref.candidates[candidate_id]["state"] == "PENDING_VALIDATION"
    ref.advance_time(T + UNMATCHED_AFTER_MS)
    assert ref.candidates[candidate_id]["state"] == "UNMATCHED"

    # A late catalog entry (available 24 h + 5 s after the first trigger)
    # still matches the UNMATCHED candidate (UNMATCHED -> MATCHED).
    late = publication(
        event_id="ev-late",
        version=1,
        origin_ms=T - 5000,
        available_at_ms=T + UNMATCHED_AFTER_MS + 5000,
    )
    out = engine.process_catalog_publication(late)
    matched = [r for r in out if r["state"] == "MATCHED"]
    assert len(matched) == 1
    assert matched[0]["catalog_event_id"] == "ev-late"
    assert matched[0]["catalog_version"] == 1
    assert engine.candidates[candidate_id]["state"] == "MATCHED"

    ref.process_catalog_event(matcher_event(late))
    assert ref.candidates[candidate_id]["state"] == "MATCHED"
    assert ref.matches[0]["catalog_event_id"] == "ev-late"


def test_duplicate_slot_tick_and_heartbeat_publications():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    assert engine.process_catalog_publication(
        {"type": "slot_tick", "slot_ms": T + 3000}
    ) == []
    assert engine.process_catalog_publication(
        {"type": "heartbeat", "event_ms": T + 4000}
    ) == []
    assert engine.catalog_events == {}
    # Clock advanced by the heartbeat/tick markers.
    assert engine.assoc_watermark_ms == T + 4000

    first = publication(version=1, origin_ms=T - 5000)
    engine.process_catalog_publication(first)
    stored = copy.deepcopy(engine.catalog_events["ev1"])
    duplicate = dict(first)
    duplicate["lat"] = 10.0  # same version must be ignored
    assert engine.process_catalog_publication(duplicate) == []
    assert engine.catalog_events["ev1"] == stored

    newer = dict(first)
    newer["version"] = 2
    newer["origin_ms"] = int(
        datetime.fromisoformat(
            first["origin_ms"].replace("Z", "+00:00")
        ).timestamp()
        * 1000
    )
    engine.process_catalog_publication(newer)
    assert engine.catalog_events["ev1"]["version"] == 2


def test_state_round_trip_is_lossless():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    id_a, _ = confirm_candidate(engine, T)
    engine.process_catalog_publication(publication())
    engine.process_trigger(trigger(STATIONS[0], T + 5000))
    engine.process_catalog_publication(
        publication(
            event_id="ev2",
            version=1,
            origin_ms=T + 18_000,
            available_at_ms=T + 70_000,
            lat=35.70,
            lon=-117.75,
        )
    )
    # Add a still-collecting candidate so an association timer is pending.
    engine.process_trigger(trigger(STATIONS[1], T + 30_000))
    assert engine.next_deadline_ms() == T + 30_000 + ASSOCIATION_WINDOW_MS + 1

    blob = json.dumps(engine.to_dict())
    restored = Uc2Engine.from_dict(
        json.loads(blob),
        run_id="ref-run",
        stations=load_stations(STATIONS_CSV),
    )
    assert restored.to_dict() == engine.to_dict()
    assert restored.next_deadline_ms() == engine.next_deadline_ms()

    # Subsequent identical input produces identical outputs on both copies.
    late = publication(
        event_id="ev1",
        version=2,
        origin_ms=T - 6000,
        available_at_ms=T + 200_000,
    )
    out_engine = engine.process_catalog_publication(late)
    out_restored = restored.process_catalog_publication(late)
    assert out_engine == out_restored
    assert engine.to_dict() == restored.to_dict()
    assert id_a in engine.matches


def test_next_deadline_ordering_and_none():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    assert engine.next_deadline_ms() is None
    engine.process_trigger(trigger(STATIONS[0], T))
    assert engine.next_deadline_ms() == T + ASSOCIATION_WINDOW_MS + 1
    # Confirming a candidate replaces its 15 s association deadline with the
    # 24 h unmatched deadline.
    for idx in (1, 2, 3):
        engine.process_trigger(trigger(STATIONS[idx], T + idx * 1000))
    assert engine.next_deadline_ms() == T + UNMATCHED_AFTER_MS


def test_rematch_to_better_event_after_match_is_revised():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    candidate_id, _ = confirm_candidate(engine, T)

    first = publication(event_id="ev-a", origin_ms=T - 2000)
    out = engine.process_catalog_publication(first)
    assert [r["state"] for r in out if r["candidate_id"] == candidate_id] == [
        "MATCHED"
    ]

    # A later publication of a better pair re-matches the candidate; the row
    # must be emitted as REVISED (rank 5) so the scorer's final_candidates
    # picks it over the stale MATCHED (rank 4) row.
    better = publication(
        event_id="ev-b",
        origin_ms=T - 100,
        available_at_ms=T + 70_000,
    )
    out = engine.process_catalog_publication(better)
    rows = [r for r in out if r["candidate_id"] == candidate_id]
    assert len(rows) == 1
    assert rows[0]["state"] == "REVISED"
    assert rows[0]["catalog_event_id"] == "ev-b"
    assert rows[0]["catalog_version"] == 1
    assert engine.candidates[candidate_id]["state"] == "REVISED"
    assert engine.matches[candidate_id]["catalog_event_id"] == "ev-b"

    # Unchanged recomputation does not emit the row again.
    other = publication(
        event_id="ev-c",
        origin_ms=T - 10 * 60_000,
        available_at_ms=T + 80_000,
    )
    out = engine.process_catalog_publication(other)
    assert not any(r["candidate_id"] == candidate_id for r in out)


def test_duplicate_trigger_does_not_recreate_discarded_candidate():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    first = trigger(STATIONS[0], T, run_id="ref-run")
    first["trigger_id"] = f"{STATIONS[0]}:TRIGGER_ON:{T}"
    assert engine.process_trigger(first) == []
    assert engine.process_trigger(dict(first)) == []
    assert len(engine.candidates) == 1

    discarded = engine.advance_clock(T + ASSOCIATION_WINDOW_MS + 1)
    assert [r["state"] for r in discarded] == ["DISCARDED"]
    assert engine.candidates == {}

    # At-least-once redelivery of the same trigger must not create a second
    # candidate or a second DISCARDED row for the same candidate_id.
    assert engine.process_trigger(dict(first)) == []
    assert engine.candidates == {}
    assert engine.advance_clock(T + ASSOCIATION_WINDOW_MS + 5000) == []

    # A genuinely new trigger at another time is still processed.
    later = trigger(STATIONS[1], T + 60_000, run_id="ref-run")
    assert engine.process_trigger(later) == []
    assert len(engine.candidates) == 1


def test_duplicate_trigger_guard_roundtrip_and_pruning():
    engine = Uc2Engine("ref-run", load_stations(STATIONS_CSV))
    first = trigger(STATIONS[0], T, run_id="ref-run")
    first["trigger_id"] = "t-1"
    engine.process_trigger(first)
    assert "t-1" in engine.seen_triggers

    restored = Uc2Engine.from_dict(
        json.loads(json.dumps(engine.to_dict())),
        run_id="ref-run",
        stations=load_stations(STATIONS_CSV),
    )
    assert restored.to_dict() == engine.to_dict()
    assert restored.process_trigger(dict(first)) == []

    # Triggers are remembered for a bit more than one day (Spark's watermark
    # lag); older entries are pruned so the state stays bounded.
    engine.advance_clock(T + 26 * 60 * 60 * 1000)
    assert engine.seen_triggers == {}
    engine.advance_clock(T + ASSOCIATION_WINDOW_MS + 1)
    assert engine.candidates == {}
