import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "course-assets-v1" / "seismohelpers" / "python"))

from seismic_pulse.core.uc2_matching import CatalogMatcher


@pytest.fixture
def matcher():
    return CatalogMatcher(
        stations_csv=ROOT / "course-assets-v1" / "data" / "stations.csv"
    )


def catalog_event(
    event_id="event-1",
    version=1,
    origin_time="2019-07-06T00:00:00.000Z",
    lat=35.81574,
    lon=-117.59751,
    is_slot_tick=False,
):
    return {
        "event_id": event_id,
        "version": version,
        "origin_time": origin_time,
        "lat": lat,
        "lon": lon,
        "magnitude": 3.5,
        "mag_type": "h",
        "is_slot_tick": is_slot_tick,
    }


def candidate(
    candidate_id="candidate-1",
    first_trigger_event_ms=1562371215000,
    station="CI.CLC..HHZ",
):
    return {
        "candidate_id": candidate_id,
        "state": "CONFIRMED",
        "first_trigger_event_ms": first_trigger_event_ms,
        "stations": [station],
    }


def test_catalog_event_is_stored(matcher):
    event = catalog_event()

    result = matcher.process_catalog_event(event)

    assert result is True
    assert "event-1" in matcher.catalog_events


def test_slot_tick_is_ignored(matcher):
    event = catalog_event(is_slot_tick=True)

    result = matcher.process_catalog_event(event)

    assert result is False
    assert len(matcher.catalog_events) == 0


def test_newer_catalog_version_replaces_old_version(matcher):
    first = catalog_event(version=1, lat=35.8)
    second = catalog_event(version=2, lat=36.0)

    matcher.process_catalog_event(first)
    matcher.process_catalog_event(second)

    assert matcher.catalog_events["event-1"]["version"] == 2
    assert matcher.catalog_events["event-1"]["lat"] == 36.0


def test_older_catalog_version_is_ignored(matcher):
    matcher.process_catalog_event(catalog_event(version=2))
    result = matcher.process_catalog_event(catalog_event(version=1))

    assert result is False
    assert matcher.catalog_events["event-1"]["version"] == 2


def test_valid_candidate_matches_catalog_event(matcher):
    matcher.process_catalog_event(catalog_event())

    matches = matcher.match([candidate()])

    assert len(matches) == 1
    assert matches[0]["candidate_id"] == "candidate-1"
    assert matches[0]["catalog_event_id"] == "event-1"
    assert matches[0]["catalog_version"] == 1


def test_candidate_more_than_30_seconds_after_origin_does_not_match(matcher):
    matcher.process_catalog_event(catalog_event())

    late_candidate = candidate(
        first_trigger_event_ms=1562371231000
    )

    matches = matcher.match([late_candidate])

    assert matches == []


def test_candidate_more_than_150_km_away_does_not_match(matcher):
    matcher.process_catalog_event(
        catalog_event(lat=39.0, lon=-117.0)
    )

    matches = matcher.match([candidate()])

    assert matches == []


def test_catalog_event_matches_only_one_candidate(matcher):
    matcher.process_catalog_event(catalog_event())

    candidates = [
        candidate(candidate_id="candidate-A"),
        candidate(candidate_id="candidate-B"),
    ]

    matches = matcher.match(candidates)

    assert len(matches) == 1
    assert matches[0]["candidate_id"] == "candidate-A"


def test_lowest_score_pair_is_selected(matcher):
    matcher.process_catalog_event(
        catalog_event(event_id="event-A")
    )
    matcher.process_catalog_event(
        catalog_event(
            event_id="event-B",
            origin_time="2019-07-06T00:00:10.000Z",
        )
    )

    matches = matcher.match([candidate()])

    assert len(matches) == 1
    assert matches[0]["catalog_event_id"] == "event-B"


def test_preliminary_candidate_is_not_matched(matcher):
    matcher.process_catalog_event(catalog_event())

    preliminary = candidate()
    preliminary["state"] = "PRELIMINARY"

    matches = matcher.match([preliminary])

    assert matches == []



def test_catalog_revision_updates_existing_match(matcher):
    matcher.process_catalog_event(catalog_event(version=1))

    first_matches = matcher.match([candidate()])
    assert first_matches[0]["catalog_version"] == 1

    revised_event = catalog_event(
        version=2,
        origin_time="2019-07-06T00:00:05.000Z",
    )
    matcher.process_catalog_event(revised_event)

    revised_matches = matcher.match()

    assert len(revised_matches) == 1
    assert revised_matches[0]["catalog_event_id"] == "event-1"
    assert revised_matches[0]["catalog_version"] == 2


def test_late_catalog_event_matches_previous_candidate(matcher):
    earthquake_candidate = candidate()

    first_matches = matcher.match([earthquake_candidate])
    assert first_matches == []

    matcher.process_catalog_event(catalog_event())

    late_matches = matcher.match()

    assert len(late_matches) == 1
    assert late_matches[0]["candidate_id"] == "candidate-1"
    assert late_matches[0]["catalog_event_id"] == "event-1"


def test_confirmed_candidate_is_pending_validation(matcher):
    earthquake_candidate = candidate()

    matcher.match([earthquake_candidate])

    assert matcher.candidates["candidate-1"]["state"] == "PENDING_VALIDATION"


def test_candidate_becomes_unmatched_after_24_hours(matcher):
    earthquake_candidate = candidate()

    matcher.match([earthquake_candidate])
    matcher.advance_time(1562457615000)

    assert matcher.candidates["candidate-1"]["state"] == "UNMATCHED"


def test_catalog_revision_only_rematches_candidates_within_60_seconds(
    matcher, monkeypatch
):
    near_candidate = candidate(
        candidate_id="near",
        first_trigger_event_ms=1562371215000,
    )
    far_candidate = candidate(
        candidate_id="far",
        first_trigger_event_ms=1562371335000,
    )

    matcher.process_catalog_event(catalog_event(event_id="event-1"))
    matcher.process_catalog_event(
        catalog_event(
            event_id="event-2",
            origin_time="2019-07-06T00:02:00.000Z",
        )
    )
    matcher.match([near_candidate, far_candidate])

    assert len(matcher.matches) == 2

    original_score_pair = matcher._score_pair

    def guarded_score_pair(earthquake_candidate, event):
        if (
            event["event_id"] == "event-1"
            and earthquake_candidate["candidate_id"] == "far"
        ):
            pytest.fail("60 saniye dışındaki aday yeniden değerlendirilmemeli.")

        return original_score_pair(earthquake_candidate, event)

    monkeypatch.setattr(matcher, "_score_pair", guarded_score_pair)

    matcher.process_catalog_event(
        catalog_event(
            event_id="event-1",
            version=2,
            origin_time="2019-07-06T00:00:05.000Z",
        )
    )
