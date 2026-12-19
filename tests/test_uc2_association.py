import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "course-assets-v1" / "seismohelpers" / "python"))

from seismic_pulse.core.uc2_association import AssociationProcessor


@pytest.fixture
def processor():
    return AssociationProcessor(
        stations_csv=ROOT / "course-assets-v1" / "data" / "stations.csv",
        run_id="uc2-test",
    )


def trigger(seed_id, event_ms, kind="TRIGGER_ON"):
    return {
        "run_id": "uc2-test",
        "seed_id": seed_id,
        "kind": kind,
        "trigger_event_ms": event_ms,
    }


def process_events(processor, events):
    output = []

    for event in events:
        output.extend(processor.process_trigger(event))

    return output


def test_three_stations_create_preliminary_candidate(processor):
    events = [
        trigger("CI.CLC..HHZ", 1_000_000),
        trigger("CI.TOW2..HHZ", 1_001_000),
        trigger("CI.SRT..HHZ", 1_002_000),
    ]

    output = process_events(processor, events)

    assert any(record["state"] == "PRELIMINARY" for record in output)


def test_fourth_station_confirms_candidate(processor):
    events = [
        trigger("CI.CLC..HHZ", 1_000_000),
        trigger("CI.TOW2..HHZ", 1_001_000),
        trigger("CI.SRT..HHZ", 1_002_000),
        trigger("CI.WRC2..HHZ", 1_003_000),
    ]

    output = process_events(processor, events)

    assert any(record["state"] == "CONFIRMED" for record in output)


def test_repeated_station_does_not_increase_station_count(processor):
    events = [
        trigger("CI.CLC..HHZ", 1_000_000),
        trigger("CI.CLC..HHZ", 1_001_000),
        trigger("CI.TOW2..HHZ", 1_002_000),
    ]

    output = process_events(processor, events)

    candidates = [
        record for record in output
        if record["state"] == "PRELIMINARY"
    ]

    assert all(
        len(record["stations"]) == len(set(record["stations"]))
        for record in candidates
    )

    candidate = next(iter(processor.candidates.values()))
    assert len(candidate["stations"]) == 2


def test_trigger_outside_15_second_window_starts_new_candidate(processor):
    events = [
        trigger("CI.CLC..HHZ", 1_000_000),
        trigger("CI.TOW2..HHZ", 1_001_000),
        trigger("CI.SRT..HHZ", 1_016_000),
    ]

    process_events(processor, events)

    assert len(processor.candidates) == 2


def test_candidate_with_fewer_than_four_stations_is_discarded(processor):
    events = [
        trigger("CI.CLC..HHZ", 1_000_000),
        trigger("CI.TOW2..HHZ", 1_001_000),
        trigger("CI.SRT..HHZ", 1_002_000),
    ]

    output = process_events(processor, events)
    output.extend(processor.advance_watermark(1_016_000))

    assert any(record["state"] == "DISCARDED" for record in output)


def test_discarded_candidate_is_not_emitted_repeatedly(processor):
    events = [
        trigger("CI.CLC..HHZ", 1_000_000),
        trigger("CI.TOW2..HHZ", 1_001_000),
    ]

    process_events(processor, events)

    first_output = processor.advance_watermark(1_016_000)
    second_output = processor.advance_watermark(1_020_000)

    assert sum(
        record["state"] == "DISCARDED"
        for record in first_output
    ) == 1

    assert not any(
        record["state"] == "DISCARDED"
        for record in second_output
    )


def test_station_beyond_150_km_starts_new_candidate(processor):
    # CLC'den yaklaşık 243 km uzakta yapay bir istasyon.
    processor.stations["TEST.FAR..HHZ"] = (38.0, -117.59751)

    events = [
        trigger("CI.CLC..HHZ", 1_000_000),
        trigger("TEST.FAR..HHZ", 1_001_000),
    ]

    process_events(processor, events)

    # 150 km sınırı aşıldığı için iki ayrı candidate oluşmalı.
    assert len(processor.candidates) == 2
    assert any(
        candidate["first_station"] == "TEST.FAR..HHZ"
        for candidate in processor.candidates.values()
    )
