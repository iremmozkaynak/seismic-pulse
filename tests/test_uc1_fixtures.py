import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(
    0,
    str(ROOT / "course-assets-v1" / "seismohelpers" / "python"),
)

from seismic_pulse.core.uc1_triggers import ChannelState, Uc1Processor


FIXTURES = ROOT / "course-assets-v1" / "fixtures"

CASE_FILES = {
    "in_order": "ordering_in_order.jsonl",
    "reversed": "ordering_reversed.jsonl",
    "duplicated": "ordering_duplicated.jsonl",
    "jittered_5s": "ordering_jittered_5s.jsonl",
    "gapped_6s": "ordering_gapped_6s.jsonl",
}


@pytest.mark.parametrize("case_name", CASE_FILES)
@pytest.mark.parametrize("lateness_seconds", [1, 5])
def test_uc1_ordering_fixtures(case_name, lateness_seconds):
    with open(FIXTURES / "ordering_expected.json") as file:
        expected_data = json.load(file)

    expected = expected_data["cases"][case_name][
        f"L={lateness_seconds}s"
    ]

    processor = Uc1Processor(
        lateness_ms=lateness_seconds * 1000
    )

    state = ChannelState(
        seed_id="CI.CLC..HHZ",
        sensitivity=expected_data["sensitivity"],
    )

    all_triggers = []
    all_late_chunks = []
    all_health = []

    fixture_file = FIXTURES / CASE_FILES[case_name]

    with open(fixture_file) as file:
        for line in file:
            record = json.loads(line)

            output = processor.process_record(
                state,
                record,
                run_id="uc1-fixture-test",
            )

            all_triggers.extend(output.triggers)
            all_late_chunks.extend(output.late_chunks)
            all_health.extend(output.station_health)

    tail = processor.flush(state, "uc1-fixture-test")

    all_triggers.extend(tail.triggers)
    all_late_chunks.extend(tail.late_chunks)
    all_health.extend(tail.station_health)

    actual_triggers = [
        {
            "kind": trigger["kind"],
            "time_ms": trigger["time_ms"],
        }
        for trigger in all_triggers
    ]

    assert actual_triggers == expected["triggers"]
    assert state.duplicates_total == expected["duplicates"]
    assert state.too_late_total == expected["too_late"]
    assert len(all_late_chunks) == expected["too_late"]
    assert state.resets_total == expected["resets"]
    assert len(all_health) >= 1
