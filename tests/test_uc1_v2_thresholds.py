"""Tests for the configurable UC1 trigger thresholds used by v2 reprocessing."""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "course-assets-v1" / "seismohelpers" / "python"))

from seismohelpers import StaLtaState, triggers  # noqa: E402

from seismic_pulse.core.uc1_triggers import (  # noqa: E402
    Uc1Processor,
    triggers_with_thresholds,
)


def test_default_thresholds_match_reference_helper():
    ratios = [0.5, 2.0, 4.2, 3.0, 1.2, 3.8, 4.6, 0.7]
    ref_state = StaLtaState()
    v2_state = StaLtaState()
    expected = triggers(ratios, ref_state, first_sample_ms=1000, fs=100.0)
    got = triggers_with_thresholds(
        ratios, v2_state, first_sample_ms=1000, fs=100.0
    )
    assert got == expected
    assert v2_state.on == ref_state.on


def test_v2_on_threshold_triggers_earlier():
    ratios = [0.5, 2.0, 3.7, 1.0, 4.2, 1.0]
    ref_state = StaLtaState()
    v2_state = StaLtaState()
    ref = triggers(ratios, ref_state, first_sample_ms=0, fs=100.0)
    v2 = triggers_with_thresholds(
        ratios,
        v2_state,
        first_sample_ms=0,
        fs=100.0,
        trigger_on_ratio=3.5,
        trigger_off_ratio=1.5,
    )
    # Reference only fires on the 4.2 sample (index 4 -> 40 ms); v2 fires on
    # the 3.7 sample (index 2 -> 20 ms) and on 4.2 again after the OFF at 1.0.
    assert ref == [("TRIGGER_ON", 40, 4.2), ("TRIGGER_OFF", 50, 1.0)]
    assert v2 == [
        ("TRIGGER_ON", 20, 3.7),
        ("TRIGGER_OFF", 30, 1.0),
        ("TRIGGER_ON", 40, 4.2),
        ("TRIGGER_OFF", 50, 1.0),
    ]


def test_processor_rejects_invalid_thresholds():
    with pytest.raises(ValueError):
        Uc1Processor(trigger_on_ratio=3.0, trigger_off_ratio=3.5)
    with pytest.raises(ValueError):
        Uc1Processor(trigger_on_ratio=0.0)
    proc = Uc1Processor(trigger_on_ratio=3.5)
    assert proc.trigger_on_ratio == 3.5
    assert proc.trigger_off_ratio == 1.5
