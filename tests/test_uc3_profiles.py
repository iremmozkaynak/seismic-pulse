"""Tests for the UC3 regional profile engine (features, revisions, fixtures)."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from seismic_pulse.core.uc3_profiles import (  # noqa: E402
    DAY_MS,
    HOURS_SINCE_M3_CAP,
    HOUR_MS,
    Uc3Engine,
    cell_id,
    compute_climatology,
    iter_catalog_csv,
    load_regions,
    to_epoch_ms,
)

ASSETS = ROOT / "course-assets-v1" / "data"
FIXTURES = ROOT / "course-assets-v1" / "fixtures"
REGIONS = load_regions(ASSETS / "regions.geojson")
CELLS = list(REGIONS)
CLIMO = {cell: {"weekly_m15": 1.0, "lambda_daily": 0.0} for cell in CELLS}


def engine() -> Uc3Engine:
    return Uc3Engine(CELLS, REGIONS, CLIMO)


def pub(event_id, version, origin_ms, available_ms, mag, lat=35.7, lon=-117.6):
    return {
        "type": "publication",
        "event_id": event_id,
        "version": version,
        "available_at_ms": int(available_ms),
        "origin_ms": int(origin_ms),
        "lat": lat,
        "lon": lon,
        "depth_km": 8.0,
        "magnitude": mag,
        "mag_type": "l",
    }


def replay_fixture(name):
    eng = engine()
    out = []
    path = FIXTURES / name
    for record in iter_catalog_csv(path):
        if record["type"] == "slot_tick":
            out.append((record["slot_ms"], eng.process_slot(record["slot_ms"])))
        else:
            eng.process_publication(record)
    return eng, out


def by_cell(rows):
    return {row["region_cell"]: row for row in rows}


# ---------------------------------------------------------------- grid/static
def test_cell_grid_matches_regions():
    assert len(CELLS) == 140
    assert CELLS[0] == "32.0_-121.0"
    assert CELLS[-1] == "36.5_-114.5"
    assert cell_id(35.77, -117.599) == "35.5_-118.0"
    assert cell_id(35.49, -117.6) == "35.0_-118.0"
    assert cell_id(35.52, -117.6) == "35.5_-118.0"
    assert cell_id(31.9, -117.6) is None
    assert cell_id(35.0, -113.9) is None
    assert cell_id(37.0, -117.6) is None
    assert REGIONS["35.5_-118.0"] > 0


# ------------------------------------------------------------------- features
def test_feature_windows_and_thresholds():
    eng = engine()
    cell = "35.5_-118.0"
    t = to_epoch_ms("2019-07-08T12:00:00Z")
    # mag 2.0 2 hours ago
    eng.process_publication(pub("e1", 1, t - 2 * HOUR_MS, t - HOUR_MS, 2.0))
    # mag 3.2 10 days ago
    eng.process_publication(pub("e2", 1, t - 10 * DAY_MS, t - 10 * DAY_MS + HOUR_MS, 3.2))
    # mag 1.0 3 days ago (max_mag_7d includes sub-1.5 events, counts do not)
    eng.process_publication(pub("e3", 1, t - 3 * DAY_MS, t - 3 * DAY_MS + HOUR_MS, 1.0))
    # mag 4.0 8 days ago: in 30d, not in 7d
    eng.process_publication(pub("e4", 1, t - 8 * DAY_MS, t - 8 * DAY_MS + HOUR_MS, 4.0))
    f = eng.features_for_cell(cell, t)
    assert f["n_1d"] == 1
    assert f["n_7d"] == 1
    assert f["n_30d"] == 3  # M>=1.5 only: e1, e2, e4 (e3 is M1.0)
    assert f["n_m3_30d"] == 2
    assert f["max_mag_7d"] == 2.0
    # newest M>=3 is e4 at 8 days ago (not e2 at 10 days ago)
    assert abs(f["hours_since_m3"] - 192.0) < 1e-9
    assert f["fault_km"] == REGIONS[cell]
    # quiet cell defaults
    q = eng.features_for_cell("32.0_-121.0", t)
    assert q == {
        "n_1d": 0,
        "n_7d": 0,
        "n_30d": 0,
        "n_m3_30d": 0,
        "max_mag_7d": 0.0,
        "hours_since_m3": HOURS_SINCE_M3_CAP,
        "rate_ratio_7d": 0.0,
        "fault_km": REGIONS["32.0_-121.0"],
    }


def test_feature_window_boundaries():
    eng = engine()
    cell = "35.5_-118.0"
    t = to_epoch_ms("2019-07-08T12:00:00Z")
    # exactly at t: included; exactly at t - 1d / 7d / 30d: excluded
    eng.process_publication(pub("now", 1, t, t, 2.0))
    eng.process_publication(pub("b1", 1, t - DAY_MS, t - DAY_MS + 1000, 2.0))
    eng.process_publication(pub("b7", 1, t - 7 * DAY_MS, t - 7 * DAY_MS + 1000, 2.0))
    eng.process_publication(pub("b30", 1, t - 30 * DAY_MS, t - 30 * DAY_MS + 1000, 2.0))
    f = eng.features_for_cell(cell, t)
    assert f["n_1d"] == 1
    assert f["n_7d"] == 2  # now + b1
    assert f["n_30d"] == 3  # now + b1 + b7
    assert f["max_mag_7d"] == 2.0


def test_availability_is_respected():
    eng = engine()
    cell = "35.5_-118.0"
    t = to_epoch_ms("2019-07-08T12:00:00Z")
    # origin before slot but version published after the slot: not yet in map
    eng.process_publication(pub("late", 1, t - 10_000, t + 60_000, 3.5))
    f = eng.features_for_cell(cell, t)
    assert f["n_30d"] == 0 and f["n_m3_30d"] == 0
    assert f["hours_since_m3"] == HOURS_SINCE_M3_CAP
    # once the clock reaches available_at the event counts
    f2 = eng.features_for_cell(cell, t + 60_000)
    assert f2["n_30d"] == 1 and f2["n_m3_30d"] == 1
    assert f2["hours_since_m3"] == 70_000 / HOUR_MS


def test_duplicate_and_stale_versions_ignored():
    eng = engine()
    cell = "35.5_-118.0"
    t = to_epoch_ms("2019-07-08T12:00:00Z")
    assert eng.process_publication(pub("e", 2, t - HOUR_MS, t - HOUR_MS + 1000, 3.5))
    assert not eng.process_publication(pub("e", 2, t - HOUR_MS, t - HOUR_MS + 1000, 3.5))
    # stale version 1 after version 2 must not replace the entry
    assert not eng.process_publication(pub("e", 1, t - HOUR_MS, t - HOUR_MS + 1000, 2.0))
    f = eng.features_for_cell(cell, t)
    assert f["n_30d"] == 1 and f["n_m3_30d"] == 1 and f["max_mag_7d"] == 3.5


def test_revision_replaces_magnitude_and_cell():
    eng = engine()
    t = to_epoch_ms("2019-07-08T12:00:00Z")
    # v1: M2.9 in 35.5_-118.0, v2: M3.1 in 36.0_-118.0 -> counts once, moves
    eng.process_publication(pub("r", 1, t - 2 * HOUR_MS, t - HOUR_MS, 2.9, lat=35.7, lon=-117.6))
    f = eng.features_for_cell("35.5_-118.0", t)
    assert f["n_30d"] == 1 and f["n_m3_30d"] == 0
    eng.process_publication(pub("r", 2, t - 2 * HOUR_MS, t - 30_000, 3.1, lat=36.2, lon=-117.6))
    old = eng.features_for_cell("35.5_-118.0", t)
    new = eng.features_for_cell("36.0_-118.0", t)
    assert old["n_30d"] == 0 and old["n_m3_30d"] == 0
    assert new["n_30d"] == 1 and new["n_m3_30d"] == 1 and new["n_1d"] == 1
    assert new["hours_since_m3"] == 2.0


def test_state_roundtrip_and_continue():
    eng = engine()
    t = to_epoch_ms("2019-07-08T12:00:00Z")
    eng.process_publication(pub("a", 1, t - 5 * HOUR_MS, t - 4 * HOUR_MS, 2.4))
    eng.process_publication(pub("b", 1, t - 2 * DAY_MS, t - 2 * DAY_MS + 1000, 3.4))
    blob = json.loads(json.dumps(eng.to_dict()))
    restored = Uc3Engine.from_dict(blob, CELLS, REGIONS, CLIMO)
    for cell in ("35.5_-118.0", "32.0_-121.0"):
        assert restored.features_for_cell(cell, t) == eng.features_for_cell(cell, t)
    # revision after restore updates the indexes the same way
    restored.process_publication(pub("b", 2, t - 2 * DAY_MS, t - HOUR_MS, 2.0))
    eng.process_publication(pub("b", 2, t - 2 * DAY_MS, t - HOUR_MS, 2.0))
    assert restored.features_for_cell("35.5_-118.0", t) == eng.features_for_cell(
        "35.5_-118.0", t
    )


def test_deterministic_slot_output():
    eng1, eng2 = engine(), engine()
    t = to_epoch_ms("2019-07-08T12:00:00Z")
    for eng in (eng1, eng2):
        eng.process_publication(pub("x", 1, t - HOUR_MS, t - 1000, 2.5))
        eng.process_publication(pub("y", 1, t - 2 * HOUR_MS, t - 2000, 3.5))
    assert eng1.process_slot(t) == eng2.process_slot(t)
    assert len(eng1.process_slot(t)) == 140


# -------------------------------------------------------------------- fixtures
def test_fixture_revision_m29_to_m31():
    expected = json.load(open(FIXTURES / "catalog_fixtures_expected.json"))[
        "revision_m29_to_m31.csv"
    ]
    _eng, slots = replay_fixture("revision_m29_to_m31.csv")
    got = {
        "slot 2019-07-08T12:00Z": by_cell(slots[0][1])["35.5_-118.0"],
        "slot 2019-07-08T18:00Z": by_cell(slots[1][1])["35.5_-118.0"],
    }
    assert got["slot 2019-07-08T12:00Z"]["n_m3_30d"] == expected["slot 2019-07-08T12:00Z"]["cell 35.5_-118.0"]["n_m3_30d_delta"]
    assert got["slot 2019-07-08T12:00Z"]["n_1d"] == expected["slot 2019-07-08T12:00Z"]["cell 35.5_-118.0"]["n_1d_delta"]
    assert got["slot 2019-07-08T18:00Z"]["n_m3_30d"] == expected["slot 2019-07-08T18:00Z"]["cell 35.5_-118.0"]["n_m3_30d_delta"]
    assert got["slot 2019-07-08T18:00Z"]["n_1d"] == expected["slot 2019-07-08T18:00Z"]["cell 35.5_-118.0"]["n_1d_delta"]
    # the revision replaced the entry: counted once in n_30d at both slots
    assert got["slot 2019-07-08T12:00Z"]["n_30d"] == 1
    assert got["slot 2019-07-08T18:00Z"]["n_30d"] == 1


def test_fixture_revision_moves_cell():
    expected = json.load(open(FIXTURES / "catalog_fixtures_expected.json"))[
        "revision_moves_cell.csv"
    ]
    _eng, slots = replay_fixture("revision_moves_cell.csv")
    slot1 = by_cell(slots[0][1])
    slot2 = by_cell(slots[1][1])
    for cell in ("35.0_-118.0", "35.5_-118.0"):
        assert slot1[cell]["n_1d"] == expected["slot 2019-07-08T12:00Z"][cell]
        assert slot2[cell]["n_1d"] == expected["slot 2019-07-08T18:00Z"][cell]
        assert slot1[cell]["n_m3_30d"] == expected["slot 2019-07-08T12:00Z"][cell]
        assert slot2[cell]["n_m3_30d"] == expected["slot 2019-07-08T18:00Z"][cell]


def test_fixture_duplicate_publication():
    expected = json.load(open(FIXTURES / "catalog_fixtures_expected.json"))[
        "duplicate_publication.csv"
    ]
    _eng, slots = replay_fixture("duplicate_publication.csv")
    row = by_cell(slots[0][1])["35.5_-118.0"]
    assert row["n_1d"] == expected["slot 2019-07-08T12:00Z"]["cell 35.5_-118.0"]["n_1d_delta"]
    assert row["n_30d"] == 1 and row["n_m3_30d"] == 1


# ----------------------------------------------------------------- climatology
def test_climatology_rates_and_baseline():
    eng = engine()
    start = to_epoch_ms("2000-01-01T00:00:00Z")
    end = to_epoch_ms("2000-01-15T00:00:00Z")  # 14 days = 2 weeks
    t = start
    # cell 35.5_-118.0: two M1.5+ events and one M3 event in the period
    eng.process_publication(pub("c1", 1, t + 1 * DAY_MS, t + 1 * DAY_MS + 1000, 2.0))
    eng.process_publication(pub("c2", 1, t + 2 * DAY_MS, t + 2 * DAY_MS + 1000, 3.0))
    # event outside the baseline period does not count
    eng.process_publication(pub("c3", 1, t + 20 * DAY_MS, t + 20 * DAY_MS + 1000, 3.0))
    climo = compute_climatology(eng, start, end)
    assert climo["days"] == 14.0 and climo["weeks"] == 2.0
    row = climo["cells"]["35.5_-118.0"]
    assert abs(row["weekly_m15"] - 1.0) < 1e-12
    assert abs(row["lambda_daily"] - 1.0 / 14.0) < 1e-12
    quiet = climo["cells"]["32.0_-121.0"]
    assert quiet["lambda_daily"] == 0.0
    assert abs(quiet["weekly_m15"] - 0.5) < 1e-12  # floored at one event / 2 weeks
    eng2 = Uc3Engine(CELLS, REGIONS, climo["cells"])
    assert abs(eng2.baseline_for_cell("35.5_-118.0") - (1 - 2.718281828459045 ** (-0.5))) < 1e-12
    assert eng2.baseline_for_cell("32.0_-121.0") == 0.0


def test_has_m3_in_window():
    eng = engine()
    cell = "35.5_-118.0"
    t = to_epoch_ms("2019-07-08T12:00:00Z")
    eng.process_publication(pub("a", 1, t + 2 * DAY_MS, t + 2 * DAY_MS + 1000, 3.1))
    eng.process_publication(pub("b", 1, t + 9 * DAY_MS, t + 9 * DAY_MS + 1000, 3.1))
    assert eng.has_m3_in_window(cell, t)  # a in (t, t+7d], b outside
    assert not eng.has_m3_in_window(cell, t - 10 * DAY_MS)
    assert eng.has_m3_in_window(cell, t + 2 * DAY_MS)  # a at lower bound excluded, b at upper bound included
    assert not eng.has_m3_in_window(cell, t + 9 * DAY_MS + 1)
