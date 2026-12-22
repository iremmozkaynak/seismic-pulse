"""Tests for the UC2 Spark streaming job, stateful processor and transport."""
import json
import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "course-assets-v1" / "seismohelpers" / "python"))

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from seismic_pulse.core.uc2_engine import (  # noqa: E402
    ASSOCIATION_WINDOW_MS,
    UNMATCHED_AFTER_MS,
    Uc2Engine,
    load_stations,
    make_candidate_id,
)
from seismic_pulse.streaming.trigger_publisher import (  # noqa: E402
    trigger_payload,
)
from seismic_pulse.streaming.uc1_stateful import WATERMARK_DELAY  # noqa: E402
from seismic_pulse.streaming.uc2_job import (  # noqa: E402
    load_rule_config,
    offset_bound_filter_multi,
    parse_kafka_records,
)
from seismic_pulse.streaming.uc2_stateful import (  # noqa: E402
    GLOBAL_KEY,
    OUTPUT_SCHEMA,
    Uc2StatefulProcessor,
)

STATIONS_CSV = ROOT / "course-assets-v1" / "data" / "stations.csv"
STATIONS = ["CI.CLC..HHZ", "CI.TOW2..HHZ", "CI.SRT..HHZ", "CI.WRC2..HHZ"]
T = 1_562_371_215_000
EVENT_LAT, EVENT_LON = 35.77, -117.599

INPUT_SCHEMA = (
    "key STRING, record_kind STRING, kind_priority INT, event_ms LONG, "
    "tiebreak STRING, payload STRING, event_time TIMESTAMP"
)


def iso(ms):
    return (
        datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.%f"
        )[:-3]
        + "Z"
    )


def trigger_payload_row(seed_id, event_ms, rule_version="v1", run_id="uc1-ref"):
    return {
        "run_id": run_id,
        "trigger_id": f"{seed_id}:TRIGGER_ON:{event_ms}",
        "seed_id": seed_id,
        "kind": "TRIGGER_ON",
        "trigger_event_ms": int(event_ms),
        "peak_ratio": 5.5,
        "rule_version": rule_version,
    }


def publication_payload(
    event_id,
    version=1,
    origin_ms=T - 5000,
    available_at_ms=T + 60_000,
    lat=EVENT_LAT,
    lon=EVENT_LON,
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
        "magnitude": 3.0,
        "mag_type": "l",
    }


def input_row(kind, event_ms, payload, tiebreak="0000"):
    return {
        "key": GLOBAL_KEY,
        "record_kind": kind,
        "kind_priority": 0 if kind == "trigger" else 1,
        "event_ms": int(event_ms),
        "tiebreak": str(tiebreak),
        "payload": json.dumps(payload),
        "event_time": iso(event_ms),
    }


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    python_path = os.pathsep.join(
        [
            str(ROOT / "src"),
            str(ROOT / "course-assets-v1" / "seismohelpers" / "python"),
            os.environ.get("PYTHONPATH", ""),
        ]
    ).strip(os.pathsep)
    session = (
        SparkSession.builder.master("local[2]")
        .appName("uc2-streaming-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.executorEnv.PYTHONPATH", python_path)
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("OFF")
    yield session
    session.stop()


# ------------------------------------------------------------------ unit tests
def test_load_uc2_rule_config():
    config = load_rule_config(ROOT / "configs" / "rules" / "uc2_v1.json")
    assert config["rule_version"] == "v1"
    assert config["association"]["window_ms"] == 15000
    assert config["matching"]["unmatched_after_ms"] == 86_400_000


def test_trigger_publisher_payload():
    payload = trigger_payload(
        {
            "run_id": "uc1-bounded-dev-a",
            "trigger_id": "CI.CLC..HHZ:TRIGGER_ON:123",
            "seed_id": "CI.CLC..HHZ",
            "kind": "TRIGGER_ON",
            "trigger_event_ms": 123,
            "peak_ratio": 4.25,
        },
        "v1",
    )
    assert payload == {
        "run_id": "uc1-bounded-dev-a",
        "trigger_id": "CI.CLC..HHZ:TRIGGER_ON:123",
        "seed_id": "CI.CLC..HHZ",
        "kind": "TRIGGER_ON",
        "trigger_event_ms": 123,
        "peak_ratio": 4.25,
        "rule_version": "v1",
    }


def test_parse_kafka_records(spark):
    trig_topic = "seis.uc1.triggers"
    cat_topic = "seis.catalog.feed"
    rows = [
        (
            trig_topic,
            0,
            10,
            json.dumps(trigger_payload_row(STATIONS[0], T, "v1")).encode(),
        ),
        (
            trig_topic,
            0,
            11,
            json.dumps(trigger_payload_row(STATIONS[1], T + 1, "v2")).encode(),
        ),
        (
            trig_topic,
            0,
            12,
            json.dumps(
                dict(trigger_payload_row(STATIONS[2], T + 2, "v1"), kind="TRIGGER_OFF")
            ).encode(),
        ),
        (
            cat_topic,
            0,
            20,
            json.dumps(publication_payload("ev1", 1, T - 5000, T + 60_000)).encode(),
        ),
        (cat_topic, 0, 21, json.dumps({"type": "heartbeat", "event_ms": T + 60_001}).encode()),
        (cat_topic, 0, 22, json.dumps({"type": "slot_tick", "slot_ms": T + 60_002}).encode()),
        (trig_topic, 0, 13, b"{not json"),
        (cat_topic, 0, 23, b"null"),
    ]
    raw = spark.createDataFrame(
        rows, "topic STRING, partition INT, offset LONG, value BINARY"
    )
    out = parse_kafka_records(raw, trig_topic, cat_topic, "v1").collect()
    by_kind = {}
    for row in out:
        by_kind.setdefault(row["record_kind"], []).append(row)
    triggers = sorted(by_kind["trigger"], key=lambda r: r["event_ms"])
    # The v2 trigger, the OFF trigger and malformed rows are dropped.
    assert [r["event_ms"] for r in triggers] == [T]
    assert triggers[0]["key"] == GLOBAL_KEY
    assert triggers[0]["kind_priority"] == 0
    assert triggers[0]["tiebreak"] == f"{STATIONS[0]}:TRIGGER_ON:{T}"
    assert triggers[0]["event_time"].astimezone(timezone.utc) == datetime(
        2019, 7, 6, 0, 0, 15, tzinfo=timezone.utc
    )

    catalog = sorted(by_kind["catalog"], key=lambda r: r["event_ms"])
    assert [r["event_ms"] for r in catalog] == [T + 60_000, T + 60_001, T + 60_002]
    assert [r["tiebreak"] for r in catalog] == [
        "000:00000000000000000020",
        "000:00000000000000000021",
        "000:00000000000000000022",
    ]
    assert all(r["kind_priority"] == 1 for r in catalog)
    # No rule_version filter: the v2 trigger is kept as well.
    out_all = parse_kafka_records(raw, trig_topic, cat_topic).collect()
    assert len([r for r in out_all if r["record_kind"] == "trigger"]) == 2


def test_offset_bound_filter_multi(spark):
    offsets_json = json.dumps(
        {"seis.uc1.triggers": {"0": 2}, "seis.catalog.feed": {"0": 1}}
    )
    rows = [
        ("seis.uc1.triggers", 0, 0),
        ("seis.uc1.triggers", 0, 1),
        ("seis.uc1.triggers", 0, 2),
        ("seis.catalog.feed", 0, 0),
        ("seis.catalog.feed", 0, 1),
        ("other.topic", 0, 0),
    ]
    df = spark.createDataFrame(rows, "topic STRING, partition INT, offset LONG")
    kept = sorted(
        (r["topic"], r["partition"], r["offset"])
        for r in df.filter(
            offset_bound_filter_multi(
                offsets_json, ["seis.uc1.triggers", "seis.catalog.feed"]
            )
        ).collect()
    )
    assert kept == [
        ("seis.catalog.feed", 0, 0),
        ("seis.uc1.triggers", 0, 0),
        ("seis.uc1.triggers", 0, 1),
    ]
    with pytest.raises(SystemExit):
        offset_bound_filter_multi(offsets_json, ["missing.topic"])


# ------------------------------------------------------- streaming integration
def _write_json_files(out_dir, row_batches):
    shutil.rmtree(out_dir, ignore_errors=True)
    os.makedirs(out_dir + "/in", exist_ok=True)
    for idx, rows in enumerate(row_batches):
        path = f"{out_dir}/in/part{idx:05d}.json"
        with open(path, "w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row) + "\n")
        os.utime(path, (1_700_000_000 + idx * 10, 1_700_000_000 + idx * 10))


def _run_uc2_stream(
    spark,
    out_dir,
    run_id="uc2-stream-test",
    state_chunk_chars=256,
):
    collected = []
    batches = []
    df = (
        spark.readStream.format("json")
        .schema(INPUT_SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .load(out_dir + "/in")
    )
    df = df.withWatermark("event_time", WATERMARK_DELAY)
    processor = Uc2StatefulProcessor(
        run_id=run_id,
        stations=load_stations(STATIONS_CSV),
        # Force the JSON blob to span many ListState rows: this exercises the
        # chunked state transport used for multi-megabyte engine state.
        state_chunk_chars=state_chunk_chars,
    )
    result = df.groupBy("key").transformWithStateInPandas(
        statefulProcessor=processor,
        outputStructType=OUTPUT_SCHEMA,
        outputMode="Update",
        timeMode="eventTime",
    )

    def sink(batch_df, batch_id):
        rows = [row.asDict() for row in batch_df.collect()]
        collected.extend(rows)
        batches.append((int(batch_id), rows))

    query = (
        result.writeStream.format("foreachBatch")
        .foreachBatch(sink)
        .option("checkpointLocation", out_dir + "/checkpoint")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return collected, batches


def _replay_engine(rows, run_id="uc2-stream-test"):
    engine = Uc2Engine(run_id, load_stations(STATIONS_CSV))
    outputs = []
    sortable = sorted(
        rows, key=lambda r: (int(r["event_ms"]), int(r["kind_priority"]), str(r["tiebreak"]))
    )
    for row in sortable:
        payload = json.loads(row["payload"])
        event_ms = int(row["event_ms"])
        if row["record_kind"] == "trigger":
            payload["run_id"] = run_id
            payload.setdefault("trigger_event_ms", event_ms)
            try:
                outputs.extend(engine.process_trigger(payload))
            except ValueError:
                continue
        else:
            if payload.get("type") == "publication":
                outputs.extend(
                    engine.process_catalog_publication(payload, event_time_ms=event_ms)
                )
            else:
                outputs.extend(engine.advance_clock(event_ms))
    return outputs


def _normalize(rows):
    return [
        (
            r["candidate_id"],
            r["state"],
            int(r["first_trigger_event_ms"]),
            tuple(r["stations"]),
            r["catalog_event_id"],
            None if r["catalog_version"] is None else int(r["catalog_version"]),
        )
        for r in rows
    ]


def test_stateful_processor_matches_core_engine(spark, tmp_path):
    rows = []
    for idx, seed in enumerate(STATIONS):
        rows.append(
            input_row(
                "trigger",
                T + idx * 1000,
                trigger_payload_row(seed, T + idx * 1000),
                tiebreak=f"{seed}:TRIGGER_ON:{T + idx * 1000}",
            )
        )
    # First (weaker) event matches, then a better event re-matches (REVISED).
    rows.append(
        input_row(
            "catalog",
            T + 60_000,
            publication_payload("ev-a", 1, T - 20_000, T + 60_000),
            "000:00000000000000000001",
        )
    )
    rows.append(
        input_row(
            "catalog",
            T + 70_000,
            publication_payload("ev-b", 1, T - 100, T + 70_000),
            "000:00000000000000000002",
        )
    )
    # Duplicate trigger delivery must be idempotent.
    rows.append(
        input_row(
            "trigger",
            T + 1000,
            trigger_payload_row(STATIONS[1], T + 1000),
            tiebreak=f"{STATIONS[1]}:TRIGGER_ON:{T + 1000}",
        )
    )
    # Second candidate: never matched within 24 h, then a late catalog entry
    # moves it UNMATCHED -> MATCHED.
    second_first = T + 20_000
    for idx, seed in enumerate(STATIONS):
        rows.append(
            input_row(
                "trigger",
                second_first + idx * 1000,
                trigger_payload_row(seed, second_first + idx * 1000),
                tiebreak=f"{seed}:TRIGGER_ON:{second_first + idx * 1000}",
            )
        )
    late_avail = second_first + UNMATCHED_AFTER_MS + 5000
    # First clock marker just past the 24 h deadline emits UNMATCHED.
    rows.append(
        input_row(
            "catalog",
            second_first + UNMATCHED_AFTER_MS + 1000,
            {"type": "heartbeat", "event_ms": second_first + UNMATCHED_AFTER_MS + 1000},
            "000:00000000000000000002",
        )
    )
    rows.append(
        input_row(
            "catalog",
            late_avail,
            publication_payload(
                "ev-late", 1, second_first - 2000, late_avail, lat=35.60, lon=-117.40
            ),
            "000:00000000000000000003",
        )
    )
    # Revisions and a clock drain to settle every deadline.
    rows.append(
        input_row(
            "catalog",
            late_avail + 1000,
            publication_payload(
                "ev-b", 2, T - 100, late_avail + 1000
            ),
            "000:00000000000000000004",
        )
    )
    rows.append(
        input_row(
            "catalog",
            late_avail + 2000,
            {"type": "heartbeat", "event_ms": late_avail + 2000},
            "000:00000000000000000005",
        )
    )
    # A lone trigger at the end gets DISCARDED by a quiet clock advance.
    lone = late_avail + 10_000
    rows.append(
        input_row(
            "trigger",
            lone,
            trigger_payload_row(STATIONS[0], lone),
            tiebreak=f"{STATIONS[0]}:TRIGGER_ON:{lone}",
        )
    )
    rows.append(
        input_row(
            "catalog",
            lone + ASSOCIATION_WINDOW_MS + 1000,
            {"type": "heartbeat", "event_ms": lone + ASSOCIATION_WINDOW_MS + 1000},
            "000:00000000000000000006",
        )
    )

    out_dir = tmp_path / "uc2_stream"
    _write_json_files(str(out_dir), [rows])
    got, _batches = _run_uc2_stream(spark, str(out_dir))
    expected = _replay_engine(rows)

    got_norm = sorted(_normalize(got))
    expected_norm = sorted(_normalize(expected))
    assert got_norm == expected_norm

    # The late entry matches the second candidate and revises the first one.
    second_id = make_candidate_id(second_first, STATIONS[0])
    second_rows = [r for r in got if r["candidate_id"] == second_id]
    assert [r["state"] for r in second_rows] == [
        "PRELIMINARY",
        "CONFIRMED",
        "PENDING_VALIDATION",
        "UNMATCHED",
        "MATCHED",
    ]
    assert second_rows[-1]["catalog_event_id"] == "ev-late"
    first_id = make_candidate_id(T, STATIONS[0])
    first_rows = [
        r
        for r in got
        if r["candidate_id"] == first_id and r["state"] in ("MATCHED", "REVISED")
    ]
    assert [r["state"] for r in first_rows] == ["MATCHED", "REVISED", "REVISED"]
    assert [r["catalog_event_id"] for r in first_rows] == ["ev-a", "ev-b", "ev-b"]
    assert [int(r["catalog_version"]) for r in first_rows] == [1, 1, 2]


def test_expired_timer_closes_candidate_on_quiet_input(spark, tmp_path):
    """A collecting candidate is discarded by its event-time timer.

    Batch 0 has one trigger.  Batch 1 has only a catalog heartbeat past the
    15 s association deadline; the timer fires on the quiet key and the
    DISCARDED row appears (in the following batch, when Spark processes the
    expired timer).
    """
    first = T
    rows0 = [
        input_row(
            "trigger",
            first,
            trigger_payload_row(STATIONS[0], first),
            tiebreak=f"{STATIONS[0]}:TRIGGER_ON:{first}",
        )
    ]
    rows1 = [
        input_row(
            "catalog",
            first + 20_000,
            {"type": "heartbeat", "event_ms": first + 20_000},
            "000:00000000000000000001",
        )
    ]
    rows2 = [
        input_row(
            "catalog",
            first + 25_000,
            {"type": "heartbeat", "event_ms": first + 25_000},
            "000:00000000000000000002",
        )
    ]
    out_dir = tmp_path / "uc2_quiet_timer"
    _write_json_files(str(out_dir), [rows0, rows1, rows2])
    got, batches = _run_uc2_stream(spark, str(out_dir))
    assert [row["state"] for row in got] == ["DISCARDED"]
    assert got[0]["candidate_id"] == make_candidate_id(first, STATIONS[0])
    assert len(got[0]["stations"]) == 1
    # It was not emitted in the batch that only contained the first trigger.
    assert batches[0][1] == []
    assert any(row["state"] == "DISCARDED" for _bid, rows in batches[1:] for row in rows)
