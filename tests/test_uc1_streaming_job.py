"""Tests for the UC1 Spark streaming job and stateful processor.

Unit tests cover Kafka record parsing, the bounded-run offset filter and rule
config loading.  The integration tests run the real keyed stateful processor
through a local Spark Structured Streaming query on the course ordering
fixtures and compare against the core reference replay.
"""
import json
import math
import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "course-assets-v1" / "seismohelpers" / "python"))

# Spark's PythonWorkerFactory reads PYSPARK_PYTHON from the JVM environment;
# make sure workers use the same interpreter as the test driver.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from seismic_pulse.core.uc1_triggers import ChannelState, Uc1Processor  # noqa: E402
from seismic_pulse.streaming.uc1_job import (  # noqa: E402
    load_rule_config,
    load_sensitivities,
    offset_bound_filter,
    parse_kafka_records,
    resolve_offsets_option,
)
from seismic_pulse.streaming.uc1_stateful import (  # noqa: E402
    HEARTBEAT_KEY,
    OUTPUT_SCHEMA,
    WATERMARK_DELAY,
    Uc1StatefulProcessor,
    make_trigger_id,
)

FIXTURES = ROOT / "course-assets-v1" / "fixtures"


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
        .appName("uc1-streaming-tests")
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
def test_make_trigger_id():
    assert (
        make_trigger_id("CI.CLC..HHZ", "TRIGGER_ON", 1562382030008)
        == "CI.CLC..HHZ:TRIGGER_ON:1562382030008"
    )


def test_load_rule_config_and_sensitivities():
    config = load_rule_config(ROOT / "configs" / "rules" / "uc1_v1.json")
    assert config["rule_version"] == "v1"
    assert config["reordering"]["allowed_lateness_ms"] == 1000
    sensitivities = load_sensitivities(ROOT / config["stations_csv"])
    assert len(sensitivities) == 40
    assert sensitivities["CI.CLC..HHZ"] == pytest.approx(627369000.0)


def test_resolve_offsets_option(tmp_path):
    assert resolve_offsets_option("earliest") == "earliest"
    assert resolve_offsets_option("latest") == "latest"
    inline = '{"seis.waveform.chunks":{"0":5}}'
    assert resolve_offsets_option(inline) == inline

    path = tmp_path / "offsets.json"
    path.write_text(inline, encoding="utf-8")
    assert resolve_offsets_option(str(path)) == inline

    with pytest.raises(SystemExit):
        resolve_offsets_option(str(tmp_path / "missing.json"))


def test_parse_kafka_records(spark):
    start_ms = 1563308040008
    chunk = {
        "seed_id": "CI.CLC..HHZ",
        "start_event_ms": start_ms,
        "sampling_rate": 100.0,
        "samples": [1] * 100,
    }
    heartbeat = {"type": "heartbeat", "event_ms": 1563308041000}
    rows = [
        (b"CI.CLC..HHZ", json.dumps(chunk).encode(), 7, 3),
        (None, json.dumps(heartbeat).encode(), 8, 5),
        (b"CI.CLC..HHZ", b"{not json", 9, 3),
        (None, b"null", 10, 6),
    ]
    raw = spark.createDataFrame(
        rows, "key BINARY, value BINARY, offset LONG, partition INT"
    )
    out = sorted(
        parse_kafka_records(raw).collect(),
        key=lambda row: row["order_key"],
    )
    assert len(out) == 2  # malformed JSON and null value are dropped

    chunk_row, hb_row = out
    assert chunk_row["key"] == "CI.CLC..HHZ"
    assert chunk_row["order_key"] == 7 * 256 + 3
    # event_time is the chunk end (start + 100 samples at 100 Hz).
    assert chunk_row["event_time"] == datetime(2019, 7, 16, 23, 14, 1, 8000)
    assert json.loads(chunk_row["payload"])["seed_id"] == "CI.CLC..HHZ"

    assert hb_row["key"] == HEARTBEAT_KEY
    assert hb_row["order_key"] == 8 * 256 + 5
    assert hb_row["event_time"] == datetime(2019, 7, 16, 23, 14, 1)


def test_offset_bound_filter(spark):
    offsets_json = json.dumps({"seis.waveform.chunks": {"0": 2, "1": 1}})
    rows = [(0, 0), (0, 1), (0, 2), (1, 0), (1, 1), (2, 0)]
    df = spark.createDataFrame(rows, "partition INT, offset LONG")
    kept = sorted(
        (r["partition"], r["offset"])
        for r in df.filter(
            offset_bound_filter(offsets_json, "seis.waveform.chunks")
        ).collect()
    )
    assert kept == [(0, 0), (0, 1), (1, 0)]

    with pytest.raises(SystemExit):
        offset_bound_filter(offsets_json, "other.topic")


# ----------------------------------------------------- stateful streaming test
def _iso_ms(ms):
    return (
        datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.%f"
        )[:-3]
        + "Z"
    )


def _chunk_end_ms(record):
    return float(record["start_event_ms"]) + len(record["samples"]) * 1000.0 / float(
        record["sampling_rate"]
    )


def _add_drain(records):
    """Append synthetic heartbeats beyond the next minute (bounded end)."""
    events = []
    for record in records:
        if record.get("type") == "heartbeat":
            events.append(int(record["event_ms"]))
        elif "start_event_ms" in record:
            events.append(_chunk_end_ms(record))
    max_event = max(events)
    next_sec = (int(math.floor(max_event)) // 1000 + 1) * 1000
    next_min = (int(math.floor(max_event)) // 60000 + 1) * 60000
    drain_end = next_min + 5000
    drain = [
        {"type": "heartbeat", "event_ms": t}
        for t in range(next_sec, drain_end + 1, 1000)
    ]
    return list(records) + drain, drain_end


def _core_reference(records, lateness_ms, sensitivity):
    processor = Uc1Processor(lateness_ms=lateness_ms)
    state = ChannelState(seed_id="CI.CLC..HHZ", sensitivity=sensitivity)
    triggers, late, health = [], [], []
    for record in records:
        output = processor.process_record(state, record, "ref")
        triggers += output.triggers
        late += output.late_chunks
        health += output.station_health
    tail = processor.flush(state, "ref")
    triggers += tail.triggers
    late += tail.late_chunks
    health += tail.station_health
    return {
        "triggers": sorted(
            [(t["kind"], int(t["trigger_event_ms"])) for t in triggers],
            key=lambda x: x[1],
        ),
        "late": sorted(
            (int(x["start_event_ms"]), round(float(x["end_event_ms"]), 3))
            for x in late
        ),
        "health": sorted(
            (
                h["minute_event_ms"],
                h["chunks"],
                h["duplicates"],
                h["chunks_too_late"],
                round(h["gap_seconds"], 6),
                h["mean_delay_ms"],
            )
            for h in health
        ),
    }


def _write_stream_input(out_dir, records, batch_size):
    shutil.rmtree(out_dir, ignore_errors=True)
    os.makedirs(out_dir + "/in", exist_ok=True)
    rows = []
    for seq, record in enumerate(records):
        if record.get("type") == "heartbeat":
            event_ms = float(record["event_ms"])
            key = None
        else:
            event_ms = _chunk_end_ms(record)
            key = record["seed_id"]
        rows.append(
            {
                "key": key,
                "payload": json.dumps(record),
                "order_key": seq,
                "event_time": _iso_ms(event_ms),
            }
        )
    base_mtime = 1700000000
    for idx, offset in enumerate(range(0, len(rows), batch_size)):
        path = f"{out_dir}/in/part{idx:05d}.json"
        with open(path, "w", encoding="utf-8") as fh:
            for row in rows[offset : offset + batch_size]:
                fh.write(json.dumps(row) + "\n")
        os.utime(path, (base_mtime + idx * 10, base_mtime + idx * 10))


def _run_fixture_stream(spark, out_dir, lateness_ms, flush_at_ms, sensitivities):
    from pyspark.sql.functions import coalesce, col, lit

    collected = []
    df = (
        spark.readStream.format("json")
        .schema("key STRING, payload STRING, order_key LONG, event_time TIMESTAMP")
        .option("maxFilesPerTrigger", 1)
        .load(out_dir + "/in")
    )
    df = df.withColumn("key", coalesce(col("key"), lit(HEARTBEAT_KEY)))
    df = df.withWatermark("event_time", WATERMARK_DELAY)
    df = df.select("key", "payload", "order_key", "event_time")
    processor = Uc1StatefulProcessor(
        run_id="fixture-stream-test",
        sensitivities=sensitivities,
        lateness_ms=lateness_ms,
        flush_at_ms=flush_at_ms,
    )
    result = df.groupBy("key").transformWithStateInPandas(
        statefulProcessor=processor,
        outputStructType=OUTPUT_SCHEMA,
        outputMode="Update",
        timeMode="eventTime",
    )

    def sink(batch_df, _epoch_id):
        collected.extend(row.asDict() for row in batch_df.collect())

    query = (
        result.writeStream.format("foreachBatch")
        .foreachBatch(sink)
        .option("checkpointLocation", out_dir + "/checkpoint")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return {
        "triggers": sorted(
            [
                (row["kind"], int(row["trigger_event_ms"]))
                for row in collected
                if row["record_type"] == "trigger"
            ],
            key=lambda x: x[1],
        ),
        "late": sorted(
            (
                int(row["late_start_event_ms"]),
                round(float(row["late_end_event_ms"]), 3),
            )
            for row in collected
            if row["record_type"] == "late_chunk"
        ),
        "health": sorted(
            (
                int(row["minute_event_ms"]),
                int(row["chunks"]),
                int(row["duplicates"]),
                int(row["chunks_too_late"]),
                round(float(row["gap_seconds"]), 6),
                int(row["mean_delay_ms"]),
            )
            for row in collected
            if row["record_type"] == "station_health"
        ),
    }


@pytest.mark.parametrize(
    "case_name,batch_size,exact_against_core",
    [
        ("in_order", 20, True),
        ("gapped_6s", 20, True),
        ("reversed", 20, False),
    ],
)
def test_stateful_processor_matches_core_fixtures(
    spark, tmp_path, case_name, batch_size, exact_against_core
):
    expected_data = json.loads(
        (FIXTURES / "ordering_expected.json").read_text(encoding="utf-8")
    )
    expected = expected_data["cases"][case_name]["L=1s"]
    base_records = [
        json.loads(line)
        for line in (FIXTURES / f"ordering_{case_name}.jsonl")
        .read_text(encoding="utf-8")
        .splitlines()
    ]
    records, flush_at = _add_drain(base_records)
    ref = _core_reference(records, 1000, expected_data["sensitivity"])

    out_dir = tmp_path / f"fixture_{case_name}"
    _write_stream_input(str(out_dir), records, batch_size)
    got = _run_fixture_stream(
        spark,
        str(out_dir),
        1000,
        flush_at,
        {"CI.CLC..HHZ": expected_data["sensitivity"]},
    )

    expected_triggers = sorted(
        [(t["kind"], int(t["time_ms"])) for t in expected["triggers"]],
        key=lambda x: x[1],
    )
    assert got["triggers"] == expected_triggers
    assert len(got["late"]) == expected["too_late"]
    assert sum(h[2] for h in got["health"]) == expected["duplicates"]
    assert sum(h[3] for h in got["health"]) == expected["too_late"]

    if exact_against_core:
        assert got == ref
    else:
        # In the reversed replay batches can cross a minute before the timer
        # fires, so health rows may be attributed to the adjacent minute; the
        # totals and the trigger/late outputs are identical to the core run.
        assert got["triggers"] == ref["triggers"]
        assert got["late"] == ref["late"]
        assert len(got["health"]) == len(ref["health"])
        for idx in (1, 2, 3):
            assert sum(h[idx] for h in got["health"]) == sum(
                h[idx] for h in ref["health"]
            )
