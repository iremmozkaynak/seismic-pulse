"""Tests for the UC3 streaming job, stateful processor and shared model scoring."""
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

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from seismic_pulse.core.uc3_profiles import (  # noqa: E402
    FEATURE_NAMES,
    HOUR_MS,
    Uc3Engine,
    load_regions,
    to_epoch_ms,
)
from seismic_pulse.ml.model import (  # noqa: E402
    load_model,
    save_model,
    score_model,
    validate_model,
)
from seismic_pulse.streaming.uc3_job import (  # noqa: E402
    load_rule_config,
    make_foreach_batch,
    parse_catalog_records,
    resolve_model,
)
from seismic_pulse.streaming.uc3_stateful import (  # noqa: E402
    GLOBAL_KEY,
    OUTPUT_SCHEMA,
    Uc3StatefulProcessor,
)
from seismic_pulse.streaming.uc1_stateful import WATERMARK_DELAY  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

ASSETS = ROOT / "course-assets-v1" / "data"
REGIONS = load_regions(ASSETS / "regions.geojson")
CELLS = list(REGIONS)
T = to_epoch_ms("2019-07-08T12:00:00Z")
T6 = T + 6 * HOUR_MS

INPUT_SCHEMA = (
    "key STRING, event_ms LONG, tiebreak STRING, payload STRING, event_time TIMESTAMP"
)


def iso(ms):
    return (
        datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.%f"
        )[:-3]
        + "Z"
    )


def small_model():
    climatology_cells = {
        cell: {
            "weekly_m15": 1.5 if i % 3 else 1.0,
            "lambda_daily": 0.01 if cell == "35.5_-118.0" else 0.0,
        }
        for i, cell in enumerate(CELLS)
    }
    model = {
        "model_name": "forecast_m3_7d",
        "model_version": "vtest",
        "type": "logistic",
        "feature_version": "uc3_v1",
        "features": list(FEATURE_NAMES),
        "coefficients": {
            "intercept": -4.0,
            "n_1d": 0.2,
            "n_7d": 0.05,
            "n_30d": 0.01,
            "n_m3_30d": 0.5,
            "max_mag_7d": 0.3,
            "hours_since_m3": -0.001,
            "rate_ratio_7d": 0.05,
            "fault_km": 0.0001,
        },
        "climatology": {
            "baseline_start_ms": to_epoch_ms("2000-01-01T00:00:00Z"),
            "baseline_end_ms": to_epoch_ms("2018-01-01T00:00:00Z"),
            "days": 6575.0,
            "weeks": 6575.0 / 7.0,
            "m15_total": 1,
            "m3_total": 1,
            "cells": climatology_cells,
        },
        "trained_at_ms": 1,
    }
    return model


def publication_payload(
    event_id,
    version=1,
    origin_ms=T - 5000,
    available_at_ms=T - 1000,
    lat=35.7,
    lon=-117.6,
    magnitude=2.4,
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


def input_row(event_ms, payload, tiebreak="000:00000000000000000001"):
    return {
        "key": GLOBAL_KEY,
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
        .appName("uc3-streaming-tests")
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
def test_load_uc3_rule_config():
    config = load_rule_config(ROOT / "configs" / "rules" / "uc3_v1.json")
    assert config["rule_version"] == "v1"
    assert config["feature_version"] == "uc3_v1"
    assert config["warmup_until"] == "2019-07-04T00:00:00Z"
    assert config["model"]["model_name"] == "forecast_m3_7d"
    assert config["model"]["model_version"] == "v1"
    assert config["windows"]["slot_interval_ms"] == 21_600_000
    assert config["windows"]["label_maturity_ms"] == 1_209_600_000
    assert config["topics"]["catalog"] == "seis.catalog.feed"


def test_parse_catalog_records(spark):
    topic = "seis.catalog.feed"
    rows = [
        (
            topic,
            0,
            1,
            json.dumps(publication_payload("ev1", available_at_ms=T - 1000)).encode(),
        ),
        (topic, 0, 2, json.dumps({"type": "heartbeat", "event_ms": T - 500}).encode()),
        (topic, 0, 3, json.dumps({"type": "slot_tick", "slot_ms": T}).encode()),
        ("other.topic", 0, 4, json.dumps({"type": "slot_tick", "slot_ms": T}).encode()),
        (topic, 0, 5, b"{not json"),
        (topic, 0, 6, json.dumps({"type": "publication", "event_id": "no-avail"}).encode()),
        (topic, 0, 7, b"null"),
    ]
    raw = spark.createDataFrame(
        rows, "topic STRING, partition INT, offset LONG, value BINARY"
    )
    out = parse_catalog_records(raw, topic).collect()
    assert len(out) == 2
    by_offset = {r["tiebreak"]: r for r in out}
    pub = by_offset["000:00000000000000000001"]
    slot = by_offset["000:00000000000000000003"]
    assert pub["key"] == GLOBAL_KEY and slot["key"] == GLOBAL_KEY
    assert int(pub["event_ms"]) == T - 1000
    assert int(slot["event_ms"]) == T
    assert pub["event_time"].astimezone(timezone.utc) == datetime(
        2019, 7, 8, 11, 59, 59, tzinfo=timezone.utc
    )
    assert json.loads(slot["payload"]) == {"type": "slot_tick", "slot_ms": T}


def test_model_scoring_and_validation(tmp_path):
    model = small_model()
    validate_model(model)
    feats = {name: 0.5 for name in FEATURE_NAMES}
    feats["n_1d"] = 3
    feats["max_mag_7d"] = 4.2
    z = model["coefficients"]["intercept"] + sum(
        model["coefficients"][name] * feats[name] for name in FEATURE_NAMES
    )
    expected = 1.0 / (1.0 + math.exp(-z))
    assert abs(score_model(model, feats) - expected) < 1e-12
    # save / load round trip
    path = tmp_path / "m.json"
    save_model(model, path)
    loaded = load_model(path)
    assert loaded["coefficients"] == model["coefficients"]
    assert abs(score_model(loaded, feats) - expected) < 1e-12

    linear = dict(
        model,
        type="linear",
        features=["n_1d"],
        coefficients={"intercept": 1.0, "n_1d": 2.0},
    )
    assert score_model(linear, {"n_1d": 3}) == 7.0
    # defaults fill missing features (v2 reprocessing)
    defaulted = dict(linear, defaults={"n_1d": 1.0})
    assert score_model(defaulted, {}) == 3.0
    # a feature absent from the row and from defaults is an error
    both = dict(linear, features=["n_1d", "n_7d"])
    with pytest.raises(KeyError):
        score_model(both, {"n_1d": 1.0})
    with pytest.raises(ValueError):
        validate_model({"model_name": "x"})
    with pytest.raises(ValueError):
        validate_model(dict(model, type="tree"))
    with pytest.raises(ValueError):
        validate_model(dict(model, coefficients={"intercept": 0.0, "bogus": 1.0}))
    with pytest.raises(ValueError):
        validate_model(dict(model, coefficients=[1.0]))


def test_resolve_model_path_and_feature_check(tmp_path):
    with pytest.raises(SystemExit):
        resolve_model({"model": {}}, None)
    good = small_model()
    good_path = tmp_path / "good.json"
    save_model(good, good_path)
    resolved = resolve_model({"model": {"model_path": str(good_path)}}, None)
    assert resolved["model_name"] == "forecast_m3_7d"
    wrong = dict(
        good,
        features=list(FEATURE_NAMES[:-1]),
        coefficients={
            k: v for k, v in good["coefficients"].items() if k != FEATURE_NAMES[-1]
        },
    )
    wrong_path = tmp_path / "wrong.json"
    wrong_path.write_text(json.dumps(wrong), encoding="utf-8")
    with pytest.raises(SystemExit):
        resolve_model({"model": {"model_path": str(wrong_path)}}, None)
    no_climo = dict(good, features=list(FEATURE_NAMES))
    no_climo.pop("climatology")
    no_climo_path = tmp_path / "no_climo.json"
    save_model(no_climo, no_climo_path)
    with pytest.raises(SystemExit):
        resolve_model({"model": {"model_path": str(no_climo_path)}}, None)


def test_bounded_sink_writes_profiles_and_predictions(spark, tmp_path):
    slots = [T, T6]
    rows = []
    for slot in slots:
        for cell in CELLS:
            rows.append(
                (
                    cell,
                    slot,
                    1 if cell == "35.5_-118.0" else 0,
                    1,
                    2,
                    0,
                    2.5,
                    10.0,
                    0.7,
                    float(REGIONS[cell]),
                    0.25,
                    0.01,
                    slot < T6,
                    slot + 123,
                )
            )
    schema = StructType(
        [
            StructField("cell", StringType(), False),
            StructField("slot_ms", LongType(), False),
            StructField("n_1d", IntegerType(), False),
            StructField("n_7d", IntegerType(), False),
            StructField("n_30d", IntegerType(), False),
            StructField("n_m3_30d", IntegerType(), False),
            StructField("max_mag_7d", DoubleType(), False),
            StructField("hours_since_m3", DoubleType(), False),
            StructField("rate_ratio_7d", DoubleType(), False),
            StructField("fault_km", DoubleType(), False),
            StructField("prediction", DoubleType(), False),
            StructField("baseline", DoubleType(), False),
            StructField("is_warmup", BooleanType(), False),
            StructField("emitted_wall_ms", LongType(), False),
        ]
    )
    df = spark.createDataFrame(rows, schema)
    sink = make_foreach_batch(
        mode="bounded",
        output_base=str(tmp_path),
        run_id="uc3-sink-test",
        rule_version="v1",
        model_name="forecast_m3_7d",
        model_version="vtest",
        cells=CELLS,
    )
    sink(df, 0)

    profiles = spark.read.parquet(str(tmp_path / "bounded" / "region_profiles_pq"))
    assert profiles.count() == 280
    assert profiles.select("run_id").distinct().collect()[0][0] == "uc3-sink-test"
    assert sorted(c for c in profiles.columns if c in ("rule_version", "dt")) == [
        "dt",
        "rule_version",
    ]
    pcols = set(profiles.columns)
    assert {
        "run_id",
        "region_cell",
        "slot_start",
        "n_1d",
        "n_7d",
        "n_30d",
        "n_m3_30d",
        "max_mag_7d",
        "hours_since_m3",
        "rate_ratio_7d",
        "fault_km",
        "rule_version",
        "dt",
    } <= pcols
    dts = sorted(str(r["dt"]) for r in profiles.select("dt").distinct().collect())
    assert dts == ["2019-07-08"]
    row = profiles.filter("region_cell = '35.5_-118.0'").orderBy("slot_start").collect()
    assert len(row) == 2
    assert row[0]["slot_start"].astimezone(timezone.utc) == datetime(
        2019, 7, 8, 12, 0, tzinfo=timezone.utc
    )

    preds = spark.read.parquet(str(tmp_path / "bounded" / "predictions_avro"))
    assert preds.count() == 280
    ecols = set(preds.columns)
    assert {
        "run_id",
        "entity_id",
        "features",
        "prediction",
        "baseline",
        "alerted",
        "is_warmup",
        "event_ms",
        "third_chunk_arrival_wall_ms",
        "ready_wall_ms",
        "emitted_wall_ms",
        "model_name",
        "model_version",
        "dt",
    } <= ecols
    prow = preds.filter("entity_id = '35.5_-118.0'").orderBy("event_ms").collect()
    assert [r["is_warmup"] for r in prow] == [True, False]
    assert prow[0]["alerted"] is None
    assert prow[0]["features"]["n_1d"] == 1.0
    assert abs(prow[0]["prediction"] - 0.25) < 1e-12
    assert preds.select("model_name", "model_version").distinct().collect()[0][:] == (
        "forecast_m3_7d",
        "vtest",
    )


# ------------------------------------------------------- streaming integration
def _write_json_files(out_dir, rows):
    shutil.rmtree(out_dir, ignore_errors=True)
    os.makedirs(out_dir + "/in", exist_ok=True)
    path = out_dir + "/in/part00000.json"
    with open(path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")


def test_stateful_processor_matches_core_engine(spark, tmp_path):
    rows = [
        input_row(
            T - 90_000,
            publication_payload("ev-a", 1, T - 100_000, T - 90_000, magnitude=2.4),
            "000:00000000000000000001",
        ),
        input_row(
            T - 30_000,
            publication_payload(
                "ev-b", 1, T - 200_000, T - 30_000, lat=35.2, lon=-117.4, magnitude=3.1
            ),
            "000:00000000000000000002",
        ),
        input_row(T - 60_000, {"type": "heartbeat", "event_ms": T - 60_000}),
        input_row(T, {"type": "slot_tick", "slot_ms": T}, "000:00000000000000000003"),
        # revision M2.9 -> M3.1 in the same cell, published before the next slot
        input_row(
            T6 - 20_000,
            publication_payload("ev-a", 2, T - 100_000, T6 - 20_000, magnitude=3.1),
            "000:00000000000000000004",
        ),
        input_row(T6, {"type": "slot_tick", "slot_ms": T6}, "000:00000000000000000005"),
    ]
    out_dir = str(tmp_path / "uc3_stream")
    _write_json_files(out_dir, rows)
    model = small_model()
    warmup_until = T6  # first slot is warm-up, second is live

    df = (
        spark.readStream.format("json")
        .schema(INPUT_SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .load(out_dir + "/in")
    )
    df = df.withWatermark("event_time", WATERMARK_DELAY)
    processor = Uc3StatefulProcessor(
        run_id="uc3-stream-test",
        cells=CELLS,
        fault_km=REGIONS,
        climatology_cells=model["climatology"]["cells"],
        model=model,
        warmup_until_ms=warmup_until,
        state_chunk_chars=256,
    )
    result = df.groupBy("key").transformWithStateInPandas(
        statefulProcessor=processor,
        outputStructType=OUTPUT_SCHEMA,
        outputMode="Update",
        timeMode="eventTime",
    )
    collected = []

    def sink(batch_df, batch_id):
        collected.extend(row.asDict() for row in batch_df.collect())

    query = (
        result.writeStream.format("foreachBatch")
        .foreachBatch(sink)
        .option("checkpointLocation", out_dir + "/checkpoint")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    assert len(collected) == 280
    # Core-engine reference replay.
    engine = Uc3Engine(CELLS, REGIONS, model["climatology"]["cells"])
    expected = {}
    for row in rows:
        payload = json.loads(row["payload"])
        if payload["type"] == "publication":
            engine.process_publication(payload)
        elif payload["type"] == "slot_tick":
            for frow in engine.process_slot(payload["slot_ms"]):
                expected[(payload["slot_ms"], frow["region_cell"])] = frow

    got = {(int(r["slot_ms"]), r["cell"]): r for r in collected}
    assert set(got) == set(expected)
    for key, frow in expected.items():
        g = got[key]
        for name in FEATURE_NAMES:
            assert abs(float(g[name]) - float(frow[name])) < 1e-9, (key, name)
        pred = score_model(
            model, {name: float(frow[name]) for name in FEATURE_NAMES}
        )
        assert abs(g["prediction"] - pred) < 1e-9
        lam = model["climatology"]["cells"][key[1]]["lambda_daily"]
        assert abs(g["baseline"] - (1.0 - math.exp(-7.0 * lam))) < 1e-12
        assert g["is_warmup"] == (key[0] < warmup_until)

    # Ridgecrest cell: first slot sees M2.4 M3.1? no M>=3; after revision M3.1
    # the cell has one M>=3 event counted once.
    cell = "35.5_-118.0"
    first = got[(T, cell)]
    second = got[(T6, cell)]
    assert first["n_30d"] == 1 and first["n_1d"] == 1
    assert first["n_m3_30d"] == 0 and second["n_m3_30d"] == 1
    assert second["n_30d"] == 1  # revision replaced the entry
    assert abs(second["max_mag_7d"] - 3.1) < 1e-9
    # The M3.1 event in 35.0_-117.5 (lat 35.2, lon -117.4)
    other = got[(T, "35.0_-117.5")]
    assert other["n_m3_30d"] == 1 and other["n_1d"] == 1
