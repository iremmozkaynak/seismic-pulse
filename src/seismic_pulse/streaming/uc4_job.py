"""UC4 Spark Structured Streaming job: early magnitude and alert latency.

Reads ``seis.waveform.chunks`` (raw 2 s counts chunks and per-second
heartbeats), runs the unified UC4 stateful processor
(:class:`seismic_pulse.streaming.uc4_stateful.Uc4StatefulProcessor`: UC1
trigger detection + UC2 association + 3 s P-wave features + shared model
scoring) and writes

* ``candidates_avro`` - PRELIMINARY / CONFIRMED / DISCARDED / UNMATCHED
  candidate rows for the same run (partitioned by rule_version, dt),
* ``predictions_avro`` - one early-magnitude row per PRELIMINARY candidate
  whose 3rd station 3 s window is complete (partitioned by model_name,
  model_version, dt; Avro deflate for live runs, Parquet snappy for bounded
  runs; ``is_warmup`` is always false for UC4).

Example::

    .venv/bin/python -m seismic_pulse.streaming.uc4_job \\
        --mode bounded --run-id uc4-bounded-dev-day-a \\
        --starting-offsets /tmp/start_offsets.json \\
        --ending-offsets /tmp/end_offsets.json
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_SRC_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _SRC_DIR.parent
_HELPERS_DIR = _REPO_ROOT / "course-assets-v1" / "seismohelpers" / "python"
for _path in (str(_SRC_DIR), str(_HELPERS_DIR)):
    if _path not in sys.path:
        sys.path.insert(0, _path)

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.storagelevel import StorageLevel

from seismic_pulse.ml.model import load_model
from seismic_pulse.provenance import (
    append_experiment_run,
    build_experiment_run,
    utc_now,
)
from seismic_pulse.streaming.uc1_job import (
    load_sensitivities,
    offset_bound_filter,
    record_end_offsets,
    resolve_offsets_option,
)
from seismic_pulse.streaming.uc1_stateful import WATERMARK_DELAY
from seismic_pulse.streaming.uc4_stateful import (
    FEATURE_COLUMNS,
    GLOBAL_KEY,
    OUTPUT_SCHEMA,
    RECORD_CANDIDATE,
    RECORD_PREDICTION,
    UNSET_MAX_LOG_PD,
    Uc4StatefulProcessor,
)

DEFAULT_CONFIG = "configs/rules/uc4_v1.json"
DEFAULT_MODEL = "configs/models/eew_magnitude_v1.json"
DEFAULT_STATIONS = "course-assets-v1/data/stations.csv"
DEFAULT_TOPIC = "seis.waveform.chunks"
DEFAULT_OUTPUT_BASE = "hdfs://namenode:8020/seismic"
DEFAULT_BOOTSTRAP = "localhost:9092"
ROCKSDB_STATE_STORE = (
    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
)

CHUNK_JSON_SCHEMA = (
    "seed_id STRING, start_event_ms LONG, sampling_rate DOUBLE, samples ARRAY<INT>"
)


# --------------------------------------------------------------------- config
def load_rule_config(path: str | Path) -> dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        config = json.load(fh)
    if "rule_version" not in config:
        raise ValueError(f"{path}: rule config must define rule_version")
    return config


def load_station_coords(path: str | Path) -> dict[str, tuple[float, float]]:
    with open(path, newline="", encoding="utf-8") as fh:
        return {
            str(row["seed_id"]): (float(row["lat"]), float(row["lon"]))
            for row in csv.DictReader(fh)
        }


# ---------------------------------------------------------------------- spark
def _python_path_for_workers() -> str:
    parts = [str(_SRC_DIR), str(_HELPERS_DIR)]
    existing = os.environ.get("PYTHONPATH")
    if existing:
        parts.append(existing)
    return os.pathsep.join(parts)


def build_spark(args: argparse.Namespace):
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    version = args.spark_packages_version
    packages = args.packages or (
        f"org.apache.spark:spark-sql-kafka-0-10_2.13:{version},"
        f"org.apache.spark:spark-avro_2.13:{version}"
    )
    builder = (
        SparkSession.builder.appName(f"seismic-pulse-uc4-{args.mode}")
        .master(args.master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.streaming.stateStore.providerClass", ROCKSDB_STATE_STORE)
        .config("spark.sql.parquet.outputTimestampType", "INT96")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.jars.packages", packages)
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.executorEnv.PYTHONPATH", _python_path_for_workers())
    )
    if args.output_base.rstrip("/").startswith("hdfs://"):
        scheme_authority = "/".join(args.output_base.split("/")[:3])
        builder = (
            builder.config("spark.hadoop.fs.defaultFS", scheme_authority)
            .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
            .config("spark.hadoop.dfs.replication", "1")
        )
    spark = builder.getOrCreate()
    if args.output_base.rstrip("/").startswith("hdfs://"):
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        scheme_authority = "/".join(args.output_base.split("/")[:3])
        hadoop_conf.set("fs.defaultFS", scheme_authority)
        hadoop_conf.set("dfs.client.use.datanode.hostname", "true")
        hadoop_conf.set("dfs.replication", "1")
    spark.sparkContext.setLogLevel(args.log_level)
    return spark


# ----------------------------------------------------------------- transform
def parse_kafka_records(raw: DataFrame) -> DataFrame:
    """Normalise waveform chunk / heartbeat rows for the UC4 processor."""
    raw_str = F.col("value").cast("string")
    chunk = F.from_json(raw_str, CHUNK_JSON_SCHEMA)
    msg_type = F.get_json_object(raw_str, "$.type")
    is_heartbeat = F.coalesce(msg_type == F.lit("heartbeat"), F.lit(False))
    heartbeat_ms = F.get_json_object(raw_str, "$.event_ms").cast("long")

    chunk_end_ms = (
        chunk["start_event_ms"]
        + F.size(chunk["samples"]) * F.lit(1000.0) / chunk["sampling_rate"]
    )
    chunk_event_ms = F.round(chunk_end_ms).cast("long")
    event_ms = (
        F.when(is_heartbeat, heartbeat_ms).otherwise(chunk_event_ms).cast("long")
    )
    kind_priority = F.when(is_heartbeat, F.lit(1)).otherwise(F.lit(0))
    tiebreak = F.format_string(
        "%03d:%020d", F.col("partition"), F.col("offset")
    ).cast("string")
    kafka_ts_ms = F.unix_millis(F.col("timestamp")).cast("long")
    # Kafka record timestamps carry event time in the reference replay (the
    # chunk start), so the processing wall clock at ingestion is used for the
    # latency fields instead of the broker timestamp.
    ingest_wall_ms = F.unix_millis(F.current_timestamp()).cast("long")
    parsed = raw.select(
        F.lit(GLOBAL_KEY).alias("key"),
        event_ms.alias("event_ms"),
        F.when(is_heartbeat, F.lit("heartbeat"))
        .otherwise(F.lit("chunk"))
        .alias("kind"),
        kind_priority.alias("kind_priority"),
        tiebreak.alias("tiebreak"),
        raw_str.alias("payload"),
        F.timestamp_millis(event_ms).alias("event_time"),
        F.coalesce(kafka_ts_ms, F.lit(0)).alias("kafka_ts_ms"),
        ingest_wall_ms.alias("ingest_wall_ms"),
    )
    valid = (
        F.col("event_ms").isNotNull()
        & F.col("payload").isNotNull()
        & (F.length(F.trim(F.col("payload"))) > 0)
    )
    return parsed.filter(valid)


# ---------------------------------------------------------------------- sink
def make_foreach_batch(
    *,
    mode: str,
    output_base: str,
    run_id: str,
    rule_version: str,
    model_name: str,
    model_version: str,
):
    file_format = "avro" if mode == "live" else "parquet"
    base = f"{output_base.rstrip('/')}/{mode}"
    predictions_path = f"{base}/predictions_avro"
    candidates_path = f"{base}/candidates_avro"

    def sink(batch_df: DataFrame, batch_id: int) -> None:
        batch_df = batch_df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            state_counts = {
                row["record_type"]: int(row["count"])
                for row in batch_df.groupBy("record_type").count().collect()
            }
            total = sum(state_counts.values())
            if total == 0:
                print(f"[uc4-sink] batch={batch_id} rows=0", flush=True)
                return
            compression = "deflate" if file_format == "avro" else "snappy"

            if state_counts.get(RECORD_CANDIDATE, 0) > 0:
                candidates = (
                    batch_df.filter(
                        F.col("record_type") == F.lit(RECORD_CANDIDATE)
                    )
                    .select(
                        F.col("run_id"),
                        F.col("candidate_id"),
                        F.col("state"),
                        F.col("first_trigger_event_ms"),
                        F.col("stations"),
                        F.when(F.col("catalog_event_id") != F.lit(""), F.col("catalog_event_id"))
                        .otherwise(F.lit(None))
                        .cast("string")
                        .alias("catalog_event_id"),
                        F.when(F.col("catalog_version") > F.lit(0), F.col("catalog_version"))
                        .otherwise(F.lit(None))
                        .cast("int")
                        .alias("catalog_version"),
                    )
                    .withColumn("rule_version", F.lit(rule_version))
                    .withColumn(
                        "dt",
                        F.date_format(
                            F.timestamp_millis(F.col("first_trigger_event_ms")),
                            "yyyy-MM-dd",
                        ),
                    )
                )
                (
                    candidates.write.mode("append")
                    .format(file_format)
                    .partitionBy("rule_version", "dt")
                    .option("compression", compression)
                    .save(candidates_path)
                )

            if state_counts.get(RECORD_PREDICTION, 0) > 0:
                map_args: list[Any] = []
                for name in FEATURE_COLUMNS:
                    map_args.append(F.lit(name))
                    map_args.append(F.col(name).cast("double"))
                predictions = (
                    batch_df.filter(
                        F.col("record_type") == F.lit(RECORD_PREDICTION)
                    )
                    .select(
                        F.col("run_id"),
                        F.col("entity_id"),
                        F.create_map(*map_args).alias("features"),
                        F.col("prediction"),
                        F.lit(None).cast("double").alias("baseline"),
                        F.col("alerted"),
                        F.col("is_warmup"),
                        F.col("event_ms"),
                        F.when(
                            F.col("third_chunk_arrival_wall_ms") >= F.lit(0),
                            F.col("third_chunk_arrival_wall_ms"),
                        )
                        .otherwise(F.lit(None))
                        .cast("long")
                        .alias("third_chunk_arrival_wall_ms"),
                        F.when(F.col("ready_wall_ms") >= F.lit(0), F.col("ready_wall_ms"))
                        .otherwise(F.lit(None))
                        .cast("long")
                        .alias("ready_wall_ms"),
                        F.col("emitted_wall_ms"),
                        F.when(
                            F.col("max_log_pd") > F.lit(1.0e300), F.lit(None)
                        )
                        .otherwise(F.col("max_log_pd"))
                        .cast("double")
                        .alias("max_log_pd"),
                    )
                    .withColumn("model_name", F.lit(model_name))
                    .withColumn("model_version", F.lit(model_version))
                    .withColumn(
                        "dt",
                        F.date_format(
                            F.timestamp_millis(F.col("event_ms")), "yyyy-MM-dd"
                        ),
                    )
                )
                (
                    predictions.write.mode("append")
                    .format(file_format)
                    .partitionBy("model_name", "model_version", "dt")
                    .option("compression", compression)
                    .save(predictions_path)
                )
            print(
                f"[uc4-sink] batch={batch_id} rows={total} counts={state_counts} "
                f"format={file_format}",
                flush=True,
            )
        finally:
            batch_df.unpersist()

    return sink


# ------------------------------------------------------------------------ job
def run(args: argparse.Namespace) -> StreamingQuery:
    started_wall = utc_now()
    started_ts = time.time()
    config = load_rule_config(args.config) if args.config else {}
    rule_version = args.rule_version or str(config.get("rule_version", "v1"))
    model_path = args.model_path or config.get("model_path", DEFAULT_MODEL)
    model = load_model(model_path)
    model_name = str(model["model_name"])
    model_version = str(model["model_version"])
    feature_version = str(model["feature_version"])
    if model_name != "eew_magnitude":
        raise SystemExit(f"UC4 needs an eew_magnitude model, got {model_name!r}")
    if model["type"] != "linear":
        raise SystemExit(f"UC4 needs a linear model, got {model['type']!r}")
    alert_threshold = (
        float(args.alert_threshold)
        if args.alert_threshold is not None
        else float(model.get("alert_threshold", 4.0))
    )
    lateness_ms = (
        int(args.lateness_ms)
        if args.lateness_ms is not None
        else int(config.get("reordering", {}).get("allowed_lateness_ms", 1000))
    )
    thresholds = config.get("thresholds", {})
    trigger_on_ratio = (
        float(args.trigger_on_ratio)
        if args.trigger_on_ratio is not None
        else float(thresholds.get("trigger_on_ratio", 4.0))
    )
    trigger_off_ratio = (
        float(args.trigger_off_ratio)
        if args.trigger_off_ratio is not None
        else float(thresholds.get("trigger_off_ratio", 1.5))
    )
    stations_path = args.stations or config.get("stations_csv", DEFAULT_STATIONS)
    sensitivities = load_sensitivities(stations_path)
    stations = load_station_coords(stations_path)

    run_id = args.run_id or (
        f"uc4-{args.mode}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    )
    checkpoint = args.checkpoint or f"checkpoints/uc4-{args.mode}-{run_id}"

    starting_offsets = resolve_offsets_option(args.starting_offsets)
    ending_offsets = None
    if args.mode == "bounded":
        if args.ending_offsets in (None, "latest-at-start", "latest"):
            ending_offsets = record_end_offsets(args.bootstrap, args.topic)
        else:
            ending_offsets = resolve_offsets_option(args.ending_offsets)
            if ending_offsets == "earliest":
                raise SystemExit("--ending-offsets earliest is not a valid bounded end")

    print(
        "[uc4-job] "
        + json.dumps(
            {
                "run_id": run_id,
                "mode": args.mode,
                "rule_version": rule_version,
                "feature_version": feature_version,
                "model": f"{model_name}:{model_version}",
                "alert_threshold": alert_threshold,
                "lateness_ms": lateness_ms,
                "trigger_on_ratio": trigger_on_ratio,
                "trigger_off_ratio": trigger_off_ratio,
                "topic": args.topic,
                "starting_offsets": starting_offsets,
                "ending_offsets": ending_offsets,
                "checkpoint": checkpoint,
                "output_base": args.output_base,
                "master": args.master,
                "max_offsets_per_trigger": args.max_offsets_per_trigger,
                "run_seconds": args.run_seconds,
            },
            sort_keys=True,
        ),
        flush=True,
    )

    spark = build_spark(args)
    query: StreamingQuery | None = None
    try:
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap)
            .option("subscribe", args.topic)
            .option("startingOffsets", starting_offsets)
            .option("failOnDataLoss", "false")
        )
        if args.max_offsets_per_trigger:
            raw = raw.option(
                "maxOffsetsPerTrigger", str(args.max_offsets_per_trigger)
            )
        raw_df = raw.load()
        if ending_offsets is not None:
            raw_df = raw_df.filter(offset_bound_filter(ending_offsets, args.topic))

        parsed = parse_kafka_records(raw_df)
        stream = parsed.withWatermark("event_time", WATERMARK_DELAY)
        processor = Uc4StatefulProcessor(
            run_id=run_id,
            sensitivities=sensitivities,
            stations=stations,
            model=model,
            lateness_ms=lateness_ms,
            trigger_on_ratio=trigger_on_ratio,
            trigger_off_ratio=trigger_off_ratio,
            alert_threshold=alert_threshold,
        )
        results = stream.groupBy("key").transformWithStateInPandas(
            statefulProcessor=processor,
            outputStructType=OUTPUT_SCHEMA,
            outputMode="Update",
            timeMode="eventTime",
        )
        sink = make_foreach_batch(
            mode=args.mode,
            output_base=args.output_base,
            run_id=run_id,
            rule_version=rule_version,
            model_name=model_name,
            model_version=model_version,
        )
        writer = (
            results.writeStream.format("foreachBatch")
            .foreachBatch(sink)
            .queryName(f"uc4-{args.mode}-{run_id}")
            .option("checkpointLocation", checkpoint)
        )
        if args.mode == "bounded":
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime=args.trigger_interval)

        query = writer.start()
        print(
            f"[uc4-job] started query id={query.id} run_id={run_id} "
            f"checkpoint={checkpoint}",
            flush=True,
        )
        if args.run_seconds is not None and args.mode == "live":
            stop_at = started_ts + float(args.run_seconds)
            while query.isActive and time.time() < stop_at:
                time.sleep(0.25)
            if query.isActive:
                print(
                    f"[uc4-job] stopping after run_seconds={args.run_seconds}",
                    flush=True,
                )
                query.stop()
        query.awaitTermination()
        ended_wall = utc_now()
        print(
            f"[uc4-job] finished run_id={run_id} "
            f"elapsed_s={time.time() - started_ts:.1f} "
            f"status={query.status}",
            flush=True,
        )
        if not args.no_provenance:
            offsets: dict[str, Any] = {
                "start": starting_offsets,
                "end": ending_offsets if ending_offsets is not None else "live",
                "topic": args.topic,
            }
            row = build_experiment_run(
                run_id=run_id,
                run_kind=args.mode,
                rule_version=rule_version,
                feature_version=feature_version,
                model_versions=f"{model_name}:{model_version}",
                source_offsets=offsets,
                replay_speed=args.replay_speed,
                replay_offset_ms=args.replay_offset_ms,
                reorder_lateness_ms=lateness_ms,
                start_time=started_wall,
                end_time=ended_wall,
                code_commit=args.code_commit,
            )
            append_experiment_run(spark, args.output_base, row)
            print(f"[uc4-job] provenance row written for {run_id}", flush=True)
        return query
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


def build_arg_parser() -> argparse.ArgumentParser:
    import pyspark

    parser = argparse.ArgumentParser(
        description="Seismic Pulse UC4 Spark Structured Streaming job."
    )
    parser.add_argument("--mode", choices=["live", "bounded"], required=True)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    parser.add_argument("--rule-version", default=None)
    parser.add_argument("--model-path", default=None)
    parser.add_argument("--alert-threshold", type=float, default=None)
    parser.add_argument("--lateness-ms", type=int, default=None)
    parser.add_argument("--trigger-on-ratio", type=float, default=None)
    parser.add_argument("--trigger-off-ratio", type=float, default=None)
    parser.add_argument("--stations", default=None)
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument(
        "--ending-offsets",
        default="latest-at-start",
        help="bounded only: 'latest-at-start' or a Spark offsets JSON string/file",
    )
    parser.add_argument("--max-offsets-per-trigger", type=int, default=None)
    parser.add_argument("--checkpoint", default=None)
    parser.add_argument("--output-base", default=DEFAULT_OUTPUT_BASE)
    parser.add_argument("--trigger-interval", default="1 second")
    parser.add_argument("--run-seconds", type=float, default=None)
    parser.add_argument("--replay-speed", default=None)
    parser.add_argument("--replay-offset-ms", type=int, default=None)
    parser.add_argument("--no-provenance", action="store_true")
    parser.add_argument("--code-commit", default=None)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--shuffle-partitions", type=int, default=4)
    parser.add_argument("--packages", default=None)
    parser.add_argument(
        "--spark-packages-version", default=pyspark.__version__
    )
    parser.add_argument("--log-level", default="WARN")
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_arg_parser().parse_args(argv)
    run(args)


if __name__ == "__main__":
    main()
