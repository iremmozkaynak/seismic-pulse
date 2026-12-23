"""UC1 Spark Structured Streaming job: station trigger detection.

Reads waveform chunks and heartbeats from Kafka (``seis.waveform.chunks``),
runs the keyed stateful UC1 processor
(:class:`seismic_pulse.streaming.uc1_stateful.Uc1StatefulProcessor`, which
wraps :class:`seismic_pulse.core.uc1_triggers.Uc1Processor`) and writes the
contract tables to HDFS:

* live run    -> Avro    under ``<output_base>/live/<table>/``
* bounded run -> Parquet under ``<output_base>/bounded/<table>/``

with the partition layout of ``contract/contract.hql``:

* ``triggers_avro``       partitioned by ``rule_version``, ``dt``
* ``station_health_avro`` partitioned by ``dt``
* ``late_chunks``         (our side output) partitioned by ``rule_version``, ``dt``

The live and bounded runs are the same query; only the trigger differs
(``processingTime`` vs ``AvailableNow``) and the bounded run stops at the Kafka
end offsets recorded when the job starts.

Example (WSL, from the repository root)::

    .venv/bin/python -m seismic_pulse.streaming.uc1_job \\
        --mode bounded --run-id uc1-bounded-dev-test \\
        --output-base hdfs://namenode:8020/seismic
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
import uuid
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

from seismic_pulse.provenance import (
    append_experiment_run,
    build_experiment_run,
    utc_now,
)
from seismic_pulse.streaming.trigger_publisher import (
    DEFAULT_TRIGGER_PARTITIONS,
    TriggerPublisher,
)
from seismic_pulse.streaming.uc1_stateful import (
    HEARTBEAT_KEY,
    OUTPUT_SCHEMA,
    RECORD_LATE_CHUNK,
    RECORD_STATION_HEALTH,
    RECORD_TRIGGER,
    WATERMARK_DELAY,
    WATERMARK_DELAY_MS,
    Uc1StatefulProcessor,
)

DEFAULT_CONFIG = "configs/rules/uc1_v1.json"
DEFAULT_STATIONS = "course-assets-v1/data/stations.csv"
DEFAULT_TOPIC = "seis.waveform.chunks"
DEFAULT_OUTPUT_BASE = "hdfs://namenode:8020/seismic"
DEFAULT_BOOTSTRAP = "localhost:9092"
ROCKSDB_STATE_STORE = (
    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
)
KAFKA_PARTITION_MULTIPLIER = 256

# Contract column projections (contract/contract.hql and contract/avro/*.avsc).
TRIGGER_COLUMNS = [
    "run_id",
    "trigger_id",
    "seed_id",
    "kind",
    "trigger_event_ms",
    "peak_ratio",
    "emitted_wall_ms",
]
HEALTH_COLUMNS = [
    "run_id",
    "seed_id",
    "minute_event_ms",
    "chunks",
    "duplicates",
    "chunks_too_late",
    "gap_seconds",
    "mean_delay_ms",
]
LATE_COLUMNS = [
    "run_id",
    "seed_id",
    "start_event_ms",
    "end_event_ms",
    "reason",
    "emitted_wall_ms",
]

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


def load_sensitivities(path: str | Path) -> dict[str, float]:
    with open(path, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    sensitivities = {
        r["seed_id"]: float(r["sensitivity_counts_per_m_s"]) for r in rows
    }
    if not sensitivities:
        raise ValueError(f"{path}: no stations found")
    return sensitivities


# -------------------------------------------------------------------- offsets
def resolve_offsets_option(spec: str) -> str:
    """Accept earliest/latest, an inline JSON object, or a path to a JSON file."""
    value = spec.strip()
    if value in ("earliest", "latest"):
        return value
    if value.startswith("{"):
        return value
    path = Path(value)
    if path.exists():
        return path.read_text(encoding="utf-8").strip()
    raise SystemExit(f"Invalid offsets specification: {spec!r}")


def offset_bound_filter(offsets_json: str, topic: str):
    """Spark filter expression keeping only rows before recorded end offsets.

    ``offsets_json`` is the Spark offsets JSON ``{"topic": {"0": 123, ...}}``
    with exclusive end offsets.  Spark 4.0.1's Kafka streaming source rejects
    ``endingOffsets`` (batch only), so bounded runs snapshot the end offsets at
    start and filter the raw Kafka rows (which carry ``partition`` and
    ``offset`` columns) instead.  With ``Trigger.AvailableNow`` the query then
    processes exactly the rows present up to the recorded offsets.
    """
    parsed = json.loads(offsets_json)
    if topic not in parsed:
        raise SystemExit(
            f"End offsets do not contain topic {topic!r}: {sorted(parsed)}"
        )
    partitions = parsed[topic]
    if not partitions:
        return F.lit(False)
    expr = None
    for part, end in sorted(partitions.items(), key=lambda item: int(item[0])):
        condition = (F.col("partition") == int(part)) & (
            F.col("offset") < int(end)
        )
        expr = condition if expr is None else (expr | condition)
    return expr


def record_end_offsets(
    bootstrap: str, topic: str, timeout: float = 15.0
) -> str:
    """Snapshot the current end offsets of ``topic`` as Spark JSON.

    This implements "end offsets recorded at start" for bounded runs: every
    partition is read up to the high watermark observed right now.
    """
    from confluent_kafka import Consumer, KafkaException, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"uc1-offset-recorder-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
        }
    )
    try:
        try:
            metadata = consumer.list_topics(topic, timeout=timeout)
            topic_meta = metadata.topics[topic]
        except KafkaException as exc:
            raise SystemExit(f"Cannot list Kafka topic {topic!r}: {exc}") from exc
        if topic_meta.error is not None:
            raise SystemExit(
                f"Kafka topic {topic!r} is not available: {topic_meta.error}"
            )
        offsets: dict[str, int] = {}
        for partition in sorted(topic_meta.partitions):
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=timeout, cached=False
            )
            offsets[str(partition)] = int(high)
        return json.dumps({topic: offsets}, separators=(",", ":"))
    finally:
        consumer.close()


# ---------------------------------------------------------------------- spark
def _python_path_for_workers() -> str:
    parts = [str(_SRC_DIR), str(_HELPERS_DIR)]
    existing = os.environ.get("PYTHONPATH")
    if existing:
        parts.append(existing)
    return os.pathsep.join(parts)


def build_spark(args: argparse.Namespace):
    # Python workers (also in local mode) must run the same interpreter as the
    # driver.  Spark's PythonWorkerFactory reads PYSPARK_PYTHON from the JVM
    # environment, so export our venv interpreter before the JVM starts.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    version = args.spark_packages_version
    packages = args.packages or (
        f"org.apache.spark:spark-sql-kafka-0-10_2.13:{version},"
        f"org.apache.spark:spark-avro_2.13:{version}"
    )
    builder = (
        SparkSession.builder.appName(f"seismic-pulse-uc1-{args.mode}")
        .master(args.master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.streaming.stateStore.providerClass", ROCKSDB_STATE_STORE)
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
    """Turn raw Kafka rows into (key, payload, order_key, event_time).

    ``event_time`` is the event-time column Spark's watermark is computed
    from: chunk end for waveform chunks and ``event_ms`` for heartbeats, the
    same event times the core UC1 processor advances its watermark with.
    Heartbeats are routed to the sentinel key ``HEARTBEAT_KEY``.
    """
    raw_str = F.col("value").cast("string")
    chunk = F.from_json(raw_str, CHUNK_JSON_SCHEMA)
    msg_type = F.get_json_object(raw_str, "$.type")
    is_heartbeat = F.coalesce(msg_type == F.lit("heartbeat"), F.lit(False))
    heartbeat_ms = F.get_json_object(raw_str, "$.event_ms").cast("long")

    chunk_end_ms = (
        chunk["start_event_ms"]
        + F.size(chunk["samples"]) * F.lit(1000.0) / chunk["sampling_rate"]
    )
    event_ms = F.when(is_heartbeat, heartbeat_ms.cast("double")).otherwise(chunk_end_ms)
    key = (
        F.when(is_heartbeat, F.lit(HEARTBEAT_KEY))
        .otherwise(F.coalesce(F.col("key").cast("string"), F.lit(HEARTBEAT_KEY)))
    )
    # Offset within a partition is the arrival order; the partition number
    # only breaks ties deterministically if one station ever spans partitions.
    order_key = (
        F.col("offset").cast("long") * F.lit(KAFKA_PARTITION_MULTIPLIER)
        + F.col("partition").cast("long")
    )
    parsed = raw.select(
        key.alias("key"),
        raw_str.alias("payload"),
        order_key.alias("order_key"),
        F.timestamp_millis(F.round(event_ms).cast("long")).alias("event_time"),
    )
    return parsed.filter(F.col("event_time").isNotNull())


# ---------------------------------------------------------------------- sink
def _dt_column(ms_column: str):
    return F.date_format(F.timestamp_millis(F.col(ms_column)), "yyyy-MM-dd")


def make_foreach_batch(
    *,
    mode: str,
    output_base: str,
    rule_version: str,
    trigger_topic: str | None = None,
    trigger_partitions: int = DEFAULT_TRIGGER_PARTITIONS,
    bootstrap: str = DEFAULT_BOOTSTRAP,
):
    """Build the foreachBatch sink routing record types to contract tables."""
    file_format = "avro" if mode == "live" else "parquet"
    base = f"{output_base.rstrip('/')}/{mode}"
    triggers_path = f"{base}/triggers_avro"
    health_path = f"{base}/station_health_avro"
    late_path = f"{base}/late_chunks"
    publisher: TriggerPublisher | None = None

    def write_table(df: DataFrame, path: str, partition_cols: list[str]) -> None:
        # Avro uses deflate (zlib) so fastavro in the official scorer can read
        # the files without the optional cramjam snappy dependency.
        compression = "deflate" if file_format == "avro" else "snappy"
        (
            df.write.mode("append")
            .format(file_format)
            .partitionBy(*partition_cols)
            .option("compression", compression)
            .save(path)
        )

    def sink(batch_df: DataFrame, batch_id: int) -> None:
        nonlocal publisher
        batch_df = batch_df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            counts = {
                row["record_type"]: int(row["count"])
                for row in batch_df.groupBy("record_type").count().collect()
            }
            if counts.get(RECORD_TRIGGER, 0) > 0:
                triggers = (
                    batch_df.filter(F.col("record_type") == RECORD_TRIGGER)
                    .select(*TRIGGER_COLUMNS)
                    .withColumn("rule_version", F.lit(rule_version))
                    .withColumn("dt", _dt_column("trigger_event_ms"))
                )
                if trigger_topic:
                    # Publish before the HDFS write: if the batch is retried
                    # the trigger topic may see the same trigger_id twice
                    # (UC2 deduplicates), but no trigger can be lost after the
                    # HDFS write succeeded.
                    on_rows = (
                        triggers.filter(F.col("kind") == F.lit("TRIGGER_ON"))
                        .select(
                            "run_id",
                            "trigger_id",
                            "seed_id",
                            "kind",
                            "trigger_event_ms",
                            "peak_ratio",
                            "rule_version",
                        )
                        .orderBy("trigger_event_ms", "trigger_id")
                        .collect()
                    )
                    if on_rows:
                        if publisher is None:
                            publisher = TriggerPublisher(
                                bootstrap,
                                trigger_topic,
                                trigger_partitions,
                                rule_version,
                            )
                        published = publisher.publish(
                            row.asDict() for row in on_rows
                        )
                        print(
                            f"[uc1-sink] batch={batch_id} published="
                            f"{published} topic={trigger_topic}",
                            flush=True,
                        )
                write_table(
                    triggers, triggers_path, ["rule_version", "dt"]
                )
            if counts.get(RECORD_STATION_HEALTH, 0) > 0:
                health = (
                    batch_df.filter(F.col("record_type") == RECORD_STATION_HEALTH)
                    .select(*HEALTH_COLUMNS)
                    .withColumn("dt", _dt_column("minute_event_ms"))
                )
                write_table(health, health_path, ["dt"])
            if counts.get(RECORD_LATE_CHUNK, 0) > 0:
                late = (
                    batch_df.filter(F.col("record_type") == RECORD_LATE_CHUNK)
                    .select(
                        F.col("run_id"),
                        F.col("seed_id"),
                        F.col("late_start_event_ms").alias("start_event_ms"),
                        F.col("late_end_event_ms").alias("end_event_ms"),
                        F.col("late_reason").alias("reason"),
                        F.col("emitted_wall_ms"),
                    )
                    .withColumn("rule_version", F.lit(rule_version))
                    .withColumn("dt", _dt_column("start_event_ms"))
                )
                write_table(late, late_path, ["rule_version", "dt"])
            print(
                f"[uc1-sink] batch={batch_id} counts={counts}", flush=True
            )
        finally:
            batch_df.unpersist()

    return sink


# ----------------------------------------------------------------------- job
def run(args: argparse.Namespace) -> StreamingQuery:
    config = load_rule_config(args.config)
    rule_version = args.rule_version or str(config["rule_version"])
    reordering = config.get("reordering", {})
    lateness_ms = (
        int(args.lateness_ms)
        if args.lateness_ms is not None
        else int(reordering.get("allowed_lateness_ms", 1000))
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

    run_id = args.run_id or (
        f"uc1-{args.mode}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    )
    checkpoint = args.checkpoint or f"checkpoints/uc1-{args.mode}-{run_id}"

    starting_offsets = resolve_offsets_option(args.starting_offsets)
    ending_offsets = None
    if args.mode == "bounded":
        if args.ending_offsets in (None, "latest-at-start", "latest"):
            ending_offsets = record_end_offsets(args.bootstrap, args.topic)
        else:
            ending_offsets = resolve_offsets_option(args.ending_offsets)
            if ending_offsets == "earliest":
                raise SystemExit(
                    "--ending-offsets earliest is not a valid bounded end"
                )

    print(
        "[uc1-job] "
        + json.dumps(
            {
                "run_id": run_id,
                "mode": args.mode,
                "rule_version": rule_version,
                "lateness_ms": lateness_ms,
                "trigger_on_ratio": trigger_on_ratio,
                "trigger_off_ratio": trigger_off_ratio,
                "topic": args.topic,
                "starting_offsets": starting_offsets,
                "ending_offsets": ending_offsets,
                "checkpoint": checkpoint,
                "output_base": args.output_base,
                "flush_at_ms": args.flush_at_ms,
                "trigger_topic": args.trigger_topic,
                "master": args.master,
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
            raw_df = raw_df.filter(
                offset_bound_filter(ending_offsets, args.topic)
            )

        parsed = parse_kafka_records(raw_df)
        stream = parsed.withWatermark("event_time", WATERMARK_DELAY)

        processor = Uc1StatefulProcessor(
            run_id=run_id,
            sensitivities=sensitivities,
            lateness_ms=lateness_ms,
            trigger_on_ratio=trigger_on_ratio,
            trigger_off_ratio=trigger_off_ratio,
            flush_at_ms=args.flush_at_ms,
            watermark_shift_ms=WATERMARK_DELAY_MS,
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
            rule_version=rule_version,
            trigger_topic=args.trigger_topic or None,
            trigger_partitions=args.trigger_partitions,
            bootstrap=args.bootstrap,
        )
        writer = (
            results.writeStream.format("foreachBatch")
            .foreachBatch(sink)
            .queryName(f"uc1-{args.mode}-{run_id}")
            .option("checkpointLocation", checkpoint)
        )
        if args.mode == "bounded":
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime=args.trigger_interval)

        started = time.time()
        started_wall = utc_now()
        query = writer.start()
        print(
            f"[uc1-job] started query id={query.id} run_id={run_id} "
            f"checkpoint={checkpoint}",
            flush=True,
        )
        if args.run_seconds is not None and args.mode == "live":
            stop_at = started + float(args.run_seconds)
            while query.isActive and time.time() < stop_at:
                time.sleep(0.25)
            if query.isActive:
                print(
                    f"[uc1-job] stopping after run_seconds={args.run_seconds}",
                    flush=True,
                )
                query.stop()
        query.awaitTermination()
        ended_wall = utc_now()
        print(
            f"[uc1-job] finished run_id={run_id} "
            f"elapsed_s={time.time() - started:.1f} "
            f"status={query.status}",
            flush=True,
        )
        if not args.no_provenance:
            row = build_experiment_run(
                run_id=run_id,
                run_kind=args.mode,
                rule_version=rule_version,
                source_offsets={
                    "start": starting_offsets,
                    "end": ending_offsets if ending_offsets is not None else "live",
                    "topic": args.topic,
                },
                replay_speed=args.replay_speed,
                replay_offset_ms=args.replay_offset_ms,
                reorder_lateness_ms=lateness_ms,
                start_time=started_wall,
                end_time=ended_wall,
                code_commit=args.code_commit,
            )
            append_experiment_run(spark, args.output_base, row)
            print(f"[uc1-job] provenance row written for {run_id}", flush=True)
        return query
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


def build_arg_parser() -> argparse.ArgumentParser:
    import pyspark

    parser = argparse.ArgumentParser(
        description="Seismic Pulse UC1 Spark Structured Streaming job."
    )
    parser.add_argument("--mode", choices=["live", "bounded"], required=True)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    parser.add_argument("--rule-version", default=None)
    parser.add_argument("--lateness-ms", type=int, default=None)
    parser.add_argument(
        "--trigger-on-ratio",
        type=float,
        default=None,
        help="override thresholds.trigger_on_ratio from the rule config "
        "(v2 reprocessing uses 3.5)",
    )
    parser.add_argument("--trigger-off-ratio", type=float, default=None)
    parser.add_argument("--stations", default=None)
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument(
        "--ending-offsets",
        default="latest-at-start",
        help="bounded only: 'latest-at-start' (snapshot the current Kafka end "
        "offsets and process only rows below them) or a Spark offsets JSON "
        "string/file",
    )
    parser.add_argument("--max-offsets-per-trigger", type=int, default=None)
    parser.add_argument("--checkpoint", default=None)
    parser.add_argument("--output-base", default=DEFAULT_OUTPUT_BASE)
    parser.add_argument("--trigger-interval", default="1 second")
    parser.add_argument(
        "--run-seconds",
        type=float,
        default=None,
        help="live only: stop the query cleanly after this many seconds",
    )
    parser.add_argument("--flush-at-ms", type=int, default=None)
    parser.add_argument(
        "--trigger-topic",
        default=None,
        help="if set, republish TRIGGER_ON rows to this Kafka topic for UC2 "
        "(e.g. seis.uc1.triggers); disabled when omitted",
    )
    parser.add_argument(
        "--trigger-partitions",
        type=int,
        default=DEFAULT_TRIGGER_PARTITIONS,
        help="partitions used when creating --trigger-topic",
    )
    parser.add_argument("--replay-speed", default=None)
    parser.add_argument("--replay-offset-ms", type=int, default=None)
    parser.add_argument("--no-provenance", action="store_true")
    parser.add_argument("--code-commit", default=None)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--shuffle-partitions", type=int, default=4)
    parser.add_argument("--packages", default=None)
    parser.add_argument(
        "--spark-packages-version",
        default=pyspark.__version__,
        help="Spark version for spark-sql-kafka and spark-avro packages",
    )
    parser.add_argument("--log-level", default="WARN")
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_arg_parser().parse_args(argv)
    run(args)


if __name__ == "__main__":
    main()
