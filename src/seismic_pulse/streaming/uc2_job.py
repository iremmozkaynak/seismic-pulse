"""UC2 Spark Structured Streaming job: candidates and catalog matching.

Reads two Kafka topics in one streaming query:

* ``seis.uc1.triggers`` - the UC1 triggers republished by the UC1 job
  (TRIGGER_ON records; the derived topic carries the association input),
* ``seis.catalog.feed`` - catalog publications, revisions, slot ticks and
  per-minute heartbeats from the reference catalog producer.

Every record is routed to one global key and processed in deterministic event
time order by :class:`seismic_pulse.streaming.uc2_stateful.Uc2StatefulProcessor`
(association window, PRELIMINARY/CONFIRMED/DISCARDED, greedy catalog matching,
revisions, 24 h UNMATCHED and event-time timers).  Results are written to the
contract table ``candidates_avro`` (partitioned by ``rule_version``, ``dt``):
Avro for live runs and Parquet for bounded runs, same as UC1.

Example::

    .venv/bin/python -m seismic_pulse.streaming.uc2_job \\
        --mode bounded --run-id uc2-bounded-dev-test \\
        --trigger-topic seis.uc1.triggers --catalog-topic seis.catalog.feed
"""
from __future__ import annotations

import argparse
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

from seismic_pulse.core.uc2_engine import Uc2Engine, load_stations
from seismic_pulse.provenance import (
    append_experiment_run,
    build_experiment_run,
    utc_now,
)
from seismic_pulse.streaming.uc1_job import (
    record_end_offsets,
    resolve_offsets_option,
)
from seismic_pulse.streaming.uc1_stateful import (
    WATERMARK_DELAY,
    WATERMARK_DELAY_MS,
)
from seismic_pulse.streaming.uc2_stateful import (
    GLOBAL_KEY,
    OUTPUT_SCHEMA,
    Uc2StatefulProcessor,
)

DEFAULT_CONFIG = "configs/rules/uc2_v1.json"
DEFAULT_STATIONS = "course-assets-v1/data/stations.csv"
DEFAULT_TRIGGER_TOPIC = "seis.uc1.triggers"
DEFAULT_CATALOG_TOPIC = "seis.catalog.feed"
DEFAULT_OUTPUT_BASE = "hdfs://namenode:8020/seismic"
DEFAULT_BOOTSTRAP = "localhost:9092"
ROCKSDB_STATE_STORE = (
    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
)

CANDIDATE_COLUMNS = [
    "run_id",
    "candidate_id",
    "state",
    "first_trigger_event_ms",
    "stations",
    "catalog_event_id",
    "catalog_version",
]

TRIGGER_JSON_SCHEMA = (
    "trigger_id STRING, seed_id STRING, kind STRING, trigger_event_ms LONG, "
    "peak_ratio DOUBLE, rule_version STRING"
)


# --------------------------------------------------------------------- config
def load_rule_config(path: str | Path) -> dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        config = json.load(fh)
    if "rule_version" not in config:
        raise ValueError(f"{path}: rule config must define rule_version")
    return config


# -------------------------------------------------------------------- offsets
def record_end_offsets_multi(bootstrap: str, topics: list[str]) -> str:
    """Snapshot current end offsets of several topics as one Spark JSON map."""
    merged: dict[str, Any] = {}
    for topic in topics:
        merged.update(json.loads(record_end_offsets(bootstrap, topic)))
    return json.dumps(merged, separators=(",", ":"))


def offset_bound_filter_multi(offsets_json: str, topics: list[str]):
    """Keep raw Kafka rows whose (topic, partition, offset) is below the bound."""
    parsed = json.loads(offsets_json)
    conditions = []
    for topic in topics:
        if topic not in parsed:
            raise SystemExit(
                f"End offsets do not contain topic {topic!r}: {sorted(parsed)}"
            )
        topic_expr = None
        for part, end in sorted(
            parsed[topic].items(), key=lambda item: int(item[0])
        ):
            condition = (F.col("partition") == int(part)) & (
                F.col("offset") < int(end)
            )
            topic_expr = condition if topic_expr is None else (topic_expr | condition)
        if topic_expr is not None:
            conditions.append((F.col("topic") == F.lit(topic)) & topic_expr)
    if not conditions:
        return F.lit(False)
    expr = conditions[0]
    for condition in conditions[1:]:
        expr = expr | condition
    return expr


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
        SparkSession.builder.appName(f"seismic-pulse-uc2-{args.mode}")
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
def parse_kafka_records(
    raw: DataFrame,
    trigger_topic: str,
    catalog_topic: str,
    rule_version: str | None = None,
) -> DataFrame:
    """Normalise raw Kafka rows from both topics into event-time records.

    Output columns: ``key`` (global constant), ``record_kind`` (trigger or
    catalog), ``kind_priority`` (0 trigger, 1 catalog), ``event_ms``,
    ``tiebreak`` (deterministic order within the same millisecond),
    ``payload`` (raw JSON) and ``event_time`` (Spark TIMESTAMP watermark
    column).

    Trigger event time is ``trigger_event_ms``.  Catalog event time is
    ``available_at_ms`` for publications, ``event_ms`` for heartbeats and
    ``slot_ms`` for slot ticks.  OFF triggers and malformed rows are dropped.
    When ``rule_version`` is given, trigger rows carrying a different
    ``rule_version`` (for example v2 rows in the shared trigger topic) are
    dropped; catalog rows are kept.
    """
    raw_str = F.col("value").cast("string")
    is_trigger = F.col("topic") == F.lit(trigger_topic)
    is_catalog = F.col("topic") == F.lit(catalog_topic)
    trigger = F.from_json(raw_str, TRIGGER_JSON_SCHEMA)
    trigger_event_ms = trigger["trigger_event_ms"].cast("long")

    trigger_rule_version = F.get_json_object(raw_str, "$.rule_version")
    msg_type = F.get_json_object(raw_str, "$.type")
    available_at_ms = F.get_json_object(raw_str, "$.available_at_ms").cast("long")
    heartbeat_ms = F.get_json_object(raw_str, "$.event_ms").cast("long")
    slot_ms = F.get_json_object(raw_str, "$.slot_ms").cast("long")
    catalog_event_ms = (
        F.when(msg_type == F.lit("publication"), available_at_ms)
        .when(msg_type == F.lit("heartbeat"), heartbeat_ms)
        .when(msg_type == F.lit("slot_tick"), slot_ms)
        .otherwise(F.coalesce(available_at_ms, heartbeat_ms, slot_ms))
    )
    event_ms = (
        F.when(is_trigger, trigger_event_ms)
        .otherwise(catalog_event_ms)
        .cast("long")
    )
    record_kind = (
        F.when(is_trigger, F.lit("trigger"))
        .when(is_catalog, F.lit("catalog"))
    )
    kind_priority = F.when(is_trigger, F.lit(0)).otherwise(F.lit(1))
    trigger_tiebreak = F.coalesce(
        trigger["trigger_id"],
        F.concat_ws(
            "|",
            trigger["seed_id"],
            trigger["kind"],
            trigger_event_ms.cast("string"),
        ),
    )
    catalog_tiebreak = F.format_string(
        "%03d:%020d", F.col("partition"), F.col("offset")
    )
    tiebreak = (
        F.when(is_trigger, trigger_tiebreak)
        .otherwise(catalog_tiebreak)
        .cast("string")
    )
    normalized = raw.select(
        F.lit(GLOBAL_KEY).alias("key"),
        record_kind.alias("record_kind"),
        kind_priority.alias("kind_priority"),
        event_ms.alias("event_ms"),
        tiebreak.alias("tiebreak"),
        raw_str.alias("payload"),
        F.timestamp_millis(event_ms).alias("event_time"),
        (
            F.when(is_trigger, trigger_rule_version).otherwise(F.lit(None))
        ).alias("trigger_rule_version"),
    )
    valid = (
        F.col("record_kind").isNotNull()
        & F.col("event_ms").isNotNull()
        & F.col("payload").isNotNull()
        & (F.length(F.trim(F.col("payload"))) > 0)
    )
    trigger_kind = F.get_json_object(F.col("payload"), "$.kind")
    trigger_ok = (
        (F.col("record_kind") != F.lit("trigger"))
        | (trigger_kind == F.lit("TRIGGER_ON"))
    )
    if rule_version is not None:
        version_ok = (F.col("record_kind") != F.lit("trigger")) | (
            F.col("trigger_rule_version") == F.lit(rule_version)
        )
        valid = valid & version_ok
    return normalized.filter(valid & trigger_ok).drop("trigger_rule_version")


# ---------------------------------------------------------------------- sink
def make_foreach_batch(
    *,
    mode: str,
    output_base: str,
    rule_version: str,
):
    file_format = "avro" if mode == "live" else "parquet"
    base = f"{output_base.rstrip('/')}/{mode}"
    candidates_path = f"{base}/candidates_avro"

    def sink(batch_df: DataFrame, batch_id: int) -> None:
        batch_df = batch_df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            state_counts = {
                row["state"]: int(row["count"])
                for row in batch_df.groupBy("state").count().collect()
            }
            total = sum(state_counts.values())
            if total > 0:
                candidates = (
                    batch_df.select(*CANDIDATE_COLUMNS)
                    .withColumn("rule_version", F.lit(rule_version))
                    .withColumn(
                        "dt",
                        F.date_format(
                            F.timestamp_millis(F.col("first_trigger_event_ms")),
                            "yyyy-MM-dd",
                        ),
                    )
                )
                compression = "deflate" if file_format == "avro" else "snappy"
                (
                    candidates.write.mode("append")
                    .format(file_format)
                    .partitionBy("rule_version", "dt")
                    .option("compression", compression)
                    .save(candidates_path)
                )
            print(
                f"[uc2-sink] batch={batch_id} rows={total} states={state_counts}",
                flush=True,
            )
        finally:
            batch_df.unpersist()

    return sink


# ----------------------------------------------------------------------- job
def run(args: argparse.Namespace) -> StreamingQuery:
    config = load_rule_config(args.config)
    rule_version = args.rule_version or str(config["rule_version"])
    stations_path = args.stations or config.get("stations_csv", DEFAULT_STATIONS)
    stations = load_stations(stations_path)
    if not stations:
        raise SystemExit(f"No stations found in {stations_path}")

    topics = [args.trigger_topic, args.catalog_topic]
    if topics[0] == topics[1]:
        raise SystemExit("Trigger and catalog topics must be different")

    run_id = args.run_id or (
        f"uc2-{args.mode}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    )
    checkpoint = args.checkpoint or f"checkpoints/uc2-{args.mode}-{run_id}"

    starting_offsets = resolve_offsets_option(args.starting_offsets)
    ending_offsets = None
    if args.mode == "bounded":
        if args.ending_offsets in (None, "latest-at-start", "latest"):
            ending_offsets = record_end_offsets_multi(args.bootstrap, topics)
        else:
            ending_offsets = resolve_offsets_option(args.ending_offsets)
            if ending_offsets == "earliest":
                raise SystemExit(
                    "--ending-offsets earliest is not a valid bounded end"
                )

    print(
        "[uc2-job] "
        + json.dumps(
            {
                "run_id": run_id,
                "mode": args.mode,
                "rule_version": rule_version,
                "trigger_topic": args.trigger_topic,
                "catalog_topic": args.catalog_topic,
                "starting_offsets": starting_offsets,
                "ending_offsets": ending_offsets,
                "checkpoint": checkpoint,
                "output_base": args.output_base,
                "master": args.master,
                "max_offsets_per_trigger": args.max_offsets_per_trigger,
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
            .option("subscribe", ",".join(topics))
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
                offset_bound_filter_multi(ending_offsets, topics)
            )

        parsed = parse_kafka_records(
            raw_df, args.trigger_topic, args.catalog_topic, rule_version
        )
        stream = parsed.withWatermark("event_time", WATERMARK_DELAY)

        processor = Uc2StatefulProcessor(
            run_id=run_id,
            stations=stations,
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
        )
        writer = (
            results.writeStream.format("foreachBatch")
            .foreachBatch(sink)
            .queryName(f"uc2-{args.mode}-{run_id}")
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
            f"[uc2-job] started query id={query.id} run_id={run_id} "
            f"checkpoint={checkpoint}",
            flush=True,
        )
        if args.run_seconds is not None and args.mode == "live":
            stop_at = started + float(args.run_seconds)
            while query.isActive and time.time() < stop_at:
                time.sleep(0.25)
            if query.isActive:
                print(
                    f"[uc2-job] stopping after run_seconds={args.run_seconds}",
                    flush=True,
                )
                query.stop()
        query.awaitTermination()
        ended_wall = utc_now()
        print(
            f"[uc2-job] finished run_id={run_id} "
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
                    "trigger_topic": args.trigger_topic,
                    "catalog_topic": args.catalog_topic,
                },
                replay_speed=args.replay_speed,
                replay_offset_ms=args.replay_offset_ms,
                start_time=started_wall,
                end_time=ended_wall,
                code_commit=args.code_commit,
            )
            append_experiment_run(spark, args.output_base, row)
            print(f"[uc2-job] provenance row written for {run_id}", flush=True)
        return query
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


def build_arg_parser() -> argparse.ArgumentParser:
    import pyspark

    parser = argparse.ArgumentParser(
        description="Seismic Pulse UC2 Spark Structured Streaming job."
    )
    parser.add_argument("--mode", choices=["live", "bounded"], required=True)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    parser.add_argument("--rule-version", default=None)
    parser.add_argument("--stations", default=None)
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--trigger-topic", default=DEFAULT_TRIGGER_TOPIC)
    parser.add_argument("--catalog-topic", default=DEFAULT_CATALOG_TOPIC)
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument(
        "--ending-offsets",
        default="latest-at-start",
        help="bounded only: 'latest-at-start' (snapshot both topics' current "
        "end offsets) or a Spark offsets JSON string/file",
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
