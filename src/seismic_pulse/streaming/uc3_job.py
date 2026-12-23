"""UC3 Spark Structured Streaming job: regional profiles and forecasts.

Reads the catalog feed topic (publications, revisions and 6-hourly slot ticks;
heartbeats are filtered because UC3 is driven by explicit slot ticks) and
processes every record in event-time order through
:class:`seismic_pulse.streaming.uc3_stateful.Uc3StatefulProcessor`.

For every slot tick and every one of the 140 region cells the job writes

* ``region_profiles_pq`` - the UC3 features (Parquet, contract table at
  ``/seismic/bounded/region_profiles_pq``, partitioned by rule_version, dt),
* ``predictions_avro`` - the forecast of the shared model JSON and the
  base-rate forecast beside it (Avro deflate for live runs, Parquet for
  bounded runs, partitioned by model_name, model_version, dt).

Example::

    .venv/bin/python -m seismic_pulse.streaming.uc3_job \\
        --mode bounded --run-id uc3-bounded-dev-test \\
        --catalog-topic seis.catalog.feed \\
        --warmup-until 2019-07-04T00:00:00Z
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

from seismic_pulse.core.uc3_profiles import (
    FEATURE_NAMES,
    load_regions,
    to_epoch_ms,
)
from seismic_pulse.ml.model import load_model
from seismic_pulse.provenance import append_experiment_run, build_experiment_run, utc_now
from seismic_pulse.streaming.uc1_job import resolve_offsets_option
from seismic_pulse.streaming.uc1_stateful import WATERMARK_DELAY
from seismic_pulse.streaming.uc2_job import (
    offset_bound_filter_multi,
    record_end_offsets_multi,
)
from seismic_pulse.streaming.uc3_stateful import (
    GLOBAL_KEY,
    OUTPUT_SCHEMA,
    Uc3StatefulProcessor,
)

DEFAULT_CONFIG = "configs/rules/uc3_v1.json"
DEFAULT_CATALOG_TOPIC = "seis.catalog.feed"
DEFAULT_OUTPUT_BASE = "hdfs://namenode:8020/seismic"
DEFAULT_BOOTSTRAP = "localhost:9092"
ROCKSDB_STATE_STORE = (
    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
)


# --------------------------------------------------------------------- config
def load_rule_config(path: str | Path) -> dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        config = json.load(fh)
    if "rule_version" not in config:
        raise ValueError(f"{path}: rule config must define rule_version")
    return config


def resolve_model(config: dict[str, Any], model_path: str | None) -> dict[str, Any]:
    path = model_path or config.get("model", {}).get("model_path")
    if not path:
        raise SystemExit("no model path configured")
    model = load_model(path)
    if list(model["features"]) != list(FEATURE_NAMES):
        raise SystemExit(
            "model features do not match the UC3 reference feature set: "
            f"{model['features']} != {list(FEATURE_NAMES)}"
        )
    climatology = model.get("climatology") or {}
    if not isinstance(climatology.get("cells"), dict):
        raise SystemExit(f"{path}: model JSON has no climatology.cells block")
    return model


# ----------------------------------------------------------------- transform
def parse_catalog_records(raw: DataFrame, catalog_topic: str) -> DataFrame:
    """Normalise raw Kafka catalog rows into event-time records.

    Output columns: ``key`` (global constant), ``event_ms`` (publication
    ``available_at_ms`` or slot-tick ``slot_ms``), ``tiebreak`` (deterministic
    ``partition:offset`` order), ``payload`` (raw JSON) and ``event_time``
    (Spark TIMESTAMP watermark column).  Heartbeats and non-catalog topics are
    dropped before the stateful operator.
    """
    raw_str = F.col("value").cast("string")
    is_catalog = F.col("topic") == F.lit(catalog_topic)
    msg_type = F.get_json_object(raw_str, "$.type")
    available_at_ms = F.get_json_object(raw_str, "$.available_at_ms").cast("long")
    slot_ms = F.get_json_object(raw_str, "$.slot_ms").cast("long")
    event_ms = (
        F.when(msg_type == F.lit("publication"), available_at_ms)
        .when(msg_type == F.lit("slot_tick"), slot_ms)
        .otherwise(F.lit(None))
        .cast("long")
    )
    tiebreak = F.format_string(
        "%03d:%020d", F.col("partition"), F.col("offset")
    ).cast("string")
    normalized = raw.select(
        F.lit(GLOBAL_KEY).alias("key"),
        event_ms.alias("event_ms"),
        tiebreak.alias("tiebreak"),
        raw_str.alias("payload"),
        F.timestamp_millis(event_ms).alias("event_time"),
        is_catalog.alias("is_catalog"),
        msg_type.alias("msg_type"),
    )
    valid = (
        F.col("is_catalog")
        & F.col("event_ms").isNotNull()
        & F.col("payload").isNotNull()
        & (F.length(F.trim(F.col("payload"))) > 0)
        & F.col("msg_type").isin("publication", "slot_tick")
    )
    return normalized.filter(valid).drop("is_catalog", "msg_type")


# ---------------------------------------------------------------------- sink
def make_foreach_batch(
    *,
    mode: str,
    output_base: str,
    run_id: str,
    rule_version: str,
    model_name: str,
    model_version: str,
    cells: list[str],
):
    file_format = "avro" if mode == "live" else "parquet"
    base = f"{output_base.rstrip('/')}/{mode}"
    predictions_path = f"{base}/predictions_avro"
    profiles_path = f"{output_base.rstrip('/')}/bounded/region_profiles_pq"
    feature_names = list(FEATURE_NAMES)

    def sink(batch_df: DataFrame, batch_id: int) -> None:
        batch_df = batch_df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            total = int(batch_df.count())
            if total == 0:
                print(f"[uc3-sink] batch={batch_id} rows=0", flush=True)
                return
            slot_ts = F.timestamp_millis(F.col("slot_ms"))
            slot_dt = F.date_format(slot_ts, "yyyy-MM-dd")

            profiles = batch_df.select(
                F.lit(run_id).alias("run_id"),
                F.col("cell").alias("region_cell"),
                slot_ts.alias("slot_start"),
                F.col("n_1d"),
                F.col("n_7d"),
                F.col("n_30d"),
                F.col("n_m3_30d"),
                F.col("max_mag_7d"),
                F.col("hours_since_m3"),
                F.col("rate_ratio_7d"),
                F.col("fault_km"),
                F.lit(rule_version).alias("rule_version"),
                slot_dt.alias("dt"),
            )
            (
                profiles.write.mode("append")
                .format("parquet")
                .partitionBy("rule_version", "dt")
                .option("compression", "snappy")
                .save(profiles_path)
            )

            map_args: list[Any] = []
            for name in feature_names:
                map_args.append(F.lit(name))
                map_args.append(F.col(name).cast("double"))
            predictions = batch_df.select(
                F.lit(run_id).alias("run_id"),
                F.col("cell").alias("entity_id"),
                F.create_map(*map_args).alias("features"),
                F.col("prediction"),
                F.col("baseline"),
                F.lit(None).cast("boolean").alias("alerted"),
                F.col("is_warmup"),
                F.col("slot_ms").alias("event_ms"),
                F.lit(None).cast("long").alias("third_chunk_arrival_wall_ms"),
                F.lit(None).cast("long").alias("ready_wall_ms"),
                F.col("emitted_wall_ms"),
                F.lit(model_name).alias("model_name"),
                F.lit(model_version).alias("model_version"),
                slot_dt.alias("dt"),
            )
            compression = "deflate" if file_format == "avro" else "snappy"
            (
                predictions.write.mode("append")
                .format(file_format)
                .partitionBy("model_name", "model_version", "dt")
                .option("compression", compression)
                .save(predictions_path)
            )
            print(
                f"[uc3-sink] batch={batch_id} rows={total} "
                f"slots={total // len(cells)} format={file_format}",
                flush=True,
            )
        finally:
            batch_df.unpersist()

    return sink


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
        SparkSession.builder.appName(f"seismic-pulse-uc3-{args.mode}")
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


# ------------------------------------------------------------------------ job
def run(args: argparse.Namespace) -> StreamingQuery:
    started_wall = utc_now()
    started_ts = time.time()
    config = load_rule_config(args.config)
    rule_version = args.rule_version or str(config["rule_version"])
    model = resolve_model(config, args.model_path)
    model_name = model["model_name"]
    model_version = str(model["model_version"])
    feature_version = str(model["feature_version"])
    climatology_cells = model["climatology"]["cells"]

    regions_path = args.regions or config.get("regions_geojson")
    fault_km = load_regions(regions_path)
    cells = list(fault_km)
    missing = [cell for cell in cells if cell not in climatology_cells]
    if missing:
        raise SystemExit(f"model climatology is missing {len(missing)} cells: {missing[:5]}")

    warmup_text = args.warmup_until or config.get("warmup_until") or "1970-01-01T00:00:00Z"
    warmup_until_ms = to_epoch_ms(warmup_text)

    run_id = args.run_id or (
        f"uc3-{args.mode}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    )
    checkpoint = args.checkpoint or f"checkpoints/uc3-{args.mode}-{run_id}"
    topics = [args.catalog_topic]

    starting_offsets = resolve_offsets_option(args.starting_offsets)
    ending_offsets = None
    if args.mode == "bounded":
        if args.ending_offsets in (None, "latest-at-start", "latest"):
            ending_offsets = record_end_offsets_multi(args.bootstrap, topics)
        else:
            ending_offsets = resolve_offsets_option(args.ending_offsets)
            if ending_offsets == "earliest":
                raise SystemExit("--ending-offsets earliest is not a valid bounded end")

    print(
        "[uc3-job] "
        + json.dumps(
            {
                "run_id": run_id,
                "mode": args.mode,
                "rule_version": rule_version,
                "feature_version": feature_version,
                "model": f"{model_name}:{model_version}",
                "catalog_topic": args.catalog_topic,
                "warmup_until_ms": warmup_until_ms,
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
            raw = raw.option("maxOffsetsPerTrigger", str(args.max_offsets_per_trigger))
        raw_df = raw.load()
        if ending_offsets is not None:
            raw_df = raw_df.filter(offset_bound_filter_multi(ending_offsets, topics))

        parsed = parse_catalog_records(raw_df, args.catalog_topic)
        stream = parsed.withWatermark("event_time", WATERMARK_DELAY)
        processor = Uc3StatefulProcessor(
            run_id=run_id,
            cells=cells,
            fault_km=fault_km,
            climatology_cells=climatology_cells,
            model=model,
            warmup_until_ms=warmup_until_ms,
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
            cells=cells,
        )
        writer = (
            results.writeStream.format("foreachBatch")
            .foreachBatch(sink)
            .queryName(f"uc3-{args.mode}-{run_id}")
            .option("checkpointLocation", checkpoint)
        )
        if args.mode == "bounded":
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime=args.trigger_interval)

        query = writer.start()
        print(
            f"[uc3-job] started query id={query.id} run_id={run_id} "
            f"checkpoint={checkpoint}",
            flush=True,
        )
        if args.run_seconds is not None and args.mode == "live":
            stop_at = started_ts + float(args.run_seconds)
            while query.isActive and time.time() < stop_at:
                time.sleep(0.25)
            if query.isActive:
                print(
                    f"[uc3-job] stopping after run_seconds={args.run_seconds}",
                    flush=True,
                )
                query.stop()
        query.awaitTermination()
        ended_wall = utc_now()
        print(
            f"[uc3-job] finished run_id={run_id} "
            f"elapsed_s={time.time() - started_ts:.1f} "
            f"status={query.status}",
            flush=True,
        )
        if not args.no_provenance:
            offsets: dict[str, Any] = {
                "start": starting_offsets,
                "end": ending_offsets if ending_offsets is not None else "live",
                "topic": args.catalog_topic,
            }
            row = build_experiment_run(
                run_id=run_id,
                run_kind=args.mode,
                rule_version=rule_version,
                feature_version=feature_version,
                model_versions=f"{model_name}:{model_version}",
                source_offsets=offsets,
                replay_speed=args.replay_speed,
                reorder_lateness_ms=None,
                start_time=started_wall,
                end_time=ended_wall,
                code_commit=args.code_commit,
            )
            append_experiment_run(spark, args.output_base, row)
            print(f"[uc3-job] provenance row written for {run_id}", flush=True)
        return query
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


def build_arg_parser() -> argparse.ArgumentParser:
    import pyspark

    parser = argparse.ArgumentParser(
        description="Seismic Pulse UC3 Spark Structured Streaming job."
    )
    parser.add_argument("--mode", choices=["live", "bounded"], required=True)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    parser.add_argument("--rule-version", default=None)
    parser.add_argument("--model-path", default=None)
    parser.add_argument("--regions", default=None)
    parser.add_argument("--warmup-until", default=None)
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--catalog-topic", default=DEFAULT_CATALOG_TOPIC)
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
    parser.add_argument(
        "--run-seconds",
        type=float,
        default=None,
        help="live only: stop the query cleanly after this many seconds",
    )
    parser.add_argument("--replay-speed", default=None)
    parser.add_argument("--code-commit", default=None)
    parser.add_argument("--no-provenance", action="store_true")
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
