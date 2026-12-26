"""Bounded Spark job: the shared delayed-label join (section 4.5).

Reads the prediction tables of both models (bounded Parquet and live Avro),
builds label observations for each model (UC3 mature slot labels, UC4 catalog
magnitude versions matched to candidates) and runs the single join in
:mod:`seismic_pulse.ml.delayed_labels` to write ``model_labels`` and
``model_evaluations`` under ``{output_base}/ml/``.

Example::

    PYTHONPATH=src .venv/bin/python -m seismic_pulse.jobs.ml_delayed_join \\
        --run-id ml-delayed-label-join-a \\
        --uc3-runs uc3-bounded-2017-2020-a,uc3-bounded-feed-2019-a,uc3-live-feed-2019-a \\
        --uc4-runs uc4-bounded-dev-day-a,uc4-live-speed1-m71-a
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
from pathlib import Path

_SRC_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _SRC_DIR.parent
for _path in (str(_SRC_DIR), str(_REPO_ROOT / "course-assets-v1" / "seismohelpers" / "python")):
    if _path not in sys.path:
        sys.path.insert(0, _path)

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from seismic_pulse.ml.delayed_labels import (
    UC3_MODEL_NAME,
    UC4_MODEL_NAME,
    build_uc3_label_observations,
    build_uc4_label_observations,
    evaluate_observations,
    iso_to_ms_expr,
)
from seismic_pulse.provenance import (
    append_experiment_run,
    build_experiment_run,
    utc_now,
)

DEFAULT_OUTPUT_BASE = "hdfs://namenode:8020/seismic"
DEFAULT_UC3_RUNS = (
    "uc3-bounded-2017-2020-a,uc3-bounded-feed-2019-a,uc3-live-feed-2019-a"
)
DEFAULT_UC4_RUNS = "uc4-bounded-dev-day-a,uc4-live-speed1-m71-a"
PREDICTION_COLUMNS = [
    "model_name",
    "model_version",
    "run_id",
    "entity_id",
    "event_ms",
    "prediction",
    "baseline",
]


def build_spark(args: argparse.Namespace) -> SparkSession:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    import pyspark

    version = args.spark_packages_version or pyspark.__version__
    packages = args.packages or f"org.apache.spark:spark-avro_2.13:{version}"
    builder = (
        SparkSession.builder.appName("seismic-pulse-ml-delayed-join")
        .master(args.master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.jars.packages", packages)
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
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


def _exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(path)
    return bool(p.getFileSystem(hconf).exists(p))


def _normalize_predictions(frame) -> "DataFrame":
    return frame.select(
        F.col("model_name").cast("string").alias("model_name"),
        F.col("model_version").cast("string").alias("model_version"),
        F.col("run_id").cast("string").alias("run_id"),
        F.col("entity_id").cast("string").alias("entity_id"),
        F.col("event_ms").cast("long").alias("event_ms"),
        F.col("prediction").cast("double").alias("prediction"),
        F.col("baseline").cast("double").alias("baseline"),
    )


def read_predictions(spark: SparkSession, base: str, run_ids: list[str]):
    frames = []
    bounded_path = f"{base}/bounded/predictions_avro"
    live_path = f"{base}/live/predictions_avro"
    if _exists(spark, bounded_path):
        frames.append(_normalize_predictions(spark.read.parquet(bounded_path)))
    if _exists(spark, live_path):
        frames.append(
            _normalize_predictions(spark.read.format("avro").load(live_path))
        )
    if not frames:
        raise SystemExit("no prediction tables found under output base")
    frame = frames[0]
    for other in frames[1:]:
        frame = frame.unionByName(other)
    return frame.filter(F.col("run_id").isin(run_ids))


def read_candidates(spark: SparkSession, base: str, run_ids: list[str]):
    frames = []
    bounded_path = f"{base}/bounded/candidates_avro"
    live_path = f"{base}/live/candidates_avro"
    columns = ["run_id", "candidate_id", "state", "first_trigger_event_ms", "stations", "catalog_version"]
    for path, fmt in ((bounded_path, "parquet"), (live_path, "avro")):
        if not _exists(spark, path):
            continue
        if fmt == "parquet":
            raw = spark.read.parquet(path)
        else:
            raw = spark.read.format("avro").load(path)
        frames.append(
            raw.select(
                F.col("run_id").cast("string").alias("run_id"),
                F.col("candidate_id").cast("string").alias("candidate_id"),
                F.col("state").cast("string").alias("state"),
                F.col("first_trigger_event_ms").cast("long").alias("first_trigger_event_ms"),
                F.col("stations").alias("stations"),
                F.col("catalog_version").cast("int").alias("catalog_version"),
            )
        )
    if not frames:
        return None
    frame = frames[0]
    for other in frames[1:]:
        frame = frame.unionByName(other)
    return frame.filter(F.col("run_id").isin(run_ids))


def read_stations(path: str) -> dict[str, tuple[float, float]]:
    with open(path, newline="", encoding="utf-8") as fh:
        return {
            str(row["seed_id"]): (float(row["lat"]), float(row["lon"]))
            for row in csv.DictReader(fh)
        }


def _final_label_metrics(predictions, labels) -> dict:
    """Score every prediction against the latest mature label of its key."""
    mature = labels.filter(F.col("label_status") == F.lit("MATURE"))
    if mature.limit(1).count() == 0:
        return {}
    window = Window.partitionBy("model_name", "entity_id", "event_ms").orderBy(
        F.col("label_available_ms").desc(), F.col("label_version").desc()
    )
    latest = (
        mature.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .select("model_name", "entity_id", "event_ms", "label")
    )
    scored = predictions.join(latest, on=["model_name", "entity_id", "event_ms"], how="inner")
    agg = scored.agg(
        F.count("*").alias("n_predictions"),
        F.avg(F.abs(F.col("prediction") - F.col("label"))).alias("mae"),
        F.avg(F.pow(F.col("prediction") - F.col("label"), 2)).alias("mse"),
        F.avg(F.pow(F.col("baseline") - F.col("label"), 2)).alias("baseline_mse"),
    ).collect()[0]
    return {
        "n_predictions_with_label": int(agg["n_predictions"]),
        "mae": float(agg["mae"]) if agg["mae"] is not None else None,
        "mse": float(agg["mse"]) if agg["mse"] is not None else None,
        "baseline_mse": float(agg["baseline_mse"]) if agg["baseline_mse"] is not None else None,
    }


def run(args: argparse.Namespace) -> dict:
    started_wall = utc_now()
    started_ts = time.time()
    base = args.output_base.rstrip("/")
    uc3_runs = [r.strip() for r in args.uc3_runs.split(",") if r.strip()]
    uc4_runs = [r.strip() for r in args.uc4_runs.split(",") if r.strip()]
    run_ids = uc3_runs + uc4_runs
    print(
        "[ml-join] "
        + json.dumps(
            {
                "run_id": args.run_id,
                "run_ids": run_ids,
                "output_base": base,
                "catalog": args.catalog,
                "as_of": args.as_of,
                "master": args.master,
            },
            sort_keys=True,
        ),
        flush=True,
    )

    spark = build_spark(args)
    try:
        predictions = read_predictions(spark, base, run_ids).cache()
        pred_total = predictions.count()
        print(f"[ml-join] predictions rows={pred_total}", flush=True)

        # Spark resolves bare paths against fs.defaultFS (HDFS here); make local
        # catalog paths explicit file:// URIs so the default works unchanged.
        catalog_path = args.catalog
        if "://" not in catalog_path:
            catalog_path = Path(catalog_path).resolve().as_uri()
        catalog = spark.read.csv(catalog_path, header=True, inferSchema=False).cache()
        if args.as_of:
            as_of_ms = int(
                __import__("datetime").datetime.fromisoformat(args.as_of.replace("Z", "+00:00")).timestamp()
                * 1000
            )
        else:
            as_of_ms = int(
                catalog.agg(F.max(iso_to_ms_expr("available_at"))).collect()[0][0]
            )
        print(f"[ml-join] catalog label as_of_ms={as_of_ms}", flush=True)

        obs_frames = []
        pred_uc3 = predictions.filter(
            (F.col("model_name") == F.lit(UC3_MODEL_NAME))
            & F.col("run_id").isin(uc3_runs)
        )
        if pred_uc3.limit(1).count() > 0:
            obs3 = build_uc3_label_observations(
                pred_uc3.select(
                    F.lit(UC3_MODEL_NAME).alias("model_name"),
                    F.col("entity_id"),
                    F.col("event_ms"),
                ),
                catalog,
                as_of_ms,
            )
            obs_frames.append(obs3)

        pred_uc4 = predictions.filter(
            (F.col("model_name") == F.lit(UC4_MODEL_NAME))
            & F.col("run_id").isin(uc4_runs)
        )
        uc4_stats: dict = {}
        if pred_uc4.limit(1).count() > 0:
            candidates = read_candidates(spark, base, uc4_runs)
            if candidates is None:
                raise SystemExit("no candidate table found for UC4 label matching")
            obs4, uc4_stats = build_uc4_label_observations(
                pred_uc4, candidates, catalog, read_stations(args.stations)
            )
            obs_frames.append(obs4)

        if not obs_frames:
            raise SystemExit("no label observations produced (no predictions for the selected runs)")
        observations = obs_frames[0]
        for other in obs_frames[1:]:
            observations = observations.unionByName(other)
        observations = observations.cache()
        obs_count = observations.count()
        print(f"[ml-join] label observation rows={obs_count}", flush=True)

        evaluated_at_ms = int(time.time() * 1000)
        labels, evaluations = evaluate_observations(
            predictions, observations, evaluated_at_ms
        )
        labels = labels.cache()
        evaluations = evaluations.cache()
        label_count = labels.count()
        eval_count = evaluations.count()
        print(
            f"[ml-join] model_labels rows={label_count} "
            f"model_evaluations rows={eval_count}",
            flush=True,
        )

        labels_path = f"{base}/ml/model_labels"
        evals_path = f"{base}/ml/model_evaluations"
        labels.write.mode("overwrite").parquet(labels_path)
        evaluations.write.mode("overwrite").parquet(evals_path)

        labels_by_model = {
            str(r["model_name"]): {
                "rows": int(r["n_rows"]),
                "statuses": {},
            }
            for r in labels.groupBy("model_name")
            .agg(F.count("*").alias("n_rows"))
            .collect()
        }
        for r in labels.groupBy("model_name", "label_status").count().collect():
            labels_by_model[str(r["model_name"])]["statuses"][str(r["label_status"])] = int(
                r["count"]
            )
        evals_by_model: dict[str, dict] = {}
        for r in (
            evaluations.groupBy("model_name", "evaluation_reason")
            .count()
            .collect()
        ):
            evals_by_model.setdefault(str(r["model_name"]), {})[
                str(r["evaluation_reason"])
            ] = int(r["count"])
        evals_by_run = {}
        for r in (
            evaluations.groupBy("run_id", "model_name", "evaluation_reason")
            .count()
            .collect()
        ):
            evals_by_run.setdefault(str(r["run_id"]), {})[
                f"{r['model_name']}/{r['evaluation_reason']}"
            ] = int(r["count"])
        changed_examples = [
            {
                "model_name": r["model_name"],
                "run_id": r["run_id"],
                "entity_id": r["entity_id"],
                "event_ms": int(r["event_ms"]),
                "prediction": r["prediction"],
                "previous_label": r["previous_label"],
                "label": r["label"],
                "label_version_before": r["label_version_before"],
                "label_version_after": r["label_version_after"],
            }
            for r in (
                evaluations.filter(F.col("evaluation_reason") == F.lit("label_changed"))
                .orderBy("model_name", "run_id", "event_ms")
                .limit(12)
                .collect()
            )
        ]
        metrics = {}
        for model_name in (UC3_MODEL_NAME, UC4_MODEL_NAME):
            sub_preds = predictions.filter(F.col("model_name") == F.lit(model_name))
            sub_labels = labels.filter(F.col("model_name") == F.lit(model_name))
            if sub_preds.limit(1).count() > 0 and sub_labels.limit(1).count() > 0:
                metrics[model_name] = _final_label_metrics(sub_preds, sub_labels)

        summary = {
            "join_run_id": args.run_id,
            "evaluated_at_ms": evaluated_at_ms,
            "as_of_ms": as_of_ms,
            "prediction_runs": run_ids,
            "uc3_runs": uc3_runs,
            "uc4_runs": uc4_runs,
            "prediction_rows": pred_total,
            "label_observation_rows": obs_count,
            "model_labels_rows": label_count,
            "model_evaluations_rows": eval_count,
            "labels_by_model": labels_by_model,
            "evaluations_by_model": evals_by_model,
            "evaluations_by_run": evals_by_run,
            "uc4_matching": uc4_stats,
            "changed_label_examples": changed_examples,
            "final_label_metrics": metrics,
            "labels_path": labels_path,
            "evaluations_path": evals_path,
        }
        if args.summary_out:
            Path(args.summary_out).write_text(
                json.dumps(summary, indent=1, sort_keys=True), encoding="utf-8"
            )
        print("[ml-join] summary " + json.dumps(summary, sort_keys=True), flush=True)

        ended_wall = utc_now()
        if not args.no_provenance:
            model_pairs = (
                predictions.select("model_name", "model_version")
                .distinct()
                .orderBy("model_name", "model_version")
                .collect()
            )
            model_versions = ",".join(
                f"{r['model_name']}:{r['model_version']}" for r in model_pairs
            )
            feature_by_pair: dict[tuple[str, str], str] = {}
            for model_file in sorted(
                (_REPO_ROOT / "configs" / "models").glob("*.json")
            ):
                try:
                    model_doc = json.loads(model_file.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if all(
                    k in model_doc
                    for k in ("model_name", "model_version", "feature_version")
                ):
                    feature_by_pair[
                        (str(model_doc["model_name"]), str(model_doc["model_version"]))
                    ] = str(model_doc["feature_version"])
            feature_versions = ",".join(
                sorted(
                    {
                        feature_by_pair.get(
                            (str(r["model_name"]), str(r["model_version"])),
                            "uc3_v1" if r["model_name"] == UC3_MODEL_NAME else "uc4_v1",
                        )
                        for r in model_pairs
                    }
                )
            )
            row = build_experiment_run(
                run_id=args.run_id,
                run_kind="ml_join",
                feature_version=feature_versions or None,
                model_versions=model_versions or None,
                source_offsets={
                    "predictions": run_ids,
                    "catalog": args.catalog,
                    "as_of_ms": as_of_ms,
                },
                replay_speed=None,
                replay_offset_ms=None,
                reorder_lateness_ms=None,
                start_time=started_wall,
                end_time=ended_wall,
                code_commit=args.code_commit,
            )
            append_experiment_run(spark, base, row)
            print(f"[ml-join] provenance row written for {args.run_id}", flush=True)
        print(
            f"[ml-join] done run_id={args.run_id} elapsed_s={time.time() - started_ts:.1f}",
            flush=True,
        )
        return summary
    finally:
        spark.stop()


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Seismic Pulse shared delayed-label join (bounded Spark job)."
    )
    parser.add_argument("--run-id", default="ml-delayed-label-join-a")
    parser.add_argument("--output-base", default=DEFAULT_OUTPUT_BASE)
    parser.add_argument(
        "--catalog", default=str(_REPO_ROOT / "course-assets-v1" / "data" / "catalog_feed.csv")
    )
    parser.add_argument(
        "--stations", default=str(_REPO_ROOT / "course-assets-v1" / "data" / "stations.csv")
    )
    parser.add_argument("--uc3-runs", default=DEFAULT_UC3_RUNS)
    parser.add_argument("--uc4-runs", default=DEFAULT_UC4_RUNS)
    parser.add_argument("--as-of", default=None, help="ISO time limiting label availability")
    parser.add_argument("--summary-out", default=None)
    parser.add_argument("--no-provenance", action="store_true")
    parser.add_argument("--code-commit", default=None)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--packages", default=None)
    parser.add_argument("--spark-packages-version", default=None)
    parser.add_argument("--log-level", default="WARN")
    return parser


def main(argv: list[str] | None = None) -> None:
    run(build_arg_parser().parse_args(argv))


if __name__ == "__main__":
    main()
