"""UC3 bounded training job: point-in-time training set + Spark MLlib model.

Steps
-----
1. Replay the catalog feed up to the end of the training period (2018-01-01)
   through :class:`Uc3Engine` and derive the static climatology block (weekly
   M >= 1.5 average and daily M >= 3 rate per cell) from the latest-version map.
2. Replay the feed again with that climatology and generate one point-in-time
   feature row for every cell and every 6-hour slot from 2000-01-01 to
   2020-01-01 (features use only versions with ``available_at <= slot``).
   Labels ``1 if M >= 3 in (t, t+7d]`` are computed from the final catalog and
   marked MATURE only when ``t + 14d <= feed_end`` (PENDING_LABEL otherwise).
   Rows are split by time: train 2000-2017, validation 2018, test 2019.
3. Write the shared ``training_sets`` table (Parquet, partitioned by
   ``model_name``, ``feature_version``, ``split``) through Spark.
4. Fit a logistic regression on the training split with Spark MLlib
   (features standardized inside the job, coefficients folded back to raw
   feature scale) and write the model JSON (``configs/models`` + HDFS),
   the ``model_registry`` row and an ``experiment_runs`` provenance row.
"""
from __future__ import annotations

import argparse
import bisect
import csv
import json
import math
import os
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_SRC_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _SRC_DIR.parent
for _path in (str(_SRC_DIR), str(_REPO_ROOT / "course-assets-v1" / "seismohelpers" / "python")):
    if _path not in sys.path:
        sys.path.insert(0, _path)

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from seismic_pulse.core.uc3_profiles import (  # noqa: E402
    FEATURE_NAMES,
    LABEL_HORIZON_MS,
    LABEL_MATURITY_MS,
    M3_THRESHOLD,
    Uc3Engine,
    cell_id,
    compute_climatology,
    iter_catalog_csv,
    load_regions,
    to_epoch_ms,
)
from seismic_pulse.ml.features import uc3_feature_map  # noqa: E402
from seismic_pulse.ml.model import save_model, score_rows, validate_model  # noqa: E402
from seismic_pulse.ml.tables import (  # noqa: E402
    MODEL_REGISTRY_SCHEMA,
    TRAINING_SET_PARTITIONS,
    append_model_registry,
)
from seismic_pulse.provenance import (  # noqa: E402
    append_experiment_run,
    build_experiment_run,
    utc_now,
)

DEFAULT_CATALOG = "course-assets-v1/data/catalog_feed.csv"
DEFAULT_REGIONS = "course-assets-v1/data/regions.geojson"
DEFAULT_OUTPUT_BASE = "hdfs://namenode:8020/seismic"
DEFAULT_MODEL_DIR = "configs/models"
DEFAULT_STAGING = "/tmp/uc3_training_staging"
ROCKSDB_STATE_STORE = (
    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
)

TRAINING_ROW_SCHEMA = pa.schema(
    [
        ("entity_id", pa.string()),
        ("event_ms", pa.int64()),
        ("slot_start", pa.timestamp("ms")),
        ("n_1d", pa.int32()),
        ("n_7d", pa.int32()),
        ("n_30d", pa.int32()),
        ("n_m3_30d", pa.int32()),
        ("max_mag_7d", pa.float64()),
        ("hours_since_m3", pa.float64()),
        ("rate_ratio_7d", pa.float64()),
        ("fault_km", pa.float64()),
        ("label", pa.int32()),
        ("label_status", pa.string()),
        ("label_cutoff_ms", pa.int64()),
    ]
)


# --------------------------------------------------------------------- helpers
def final_m3_by_cell(catalog_path: str | Path, valid_cells: set[str]):
    """Final latest-version M>=3 origin times per cell (for 7-day labels)."""
    final: dict[str, tuple[int, int, float, float, float]] = {}
    feed_end_ms = 0
    with open(catalog_path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            available = to_epoch_ms(row["available_at"])
            if available > feed_end_ms:
                feed_end_ms = available
            if row["is_slot_tick"] == "true":
                continue
            eid = row["event_id"]
            version = int(row["version"])
            current = final.get(eid)
            if current is not None and version <= current[0]:
                continue
            final[eid] = (
                version,
                to_epoch_ms(row["origin_time"]),
                float(row["lat"]),
                float(row["lon"]),
                float(row["magnitude"]),
            )
    by_cell: dict[str, list[int]] = {cell: [] for cell in valid_cells}
    for version, origin, lat, lon, mag in final.values():
        if mag < M3_THRESHOLD:
            continue
        cell = cell_id(lat, lon)
        if cell in by_cell:
            by_cell[cell].append(origin)
    for origins in by_cell.values():
        origins.sort()
    return by_cell, feed_end_ms, len(final)


def label_for_slot(m3_by_cell: dict[str, list[int]], cell: str, slot_ms: int) -> int:
    origins = m3_by_cell[cell]
    lo = bisect.bisect_right(origins, slot_ms)
    hi = bisect.bisect_right(origins, slot_ms + LABEL_HORIZON_MS)
    return 1 if hi > lo else 0


def split_for_slot(slot_ms: int, args: argparse.Namespace) -> str | None:
    if args.train_start <= slot_ms < args.train_end:
        return "train"
    if args.validation_start <= slot_ms < args.validation_end:
        return "validation"
    if args.test_start <= slot_ms < args.test_end:
        return "test"
    return None


def _ms_to_dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).replace(tzinfo=None)


class StagingWriter:
    """Buffered Parquet writer per split for the shared training_sets table."""

    def __init__(self, root: Path, model_name: str, feature_version: str, flush_rows: int = 20000):
        self.root = root
        self.model_name = model_name
        self.feature_version = feature_version
        self.flush_rows = flush_rows
        self.buffers: dict[str, list[dict[str, Any]]] = {}
        self.writers: dict[str, pq.ParquetWriter] = {}
        self.rows: dict[str, int] = {}
        self.paths: dict[str, Path] = {}

    def path_for(self, split: str) -> Path:
        return (
            self.root
            / f"model_name={self.model_name}"
            / f"feature_version={self.feature_version}"
            / f"split={split}"
            / "part-000.parquet"
        )

    def add(self, split: str, rows: list[dict[str, Any]]) -> None:
        buffer = self.buffers.setdefault(split, [])
        buffer.extend(rows)
        self.rows[split] = self.rows.get(split, 0) + len(rows)
        if len(buffer) >= self.flush_rows:
            self.flush(split)

    def flush(self, split: str) -> None:
        buffer = self.buffers.get(split) or []
        if not buffer:
            return
        writer = self.writers.get(split)
        if writer is None:
            path = self.path_for(split)
            path.parent.mkdir(parents=True, exist_ok=True)
            self.paths[split] = path
            writer = pq.ParquetWriter(path, TRAINING_ROW_SCHEMA, compression="snappy")
            self.writers[split] = writer
        columns = {name: [] for name in TRAINING_ROW_SCHEMA.names}
        for row in buffer:
            for name in columns:
                columns[name].append(row[name])
        table = pa.Table.from_pydict(columns, schema=TRAINING_ROW_SCHEMA)
        writer.write_table(table)
        self.buffers[split] = []

    def close(self) -> None:
        for split in list(self.buffers):
            self.flush(split)
        for writer in self.writers.values():
            writer.close()
        self.writers.clear()


# ----------------------------------------------------------------------- spark
def _python_path_for_workers() -> str:
    parts = [str(_SRC_DIR)]
    existing = os.environ.get("PYTHONPATH")
    if existing:
        parts.append(existing)
    return os.pathsep.join(parts)


def build_spark(args: argparse.Namespace):
    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    builder = (
        SparkSession.builder.appName(f"seismic-pulse-uc3-train-{args.run_id}")
        .master(args.master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.parquet.outputTimestampType", "INT96")
        .config("spark.sql.streaming.stateStore.providerClass", ROCKSDB_STATE_STORE)
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.executorEnv.PYTHONPATH", _python_path_for_workers())
    )
    if args.driver_memory:
        builder = builder.config("spark.driver.memory", args.driver_memory)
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


def copy_local_to_hdfs(spark, local_path: str | Path, destination: str) -> None:
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(conf)
    dst = jvm.org.apache.hadoop.fs.Path(destination)
    fs.mkdirs(dst.getParent())
    # copyFromLocalFile(srcCrc, deleteSource, src, dst): deleteSource must be
    # False so the repo copy (configs/models/...) survives the HDFS upload.
    fs.copyFromLocalFile(
        False, False, jvm.org.apache.hadoop.fs.Path(str(local_path)), dst
    )


# --------------------------------------------------------------------- metrics
def _sigmoid_array(values):
    import numpy as np

    out = np.empty_like(values, dtype="float64")
    pos = values >= 0
    out[pos] = 1.0 / (1.0 + np.exp(-values[pos]))
    exp_v = np.exp(values[~pos])
    out[~pos] = exp_v / (1.0 + exp_v)
    return out


def evaluate_split(
    spark,
    split_path: str,
    model: dict[str, Any],
    climatology_cells: dict[str, dict[str, float]],
) -> dict[str, Any]:
    import numpy as np

    features = list(FEATURE_NAMES)
    df = spark.read.parquet(split_path)
    from pyspark.sql import functions as F

    for column in features:
        df = df.withColumn(column, F.col(column).cast("double"))
    df = df.filter(F.col("label_status") == F.lit("MATURE"))
    pdf = df.select("entity_id", "event_ms", "label", *features).toPandas()
    if pdf.empty:
        return {"rows": 0}
    matrix = np.column_stack([pdf[c].to_numpy(dtype="float64") for c in features])
    y = pdf["label"].to_numpy(dtype="float64")
    rows = pdf.to_dict("records")
    preds = np.asarray(score_rows(model, rows), dtype="float64")
    baseline = np.asarray(
        [
            1.0 - math.exp(-7.0 * climatology_cells[str(cell)]["lambda_daily"])
            for cell in pdf["entity_id"].tolist()
        ],
        dtype="float64",
    )
    brier = float(np.mean((preds - y) ** 2))
    baseline_brier = float(np.mean((baseline - y) ** 2))
    result = {
        "rows": int(len(pdf)),
        "positives": int(y.sum()),
        "brier": brier,
        "brier_base_rate": baseline_brier,
        "brier_skill": (1.0 - brier / baseline_brier) if baseline_brier > 0 else None,
        "mean_forecast": float(preds.mean()),
        "mean_baseline": float(baseline.mean()),
    }
    bins = []
    for i in range(10):
        mask = np.minimum(9, (preds * 10).astype(int)) == i
        count = int(mask.sum())
        bins.append(
            {
                "bin": f"{i / 10:.1f}-{(i + 1) / 10:.1f}",
                "n": count,
                "mean_forecast": float(preds[mask].mean()) if count else None,
                "observed": float(y[mask].mean()) if count else None,
            }
        )
    result["calibration"] = bins
    return result


# ------------------------------------------------------------------------- run
def run(args: argparse.Namespace) -> None:
    started_wall = utc_now()
    started_ts = time.time()
    regions = load_regions(args.regions)
    cells = list(regions)
    valid_cells = set(cells)

    train_start = to_epoch_ms(args.train_start)
    train_end = to_epoch_ms(args.train_end)
    validation_start = to_epoch_ms(args.validation_start)
    validation_end = to_epoch_ms(args.validation_end)
    test_start = to_epoch_ms(args.test_start)
    test_end = to_epoch_ms(args.test_end)
    baseline_start = to_epoch_ms(args.baseline_start)
    baseline_end = to_epoch_ms(args.baseline_end)
    replay_end = to_epoch_ms(args.replay_end)
    args.train_start, args.train_end = train_start, train_end
    args.validation_start, args.validation_end = validation_start, validation_end
    args.test_start, args.test_end = test_start, test_end

    print(
        "[uc3-train] "
        + json.dumps(
            {
                "run_id": args.run_id,
                "catalog": args.catalog,
                "train": [args.train_start, args.train_end],
                "validation": [args.validation_start, args.validation_end],
                "test": [args.test_start, args.test_end],
                "baseline": [args.baseline_start, args.baseline_end],
                "output_base": args.output_base,
            }
        ),
        flush=True,
    )

    # 1. climatology from the latest-version map at the end of training period
    t0 = time.time()
    engine_climo = Uc3Engine(cells, regions)
    for record in iter_catalog_csv(args.catalog, start_ms=baseline_start, end_ms=baseline_end + 1):
        if record["type"] == "publication":
            engine_climo.process_publication(record)
    climatology = compute_climatology(engine_climo, baseline_start, baseline_end)
    print(
        f"[uc3-train] climatology from {len(engine_climo.events)} events in "
        f"{time.time() - t0:.1f}s: m15_total={climatology['m15_total']} "
        f"m3_total={climatology['m3_total']}",
        flush=True,
    )

    # 2. final-catalog labels and feed end
    final_m3, computed_feed_end, n_final_events = final_m3_by_cell(args.catalog, valid_cells)
    feed_end_ms = max(replay_end, computed_feed_end + 1)
    print(
        f"[uc3-train] final catalog: events={n_final_events} "
        f"feed_end_ms={computed_feed_end} labels use feed_end_ms={feed_end_ms}",
        flush=True,
    )

    # staging
    staging_root = Path(args.staging_dir) / args.run_id
    if staging_root.exists():
        shutil.rmtree(staging_root)
    staging_root.mkdir(parents=True)
    writer = StagingWriter(staging_root, args.model_name, args.feature_version)

    # 3. point-in-time replay and training rows
    t0 = time.time()
    engine = Uc3Engine(cells, regions, climatology["cells"])
    n_slots = 0
    for record in iter_catalog_csv(args.catalog, end_ms=replay_end):
        if record["type"] == "publication":
            engine.process_publication(record)
            continue
        slot_ms = int(record["slot_ms"])
        split = split_for_slot(slot_ms, args)
        if split is None:
            continue
        n_slots += 1
        label_cutoff = slot_ms + LABEL_MATURITY_MS
        mature = label_cutoff <= feed_end_ms
        slot_dt = _ms_to_dt(slot_ms)
        rows: list[dict[str, Any]] = []
        for feature_row in engine.process_slot(slot_ms):
            cell = feature_row["region_cell"]
            label = label_for_slot(final_m3, cell, slot_ms) if mature else None
            rows.append(
                {
                    "entity_id": cell,
                    "event_ms": slot_ms,
                    "slot_start": slot_dt,
                    "n_1d": int(feature_row["n_1d"]),
                    "n_7d": int(feature_row["n_7d"]),
                    "n_30d": int(feature_row["n_30d"]),
                    "n_m3_30d": int(feature_row["n_m3_30d"]),
                    "max_mag_7d": float(feature_row["max_mag_7d"]),
                    "hours_since_m3": float(feature_row["hours_since_m3"]),
                    "rate_ratio_7d": float(feature_row["rate_ratio_7d"]),
                    "fault_km": float(feature_row["fault_km"]),
                    "label": label,
                    "label_status": "MATURE" if mature else "PENDING_LABEL",
                    "label_cutoff_ms": label_cutoff,
                }
            )
        writer.add(split, rows)
        if n_slots % 2000 == 0:
            print(
                f"[uc3-train] slots={n_slots} rows={writer.rows} "
                f"elapsed={time.time() - t0:.1f}s",
                flush=True,
            )
    writer.close()
    print(
        f"[uc3-train] replay done in {time.time() - t0:.1f}s: "
        f"slots={n_slots} rows={writer.rows}",
        flush=True,
    )

    # ------------------------------------------------------------------ spark
    spark = build_spark(args)
    try:
        # write the shared training_sets table
        staging_uri = staging_root.resolve().as_uri()
        staged = spark.read.parquet(staging_uri)
        training_table = f"{args.output_base.rstrip('/')}/ml/training_sets"
        (
            staged.write.mode("overwrite")
            .partitionBy(*TRAINING_SET_PARTITIONS)
            .parquet(training_table)
        )
        print(f"[uc3-train] wrote {training_table}", flush=True)

        from pyspark.ml.classification import LogisticRegression
        from pyspark.ml.feature import VectorAssembler
        from pyspark.sql import functions as F
        from pyspark.sql.types import DoubleType, StringType, StructField, StructType

        features = list(FEATURE_NAMES)
        base = (
            f"{training_table}/model_name={args.model_name}"
            f"/feature_version={args.feature_version}"
        )
        train_path = f"{base}/split=train"
        validation_path = f"{base}/split=validation"
        test_path = f"{base}/split=test"

        train_df = spark.read.parquet(train_path)
        for column in features:
            train_df = train_df.withColumn(column, F.col(column).cast("double"))
        train_df = train_df.withColumn("label", F.col("label").cast("double"))
        train_rows = int(train_df.count())
        stats_row = train_df.select(
            *[F.avg(F.col(c)).alias(c) for c in features],
            *[F.stddev_pop(F.col(c)).alias(f"{c}__std") for c in features],
        ).collect()[0]
        means = {c: float(stats_row[c]) for c in features}
        stds = {
            c: (float(stats_row[f"{c}__std"]) if stats_row[f"{c}__std"] not in (None, 0.0) else 1.0)
            for c in features
        }

        z_cols = [
            ((F.col(c) - F.lit(means[c])) / F.lit(stds[c])).alias(f"z_{c}")
            for c in features
        ]
        assembler = VectorAssembler(
            inputCols=[f"z_{c}" for c in features], outputCol="z_features"
        )
        train_vec = assembler.transform(train_df.select("label", *z_cols))

        t_train = time.time()
        lr = LogisticRegression(
            featuresCol="z_features",
            labelCol="label",
            predictionCol="prediction",
            regParam=float(args.reg_param),
            elasticNetParam=0.0,
            maxIter=int(args.max_iter),
            tol=1e-6,
            standardization=False,
            fitIntercept=True,
        )
        lr_model = lr.fit(train_vec)
        print(
            f"[uc3-train] spark MLlib logistic regression fitted in "
            f"{time.time() - t_train:.1f}s",
            flush=True,
        )
        z_weights = [float(v) for v in lr_model.coefficients.toArray().tolist()]
        z_intercept = float(lr_model.intercept)
        raw_weights = {
            feature: z_weights[i] / stds[feature] for i, feature in enumerate(features)
        }
        raw_intercept = z_intercept - sum(
            z_weights[i] * means[feature] / stds[feature]
            for i, feature in enumerate(features)
        )
        coefficients: dict[str, float] = {"intercept": raw_intercept}
        for feature in features:
            coefficients[feature] = raw_weights[feature]

        now_ms = int(time.time() * 1000)
        model: dict[str, Any] = {
            "model_name": args.model_name,
            "model_version": args.model_version,
            "type": "logistic",
            "feature_version": args.feature_version,
            "features": features,
            "coefficients": coefficients,
            "climatology": climatology,
            "trained_at_ms": now_ms,
            "train_window": {
                "start_ms": train_start,
                "end_ms": train_end,
                "rows": train_rows,
            },
            "standardization": {
                "mean": means,
                "std": {c: stds[c] for c in features},
            },
            "training": {
                "engine": "spark.ml.classification.LogisticRegression",
                "reg_param": float(args.reg_param),
                "max_iter": int(args.max_iter),
                "run_id": args.run_id,
            },
        }
        validate_model(model)

        # metrics: train (Spark aggregate) and validation/test (Python scoring)
        linear_expr = F.lit(raw_intercept)
        for feature in features:
            linear_expr = linear_expr + F.lit(raw_weights[feature]) * F.col(feature)
        prob_expr = F.lit(1.0) / (F.lit(1.0) + F.exp(-linear_expr))
        train_brier = float(
            train_df.select(F.avg((prob_expr - F.col("label")) ** 2)).collect()[0][0]
        )
        validation_metrics = evaluate_split(
            spark, validation_path, model, climatology["cells"]
        )
        test_metrics = evaluate_split(spark, test_path, model, climatology["cells"])
        model["metrics"] = {
            "train": {"rows": train_rows, "brier": train_brier},
            "validation_2018": validation_metrics,
            "test_2019": test_metrics,
        }
        print(
            "[uc3-train] metrics "
            + json.dumps(
                {
                    "train_brier": train_brier,
                    "validation_2018": {
                        k: validation_metrics.get(k)
                        for k in ("rows", "positives", "brier", "brier_base_rate", "brier_skill")
                    },
                    "test_2019": {
                        k: test_metrics.get(k)
                        for k in ("rows", "positives", "brier", "brier_base_rate", "brier_skill")
                    },
                }
            ),
            flush=True,
        )

        # model JSON: repo + HDFS
        model_path = Path(args.model_dir) / f"{args.model_name}_{args.model_version}.json"
        save_model(model, model_path)
        hdfs_model_path = (
            f"{args.output_base.rstrip('/')}/ml/models/{args.model_name}/"
            f"{args.model_version}/model.json"
        )
        if args.output_base.rstrip("/").startswith("hdfs://"):
            copy_local_to_hdfs(spark, model_path, hdfs_model_path)
        print(
            f"[uc3-train] model saved to {model_path} and {hdfs_model_path}",
            flush=True,
        )

        # registry row
        registry_row = {
            "model_name": args.model_name,
            "model_version": args.model_version,
            "type": model["type"],
            "feature_version": args.feature_version,
            "features": features,
            "coefficients": coefficients,
            "model_path": hdfs_model_path,
            "run_id": args.run_id,
            "trained_at_ms": now_ms,
            "train_start_ms": train_start,
            "train_end_ms": train_end,
            "train_rows": train_rows,
            "validation_rows": validation_metrics.get("rows"),
            "train_brier": train_brier,
            "validation_brier": validation_metrics.get("brier"),
            "validation_brier_base_rate": validation_metrics.get("brier_base_rate"),
            "validation_brier_skill": validation_metrics.get("brier_skill"),
            "test_brier": test_metrics.get("brier"),
            "test_brier_base_rate": test_metrics.get("brier_base_rate"),
            "test_brier_skill": test_metrics.get("brier_skill"),
        }
        append_model_registry(spark, args.output_base, registry_row)
        print(f"[uc3-train] registered {args.model_name} {args.model_version}", flush=True)

        # provenance
        run_row = build_experiment_run(
            run_id=args.run_id,
            run_kind="train",
            rule_version="v1",
            feature_version=args.feature_version,
            model_versions=f"{args.model_name}:{args.model_version}",
            source_offsets={
                "catalog_feed": {"start_ms": baseline_start, "end_ms": replay_end},
                "slots": {"first_ms": train_start, "last_end_ms": test_end},
            },
            code_commit=args.code_commit,
            start_time=started_wall,
            end_time=utc_now(),
        )
        append_experiment_run(spark, args.output_base, run_row)
        print(
            f"[uc3-train] done run_id={args.run_id} elapsed={time.time() - started_ts:.1f}s",
            flush=True,
        )
    finally:
        spark.stop()


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Seismic Pulse UC3 training job.")
    parser.add_argument("--run-id", default="uc3-train-v1-a")
    parser.add_argument("--catalog", default=DEFAULT_CATALOG)
    parser.add_argument("--regions", default=DEFAULT_REGIONS)
    parser.add_argument("--output-base", default=DEFAULT_OUTPUT_BASE)
    parser.add_argument("--model-dir", default=DEFAULT_MODEL_DIR)
    parser.add_argument("--model-name", default="forecast_m3_7d")
    parser.add_argument("--model-version", default="v1")
    parser.add_argument("--feature-version", default="uc3_v1")
    parser.add_argument("--baseline-start", default="2000-01-01T00:00:00Z")
    parser.add_argument("--baseline-end", default="2018-01-01T00:00:00Z")
    parser.add_argument("--train-start", default="2000-01-01T00:00:00Z")
    parser.add_argument("--train-end", default="2018-01-01T00:00:00Z")
    parser.add_argument("--validation-start", default="2018-01-01T00:00:00Z")
    parser.add_argument("--validation-end", default="2019-01-01T00:00:00Z")
    parser.add_argument("--test-start", default="2019-01-01T00:00:00Z")
    parser.add_argument("--test-end", default="2020-01-01T00:00:00Z")
    parser.add_argument("--replay-end", default="2020-01-15T00:00:00Z")
    parser.add_argument("--staging-dir", default=DEFAULT_STAGING)
    parser.add_argument("--reg-param", type=float, default=0.0)
    parser.add_argument("--max-iter", type=int, default=100)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--driver-memory", default=None)
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument("--code-commit", default=None)
    parser.add_argument("--log-level", default="WARN")
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_arg_parser().parse_args(argv)
    run(args)


if __name__ == "__main__":
    main()
