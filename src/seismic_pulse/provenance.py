"""Run provenance: every job appends one row to the contract ``experiment_runs`` table.

The table lives at ``/seismic/bounded/experiment_runs`` (Parquet, no
partitions).  ``run_id`` is the deterministic key that ties every output row
and every number in the report to one execution.
"""
from __future__ import annotations

import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

EXPERIMENT_RUN_COLUMNS = [
    "run_id",
    "track",
    "run_kind",
    "assets_version",
    "code_commit",
    "rule_version",
    "feature_version",
    "model_versions",
    "source_offsets",
    "replay_speed",
    "replay_offset_ms",
    "reorder_lateness_ms",
    "start_time",
    "end_time",
]

EXPERIMENT_RUN_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("track", StringType(), True),
        StructField("run_kind", StringType(), True),
        StructField("assets_version", StringType(), True),
        StructField("code_commit", StringType(), True),
        StructField("rule_version", StringType(), True),
        StructField("feature_version", StringType(), True),
        StructField("model_versions", StringType(), True),
        StructField("source_offsets", StringType(), True),
        StructField("replay_speed", StringType(), True),
        StructField("replay_offset_ms", LongType(), True),
        StructField("reorder_lateness_ms", LongType(), True),
        StructField("start_time", TimestampType(), True),
        StructField("end_time", TimestampType(), True),
    ]
)

REPO_ROOT = Path(__file__).resolve().parents[2]
ASSETS_VERSION_FILE = (
    REPO_ROOT / "course-assets-v1" / "data" / "catalog_feed.VERSION"
)


def utc_now() -> datetime:
    """Naive UTC timestamp (Spark session time zone is set to UTC)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def ms_to_utc(ms: int | None) -> datetime | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).replace(tzinfo=None)


def iso_to_utc(text: str | None) -> datetime | None:
    if text is None:
        return None
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def current_code_commit() -> str:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        text = out.stdout.strip()
        return text or "unknown"
    except Exception:  # pragma: no cover - defensive
        return "unknown"


def assets_version() -> str:
    try:
        return ASSETS_VERSION_FILE.read_text(encoding="utf-8").strip()
    except OSError:
        return "unknown"


def build_experiment_run(
    *,
    run_id: str,
    run_kind: str,
    start_time: datetime | None,
    end_time: datetime | None,
    track: str = "A",
    rule_version: str | None = None,
    feature_version: str | None = None,
    model_versions: str | None = None,
    source_offsets: dict[str, Any] | str | None = None,
    replay_speed: str | None = None,
    replay_offset_ms: int | None = None,
    reorder_lateness_ms: int | None = None,
    code_commit: str | None = None,
    assets: str | None = None,
) -> dict[str, Any]:
    if isinstance(source_offsets, (dict, list)):
        offsets_text = json.dumps(source_offsets, separators=(",", ":"), sort_keys=True)
    else:
        offsets_text = source_offsets
    return {
        "run_id": run_id,
        "track": track,
        "run_kind": run_kind,
        "assets_version": assets or assets_version(),
        "code_commit": code_commit or current_code_commit(),
        "rule_version": rule_version,
        "feature_version": feature_version,
        "model_versions": model_versions,
        "source_offsets": offsets_text,
        "replay_speed": replay_speed,
        "replay_offset_ms": replay_offset_ms,
        "reorder_lateness_ms": reorder_lateness_ms,
        "start_time": start_time,
        "end_time": end_time,
    }


def append_experiment_run(spark, output_base: str, row: dict[str, Any]) -> None:
    """Append one provenance row to ``{output_base}/bounded/experiment_runs``."""
    normalized = {column: row.get(column) for column in EXPERIMENT_RUN_COLUMNS}
    frame = spark.createDataFrame([normalized], schema=EXPERIMENT_RUN_SCHEMA)
    path = f"{output_base.rstrip('/')}/bounded/experiment_runs"
    frame.write.mode("append").parquet(path)
