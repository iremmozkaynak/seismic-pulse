"""Schemas and writers for the shared ML tables.

All shared tables live under ``{output_base}/ml/``:

``training_sets``
    point-in-time feature rows with labels, partitioned by ``model_name``,
    ``feature_version`` and ``split`` (train/validation/test)
``model_registry``
    one row per trained model version (JSON coefficients + metrics)
``model_labels`` / ``model_evaluations``
    written by the delayed-label join (see :mod:`seismic_pulse.ml.delayed_labels`)
"""
from __future__ import annotations

from typing import Any

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

TRAINING_SET_FEATURE_COLUMNS = [
    "n_1d",
    "n_7d",
    "n_30d",
    "n_m3_30d",
    "max_mag_7d",
    "hours_since_m3",
    "rate_ratio_7d",
    "fault_km",
]

TRAINING_SET_PARTITIONS = ["model_name", "feature_version", "split"]

MODEL_REGISTRY_SCHEMA = StructType(
    [
        StructField("model_name", StringType(), False),
        StructField("model_version", StringType(), False),
        StructField("type", StringType(), True),
        StructField("feature_version", StringType(), True),
        StructField("features", ArrayType(StringType()), True),
        StructField("coefficients", MapType(StringType(), DoubleType()), True),
        StructField("model_path", StringType(), True),
        StructField("run_id", StringType(), True),
        StructField("trained_at_ms", LongType(), True),
        StructField("train_start_ms", LongType(), True),
        StructField("train_end_ms", LongType(), True),
        StructField("train_rows", LongType(), True),
        StructField("validation_rows", LongType(), True),
        StructField("train_brier", DoubleType(), True),
        StructField("validation_brier", DoubleType(), True),
        StructField("validation_brier_base_rate", DoubleType(), True),
        StructField("validation_brier_skill", DoubleType(), True),
        StructField("test_brier", DoubleType(), True),
        StructField("test_brier_base_rate", DoubleType(), True),
        StructField("test_brier_skill", DoubleType(), True),
    ]
)

MODEL_LABEL_SCHEMA = StructType(
    [
        StructField("model_name", StringType(), False),
        StructField("entity_id", StringType(), False),
        StructField("event_ms", LongType(), False),
        StructField("label", IntegerType(), True),
        StructField("label_status", StringType(), True),
        StructField("label_available_ms", LongType(), True),
        StructField("label_source", StringType(), True),
        StructField("label_version", StringType(), True),
    ]
)

# One evaluation row is emitted when the label first arrives
# (evaluation_reason = "label_arrived") and again whenever the label changes
# ("label_changed").
MODEL_EVALUATION_SCHEMA = StructType(
    [
        StructField("model_name", StringType(), False),
        StructField("model_version", StringType(), False),
        StructField("run_id", StringType(), True),
        StructField("entity_id", StringType(), False),
        StructField("event_ms", LongType(), False),
        StructField("prediction", DoubleType(), True),
        StructField("baseline", DoubleType(), True),
        StructField("label", IntegerType(), True),
        StructField("evaluation_reason", StringType(), True),
        StructField("label_available_ms", LongType(), True),
        StructField("previous_label", IntegerType(), True),
        StructField("label_version_before", StringType(), True),
        StructField("label_version_after", StringType(), True),
        StructField("squared_error", DoubleType(), True),
        StructField("baseline_squared_error", DoubleType(), True),
        StructField("evaluated_at_ms", LongType(), True),
    ]
)


def append_model_registry(spark, output_base: str, row: dict[str, Any]) -> None:
    normalized = {field.name: row.get(field.name) for field in MODEL_REGISTRY_SCHEMA.fields}
    frame = spark.createDataFrame([normalized], schema=MODEL_REGISTRY_SCHEMA)
    frame.write.mode("append").parquet(
        f"{output_base.rstrip('/')}/ml/model_registry"
    )
