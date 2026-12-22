"""Backfill the derived trigger topic from exported trigger Parquet files.

Usage::

    .venv/bin/python scripts/publish_triggers.py \\
        --input /tmp/uc1_export_day/bounded/triggers_avro \\
        --topic seis.uc1.triggers --rule-version v1

The UC1 job normally publishes TRIGGER_ON rows while it runs; this script is
for backfilling a topic from the contract table export (for example after the
table was produced by a run without --trigger-topic).  Triggers are published
ordered by trigger_event_ms, keyed by seed_id.
"""
from __future__ import annotations

import argparse
import glob
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from seismic_pulse.streaming.trigger_publisher import (  # noqa: E402
    DEFAULT_TRIGGER_PARTITIONS,
    DEFAULT_TRIGGER_TOPIC,
    TriggerPublisher,
)


def iter_rows(paths: list[str]):
    import pyarrow.parquet as pq

    for path in paths:
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches():
            yield from batch.to_pylist()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        required=True,
        help="directory or glob with trigger Parquet/Avro files",
    )
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default=DEFAULT_TRIGGER_TOPIC)
    parser.add_argument("--partitions", type=int, default=DEFAULT_TRIGGER_PARTITIONS)
    parser.add_argument("--rule-version", default="v1")
    args = parser.parse_args(argv)

    files = sorted(glob.glob(os.path.join(args.input, "**", "*.parquet"), recursive=True))
    if not files:
        files = sorted(glob.glob(os.path.join(args.input, "**", "*.avro"), recursive=True))
    if not files:
        raise SystemExit(f"No Parquet/Avro files under {args.input}")
    rows = list(iter_rows(files))
    rows.sort(key=lambda r: (int(r["trigger_event_ms"]), str(r["trigger_id"])))
    on_rows = [r for r in rows if r.get("kind") == "TRIGGER_ON"]
    publisher = TriggerPublisher(
        args.bootstrap,
        args.topic,
        args.partitions,
        args.rule_version,
    )
    published = publisher.publish(on_rows)
    print(
        f"published {published} TRIGGER_ON rows (of {len(rows)} trigger rows) "
        f"to {args.topic} from {len(files)} file(s)"
    )


if __name__ == "__main__":
    main()
