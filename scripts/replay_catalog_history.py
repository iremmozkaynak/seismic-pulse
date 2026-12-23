"""Fast catalog replay for the UC3 history topic.

Same record format as the reference ``catalog_producer.py`` (publication and
slot_tick JSON values, Kafka timestamp = available_at) but without heartbeats
(UC3 is driven by explicit slot ticks) so a multi-year backfill of the catalog
feed can be replayed at maximum speed into a dedicated topic.

Usage::

    .venv/bin/python scripts/replay_catalog_history.py \\
        --start 2017-01-01T00:00:00Z --end 2020-01-15T00:00:00Z \\
        --topic seis.catalog.history --partitions 1 --speed max
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PRODUCERS = ROOT / "course-assets-v1" / "producers"
sys.path.insert(0, str(PRODUCERS))
sys.path.insert(0, str(ROOT / "src"))

from replay import Pacer, Sink, add_common_args, iso_ms, log_once  # noqa: E402


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    add_common_args(ap)
    ap.set_defaults(log="/tmp/replay_catalog_history.jsonl")
    ap.add_argument(
        "--assets",
        default=os.path.join(str(ROOT), "course-assets-v1", "data"),
    )
    ap.add_argument("--topic", default="seis.catalog.history")
    ap.add_argument("--partitions", type=int, default=1)
    ap.add_argument(
        "--heartbeats",
        action="store_true",
        help="also emit one heartbeat per event minute (not needed by UC3)",
    )
    args = ap.parse_args(argv)

    t0, t1 = iso_ms(args.start), iso_ms(args.end)
    pacer = Pacer(args)
    sink = Sink(args, args.topic, args.partitions)
    log_once(
        args,
        {
            "producer": "catalog_history",
            "topic": args.topic,
            "partitions": args.partitions,
            "replay_offset_ms": pacer.offset_ms,
            "align_at": iso_ms(args.start),
            "speed": args.speed,
            "start": args.start,
            "end": args.end,
            "heartbeats": bool(args.heartbeats),
        },
    )
    minute = 60_000
    next_hb = t0 - t0 % minute + minute
    n_pub = n_slot = n_hb = 0
    for row in csv.DictReader(
        open(os.path.join(args.assets, "catalog_feed.csv"), encoding="utf-8")
    ):
        t = iso_ms(row["available_at"])
        if not (t0 <= t < t1):
            continue
        if args.heartbeats:
            while next_hb <= t:
                pacer.wait(next_hb)
                sink.heartbeat(next_hb)
                n_hb += 1
                next_hb += minute
        pacer.wait(t)
        if row["is_slot_tick"] == "true":
            sink.send("__slot__", {"type": "slot_tick", "slot_ms": t}, t)
            n_slot += 1
        else:
            sink.send(
                row["event_id"],
                {
                    "type": "publication",
                    "event_id": row["event_id"],
                    "version": int(row["version"]),
                    "available_at_ms": t,
                    "origin_ms": iso_ms(row["origin_time"]),
                    "lat": float(row["lat"]),
                    "lon": float(row["lon"]),
                    "depth_km": float(row["depth_km"]),
                    "magnitude": float(row["magnitude"]),
                    "mag_type": row["mag_type"],
                },
                t,
            )
            n_pub += 1
    if args.heartbeats:
        while next_hb < t1:
            pacer.wait(next_hb)
            sink.heartbeat(next_hb)
            n_hb += 1
            next_hb += minute
    sink.close()
    log_once(
        args,
        {
            "producer": "catalog_history",
            "topic": args.topic,
            "done": True,
            "publications": n_pub,
            "slot_ticks": n_slot,
            "heartbeats": n_hb,
            "messages": sink.n,
        },
    )


if __name__ == "__main__":
    main()
