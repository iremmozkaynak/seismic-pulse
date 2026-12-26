"""Copy a byte-identical Kafka topic slice (preserving partition, key, value, timestamp).

Usage:
  python copy_kafka_slice.py SRC_TOPIC DST_TOPIC START_JSON END_JSON

START_JSON / END_JSON are {"topic": {"partition": offset}} maps (end exclusive),
as written by uc4_offsets_util.py end.
"""
import json
import sys
import time
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition


def main() -> int:
    src_topic, dst_topic, start_path, end_path = sys.argv[1:5]
    starts_doc = json.load(open(start_path, encoding="utf-8"))
    ends_doc = json.load(open(end_path, encoding="utf-8"))
    starts = starts_doc.get(src_topic, starts_doc)
    ends = ends_doc.get(src_topic, ends_doc)
    partitions = sorted(int(p) for p in starts)
    print(f"copy {src_topic} -> {dst_topic} partitions={len(partitions)}", flush=True)

    consumer = Consumer(
        {
            "bootstrap.servers": "localhost:9092",
            "group.id": f"sp-copy-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "fetch.min.bytes": 1,
            "fetch.wait.max.ms": 20,
            "max.partition.fetch.bytes": 10485760,
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": "localhost:9092",
            "linger.ms": 5,
            "batch.size": 1048576,
            "queue.buffering.max.messages": 2000000,
            "queue.buffering.max.kbytes": 1048576,
        }
    )
    errors = []

    def delivery(err, msg):
        if err is not None:
            errors.append(str(err))

    total = 0
    t0 = time.time()
    try:
        for p in partitions:
            lo, hi = int(starts[str(p)]), int(ends[str(p)])
            if hi <= lo:
                print(f"partition {p}: empty [{lo},{hi})", flush=True)
                continue
            consumer.assign([TopicPartition(src_topic, p, lo)])
            remaining = hi - lo
            copied = 0
            while remaining > 0:
                msgs = consumer.consume(num_messages=min(5000, remaining), timeout=1.0)
                if not msgs:
                    continue
                for m in msgs:
                    if m.error():
                        raise RuntimeError(f"consume error: {m.error()}")
                    if m.offset() >= hi:
                        remaining = 0
                        break
                    ts_type, ts = m.timestamp()
                    kwargs = dict(
                        topic=dst_topic,
                        partition=p,
                        key=m.key(),
                        value=m.value(),
                        on_delivery=delivery,
                    )
                    if ts_type != 0 and ts is not None and ts >= 0:
                        kwargs["timestamp"] = int(ts)
                    producer.produce(**kwargs)
                    copied += 1
                    total += 1
                    remaining -= 1
                producer.poll(0)
                if len(errors) > 0:
                    raise RuntimeError(f"produce errors: {errors[:3]}")
            producer.flush(120)
            print(
                f"partition {p}: copied {copied} records [{lo},{hi}) elapsed={time.time()-t0:.1f}s",
                flush=True,
            )
            if errors:
                raise RuntimeError(f"produce errors after flush: {errors[:3]}")
    finally:
        consumer.close()
        producer.flush(60)
    print(
        f"DONE copied={total} errors={len(errors)} elapsed={time.time()-t0:.1f}s",
        flush=True,
    )
    return 0 if not errors else 1


if __name__ == "__main__":
    sys.exit(main())
