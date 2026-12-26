"""Create fresh dedicated Kafka topics for the exp3/exp4 finite-slice tests."""
import sys
import time

from confluent_kafka.admin import AdminClient, NewTopic

TOPICS = [
    ("seis.waveform.chunks.ft", 12),
    ("seis.catalog.feed.ft", 1),
    ("seis.uc1.triggers.ft", 1),
]

admin = AdminClient({"bootstrap.servers": "localhost:9092"})

# delete existing (dedicated scratch topics only) and wait until gone
md = admin.list_topics(timeout=15)
existing = [name for name, _ in TOPICS if name in md.topics and md.topics[name].error is None]
if existing:
    print("deleting existing:", existing, flush=True)
    futures = admin.delete_topics(existing, operation_timeout=30)
    for t, f in futures.items():
        try:
            f.result(timeout=30)
            print("deleted", t, flush=True)
        except Exception as exc:
            print("delete err", t, exc, flush=True)
    for _ in range(60):
        md = admin.list_topics(timeout=10)
        still = [t for t in existing if t in md.topics and md.topics[t].error is None]
        if not still:
            break
        time.sleep(0.5)
    print("remaining after delete:", still, flush=True)

futures = admin.create_topics(
    [
        NewTopic(name, num_partitions=n, replication_factor=1)
        for name, n in TOPICS
    ]
)
for t, f in futures.items():
    try:
        f.result(timeout=30)
        print("created", t, flush=True)
    except Exception as exc:
        print("create err", t, exc, flush=True)

for _ in range(60):
    md = admin.list_topics(timeout=10)
    ready = all(
        name in md.topics and md.topics[name].error is None and len(md.topics[name].partitions) == n
        for name, n in TOPICS
    )
    if ready:
        break
    time.sleep(0.5)
print("topics ready:", ready, flush=True)
sys.exit(0 if ready else 1)
