import glob
from collections import Counter
import pyarrow.parquet as pq

run = "uc1-bounded-dev-day-a"
rows = []
for f in glob.glob("/tmp/uc1_export_day/**/triggers_avro/**/*.parquet", recursive=True):
    rows.extend(pq.read_table(f).to_pylist())
rows = [r for r in rows if r["run_id"] == run]
print("trigger rows:", len(rows), Counter(r["kind"] for r in rows))
on = [r for r in rows if r["kind"] == "TRIGGER_ON"]
off = [r for r in rows if r["kind"] == "TRIGGER_OFF"]
t0, t1 = 1562371200000, 1562457600000
print("ON total", len(on), "distinct ids", len({r["trigger_id"] for r in on}), "in window", sum(1 for r in on if t0 <= r["trigger_event_ms"] < t1))
print("ON outside window:", sum(1 for r in on if not (t0 <= r["trigger_event_ms"] < t1)), "min", min(r["trigger_event_ms"] for r in on), "max", max(r["trigger_event_ms"] for r in on))
print("OFF total", len(off), "distinct ids", len({r["trigger_id"] for r in off}))
# overlap: ON distinct (seed,event) in window
print("ON distinct (seed,event) in window", len({(r["seed_id"], r["trigger_event_ms"]) for r in on if t0 <= r["trigger_event_ms"] < t1}))
print("ON rows with dt partition: ", Counter("dt=2019-07-06" if t0 <= r["trigger_event_ms"] < t1 else "other" for r in on))
print("peaks: max", max(r["peak_ratio"] for r in on))
# per seed counts
print("per seed ON:", Counter(r["seed_id"] for r in on))
