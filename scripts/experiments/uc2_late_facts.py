import glob, csv
from collections import Counter, defaultdict
from datetime import datetime, timezone
import pyarrow.parquet as pq

rows = []
for f in glob.glob("/tmp/uc2_export_day/**/candidates_avro/**/*.parquet", recursive=True):
    for r in pq.read_table(f).to_pylist():
        if r.get("run_id") == "uc2-bounded-dev-day-a":
            rows.append(r)

by = defaultdict(list)
for r in rows:
    by[r["candidate_id"]].append(r)

RANK = {"PRELIMINARY": 0, "CONFIRMED": 1, "PENDING_VALIDATION": 2, "UNMATCHED": 3, "MATCHED": 4, "REVISED": 5, "DISCARDED": 6}
def final(cid):
    rs = by[cid]
    return max(rs, key=lambda r: (RANK.get(r["state"], -1), r.get("catalog_version") or 0, r.get("revision_seq") or 0))

# catalog index: event -> list of versions with available_at
cat = defaultdict(list)
with open("/home/adnan/seismic-pulse/course-assets-v1/data/catalog_feed.csv") as fh:
    for row in csv.DictReader(fh):
        if row.get("event_id"):
            cat[row["event_id"]].append(row)

def iso_ms(s):
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)

def fmt(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

# Late UNMATCHED -> MATCHED examples
print("=== candidates with UNMATCHED and MATCHED/REVISED")
cnt = 0
for c, rs in by.items():
    states = [r["state"] for r in rs]
    if "UNMATCHED" in states and ("MATCHED" in states or "REVISED" in states):
        cnt += 1
        if cnt <= 6:
            m = [r for r in rs if r["state"] == "MATCHED"]
            u = [r for r in rs if r["state"] == "UNMATCHED"]
            ev = m[0]["catalog_event_id"] if m else None
            ft = rs[0]["first_trigger_event_ms"]
            print("cand", c, "first_trigger", ft, fmt(ft), "states", states)
            print("   unmatched_count", len(u), "matched ev", ev, "ver", m[0]["catalog_version"] if m else None)
            for v in cat.get(ev, []):
                print("   catalog", ev, "v", v["version"], "available_at", v["available_at"], "origin", v["origin_time"], "mag", v["magnitude"], "type", v.get("type"))
print("total UNMATCHED+MATCHED/REVISED candidates:", cnt)

# REVISED examples with version changes
print("=== REVISED examples")
revs = []
for c, rs in by.items():
    if any(r["state"] == "REVISED" for r in rs):
        revs.append((c, rs))
print("candidates with REVISED:", len(revs))
for c, rs in revs[:8]:
    print("cand", c, "states", [r["state"] for r in rs], "catalog", [(r["state"], r["catalog_event_id"], r["catalog_version"]) for r in rs if r["state"] in ("MATCHED", "REVISED", "UNMATCHED")])

# busy hour 03:00-04:00 UTC 2019-07-06
h0, h1 = 1562382000000, 1562385600000
hc = [c for c in by if any(h0 <= r["first_trigger_event_ms"] < h1 for r in by[c])]
fin = {c: final(c) for c in hc}
print("=== busy hour 03:00-04:00 UTC")
print("candidates", len(hc), "final states", dict(Counter(f["state"] for f in fin.values())))
matched = [(c, fin[c]["catalog_event_id"], fin[c]["catalog_version"]) for c in hc if fin[c]["state"] in ("MATCHED", "REVISED")]
evs = [m[1] for m in matched]
print("matched candidates", len(matched), "distinct catalog events", len(set(evs)), "one-to-one?", len(evs) == len(set(evs)))
print("first 8 matched:", matched[:8])
print("candidate ids in busy hour:", sorted(c for c in hc)[:4])
print("events in busy hour (catalog origin in hour):", sum(1 for e, vs in cat.items() for v in vs if v["version"] == vs[-1]["version"] and h0 <= iso_ms(v["origin_time"]) < h1))
