import json
from collections import Counter
p = "/home/adnan/seismic-pulse/reports/data/uc4_training_exclusions.json"
d = json.load(open(p))
print("excluded_by_reason:", d["excluded_by_reason"])
print("excluded_station_status_counts:", d["excluded_station_status_counts"])
rows = d["excluded_event_details"]
print("sample:", json.dumps(rows[0], default=str)[:500])
print("keys:", list(rows[0].keys()))
mags = [float(r.get("magnitude")) for r in rows if r.get("magnitude") is not None]
print("n", len(rows), "magnitudes:", sorted(mags))
print(">=4:", sum(1 for m in mags if m >= 4), ">=5:", sum(1 for m in mags if m >= 5), ">=6:", sum(1 for m in mags if m >= 6))
for r in rows:
    print(" ", r.get("event_id"), "mag", r.get("magnitude"), "year", r.get("year"), "reason", r.get("reason"), "stations_ok", r.get("n_stations_ok", r.get("stations")), "detail", {k: v for k, v in r.items() if k not in ("event_id", "magnitude", "year", "reason") and not isinstance(v, (list, dict))})
