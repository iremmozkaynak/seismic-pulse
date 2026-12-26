"""Light UC4 facts for the report: signed bias, big events, latency spread, lead time.

Reads only the catalog events whose origin can match the window's candidates and
re-implements the scorer's matching; memory-light and fast for one run.

Usage:
  .venv/bin/python uc4_extra_facts.py EXPORT_DIR RUN_ID OUT_JSON START_ISO END_ISO
"""
import csv
import glob
import json
import math
import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path.home() / "seismic-pulse"
sys.path.insert(0, str(ROOT / "course-assets-v1/seismohelpers/python"))
from seismohelpers import distance_km  # noqa: E402

DAY = 86_400_000
S_WAVE_KMS = 3.5
STATE_RANK = {"PRELIMINARY": 0, "CONFIRMED": 1, "PENDING_VALIDATION": 2, "UNMATCHED": 3,
              "MATCHED": 4, "REVISED": 5, "DISCARDED": 6}
PART_KEYS = {"rule_version", "dt", "model_name", "model_version"}


def ms(s):
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def parts(path):
    out = {}
    for seg in str(path).replace("\\", "/").split("/"):
        if "=" in seg:
            k, v = seg.split("=", 1)
            if k in PART_KEYS:
                out[k] = v
    return out


def load(export, table, run_id):
    rows = []
    for f in glob.glob(str(Path(export) / "**" / table / "**" / "*.avro"), recursive=True):
        import fastavro
        with open(f, "rb") as fh:
            for r in fastavro.reader(fh):
                if str(r.get("run_id")) == run_id:
                    rows.append({**parts(f), **r})
    for f in glob.glob(str(Path(export) / "**" / table / "**" / "*.parquet"), recursive=True):
        import pyarrow.parquet as pq
        for r in pq.read_table(f).to_pylist():
            if str(r.get("run_id")) == run_id:
                rows.append({**parts(f), **r})
    return rows


def main():
    export, run_id, out_json, start_iso, end_iso = sys.argv[1:6]
    t0, t1 = ms(start_iso), ms(end_iso)
    assets = ROOT / "course-assets-v1/data"
    sta = {r["seed_id"]: (float(r["lat"]), float(r["lon"])) for r in csv.DictReader(open(assets / "stations.csv"))}
    cities = list(csv.DictReader(open(assets / "cities.csv")))

    cand_rows = [r for r in load(export, "candidates_avro", run_id)
                 if t0 <= r["first_trigger_event_ms"] < t1]
    final = {}
    for r in cand_rows:
        rank = (STATE_RANK.get(r["state"], -1), r.get("catalog_version") or 0)
        k = r["candidate_id"]
        if k not in final or rank > final[k][0]:
            final[k] = (rank, r)
    cands = {k: v[1] for k, v in final.items()}

    # catalog rows restricted to event ids whose origin can pair with the window
    lo, hi = t0 - 60_000, t1
    ids = set()
    with open(assets / "catalog_feed.csv") as fh:
        for r in csv.DictReader(fh):
            if r["is_slot_tick"] == "true":
                continue
            o = ms(r["origin_time"])
            if lo <= o <= hi:
                ids.add(r["event_id"])
    versions = {}
    catalog = {}
    with open(assets / "catalog_feed.csv") as fh:
        for r in csv.DictReader(fh):
            if r["is_slot_tick"] == "true" or r["event_id"] not in ids:
                continue
            k = r["event_id"]
            versions[(k, int(r["version"]))] = ms(r["available_at"])
            v = int(r["version"])
            if k not in catalog or v >= catalog[k]["version"]:
                catalog[k] = {"event_id": k, "version": v, "available_ms": ms(r["available_at"]),
                              "origin_ms": ms(r["origin_time"]), "lat": float(r["lat"]),
                              "lon": float(r["lon"]), "depth_km": float(r["depth_km"]),
                              "magnitude": float(r["magnitude"])}

    # greedy one-to-one matching (same rule as scorer.official_matches)
    pairs = []
    evs = sorted(catalog.values(), key=lambda e: e["origin_ms"])
    for c in cands.values():
        if c["state"] == "DISCARDED" or not c.get("stations"):
            continue
        s = sta.get(c["stations"][0])
        if not s:
            continue
        t = c["first_trigger_event_ms"]
        for e in evs:
            if e["origin_ms"] > t:
                break
            dt = t - e["origin_ms"]
            if dt <= 30_000:
                d = distance_km(s[0], s[1], e["lat"], e["lon"])
                if d <= 150:
                    pairs.append((dt / 30_000 + d / 150, e["event_id"], c["candidate_id"]))
    pairs.sort()
    ue, uc, matches = set(), set(), {}
    for sc, e, c in pairs:
        if e not in ue and c not in uc:
            ue.add(e)
            uc.add(c)
            matches[c] = e

    rows = [r for r in load(export, "predictions_avro", run_id)
            if r.get("model_name") == "eew_magnitude" and t0 <= r["event_ms"] < t1]
    model_versions = sorted({str(r.get("model_version", "v1")) for r in rows})
    out = {"run_id": run_id, "window": [start_iso, end_iso], "model_versions": model_versions,
           "prediction_rows": len(rows),
           "alerted_rows": sum(1 for r in rows if r.get("alerted")),
           "final_candidates": len(cands),
           "final_states": {s: sum(1 for c in cands.values() if c["state"] == s) for s in sorted({c["state"] for c in cands.values()})},
           "matched_candidates": len(matches),
           "discarded_predictions": sum(1 for r in rows if cands.get(r["entity_id"], {}).get("state") == "DISCARDED")}
    err, signed = [], []
    for r in rows:
        e = matches.get(r["entity_id"])
        if e:
            err.append(abs(r["prediction"] - catalog[e]["magnitude"]))
            signed.append(r["prediction"] - catalog[e]["magnitude"])
    hits, fa = set(), 0
    for r in rows:
        e = matches.get(r["entity_id"])
        if r.get("alerted"):
            if e and catalog[e]["magnitude"] >= 4.0 and cands.get(r["entity_id"], {}).get("state") != "DISCARDED":
                hits.add(e)
            else:
                fa += 1
    big = [e for e in catalog.values() if t0 <= e["origin_ms"] < t1 and e["magnitude"] >= 4.0
           and distance_km(35.770, -117.599, e["lat"], e["lon"]) <= 100]
    out.update({
        "matched_predictions": len(err),
        "mae_matched": round(statistics.fmean(err), 6) if err else None,
        "signed_bias_mean": round(statistics.fmean(signed), 6) if signed else None,
        "signed_bias_median": round(statistics.median(signed), 6) if signed else None,
        "hits": len(hits), "misses": sum(1 for e in big if e["event_id"] not in hits),
        "big_events_ge4": len(big), "false_alarms": fa,
    })

    def pcts(xs):
        xs = sorted(xs)
        if not xs:
            return {"n": 0}
        def pct(q):
            k = (len(xs) - 1) * q
            a, b = math.floor(k), math.ceil(k)
            return xs[a] + (xs[b] - xs[a]) * (k - a)
        return {"n": len(xs), "min": xs[0], "median": pct(0.5), "p90": pct(0.9), "p95": pct(0.95),
                "p99": pct(0.99), "max": xs[-1], "mean": round(statistics.fmean(xs), 2)}
    sc = [r["emitted_wall_ms"] - r["ready_wall_ms"] for r in rows if r.get("ready_wall_ms") is not None]
    e2e = [r["emitted_wall_ms"] - r["third_chunk_arrival_wall_ms"] for r in rows
           if r.get("third_chunk_arrival_wall_ms") is not None]
    out["latency_ms"] = {"scoring": pcts(sc), "end_to_end": pcts(e2e)}

    # matched large events and alerted examples
    by_cid = {}
    for r in rows:
        by_cid.setdefault(r["entity_id"], r)
    large = []
    for cid, e in matches.items():
        if catalog[e]["magnitude"] >= 4.0 and cid in by_cid:
            r = by_cid[cid]
            large.append({"event_id": e, "magnitude": catalog[e]["magnitude"],
                          "origin": datetime.fromtimestamp(catalog[e]["origin_ms"] / 1000, tz=timezone.utc).isoformat(),
                          "candidate_id": cid, "prediction": round(r["prediction"], 4),
                          "signed_error": round(r["prediction"] - catalog[e]["magnitude"], 4),
                          "alerted": bool(r.get("alerted")),
                          "max_log_pd": None if r.get("max_log_pd") is None else round(r["max_log_pd"], 4)})
    large.sort(key=lambda x: -x["magnitude"])
    out["large_matched"] = large
    errs = [x["signed_error"] for x in large]
    out["large_signed_bias_mean"] = round(statistics.fmean(errs), 4) if errs else None
    out["underestimated_large"] = sum(1 for x in errs if x < 0)
    out["alerted_examples"] = sorted(
        [{"candidate_id": r["entity_id"], "prediction": round(r["prediction"], 4), "alerted": bool(r.get("alerted")),
          "catalog_event_id": matches.get(r["entity_id"]),
          "catalog_magnitude": catalog[matches[r["entity_id"]]]["magnitude"] if matches.get(r["entity_id"]) else None}
         for r in rows if r.get("alerted")], key=lambda x: -x["prediction"])[:12]
    top = sorted(rows, key=lambda r: -r["prediction"])[:10]
    out["top_predictions"] = [
        {"candidate_id": r["entity_id"], "prediction": round(r["prediction"], 4), "alerted": bool(r.get("alerted")),
         "catalog_event_id": matches.get(r["entity_id"]),
         "catalog_magnitude": catalog[matches[r["entity_id"]]]["magnitude"] if matches.get(r["entity_id"]) else None}
        for r in top]

    # provenance + lead time (same formula as the scorer, only for speed 1)
    prun = load(export, "experiment_runs", run_id)
    prov = prun[0] if prun else {}
    out["replay_speed"] = prov.get("replay_speed")
    out["replay_offset_ms"] = prov.get("replay_offset_ms")
    out["start_time"] = str(prov.get("start_time"))
    out["end_time"] = str(prov.get("end_time"))
    out["code_commit"] = prov.get("code_commit")
    out["rule_version"] = prov.get("rule_version")
    out["model_versions_prov"] = str(prov.get("model_versions"))
    offset = prov.get("replay_offset_ms")
    if offset is not None and str(prov.get("replay_speed")) in ("1", "1.0"):
        lead = {}
        for r in rows:
            e = matches.get(r["entity_id"])
            if not (r.get("alerted") and e and catalog[e]["magnitude"] >= 6.0):
                continue
            ev = catalog[e]
            alert_event = r["emitted_wall_ms"] - offset
            per_city = {}
            for c in cities:
                d = math.hypot(distance_km(ev["lat"], ev["lon"], float(c["lat"]), float(c["lon"])), ev["depth_km"])
                s_arr = ev["origin_ms"] + d / S_WAVE_KMS * 1000
                per_city[c["city"]] = round((s_arr - alert_event) / 1000, 2)
            lead[f"M{ev['magnitude']} {e}"] = {
                "alert_event_ms": alert_event, "origin_ms": ev["origin_ms"],
                "prediction": round(r["prediction"], 4), "lead_time_s": per_city,
                "blind_zone": [c for c, v in per_city.items() if v < 0],
            }
        out["lead_time"] = lead

    Path(out_json).write_text(json.dumps(out, indent=1, default=str), encoding="utf-8")
    print(json.dumps(out, indent=1, default=str))


if __name__ == "__main__":
    main()
