"""Experiment 5 measurements: HDFS bytes, Hive Avro-vs-Parquet query timing,
controlled same-data size comparison, and UC1 parallelism timings.

Run inside WSL after the speed-1 live runs and UC1 exp5 runs (and before exp4
UC3 live FT adds files to the forecast_m3_7d live partition).
"""
from __future__ import annotations

import glob
import json
import os
import re
import statistics
import subprocess
import sys
import time
from pathlib import Path

REPO = Path.home() / "seismic-pulse"
OUT = REPO / "reports" / "data"
OUT.mkdir(parents=True, exist_ok=True)
EXPORT_FEED = "/tmp/uc3_export_feed"
BEELINE = [
    "docker", "exec", "docker-hiveserver2-1", "/opt/hive/bin/beeline",
    "-u", "jdbc:hive2://localhost:10000/default", "-n", "hive",
    "--silent=true", "--outputformat=tsv2", "-e",
]
NOISE = re.compile(
    r"SLF4J|WARN|^$|Connecting|Connected|Driver|Transaction|Beeline|Scan|Closing|Hive|JDBC|_c0|rows selected|No such file"
)


def sh(cmd: list[str], timeout: int = 300) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)


def hdfs_bytes() -> None:
    paths = [
        "/seismic/live/triggers_avro", "/seismic/live/station_health_avro",
        "/seismic/live/candidates_avro", "/seismic/live/predictions_avro",
        "/seismic/live/predictions_avro/model_name=forecast_m3_7d",
        "/seismic/live/predictions_avro/model_name=eew_magnitude",
        "/seismic/bounded/triggers_avro", "/seismic/bounded/station_health_avro",
        "/seismic/bounded/candidates_avro", "/seismic/bounded/predictions_avro",
        "/seismic/bounded/region_profiles_pq", "/seismic/bounded/late_chunks",
        "/seismic/ml/training_sets", "/seismic/ml/models", "/seismic/ml/model_registry",
    ]
    lines = ["# hdfs dfs -du -s output (bytes  bytes  path)", ""]
    for p in paths:
        proc = sh(["docker", "exec", "docker-namenode-1", "hdfs", "dfs", "-du", "-s", p])
        out = (proc.stdout or "").strip()
        err = (proc.stderr or "").strip()
        line = f"{p}\t{out if out else 'ERR ' + err}"
        print(line, flush=True)
        lines.append(line)
    (OUT / "exp5_hdfs_bytes.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def timed_beeline(sql: str) -> tuple[float, str]:
    t0 = time.time()
    proc = sh(BEELINE + [sql], timeout=600)
    elapsed = time.time() - t0
    lines = [ln for ln in proc.stdout.splitlines() if not NOISE.search(ln)]
    return elapsed, "\n".join(lines).strip()


def hive_query_timing() -> None:
    avro_sql = (
        "SELECT COUNT(*) AS n_rows, ROUND(AVG(prediction), 6) AS avg_prediction, "
        "ROUND(SUM(baseline), 4) AS sum_baseline, SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS n_alerts "
        "FROM predictions_avro WHERE model_name='forecast_m3_7d' AND run_id='uc3-live-feed-2019-a' "
        "AND dt >= '2019-07-04' AND dt <= '2019-07-17';"
    )
    pq_sql = (
        "SELECT COUNT(*) AS n_rows, ROUND(AVG(prediction), 6) AS avg_prediction, "
        "ROUND(SUM(baseline), 4) AS sum_baseline, SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS n_alerts "
        "FROM predictions_pq WHERE model_name='forecast_m3_7d' AND run_id='uc3-bounded-feed-2019-a' "
        "AND dt >= '2019-07-04' AND dt <= '2019-07-17';"
    )
    results = {"avro": [], "parquet": [], "runs": {}}
    for label, sql in (("avro", avro_sql), ("parquet", pq_sql)):
        for i in range(3):
            elapsed, text = timed_beeline(sql)
            print(f"[hive timing] {label} run {i+1}: {elapsed:.2f}s -> {text}", flush=True)
            results[label].append(round(elapsed, 3))
            results["runs"].setdefault(label, []).append({"elapsed_s": round(elapsed, 3), "result": text})
    results["median_s"] = {k: round(statistics.median(results[k]), 3) for k in ("avro", "parquet")}
    (OUT / "exp5_hive_query_timing.json").write_text(json.dumps(results, indent=1), encoding="utf-8")


def controlled_same_data_sizes() -> None:
    import fastavro
    import pyarrow as pa
    import pyarrow.parquet as pq

    live_rows, bounded_rows = [], []
    for f in glob.glob(f"{EXPORT_FEED}/live/predictions_avro/**/*.avro", recursive=True):
        with open(f, "rb") as fh:
            for r in fastavro.reader(fh):
                if r.get("run_id") == "uc3-live-feed-2019-a":
                    live_rows.append(r)
    base = f"{EXPORT_FEED}/bounded/predictions_avro/model_name=forecast_m3_7d/model_version=v1"
    for f in glob.glob(base + "/dt=*/*.parquet"):
        tbl = pq.read_table(f)
        d = tbl.to_pydict()
        for i, rid in enumerate(d["run_id"]):
            if rid == "uc3-bounded-feed-2019-a":
                bounded_rows.append({k: d[k][i] for k in d})
    rec = {"live_rows": len(live_rows), "bounded_rows": len(bounded_rows)}
    # exact HDFS bytes of the live forecast partition directory (before exp4 live UC3)
    proc = sh(["docker", "exec", "docker-namenode-1", "hdfs", "dfs", "-du", "-s",
               "/seismic/live/predictions_avro/model_name=forecast_m3_7d"])
    rec["hdfs_live_forecast_avro_du"] = (proc.stdout or "").strip()
    # write the same 24,640 bounded rows as Parquet snappy locally to measure bytes
    cols = ["run_id", "entity_id", "features", "prediction", "baseline", "alerted", "is_warmup",
            "event_ms", "third_chunk_arrival_wall_ms", "ready_wall_ms", "emitted_wall_ms"]
    # normalize rows into pyarrow-friendly form
    norm = []
    for r in bounded_rows:
        feat = r.get("features")
        if isinstance(feat, dict):
            feat = {str(k): float(v) for k, v in feat.items()}
        elif isinstance(feat, list):
            feat = {str(k): float(v) for k, v in feat}
        norm.append({
            "run_id": str(r["run_id"]) if r.get("run_id") is not None else None,
            "entity_id": str(r["entity_id"]) if r.get("entity_id") is not None else None,
            "features": feat,
            "prediction": float(r["prediction"]) if r.get("prediction") is not None else None,
            "baseline": float(r["baseline"]) if r.get("baseline") is not None else None,
            "alerted": bool(r["alerted"]) if r.get("alerted") is not None else None,
            "is_warmup": bool(r["is_warmup"]) if r.get("is_warmup") is not None else None,
            "event_ms": int(r["event_ms"]) if r.get("event_ms") is not None else None,
            "third_chunk_arrival_wall_ms": int(r["third_chunk_arrival_wall_ms"]) if r.get("third_chunk_arrival_wall_ms") is not None else None,
            "ready_wall_ms": int(r["ready_wall_ms"]) if r.get("ready_wall_ms") is not None else None,
            "emitted_wall_ms": int(r["emitted_wall_ms"]) if r.get("emitted_wall_ms") is not None else None,
        })
    out_pq = "/tmp/exp5_feed_same_rows.parquet"
    if norm:
        pq.write_table(pa.Table.from_pylist(norm), out_pq, compression="snappy")
        rec["same_rows_parquet_snappy_bytes"] = os.path.getsize(out_pq)
    # Avro deflate size of the same rows
    out_avro = "/tmp/exp5_feed_same_rows.avro"
    if norm:
        schema = {
            "type": "record", "name": "prediction", "fields": [
                {"name": "run_id", "type": ["null", "string"]},
                {"name": "entity_id", "type": ["null", "string"]},
                {"name": "features", "type": ["null", {"type": "map", "values": "double"}]},
                {"name": "prediction", "type": ["null", "double"]},
                {"name": "baseline", "type": ["null", "double"]},
                {"name": "alerted", "type": ["null", "boolean"]},
                {"name": "is_warmup", "type": ["null", "boolean"]},
                {"name": "event_ms", "type": ["null", "long"]},
                {"name": "third_chunk_arrival_wall_ms", "type": ["null", "long"]},
                {"name": "ready_wall_ms", "type": ["null", "long"]},
                {"name": "emitted_wall_ms", "type": ["null", "long"]},
            ],
        }
        with open(out_avro, "wb") as fh:
            fastavro.writer(fh, schema, norm, codec="deflate")
        rec["same_rows_avro_deflate_bytes"] = os.path.getsize(out_avro)
    # HDFS bytes of bounded predictions table (all runs) for reference
    proc = sh(["docker", "exec", "docker-namenode-1", "hdfs", "dfs", "-du", "-s",
               "/seismic/bounded/predictions_avro"])
    rec["hdfs_bounded_predictions_pq_du"] = (proc.stdout or "").strip()
    print(json.dumps(rec, indent=1), flush=True)
    (OUT / "exp5_same_data_sizes.json").write_text(json.dumps(rec, indent=1), encoding="utf-8")


def parallelism_summary() -> None:
    import re
    rec = {}
    for p in (1, 2, 4):
        run_id = f"uc1-exp5-par{p}"
        tpath = Path(f"/tmp/{run_id}.time")
        lpath = Path(f"/tmp/{run_id}.log")
        entry = {}
        if tpath.exists():
            txt = tpath.read_text()
            m = re.search(r"wall_s=([0-9.]+)", txt)
            if m:
                entry["wall_s"] = float(m.group(1))
        if lpath.exists():
            txt = lpath.read_text(errors="replace")
            m = re.search(r"uc1-job\] finished run_id=\S+ elapsed_s=([0-9.]+)", txt)
            if m:
                entry["job_elapsed_s"] = float(m.group(1))
            entry["sink_batches"] = len(re.findall(r"\[uc1-sink\]", txt))
            trig = [int(x) for x in re.findall(r"'trigger': ([0-9]+)", txt)]
            health = [int(x) for x in re.findall(r"'station_health': ([0-9]+)", txt)]
            entry["trigger_rows_written"] = sum(trig)
            entry["station_health_rows_written"] = sum(health)
            entry["non_zero_sink_batches"] = len(re.findall(r"\[uc1-sink\] batch=\d+ counts=\{(?!\})", txt))
        rec[str(p)] = entry
    # fallback: parse from logs for finished elapsed
    out = OUT / "exp5_parallelism.json"
    out.write_text(json.dumps(rec, indent=1), encoding="utf-8")
    print(json.dumps(rec, indent=1), flush=True)


def main() -> None:
    stages = sys.argv[1:] or ["bytes", "timing", "sizes"]
    if "bytes" in stages:
        hdfs_bytes()
    if "timing" in stages:
        hive_query_timing()
    if "sizes" in stages:
        controlled_same_data_sizes()
    if "parallel" in stages:
        parallelism_summary()


if __name__ == "__main__":
    main()
