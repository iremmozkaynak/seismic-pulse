"""Reconcile bounded vs live contract outputs (experiment 1 and experiment 4).

Reads a local export tree produced by ``export_all_contracts.sh``::

    EXPORT_ROOT/
      bounded/{triggers_avro,station_health_avro,late_chunks,candidates_avro,
               predictions_avro,region_profiles_pq,experiment_runs,...}
      live/{triggers_avro,station_health_avro,late_chunks,candidates_avro,
            predictions_avro}

and compares logical rows (ignoring run_id and wall-clock columns) between a
bounded run and a live run over the same canonical input slice.

Usage:
    .venv/bin/python reconcile_contracts.py /tmp/contracts_export \
        [--out reports/data/exp1_reconciliation.json]
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from collections import Counter
from typing import Any, Iterable

import fastavro
import pyarrow.parquet as pq

PARTITION_KEYS = {"rule_version", "dt", "model_name", "model_version"}
WALL_COLUMNS = {
    "run_id",
    "emitted_wall_ms",
    "third_chunk_arrival_wall_ms",
    "ready_wall_ms",
    "ingest_wall_ms",
}


def path_partitions(path: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for seg in path.replace("\\", "/").split("/"):
        if "=" in seg:
            key, value = seg.split("=", 1)
            if key in PARTITION_KEYS:
                out[key] = value
    return out


def read_avro_tree(root: str, run_id: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for path in sorted(glob.glob(os.path.join(root, "**", "*.avro"), recursive=True)):
        parts = path_partitions(os.path.dirname(path))
        with open(path, "rb") as fh:
            for rec in fastavro.reader(fh):
                if str(rec.get("run_id")) != run_id:
                    continue
                row = dict(rec)
                for k, v in parts.items():
                    row.setdefault(k, v)
                rows.append(row)
    return rows


def _normalize(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _normalize(v) for k, v in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [_normalize(v) for v in value]
    if isinstance(value, float):
        # tolerate float formatting round-trips across Avro/Parquet
        return round(value, 12)
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    return value


def read_parquet_tree(root: str, run_id: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for path in sorted(glob.glob(os.path.join(root, "**", "*.parquet"), recursive=True)):
        parts = path_partitions(os.path.dirname(path))
        table = pq.read_table(path)
        data = table.to_pydict()
        n = len(next(iter(data.values()))) if data else 0
        for i in range(n):
            row = {k: data[k][i] for k in data}
            if str(row.get("run_id")) != run_id:
                continue
            for k, v in parts.items():
                row.setdefault(k, v)
            rows.append(row)
    return rows


def _hashable(value: Any) -> Any:
    """Normalise a key field; lists/dicts (e.g. ``stations``) become canonical JSON."""
    norm = _normalize(value)
    if isinstance(norm, (list, dict)):
        return json.dumps(norm, sort_keys=True, separators=(",", ":"))
    return norm


def logical_key(row: dict[str, Any], key_fields: Iterable[str]) -> tuple:
    return tuple(_hashable(row.get(k)) for k in key_fields)


def compare_value(field: str, value: Any) -> Any:
    """Normalise a value column before comparison.

    ``features`` is a map in Avro, which pyarrow reads as a dict, but a Spark map
    written to Parquet is read as a list of ``[key, value]`` pairs; both are
    converted to the same canonical dict here.
    """
    if field == "features":
        if isinstance(value, dict):
            return {str(k): _normalize(v) for k, v in sorted(value.items())}
        if isinstance(value, (list, tuple)):
            pairs = []
            for item in value:
                if isinstance(item, (list, tuple)) and len(item) == 2:
                    pairs.append((str(item[0]), item[1]))
                elif isinstance(item, dict) and "key" in item:
                    pairs.append((str(item["key"]), item.get("value")))
            if len(pairs) == len(value):
                return {k: _normalize(v) for k, v in sorted(pairs)}
    return _normalize(value)


def compare_rows(
    bounded: list[dict[str, Any]],
    live: list[dict[str, Any]],
    *,
    key_fields: list[str],
    value_fields: list[str],
) -> dict[str, Any]:
    """Compare rows keyed by key_fields; compare value_fields + full-row multiset."""
    b_by_key: dict[tuple, list[dict]] = {}
    l_by_key: dict[tuple, list[dict]] = {}
    for row in bounded:
        b_by_key.setdefault(logical_key(row, key_fields), []).append(row)
    for row in live:
        l_by_key.setdefault(logical_key(row, key_fields), []).append(row)
    b_keys, l_keys = set(b_by_key), set(l_by_key)
    mismatches: dict[str, int] = {f: 0 for f in value_fields}
    multi_bounded = sum(1 for k in b_keys if len(b_by_key[k]) > 1)
    multi_live = sum(1 for k in l_keys if len(l_by_key[k]) > 1)
    examples: list[dict[str, Any]] = []
    for key in sorted(b_keys & l_keys, key=str):
        brows, lrows = b_by_key[key], l_by_key[key]
        if len(brows) != len(lrows):
            if len(examples) < 5:
                examples.append({"key": list(key), "reason": "count", "bounded_n": len(brows), "live_n": len(lrows)})
            continue
        for brow, lrow in zip(brows, lrows):
            for f in value_fields:
                bv, lv = compare_value(f, brow.get(f)), compare_value(f, lrow.get(f))
                if bv != lv:
                    mismatches[f] += 1
                    if len(examples) < 5:
                        examples.append({"key": list(key), "reason": "value", "field": f, "bounded": bv, "live": lv})
    return {
        "bounded_rows": len(bounded),
        "live_rows": len(live),
        "bounded_distinct_keys": len(b_keys),
        "live_distinct_keys": len(l_keys),
        "logical_keys_equal": b_keys == l_keys,
        "only_bounded": len(b_keys - l_keys),
        "only_live": len(l_keys - b_keys),
        "bounded_rows_per_key_gt1": multi_bounded,
        "live_rows_per_key_gt1": multi_live,
        "field_mismatches": mismatches,
        "examples": examples,
    }


def final_state_counts(rows: list[dict[str, Any]]) -> dict[str, int]:
    rank = {
        "PRELIMINARY": 0, "CONFIRMED": 1, "PENDING_VALIDATION": 2,
        "UNMATCHED": 3, "MATCHED": 4, "REVISED": 5, "DISCARDED": 6,
    }
    best: dict[str, tuple] = {}
    for row in rows:
        cid = str(row.get("candidate_id"))
        score = (rank.get(str(row.get("state")), -1), int(row.get("catalog_version") or 0))
        if cid not in best or score > best[cid][0]:
            best[cid] = (score, str(row.get("state")))
    return dict(sorted(Counter(v[1] for v in best.values()).items()))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("export_root")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()
    root = args.export_root
    bounded = os.path.join(root, "bounded")
    live = os.path.join(root, "live")
    result: dict[str, Any] = {"export_root": root, "comparisons": {}}

    def add(name: str, section: dict[str, Any]) -> None:
        result["comparisons"][name] = section
        print(f"== {name}")
        print(json.dumps(section, indent=1)[:1600])

    # ---------------- UC1 triggers + station health
    b = read_parquet_tree(os.path.join(bounded, "triggers_avro"), "uc1-bounded-m71-slice-a")
    l = read_avro_tree(os.path.join(live, "triggers_avro"), "uc1-live-ft-m71-b")
    sec = compare_rows(
        b, l, key_fields=["trigger_id"],
        value_fields=["kind", "seed_id", "trigger_event_ms", "peak_ratio", "rule_version", "dt"],
    )
    sec["bounded_by_kind"] = dict(sorted(Counter(r["kind"] for r in b).items()))
    sec["live_by_kind"] = dict(sorted(Counter(r["kind"] for r in l).items()))
    sec["live_duplicate_rows"] = len(l) - len({logical_key(r, ["trigger_id"]) for r in l})
    add("uc1_triggers_m71_slice", sec)

    b = read_parquet_tree(os.path.join(bounded, "station_health_avro"), "uc1-bounded-m71-slice-a")
    l = read_avro_tree(os.path.join(live, "station_health_avro"), "uc1-live-ft-m71-b")
    sec = compare_rows(
        b, l, key_fields=["seed_id", "minute_event_ms"],
        value_fields=["chunks", "duplicates", "chunks_too_late", "gap_seconds", "mean_delay_ms", "dt"],
    )
    sec["live_duplicate_rows"] = len(l) - len({logical_key(r, ["seed_id", "minute_event_ms"]) for r in l})
    add("uc1_station_health_m71_slice", sec)

    # ---------------- UC2 candidates
    b = read_parquet_tree(os.path.join(bounded, "candidates_avro"), "uc2-bounded-m71-slice-a")
    l = read_avro_tree(os.path.join(live, "candidates_avro"), "uc2-live-ft-m71-c")
    sec = compare_rows(
        b, l,
        key_fields=["candidate_id", "state", "first_trigger_event_ms", "stations",
                    "catalog_event_id", "catalog_version"],
        value_fields=["rule_version", "dt"],
    )
    sec["bounded_final_states"] = final_state_counts(b)
    sec["live_final_states"] = final_state_counts(l)
    sec["live_duplicate_rows"] = len(l) - len({
        logical_key(r, ["candidate_id", "state", "first_trigger_event_ms", "catalog_event_id", "catalog_version"])
        for r in l
    })
    add("uc2_candidates_m71_slice", sec)

    # ---------------- UC4 candidates + predictions
    b = read_parquet_tree(os.path.join(bounded, "candidates_avro"), "uc4-bounded-m71-slice-a")
    l = read_avro_tree(os.path.join(live, "candidates_avro"), "uc4-live-ft-m71-a")
    sec = compare_rows(
        b, l,
        key_fields=["candidate_id", "state", "first_trigger_event_ms", "stations",
                    "catalog_event_id", "catalog_version"],
        value_fields=["rule_version", "dt"],
    )
    sec["bounded_final_states"] = final_state_counts(b)
    sec["live_final_states"] = final_state_counts(l)
    sec["live_duplicate_rows"] = len(l) - len({
        logical_key(r, ["candidate_id", "state", "first_trigger_event_ms", "catalog_event_id", "catalog_version"])
        for r in l
    })
    add("uc4_candidates_m71_slice", sec)

    b = read_parquet_tree(os.path.join(bounded, "predictions_avro"), "uc4-bounded-m71-slice-a")
    l = read_avro_tree(os.path.join(live, "predictions_avro"), "uc4-live-ft-m71-a")
    sec = compare_rows(
        b, l, key_fields=["entity_id"],
        value_fields=["features", "prediction", "baseline", "alerted", "is_warmup",
                      "event_ms", "model_name", "model_version", "dt", "max_log_pd"],
    )
    sec["bounded_alerts"] = sum(1 for r in b if r.get("alerted"))
    sec["live_alerts"] = sum(1 for r in l if r.get("alerted"))
    sec["live_duplicate_rows"] = len(l) - len({logical_key(r, ["entity_id"]) for r in l})
    add("uc4_predictions_m71_slice", sec)

    # ---------------- UC3 live vs bounded full feed (pre-existing evidence)
    b = read_parquet_tree(os.path.join(bounded, "predictions_avro"), "uc3-bounded-feed-2019-a")
    l = read_avro_tree(os.path.join(live, "predictions_avro"), "uc3-live-feed-2019-a")
    sec = compare_rows(
        b, l, key_fields=["entity_id", "event_ms"],
        value_fields=["features", "prediction", "baseline", "alerted", "is_warmup",
                      "model_name", "model_version", "dt"],
    )
    add("uc3_predictions_live_feed", sec)
    b = read_parquet_tree(os.path.join(bounded, "region_profiles_pq"), "uc3-bounded-feed-2019-a")
    l = read_parquet_tree(os.path.join(bounded, "region_profiles_pq"), "uc3-live-feed-2019-a")
    sec = compare_rows(
        b, l, key_fields=["region_cell", "slot_start"],
        value_fields=["n_1d", "n_7d", "n_30d", "n_m3_30d", "max_mag_7d",
                      "hours_since_m3", "rate_ratio_7d", "fault_km", "rule_version", "dt"],
    )
    add("uc3_profiles_live_feed", sec)

    # ---------------- Experiment 4: UC3 live FT (after kill/restart) vs bounded feed
    b = read_parquet_tree(os.path.join(bounded, "predictions_avro"), "uc3-bounded-feed-2019-a")
    l = read_avro_tree(os.path.join(live, "predictions_avro"), "uc3-live-ft-feed-a")
    if l:
        sec = compare_rows(
            b, l, key_fields=["entity_id", "event_ms"],
            value_fields=["features", "prediction", "baseline", "alerted", "is_warmup",
                          "model_name", "model_version", "dt"],
        )
        sec["live_duplicate_rows"] = len(l) - len({logical_key(r, ["entity_id", "event_ms"]) for r in l})
        add("uc3_ft_live_predictions", sec)
    b = read_parquet_tree(os.path.join(bounded, "region_profiles_pq"), "uc3-bounded-feed-2019-a")
    l = read_parquet_tree(os.path.join(bounded, "region_profiles_pq"), "uc3-live-ft-feed-a")
    if l:
        sec = compare_rows(
            b, l, key_fields=["region_cell", "slot_start"],
            value_fields=["n_1d", "n_7d", "n_30d", "n_m3_30d", "max_mag_7d",
                          "hours_since_m3", "rate_ratio_7d", "fault_km", "rule_version", "dt"],
        )
        sec["live_duplicate_rows"] = len(l) - len({logical_key(r, ["region_cell", "slot_start"]) for r in l})
        add("uc3_ft_live_profiles", sec)

    out = args.out or os.path.join("reports", "data", "exp1_reconciliation.json")
    os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
    with open(out, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=1)
    print("wrote", out)


if __name__ == "__main__":
    main()
