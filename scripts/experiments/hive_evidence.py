"""Run Hive evidence queries for Seismic Pulse experiments via beeline and save TSVs.

Usage (inside WSL, after live jobs are finished):
    .venv/bin/python scripts/experiments/hive_evidence.py repair
    .venv/bin/python scripts/experiments/hive_evidence.py runs exp2 exp3 exp4 tables ml uc4live
"""
from __future__ import annotations

import os
import re
import subprocess
import sys
import time
from pathlib import Path

REPO = Path.home() / "seismic-pulse"
OUT = REPO / "reports" / "data"
OUT.mkdir(parents=True, exist_ok=True)
NOISE = re.compile(
    r"SLF4J|WARN|^$|Connecting|Connected|Driver|Transaction|Beeline|Scan|Closing|Hive|JDBC|_c0|rows selected|No such file"
)
BEELINE = [
    "docker", "exec", "docker-hiveserver2-1", "/opt/hive/bin/beeline",
    "-u", "jdbc:hive2://localhost:10000/default", "-n", "hive",
    "--silent=true", "--outputformat=tsv2", "-e",
]


def run_sql(sql: str, timeout: int = 300) -> tuple[int, str]:
    t0 = time.time()
    proc = subprocess.run(BEELINE + [sql], capture_output=True, text=True, timeout=timeout)
    lines = [ln for ln in proc.stdout.splitlines() if not NOISE.search(ln)]
    # beeline sometimes prints the closing quote/empty; strip whitespace lines
    text = "\n".join(lines).strip()
    print(f"  query elapsed={time.time()-t0:.1f}s exit={proc.returncode} lines={len(lines)}", flush=True)
    if proc.returncode != 0:
        err = "\n".join(proc.stderr.splitlines()[-8:])
        print("  STDERR:", err, flush=True)
    return proc.returncode, text


def save(name: str, sql: str, stage: str) -> None:
    print(f"[{stage}] {name}", flush=True)
    rc, text = run_sql(sql)
    path = OUT / f"{name}.tsv"
    path.write_text(text + ("\n" if text else ""), encoding="utf-8")
    print(text[:4000], flush=True)
    if rc != 0:
        print(f"  WARNING: {name} exit={rc}", flush=True)


def repair(tables: list[str]) -> None:
    for t in tables:
        print(f"[repair] {t}", flush=True)
        run_sql(f"MSCK REPAIR TABLE {t};")
        run_sql(f"ALTER TABLE {t} RECOVER PARTITIONS;") if False else None


def stage_runs() -> None:
    save(
        "experiment_runs_all",
        "SELECT run_id, track, run_kind, assets_version, code_commit, rule_version, feature_version, "
        "model_versions, replay_speed, replay_offset_ms, reorder_lateness_ms, start_time, end_time "
        "FROM experiment_runs ORDER BY start_time;",
        "runs",
    )
    save(
        "experiment_runs_counts",
        "SELECT run_kind, COUNT(*) AS n_rows, COUNT(DISTINCT run_id) AS n_runs FROM experiment_runs GROUP BY run_kind ORDER BY run_kind;",
        "runs",
    )


def stage_exp2() -> None:
    runs = "('uc1-exp2-j0-l1','uc1-exp2-j0-l5','uc1-exp2-j5-l1','uc1-exp2-j5-l5')"
    cruns = "('uc2-exp2-j0-l1','uc2-exp2-j0-l5','uc2-exp2-j5-l1','uc2-exp2-j5-l5')"
    save(
        "exp2_triggers_by_kind",
        f"SELECT run_id, kind, COUNT(*) AS n_rows, COUNT(DISTINCT trigger_id) AS n_ids, "
        f"COUNT(DISTINCT seed_id) AS n_seeds, ROUND(MAX(peak_ratio), 4) AS max_peak_ratio "
        f"FROM triggers_pq WHERE run_id IN {runs} GROUP BY run_id, kind ORDER BY run_id, kind;",
        "exp2",
    )
    save(
        "exp2_late_chunks",
        f"SELECT run_id, reason, COUNT(*) AS n_rows, COUNT(DISTINCT seed_id) AS n_seeds "
        f"FROM late_chunks_pq WHERE run_id IN {runs} GROUP BY run_id, reason ORDER BY run_id, reason;",
        "exp2",
    )
    save(
        "exp2_candidates_totals",
        f"SELECT run_id, COUNT(*) AS n_rows, COUNT(DISTINCT candidate_id) AS n_candidates "
        f"FROM candidates_pq WHERE run_id IN {cruns} GROUP BY run_id ORDER BY run_id;",
        "exp2",
    )
    save(
        "exp2_candidates_final_states",
        f"WITH ranked AS ("
        f"SELECT run_id, candidate_id, state, ROW_NUMBER() OVER (PARTITION BY run_id, candidate_id "
        f"ORDER BY CASE state WHEN 'PRELIMINARY' THEN 0 WHEN 'CONFIRMED' THEN 1 WHEN 'PENDING_VALIDATION' THEN 2 "
        f"WHEN 'UNMATCHED' THEN 3 WHEN 'MATCHED' THEN 4 WHEN 'REVISED' THEN 5 WHEN 'DISCARDED' THEN 6 ELSE -1 END DESC, "
        f"COALESCE(catalog_version, 0) DESC) AS rn FROM candidates_pq WHERE run_id IN {cruns}) "
        f"SELECT run_id, state, COUNT(*) AS n_candidates FROM ranked WHERE rn = 1 GROUP BY run_id, state ORDER BY run_id, state;",
        "exp2",
    )


def stage_exp2_extra() -> None:
    """Replay-identity and late-data detail for experiment 2."""
    all_runs = (
        "('uc1-exp2-j0-l1','uc1-exp2-j0-l5','uc1-exp2-j5-l1','uc1-exp2-j5-l5')"
    )
    c_all = (
        "('uc2-exp2-j0-l1','uc2-exp2-j0-l5','uc2-exp2-j5-l1','uc2-exp2-j5-l5','uc2-bounded-dev-day-a')"
    )
    save(
        "exp2_triggers_totals",
        f"SELECT run_id, COUNT(*) AS n_rows, COUNT(DISTINCT trigger_id) AS n_ids, "
        f"SUM(CASE WHEN kind='TRIGGER_ON' THEN 1 ELSE 0 END) AS n_on, "
        f"SUM(CASE WHEN kind='TRIGGER_OFF' THEN 1 ELSE 0 END) AS n_off "
        f"FROM triggers_pq WHERE run_id IN {all_runs} GROUP BY run_id ORDER BY run_id;",
        "exp2",
    )
    save(
        "exp2_health",
        f"SELECT run_id, COUNT(*) AS n_rows, COUNT(DISTINCT CONCAT(seed_id, ':', CAST(minute_event_ms AS STRING))) AS n_station_minutes, "
        f"SUM(duplicates) AS sum_duplicates, SUM(chunks_too_late) AS sum_too_late, ROUND(SUM(gap_seconds), 3) AS sum_gap_seconds "
        f"FROM station_health_pq WHERE run_id IN {all_runs} GROUP BY run_id ORDER BY run_id;",
        "exp2",
    )
    state_case = (
        "CASE state WHEN 'PRELIMINARY' THEN 0 WHEN 'CONFIRMED' THEN 1 WHEN 'PENDING_VALIDATION' THEN 2 "
        "WHEN 'UNMATCHED' THEN 3 WHEN 'MATCHED' THEN 4 WHEN 'REVISED' THEN 5 WHEN 'DISCARDED' THEN 6 ELSE -1 END"
    )
    save(
        "exp2_candidates_final_all",
        f"WITH ranked AS (SELECT run_id, candidate_id, state, catalog_event_id, catalog_version, "
        f"ROW_NUMBER() OVER (PARTITION BY run_id, candidate_id ORDER BY {state_case} DESC, COALESCE(catalog_version,0) DESC) AS rn "
        f"FROM candidates_pq WHERE run_id IN {c_all}) "
        f"SELECT run_id, state, COUNT(*) AS n_candidates, COUNT(DISTINCT catalog_event_id) AS n_distinct_events "
        f"FROM ranked WHERE rn = 1 GROUP BY run_id, state ORDER BY run_id, state;",
        "exp2",
    )
    save(
        "exp2_busy_hour",
        f"WITH allc AS (SELECT run_id, candidate_id, state, catalog_event_id, catalog_version FROM candidates_pq "
        f"WHERE run_id IN {c_all} AND first_trigger_event_ms >= 1562382000000 AND first_trigger_event_ms < 1562385600000), "
        f"ranked AS (SELECT run_id, candidate_id, state, catalog_event_id, "
        f"ROW_NUMBER() OVER (PARTITION BY run_id, candidate_id ORDER BY {state_case} DESC, COALESCE(catalog_version,0) DESC) AS rn FROM allc) "
        f"SELECT run_id, COUNT(*) AS n_candidates, "
        f"SUM(CASE WHEN state='DISCARDED' THEN 1 ELSE 0 END) AS n_discarded, "
        f"SUM(CASE WHEN state='UNMATCHED' THEN 1 ELSE 0 END) AS n_unmatched, "
        f"SUM(CASE WHEN state IN ('MATCHED','REVISED') THEN 1 ELSE 0 END) AS n_matched, "
        f"COUNT(DISTINCT CASE WHEN state IN ('MATCHED','REVISED') THEN catalog_event_id END) AS n_distinct_matched_events "
        f"FROM ranked WHERE rn = 1 GROUP BY run_id ORDER BY run_id;",
        "exp2",
    )


def stage_exp3() -> None:
    save(
        "exp3_predictions_pq_v1_v2",
        "SELECT run_id, model_name, model_version, COUNT(*) AS n_rows, COUNT(DISTINCT entity_id) AS n_entities, "
        "SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS n_alerts, ROUND(AVG(prediction), 4) AS mean_prediction, "
        "ROUND(MIN(prediction), 4) AS min_prediction, ROUND(MAX(prediction), 4) AS max_prediction, "
        "COUNT(max_log_pd) AS n_max_log_pd_nonnull, ROUND(AVG(max_log_pd), 4) AS mean_max_log_pd "
        "FROM predictions_pq WHERE run_id IN ('uc4-bounded-dev-day-a','uc4-bounded-v2-dev-day-a') "
        "GROUP BY run_id, model_name, model_version ORDER BY run_id;",
        "exp3",
    )
    save(
        "exp3_predictions_pq_max_log_pd_buckets",
        "SELECT run_id, model_version, CASE WHEN max_log_pd IS NULL THEN 'null' ELSE 'non_null' END AS field_state, "
        "COUNT(*) AS n_rows, ROUND(AVG(max_log_pd), 4) AS avg_max_log_pd "
        "FROM predictions_pq WHERE run_id IN ('uc4-bounded-dev-day-a','uc4-bounded-v2-dev-day-a') "
        "GROUP BY run_id, model_version, CASE WHEN max_log_pd IS NULL THEN 'null' ELSE 'non_null' END "
        "ORDER BY run_id, field_state;",
        "exp3",
    )
    save(
        "exp3_predictions_avro_live_v1_v2",
        "SELECT run_id, model_name, model_version, COUNT(*) AS n_rows, COUNT(DISTINCT entity_id) AS n_entities, "
        "SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS n_alerts, COUNT(max_log_pd) AS n_max_log_pd_nonnull, "
        "ROUND(MIN(max_log_pd), 4) AS min_max_log_pd, ROUND(MAX(max_log_pd), 4) AS max_max_log_pd, "
        "ROUND(AVG(prediction), 4) AS mean_prediction "
        "FROM predictions_avro WHERE model_name='eew_magnitude' AND dt='2019-07-06' "
        "GROUP BY run_id, model_name, model_version ORDER BY run_id;",
        "exp3",
    )
    save(
        "exp3_predictions_avro_schema_resolution",
        "SELECT model_name, model_version, COUNT(*) AS n_rows, COUNT(max_log_pd) AS n_max_log_pd_nonnull, "
        "ROUND(AVG(prediction), 4) AS mean_prediction FROM predictions_avro "
        "GROUP BY model_name, model_version ORDER BY model_name, model_version;",
        "exp3",
    )
    save(
        "exp3_candidates_pq_v1_v2",
        "SELECT run_id, rule_version, COUNT(*) AS n_rows, COUNT(DISTINCT candidate_id) AS n_candidates "
        "FROM candidates_pq WHERE run_id IN ('uc4-bounded-dev-day-a','uc4-bounded-v2-dev-day-a') "
        "GROUP BY run_id, rule_version ORDER BY run_id;",
        "exp3",
    )
    save(
        "exp3_candidates_pq_final_states_v1_v2",
        "WITH ranked AS (SELECT run_id, candidate_id, state, ROW_NUMBER() OVER (PARTITION BY run_id, candidate_id "
        "ORDER BY CASE state WHEN 'PRELIMINARY' THEN 0 WHEN 'CONFIRMED' THEN 1 WHEN 'PENDING_VALIDATION' THEN 2 "
        "WHEN 'UNMATCHED' THEN 3 WHEN 'MATCHED' THEN 4 WHEN 'REVISED' THEN 5 WHEN 'DISCARDED' THEN 6 ELSE -1 END DESC, "
        "COALESCE(catalog_version, 0) DESC) AS rn FROM candidates_pq WHERE run_id IN ('uc4-bounded-dev-day-a','uc4-bounded-v2-dev-day-a')) "
        "SELECT run_id, state, COUNT(*) AS n_candidates FROM ranked WHERE rn = 1 GROUP BY run_id, state ORDER BY run_id, state;",
        "exp3",
    )
    save(
        "exp3_triggers_pq_uc1_v1_v2",
        "SELECT run_id, rule_version, kind, COUNT(*) AS n_rows, COUNT(DISTINCT trigger_id) AS n_ids "
        "FROM triggers_pq WHERE run_id IN ('uc1-bounded-dev-day-a','uc1-bounded-v2-dev-day-a') "
        "GROUP BY run_id, rule_version, kind ORDER BY run_id, kind;",
        "exp3",
    )


def stage_exp4() -> None:
    save(
        "exp4_uc1_live_bounded_triggers",
        "SELECT 'bounded' AS source, kind, COUNT(*) AS n_rows, COUNT(DISTINCT trigger_id) AS n_ids "
        "FROM triggers_pq WHERE run_id='uc1-bounded-m71-slice-a' GROUP BY kind "
        "UNION ALL SELECT 'live' AS source, kind, COUNT(*) AS n_rows, COUNT(DISTINCT trigger_id) AS n_ids "
        "FROM triggers_avro WHERE run_id='uc1-live-ft-m71-b' GROUP BY kind ORDER BY kind, source;",
        "exp4",
    )
    save(
        "exp4_uc1_live_bounded_diff",
        "WITH b AS (SELECT DISTINCT trigger_id FROM triggers_pq WHERE run_id='uc1-bounded-m71-slice-a'), "
        "l AS (SELECT DISTINCT trigger_id FROM triggers_avro WHERE run_id='uc1-live-ft-m71-b') "
        "SELECT SUM(CASE WHEN l.trigger_id IS NULL THEN 1 ELSE 0 END) AS missing_in_live, "
        "SUM(CASE WHEN b.trigger_id IS NULL THEN 1 ELSE 0 END) AS extra_in_live FROM b FULL OUTER JOIN l ON b.trigger_id=l.trigger_id;",
        "exp4",
    )
    save(
        "exp4_uc2_live_bounded_candidates",
        "SELECT 'bounded' AS source, COUNT(*) AS n_rows, COUNT(DISTINCT candidate_id) AS n_candidates "
        "FROM candidates_pq WHERE run_id='uc2-bounded-m71-slice-a' "
        "UNION ALL SELECT 'live' AS source, COUNT(*) AS n_rows, COUNT(DISTINCT candidate_id) AS n_candidates "
        "FROM candidates_avro WHERE run_id='uc2-live-ft-m71-c';",
        "exp4",
    )
    save(
        "exp4_uc2_live_bounded_final_states",
        "WITH allc AS (SELECT 'bounded' AS source, candidate_id, state, COALESCE(catalog_version, 0) AS cv "
        "FROM candidates_pq WHERE run_id='uc2-bounded-m71-slice-a' "
        "UNION ALL SELECT 'live' AS source, candidate_id, state, COALESCE(catalog_version, 0) AS cv "
        "FROM candidates_avro WHERE run_id='uc2-live-ft-m71-c'), "
        "ranked AS (SELECT source, candidate_id, state, ROW_NUMBER() OVER (PARTITION BY source, candidate_id "
        "ORDER BY CASE state WHEN 'PRELIMINARY' THEN 0 WHEN 'CONFIRMED' THEN 1 WHEN 'PENDING_VALIDATION' THEN 2 "
        "WHEN 'UNMATCHED' THEN 3 WHEN 'MATCHED' THEN 4 WHEN 'REVISED' THEN 5 WHEN 'DISCARDED' THEN 6 ELSE -1 END DESC, cv DESC) AS rn FROM allc) "
        "SELECT source, state, COUNT(*) AS n_candidates FROM ranked WHERE rn=1 GROUP BY source, state ORDER BY source, state;",
        "exp4",
    )
    save(
        "exp4_uc4_live_bounded_predictions",
        "SELECT 'bounded' AS source, COUNT(*) AS n_rows, COUNT(DISTINCT entity_id) AS n_entities, "
        "SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS n_alerts, ROUND(AVG(prediction), 4) AS mean_prediction "
        "FROM predictions_pq WHERE run_id='uc4-bounded-m71-slice-a' "
        "UNION ALL SELECT 'live' AS source, COUNT(*) AS n_rows, COUNT(DISTINCT entity_id) AS n_entities, "
        "SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS n_alerts, ROUND(AVG(prediction), 4) AS mean_prediction "
        "FROM predictions_avro WHERE run_id='uc4-live-ft-m71-a';",
        "exp4",
    )
    save(
        "exp4_uc3_live_bounded_predictions",
        "SELECT 'bounded' AS source, COUNT(*) AS n_rows, COUNT(DISTINCT CONCAT(entity_id, ':', CAST(event_ms AS STRING))) AS n_keys, "
        "ROUND(SUM(prediction), 4) AS sum_prediction, SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS n_alerts "
        "FROM predictions_pq WHERE run_id='uc3-bounded-feed-2019-a' AND model_name='forecast_m3_7d' "
        "UNION ALL SELECT 'live' AS source, COUNT(*) AS n_rows, COUNT(DISTINCT CONCAT(entity_id, ':', CAST(event_ms AS STRING))) AS n_keys, "
        "ROUND(SUM(prediction), 4) AS sum_prediction, SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS n_alerts "
        "FROM predictions_avro WHERE run_id='uc3-live-ft-feed-a' AND model_name='forecast_m3_7d';",
        "exp4",
    )
    save(
        "exp4_uc3_live_bounded_profiles",
        "SELECT 'bounded' AS source, COUNT(*) AS n_rows, COUNT(DISTINCT CONCAT(region_cell, ':', CAST(slot_start AS STRING))) AS n_keys "
        "FROM region_profiles_pq WHERE run_id='uc3-bounded-feed-2019-a' "
        "UNION ALL SELECT 'live' AS source, COUNT(*) AS n_rows, COUNT(DISTINCT CONCAT(region_cell, ':', CAST(slot_start AS STRING))) AS n_keys "
        "FROM region_profiles_pq WHERE run_id='uc3-live-ft-feed-a';",
        "exp4",
    )


def stage_acceptance() -> None:
    """Hive views of the canonical acceptance runs (UC1, UC2, UC4 bounded dev day)."""
    save(
        "uc1_devday_hive",
        "SELECT run_id, kind, COUNT(*) AS n_rows, COUNT(DISTINCT trigger_id) AS n_ids, "
        "COUNT(DISTINCT seed_id) AS n_seeds, ROUND(MAX(peak_ratio), 4) AS max_peak_ratio "
        "FROM triggers_pq WHERE run_id='uc1-bounded-dev-day-a' GROUP BY run_id, kind ORDER BY kind;\n"
        "SELECT run_id, COUNT(*) AS n_rows, "
        "COUNT(DISTINCT CONCAT(seed_id, ':', CAST(minute_event_ms AS STRING))) AS n_station_minutes, "
        "SUM(duplicates) AS sum_duplicates, SUM(chunks_too_late) AS sum_too_late, "
        "ROUND(SUM(gap_seconds), 3) AS sum_gap_seconds "
        "FROM station_health_pq WHERE run_id='uc1-bounded-dev-day-a' GROUP BY run_id;",
        "acceptance",
    )
    state_case = (
        "CASE state WHEN 'PRELIMINARY' THEN 0 WHEN 'CONFIRMED' THEN 1 WHEN 'PENDING_VALIDATION' THEN 2 "
        "WHEN 'UNMATCHED' THEN 3 WHEN 'MATCHED' THEN 4 WHEN 'REVISED' THEN 5 WHEN 'DISCARDED' THEN 6 ELSE -1 END"
    )
    save(
        "uc2_devday_hive",
        "SELECT run_id, COUNT(*) AS n_rows, COUNT(DISTINCT candidate_id) AS n_candidates "
        "FROM candidates_pq WHERE run_id='uc2-bounded-dev-day-a' GROUP BY run_id;\n"
        f"WITH ranked AS (SELECT run_id, candidate_id, state, "
        f"ROW_NUMBER() OVER (PARTITION BY run_id, candidate_id ORDER BY {state_case} DESC, COALESCE(catalog_version,0) DESC) AS rn "
        f"FROM candidates_pq WHERE run_id='uc2-bounded-dev-day-a') "
        f"SELECT state, COUNT(*) AS n_candidates FROM ranked WHERE rn=1 GROUP BY state ORDER BY state;",
        "acceptance",
    )
    save(
        "uc4_bounded_hive",
        "SELECT run_id, model_name, model_version, COUNT(*) AS n_rows, COUNT(DISTINCT entity_id) AS n_entities, "
        "SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS n_alerts, ROUND(AVG(prediction), 4) AS mean_prediction, "
        "ROUND(MIN(prediction), 4) AS min_prediction, ROUND(MAX(prediction), 4) AS max_prediction "
        "FROM predictions_pq WHERE run_id='uc4-bounded-dev-day-a' GROUP BY run_id, model_name, model_version;\n"
        "SELECT run_id, COUNT(*) AS n_rows, COUNT(DISTINCT candidate_id) AS n_candidates, "
        "COUNT(DISTINCT CASE WHEN state='DISCARDED' THEN candidate_id END) AS n_discarded_candidates, "
        "COUNT(DISTINCT CASE WHEN catalog_event_id IS NOT NULL THEN candidate_id END) AS n_candidates_with_catalog_hit "
        "FROM candidates_pq WHERE run_id='uc4-bounded-dev-day-a' GROUP BY run_id;",
        "acceptance",
    )


def stage_exp5() -> None:
    """Hive view of the UC1 parallelism runs (experiment 5)."""
    runs = "('uc1-exp5-par1','uc1-exp5-par2','uc1-exp5-par4')"
    save(
        "exp5_hive",
        f"SELECT run_id, COUNT(*) AS n_rows, COUNT(DISTINCT trigger_id) AS n_ids, "
        f"SUM(CASE WHEN kind='TRIGGER_ON' THEN 1 ELSE 0 END) AS n_on, "
        f"SUM(CASE WHEN kind='TRIGGER_OFF' THEN 1 ELSE 0 END) AS n_off "
        f"FROM triggers_pq WHERE run_id IN {runs} GROUP BY run_id ORDER BY run_id;\n"
        f"SELECT run_id, run_kind, code_commit, replay_speed, start_time, end_time "
        f"FROM experiment_runs WHERE run_id IN {runs} ORDER BY run_id;",
        "exp5",
    )


def stage_tables() -> None:
    """Row counts of all 16 Hive external tables + duplicate run_id check."""
    tables = [
        "triggers_avro", "triggers_pq", "station_health_avro", "station_health_pq",
        "late_chunks_avro", "late_chunks_pq", "candidates_avro", "candidates_pq",
        "predictions_avro", "predictions_pq", "region_profiles_pq", "experiment_runs",
        "training_sets", "model_registry", "model_labels", "model_evaluations",
    ]
    # 16 union branches in one Tez job exceed the default counter limit
    # (tez.counters.max=120 -> "Too many counters: 121 max=120"), so the counts
    # run as four small queries and are merged under a single header row.
    print("[tables] hive_table_counts", flush=True)
    merged: list[str] = []
    for i in range(0, len(tables), 4):
        chunk = tables[i : i + 4]
        union = " UNION ALL ".join(
            f"SELECT '{t}' AS table_name, COUNT(*) AS n_rows FROM {t}" for t in chunk
        )
        rc, text = run_sql(
            f"SELECT table_name, n_rows FROM ({union}) u ORDER BY table_name;"
        )
        lines = [ln for ln in text.splitlines() if ln.strip()]
        if rc != 0:
            print(f"  WARNING: hive_table_counts chunk {i // 4} exit={rc}", flush=True)
        merged.extend(lines if i == 0 else lines[1:])
    if merged:
        merged = [merged[0]] + sorted(merged[1:])
    joined = "\n".join(merged)
    (OUT / "hive_table_counts.tsv").write_text(
        joined + ("\n" if joined else ""), encoding="utf-8"
    )
    print(joined[:4000], flush=True)
    save(
        "experiment_runs_duplicate_run_ids",
        "SELECT run_id, COUNT(*) AS n_rows FROM experiment_runs GROUP BY run_id HAVING COUNT(*) > 1;",
        "tables",
    )


def stage_ml() -> None:
    """Shared ML platform tables: registry, training sets, labels, evaluations."""
    save(
        "ml_registry",
        "SELECT model_name, model_version, type, feature_version, run_id, train_rows, validation_rows, "
        "ROUND(train_brier, 6) AS train_brier, ROUND(validation_brier, 6) AS validation_brier, "
        "ROUND(test_brier, 6) AS test_brier FROM model_registry ORDER BY model_name, model_version;",
        "ml",
    )
    save(
        "ml_training_sets_counts",
        "SELECT model_name, feature_version, split, COUNT(*) AS n_rows, "
        "SUM(CASE WHEN label_status='PENDING_LABEL' THEN 1 ELSE 0 END) AS n_pending, "
        "ROUND(AVG(label), 6) AS mean_label "
        "FROM training_sets GROUP BY model_name, feature_version, split ORDER BY model_name, feature_version, split;",
        "ml",
    )
    save(
        "ml_labels_by_model",
        "SELECT model_name, label_status, label_source, COUNT(*) AS n_rows, "
        "COUNT(DISTINCT CONCAT(entity_id, ':', CAST(event_ms AS STRING))) AS n_keys "
        "FROM model_labels GROUP BY model_name, label_status, label_source ORDER BY model_name, label_status, label_source;",
        "ml",
    )
    save(
        "ml_evaluations_by_model",
        "SELECT model_name, model_version, evaluation_reason, COUNT(*) AS n_rows, "
        "COUNT(DISTINCT run_id) AS n_runs, COUNT(DISTINCT CONCAT(run_id, ':', entity_id)) AS n_keys, "
        "ROUND(AVG(squared_error), 6) AS avg_sq_error, ROUND(AVG(baseline_squared_error), 6) AS avg_base_sq_error "
        "FROM model_evaluations GROUP BY model_name, model_version, evaluation_reason "
        "ORDER BY model_name, model_version, evaluation_reason;",
        "ml",
    )
    save(
        "ml_evaluations_by_run",
        "SELECT model_name, model_version, run_id, evaluation_reason, COUNT(*) AS n_rows, "
        "ROUND(AVG(squared_error), 6) AS avg_sq_error "
        "FROM model_evaluations GROUP BY model_name, model_version, run_id, evaluation_reason "
        "ORDER BY model_name, model_version, run_id, evaluation_reason;",
        "ml",
    )
    save(
        "ml_label_changed_examples",
        "SELECT model_name, model_version, run_id, entity_id, prediction, previous_label, label AS new_label, "
        "label_version_before, label_version_after, evaluation_reason, label_available_ms "
        "FROM model_evaluations WHERE evaluation_reason='label_changed' "
        "ORDER BY model_name, run_id, event_ms LIMIT 25;",
        "ml",
    )


def stage_uc4live() -> None:
    """Speed-1 live UC4 runs: Hive view of predictions_avro + candidates_avro."""
    runs = "('uc4-live-speed1-m71-c','uc4-live-speed1-m64-a')"
    save(
        "uc4_live_predictions_summary",
        f"SELECT run_id, model_name, model_version, COUNT(*) AS n_rows, "
        f"SUM(CASE WHEN alerted THEN 1 ELSE 0 END) AS n_alerts, ROUND(AVG(prediction), 4) AS mean_prediction, "
        f"COUNT(ready_wall_ms) AS n_ready, COUNT(third_chunk_arrival_wall_ms) AS n_third_arrival, "
        f"ROUND(AVG(emitted_wall_ms - ready_wall_ms), 1) AS avg_scoring_latency_ms, "
        f"ROUND(AVG(emitted_wall_ms - third_chunk_arrival_wall_ms), 1) AS avg_end_to_end_ms "
        f"FROM predictions_avro WHERE run_id IN {runs} GROUP BY run_id, model_name, model_version ORDER BY run_id;",
        "uc4live",
    )
    save(
        "uc4_live_alerts",
        f"SELECT run_id, entity_id, ROUND(prediction, 4) AS prediction, alerted, ready_wall_ms, "
        f"emitted_wall_ms, emitted_wall_ms - ready_wall_ms AS scoring_latency_ms, "
        f"emitted_wall_ms - third_chunk_arrival_wall_ms AS end_to_end_ms "
        f"FROM predictions_avro WHERE run_id IN {runs} AND alerted = true "
        f"ORDER BY run_id, prediction DESC LIMIT 40;",
        "uc4live",
    )
    save(
        "uc4_live_candidates_summary",
        f"SELECT run_id, COUNT(*) AS n_rows, COUNT(DISTINCT candidate_id) AS n_candidates, "
        f"SUM(CASE WHEN state='DISCARDED' THEN 1 ELSE 0 END) AS n_discarded_rows, "
        f"SUM(CASE WHEN state='PENDING_VALIDATION' THEN 1 ELSE 0 END) AS n_pending_validation_rows "
        f"FROM candidates_avro WHERE run_id IN {runs} GROUP BY run_id ORDER BY run_id;",
        "uc4live",
    )


def main() -> None:
    stages = sys.argv[1:] or ["repair", "runs"]
    if "repair" in stages:
        repair([
            "triggers_avro", "triggers_pq", "station_health_avro", "station_health_pq",
            "candidates_avro", "candidates_pq", "predictions_avro", "predictions_pq",
            "region_profiles_pq", "late_chunks_avro", "late_chunks_pq",
            "training_sets", "model_registry", "model_labels", "model_evaluations",
        ])
    if "runs" in stages:
        stage_runs()
    if "exp2" in stages:
        stage_exp2()
        stage_exp2_extra()
    if "exp3" in stages:
        stage_exp3()
    if "exp4" in stages:
        stage_exp4()
    if "acceptance" in stages:
        stage_acceptance()
    if "exp5" in stages:
        stage_exp5()
    if "tables" in stages:
        stage_tables()
    if "ml" in stages:
        stage_ml()
    if "uc4live" in stages:
        stage_uc4live()


if __name__ == "__main__":
    main()
