#!/usr/bin/env bash
# Render the saved Hive beeline transcripts (reports/data/*.tsv) as terminal-style PNGs
# under reports/figures/. Requires the TSVs produced by hive_evidence.py and
# uc3_independent_check.sh.
set -uo pipefail
cd ~/seismic-pulse
DATA=reports/data
FIG=reports/figures
render () {
  local name="$1" title="$2" sql="$3" note="$4"; shift 4
  local args=()
  for t in "$@"; do
    if [ ! -s "$DATA/$t" ]; then echo "skip $name: missing $t"; return 0; fi
    args+=(--tsv "$DATA/$t")
  done
  .venv/bin/python scripts/experiments/render_hive_png.py --out "$FIG/$name" \
    --title "$title" --sql "$sql" --note "$note" "${args[@]}"
}

render hive_uc3_first_live_slot.png \
  "UC3 first live slot 2019-07-04 00:00 UTC vs independent check" \
  "SELECT region_cell, slot_start, n_1d, n_7d, n_30d, n_m3_30d, ROUND(max_mag_7d,3) AS max_mag_7d, ROUND(hours_since_m3,3) AS hours_since_m3, ROUND(rate_ratio_7d,3) AS rate_ratio_7d
FROM region_profiles_pq
WHERE run_id='uc3-bounded-2017-2020-a' AND slot_start = timestamp '2019-07-04 00:00:00'
  AND region_cell IN ('35.5_-118.0','33.5_-116.5','34.0_-118.0') ORDER BY region_cell;" \
  "Expected from pure-Python independent_uc3_check.py: n_30d = 3 / 1 / 95 for 35.5_-118.0 / 33.5_-116.5 / 34.0_-118.0" \
  uc3_hive_first_live_slot_three_cells.tsv uc3_hive_first_live_slot_predictions.tsv

render hive_uc1_uc2_dev_day.png \
  "UC1 / UC2 canonical dev day 2019-07-06 — Hive counts (triggers_pq, station_health_pq, candidates_pq)" \
  "SELECT run_id, kind, COUNT(*), COUNT(DISTINCT trigger_id) FROM triggers_pq WHERE run_id='uc1-bounded-dev-day-a' GROUP BY run_id, kind;
SELECT run_id, COUNT(*), SUM(duplicates), SUM(chunks_too_late), SUM(gap_seconds) FROM station_health_pq WHERE run_id='uc1-bounded-dev-day-a' GROUP BY run_id;
-- final state per candidate_id ordered by state rank DESC, catalog_version DESC
SELECT state, COUNT(*) FROM ranked WHERE rn=1 AND run_id='uc2-bounded-dev-day-a' GROUP BY state;" \
  "Runs uc1-bounded-dev-day-a and uc2-bounded-dev-day-a (bounded Parquet, Dev tier)" \
  uc1_devday_hive.tsv uc2_devday_hive.tsv

render hive_uc4_bounded.png \
  "UC4 bounded dev day 2019-07-06 — predictions_pq and candidates_pq (Hive)" \
  "SELECT run_id, model_version, COUNT(*) AS n_rows, SUM(alerted) AS n_alerts, AVG(prediction) AS mean_prediction, MIN(prediction), MAX(prediction) FROM predictions_pq WHERE run_id='uc4-bounded-dev-day-a' GROUP BY run_id, model_version;
SELECT run_id, COUNT(*) AS n_rows, COUNT(DISTINCT candidate_id) AS n_candidates, COUNT(DISTINCT CASE WHEN state='DISCARDED' THEN candidate_id END) AS n_discarded FROM candidates_pq WHERE run_id='uc4-bounded-dev-day-a' GROUP BY run_id;" \
  "Run uc4-bounded-dev-day-a (bounded Parquet; wall-clock columns are batch timing, not latency)" \
  uc4_bounded_hive.tsv

render hive_exp2_late_data.png \
  "Experiment 2 — late-data sensitivity (jitter 0/5 s x L 1 s/5 s)" \
  "SELECT run_id, kind, COUNT(*) AS n_rows, COUNT(DISTINCT trigger_id) AS n_ids FROM triggers_pq WHERE run_id IN (...) GROUP BY run_id, kind;
SELECT run_id, reason, COUNT(*) AS n_rows FROM late_chunks_pq WHERE run_id IN (...) GROUP BY run_id, reason;
-- final candidate state per run (ROW_NUMBER by state rank, catalog_version)" \
  "UC1/UC2 bounded dev-day runs on the canonical slice (j0) and the 5 s jittered replay (j5)" \
  exp2_triggers_by_kind.tsv exp2_late_chunks.tsv exp2_candidates_final_states.tsv

render hive_exp3_v1_v2.png \
  "Experiment 3 — v2 reprocessing: UC1 thresholds and UC4 model v1 vs v2 in one Hive table" \
  "SELECT run_id, rule_version, kind, COUNT(*) AS n_rows FROM triggers_pq WHERE run_id IN ('uc1-bounded-dev-day-a','uc1-bounded-v2-dev-day-a') GROUP BY run_id, rule_version, kind;
SELECT run_id, model_version, COUNT(*) AS n_rows, SUM(alerted) AS n_alerts, COUNT(max_log_pd) AS n_max_log_pd_nonnull FROM predictions_pq WHERE run_id IN ('uc4-bounded-dev-day-a','uc4-bounded-v2-dev-day-a') GROUP BY run_id, model_version;
SELECT model_name, model_version, COUNT(*) AS n_rows, COUNT(max_log_pd) AS n_nonnull FROM predictions_avro GROUP BY model_name, model_version;" \
  "Avro schema resolution: old v1 files without max_log_pd read as NULL through the same table" \
  exp3_triggers_pq_uc1_v1_v2.tsv exp3_predictions_pq_v1_v2.tsv exp3_predictions_avro_live_v1_v2.tsv exp3_predictions_avro_schema_resolution.tsv

render hive_exp4_fault_tolerance.png \
  "Experiment 4 — kill/restart on the M7.1 hour: bounded reference vs live run (Hive counts)" \
  "SELECT 'bounded' AS source, kind, COUNT(*) AS n_rows, COUNT(DISTINCT trigger_id) AS n_ids FROM triggers_pq WHERE run_id='uc1-bounded-m71-slice-a' GROUP BY kind
UNION ALL SELECT 'live', kind, COUNT(*), COUNT(DISTINCT trigger_id) FROM triggers_avro WHERE run_id='uc1-live-ft-m71-a' GROUP BY kind;
-- candidates (UC2, UC4), predictions (UC4), forecasts/profiles (UC3): bounded vs live counts + distinct logical keys" \
  "Logical keys: trigger_id; candidate_id/state; (entity_id, event_ms). Duplicates are reconciled by key in Section 8.4" \
  exp4_uc1_live_bounded_triggers.tsv exp4_uc1_live_bounded_diff.tsv exp4_uc2_live_bounded_candidates.tsv exp4_uc2_live_bounded_final_states.tsv exp4_uc4_live_bounded_predictions.tsv exp4_uc3_live_bounded_predictions.tsv exp4_uc3_live_bounded_profiles.tsv

render hive_exp5.png \
  "Experiment 5 — UC1 bounded dev day at local[1], local[2], local[4] (Hive)" \
  "SELECT run_id, COUNT(*), COUNT(DISTINCT trigger_id), SUM(CASE WHEN kind='TRIGGER_ON' THEN 1 ELSE 0 END) AS n_on, SUM(CASE WHEN kind='TRIGGER_OFF' THEN 1 ELSE 0 END) AS n_off FROM triggers_pq WHERE run_id IN ('uc1-exp5-par1','uc1-exp5-par2','uc1-exp5-par4') GROUP BY run_id ORDER BY run_id;
SELECT run_id, run_kind, code_commit, replay_speed, start_time, end_time FROM experiment_runs WHERE run_id IN ('uc1-exp5-par1','uc1-exp5-par2','uc1-exp5-par4') ORDER BY run_id;" \
  "All three runs must write identical trigger sets; only wall time differs (reports/data/exp5_parallelism.json)" \
  exp5_hive.tsv

render hive_experiment_runs.png \
  "Provenance — experiment_runs (Parquet, /seismic/bounded/experiment_runs)" \
  "SELECT run_kind, COUNT(*) AS n_rows, COUNT(DISTINCT run_id) AS n_runs FROM experiment_runs GROUP BY run_kind ORDER BY run_kind;
SELECT run_id, track, run_kind, code_commit, rule_version, feature_version, replay_speed, replay_offset_ms, start_time, end_time FROM experiment_runs ORDER BY start_time;" \
  "Every number quoted in the report names a run_id from this table" \
  experiment_runs_counts.tsv experiment_runs_all.tsv

render hive_table_counts.png \
  "Hive 4.0.1 external tables over /seismic (16 tables) — row counts" \
  "SHOW TABLES;
SELECT 'triggers_avro' AS table_name, COUNT(*) AS n_rows FROM triggers_avro UNION ALL ...;
SELECT run_id, COUNT(*) AS n_rows FROM experiment_runs GROUP BY run_id HAVING COUNT(*) > 1;" \
  "Avro tables read /seismic/live, Parquet tables read /seismic/bounded and /seismic/ml" \
  hive_table_counts.tsv experiment_runs_duplicate_run_ids.tsv

render hive_uc4_live.png \
  "UC4 speed-1 live runs — predictions_avro and candidates_avro (Hive)" \
  "SELECT run_id, model_name, model_version, COUNT(*) AS n_rows, SUM(alerted) AS n_alerts, AVG(emitted_wall_ms - ready_wall_ms) ... FROM predictions_avro WHERE run_id IN ('uc4-live-speed1-m71-c','uc4-live-speed1-m64-a') GROUP BY ...;
SELECT run_id, entity_id, prediction, alerted, ready_wall_ms, emitted_wall_ms, emitted - ready, emitted - third_chunk_arrival FROM predictions_avro WHERE alerted = true ...;
SELECT run_id, COUNT(*), COUNT(DISTINCT candidate_id), SUM(state='DISCARDED') ... FROM candidates_avro WHERE run_id IN (...) GROUP BY run_id;" \
  "Wall-clock columns are processing-clock milliseconds; scoring latency = emitted - ready, end-to-end = emitted - third chunk arrival" \
  uc4_live_predictions_summary.tsv uc4_live_alerts.tsv uc4_live_candidates_summary.tsv

render hive_ml_platform.png \
  "ML platform — shared tables (model_registry, training_sets, model_labels, model_evaluations)" \
  "SELECT model_name, model_version, type, feature_version, run_id, train_rows, validation_rows FROM model_registry;
SELECT model_name, feature_version, split, COUNT(*) AS n_rows FROM training_sets GROUP BY ...;
SELECT model_name, label_status, label_source, COUNT(*) AS n_rows FROM model_labels GROUP BY ...;
SELECT model_name, model_version, evaluation_reason, COUNT(*) AS n_rows, AVG(squared_error) FROM model_evaluations GROUP BY ...;
SELECT ... FROM model_evaluations WHERE evaluation_reason='label_changed' LIMIT 25;" \
  "Written by uc3_train, uc4_train (v1 + v2) and the shared delayed-label join ml-delayed-label-join-a" \
  ml_registry.tsv ml_training_sets_counts.tsv ml_labels_by_model.tsv ml_evaluations_by_model.tsv ml_evaluations_by_run.tsv ml_label_changed_examples.tsv
