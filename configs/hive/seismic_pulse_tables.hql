-- Seismic Pulse - Hive 4 external tables over the files written by the Spark jobs.
-- Run inside beeline connected to the HiveServer2 of the course Docker stack:
--   beeline -u jdbc:hive2://localhost:10000/default -n hive -f configs/hive/seismic_pulse_tables.hql
-- Every table is EXTERNAL under /seismic/ (HDFS hdfs://namenode:8020/seismic).
-- Partition columns follow the contract: dt + rule_version (UC1-UC3, UC4 candidates)
-- or model_name + model_version (predictions).
-- After creating the tables run `MSCK REPAIR TABLE <table>;` for each partitioned table.

-- ---------------------------------------------------------------------------
-- Contract tables - live runs (Avro, deflate)
-- ---------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS triggers_avro (
  run_id STRING,
  trigger_id STRING,
  seed_id STRING,
  kind STRING,
  trigger_event_ms BIGINT,
  peak_ratio DOUBLE,
  emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/triggers_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS candidates_avro (
  run_id STRING,
  candidate_id STRING,
  state STRING,
  first_trigger_event_ms BIGINT,
  stations ARRAY<STRING>,
  catalog_event_id STRING,
  catalog_version INT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/candidates_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS station_health_avro (
  run_id STRING,
  seed_id STRING,
  minute_event_ms BIGINT,
  chunks INT,
  duplicates INT,
  chunks_too_late INT,
  gap_seconds DOUBLE,
  mean_delay_ms BIGINT)
PARTITIONED BY (dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/station_health_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS predictions_avro (
  run_id STRING,
  entity_id STRING,
  features MAP<STRING,DOUBLE>,
  prediction DOUBLE,
  baseline DOUBLE,
  alerted BOOLEAN,
  is_warmup BOOLEAN,
  event_ms BIGINT,
  third_chunk_arrival_wall_ms BIGINT,
  ready_wall_ms BIGINT,
  emitted_wall_ms BIGINT,
  -- v2 early-magnitude field (NULL/default for v1 model rows; added to the
  -- existing table with ALTER TABLE ... ADD COLUMNS in the v2 deployment)
  max_log_pd DOUBLE)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/predictions_avro/';

-- Optional side output (UC1 too-late chunks).
CREATE EXTERNAL TABLE IF NOT EXISTS late_chunks_avro (
  run_id STRING,
  seed_id STRING,
  start_event_ms BIGINT,
  end_event_ms BIGINT,
  reason STRING,
  emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/late_chunks/';

-- ---------------------------------------------------------------------------
-- Contract tables - bounded runs (Parquet, snappy)
-- ---------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS triggers_pq (
  run_id STRING,
  trigger_id STRING,
  seed_id STRING,
  kind STRING,
  trigger_event_ms BIGINT,
  peak_ratio DOUBLE,
  emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/triggers_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS candidates_pq (
  run_id STRING,
  candidate_id STRING,
  state STRING,
  first_trigger_event_ms BIGINT,
  stations ARRAY<STRING>,
  catalog_event_id STRING,
  catalog_version INT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/candidates_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS station_health_pq (
  run_id STRING,
  seed_id STRING,
  minute_event_ms BIGINT,
  chunks INT,
  duplicates INT,
  chunks_too_late INT,
  gap_seconds DOUBLE,
  mean_delay_ms BIGINT)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/station_health_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS predictions_pq (
  run_id STRING,
  entity_id STRING,
  features MAP<STRING,DOUBLE>,
  prediction DOUBLE,
  baseline DOUBLE,
  alerted BOOLEAN,
  is_warmup BOOLEAN,
  event_ms BIGINT,
  third_chunk_arrival_wall_ms BIGINT,
  ready_wall_ms BIGINT,
  emitted_wall_ms BIGINT,
  -- v2 early-magnitude field (NULL/default for v1 model rows)
  max_log_pd DOUBLE)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/predictions_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS region_profiles_pq (
  run_id STRING,
  region_cell STRING,
  slot_start TIMESTAMP,
  n_1d INT,
  n_7d INT,
  n_30d INT,
  n_m3_30d INT,
  max_mag_7d DOUBLE,
  hours_since_m3 DOUBLE,
  rate_ratio_7d DOUBLE,
  fault_km DOUBLE)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/region_profiles_pq/';

CREATE EXTERNAL TABLE IF NOT EXISTS late_chunks_pq (
  run_id STRING,
  seed_id STRING,
  start_event_ms BIGINT,
  end_event_ms BIGINT,
  reason STRING,
  emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/late_chunks/';

CREATE EXTERNAL TABLE IF NOT EXISTS experiment_runs (
  run_id STRING,
  track STRING,
  run_kind STRING,
  assets_version STRING,
  code_commit STRING,
  rule_version STRING,
  feature_version STRING,
  model_versions STRING,
  source_offsets STRING,
  replay_speed STRING,
  replay_offset_ms BIGINT,
  reorder_lateness_ms BIGINT,
  start_time TIMESTAMP,
  end_time TIMESTAMP)
STORED AS PARQUET
LOCATION '/seismic/bounded/experiment_runs/';

-- Shared ML platform tables (all carry model_name; see spec section 4.5)

-- training_sets is a union schema over the per-model Parquet files:
--   forecast_m3_7d: entity_id, event_ms, slot_start, n_1d, n_7d, n_30d,
--     n_m3_30d, max_mag_7d, hours_since_m3, rate_ratio_7d, fault_km,
--     label, label_status, label_cutoff_ms
--   eew_magnitude:  entity_id, event_ms, candidate_id, origin_ms, year,
--     magnitude, label, label_status, label_cutoff_ms, mean_log_pd,
--     mean_tau_c, mean_log_dist, max_log_pd (v2), n_stations_ok,
--     n_stations_excluded
-- Parquet is read by column name, so missing columns come back as NULL.
CREATE EXTERNAL TABLE IF NOT EXISTS training_sets (
  entity_id STRING,
  event_ms BIGINT,
  slot_start TIMESTAMP,
  candidate_id STRING,
  origin_ms BIGINT,
  year INT,
  magnitude DOUBLE,
  n_1d INT,
  n_7d INT,
  n_30d INT,
  n_m3_30d INT,
  max_mag_7d DOUBLE,
  hours_since_m3 DOUBLE,
  rate_ratio_7d DOUBLE,
  fault_km DOUBLE,
  mean_log_pd DOUBLE,
  mean_tau_c DOUBLE,
  mean_log_dist DOUBLE,
  n_stations_ok INT,
  n_stations_excluded INT,
  label DOUBLE,
  label_status STRING,
  label_cutoff_ms BIGINT,
  -- v2 UC4 feature (NULL for v1 training rows)
  max_log_pd DOUBLE)
PARTITIONED BY (model_name STRING, feature_version STRING, split STRING)
STORED AS PARQUET
LOCATION '/seismic/ml/training_sets/';

CREATE EXTERNAL TABLE IF NOT EXISTS model_registry (
  model_name STRING,
  model_version STRING,
  type STRING,
  feature_version STRING,
  features ARRAY<STRING>,
  coefficients MAP<STRING,DOUBLE>,
  model_path STRING,
  run_id STRING,
  trained_at_ms BIGINT,
  train_start_ms BIGINT,
  train_end_ms BIGINT,
  train_rows BIGINT,
  validation_rows BIGINT,
  train_brier DOUBLE,
  validation_brier DOUBLE,
  validation_brier_base_rate DOUBLE,
  validation_brier_skill DOUBLE,
  test_brier DOUBLE,
  test_brier_base_rate DOUBLE,
  test_brier_skill DOUBLE)
STORED AS PARQUET
LOCATION '/seismic/ml/model_registry/';

CREATE EXTERNAL TABLE IF NOT EXISTS model_labels (
  model_name STRING,
  entity_id STRING,
  event_ms BIGINT,
  label DOUBLE,
  label_status STRING,
  label_available_ms BIGINT,
  label_source STRING,
  label_version STRING)
STORED AS PARQUET
LOCATION '/seismic/ml/model_labels/';

CREATE EXTERNAL TABLE IF NOT EXISTS model_evaluations (
  model_name STRING,
  model_version STRING,
  run_id STRING,
  entity_id STRING,
  event_ms BIGINT,
  prediction DOUBLE,
  baseline DOUBLE,
  label DOUBLE,
  evaluation_reason STRING,
  label_available_ms BIGINT,
  previous_label DOUBLE,
  label_version_before STRING,
  label_version_after STRING,
  squared_error DOUBLE,
  baseline_squared_error DOUBLE,
  evaluated_at_ms BIGINT)
STORED AS PARQUET
LOCATION '/seismic/ml/model_evaluations/';
