-- Seismic Pulse experiment 3 (v2 reprocessing) schema migration.
--
-- The v2 early-magnitude model adds one nullable, defaulted prediction field
-- (`max_log_pd`).  Existing v1 Avro and Parquet files were written before the
-- field existed; adding the column with ALTER TABLE lets the same external
-- Hive tables expose old v1 rows with max_log_pd = NULL (Avro schema
-- resolution / Parquet by-name lookup) while v2 rows carry the value.
--
-- Run once with beeline before querying v2 outputs (see configs/hive/
-- seismic_pulse_tables.hql for the full from-scratch DDL, which already
-- includes the column).  Re-running fails with "column already exists"; check
-- DESCRIBE first if unsure.

ALTER TABLE predictions_avro ADD COLUMNS (max_log_pd DOUBLE);
ALTER TABLE predictions_pq ADD COLUMNS (max_log_pd DOUBLE);
ALTER TABLE training_sets ADD COLUMNS (max_log_pd DOUBLE);
