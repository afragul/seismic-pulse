-- Kontrat dışı tablolarımız (kontrat tabloları: contract/contract.hql).
-- live = Avro (zamanlar BIGINT ms), bounded = Parquet (zamanlar ek olarak TIMESTAMP).

CREATE EXTERNAL TABLE IF NOT EXISTS late_chunks_avro (
  run_id STRING, seed_id STRING, late_start_ms BIGINT, n_samples INT, emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/late_chunks_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS triggers_pq (
  run_id STRING, trigger_id STRING, seed_id STRING, kind STRING, trigger_event_ms BIGINT,
  peak_ratio DOUBLE, emitted_wall_ms BIGINT, trigger_event_ts TIMESTAMP)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/triggers_pq/';

CREATE EXTERNAL TABLE IF NOT EXISTS station_health_pq (
  run_id STRING, seed_id STRING, minute_event_ms BIGINT, chunks INT, duplicates INT, chunks_too_late INT,
  gap_seconds DOUBLE, mean_delay_ms BIGINT, minute_event_ts TIMESTAMP)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/station_health_pq/';

CREATE EXTERNAL TABLE IF NOT EXISTS late_chunks_pq (
  run_id STRING, seed_id STRING, late_start_ms BIGINT, n_samples INT, emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/late_chunks_pq/';

-- UC1 -> UC4: her TRIGGER_ON'dan sonraki 3 s P penceresinin Pd ve tau_c'si
CREATE EXTERNAL TABLE IF NOT EXISTS p3s_features_avro (
  run_id STRING, trigger_id STRING, seed_id STRING, trigger_event_ms BIGINT, pd DOUBLE, tauc DOUBLE,
  ready_event_ms BIGINT, received_wall_ms BIGINT, emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/p3s_features_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS p3s_features_pq (
  run_id STRING, trigger_id STRING, seed_id STRING, trigger_event_ms BIGINT, pd DOUBLE, tauc DOUBLE,
  ready_event_ms BIGINT, received_wall_ms BIGINT, emitted_wall_ms BIGINT, trigger_event_ts TIMESTAMP)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/p3s_features_pq/';

-- UC2 (bounded) ve UC4 (bounded) Parquet karşılıkları; live tablolar kontratta (candidates_avro, predictions_avro)
CREATE EXTERNAL TABLE IF NOT EXISTS candidates_pq (
  run_id STRING, candidate_id STRING, state STRING, first_trigger_event_ms BIGINT, stations ARRAY<STRING>,
  catalog_event_id STRING, catalog_version INT, event_ms BIGINT, n_stations INT, emitted_wall_ms BIGINT,
  first_trigger_event_ts TIMESTAMP)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/candidates_pq/';

CREATE EXTERNAL TABLE IF NOT EXISTS predictions_pq (
  run_id STRING, entity_id STRING, features MAP<STRING,DOUBLE>, prediction DOUBLE, baseline DOUBLE,
  alerted BOOLEAN, is_warmup BOOLEAN, event_ms BIGINT, third_chunk_arrival_wall_ms BIGINT, ready_wall_ms BIGINT,
  emitted_wall_ms BIGINT, first_trigger_event_ms BIGINT, stations ARRAY<STRING>, event_ts TIMESTAMP)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/predictions_pq/';

-- UC2 batch istatistikleri (geç/duplicate tetik, saatler, açık aday sayısı)
CREATE EXTERNAL TABLE IF NOT EXISTS uc2_stats_avro (run_id STRING, stats_json STRING, emitted_wall_ms BIGINT, batch_id BIGINT)
PARTITIONED BY (dt STRING) STORED AS AVRO LOCATION '/seismic/live/uc2_stats_avro/';

-- UC3 live profil karşılığı (bounded kontrat tablosu: region_profiles_pq)
CREATE EXTERNAL TABLE IF NOT EXISTS region_profiles_avro (
  run_id STRING, region_cell STRING, slot_start_ms BIGINT,
  n_1d INT, n_7d INT, n_30d INT, n_m3_30d INT,
  max_mag_7d DOUBLE, hours_since_m3 DOUBLE, rate_ratio_7d DOUBLE, fault_km DOUBLE,
  is_warmup BOOLEAN, emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/region_profiles_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS uc3_stats_avro (
  run_id STRING, stats_json STRING, emitted_wall_ms BIGINT, batch_id BIGINT)
PARTITIONED BY (dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/uc3_stats_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS uc3_stats_pq (
  run_id STRING, stats_json STRING, emitted_wall_ms BIGINT, batch_id BIGINT)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/uc3_stats_pq/';

-- Ortak ML platformu tabloları (ödev 4.5: model_name kolonlu)
CREATE EXTERNAL TABLE IF NOT EXISTS ml_training_sets_pq (
  run_id STRING, entity_id STRING, event_ms BIGINT, event_ts TIMESTAMP,
  features MAP<STRING,DOUBLE>, base_rate DOUBLE,
  label_status STRING, label INT, is_warmup BOOLEAN)
PARTITIONED BY (model_name STRING, split STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/ml_training_sets_pq/';

CREATE EXTERNAL TABLE IF NOT EXISTS model_registry_pq (
  run_id STRING, model_version STRING, model_type STRING, feature_version STRING,
  hdfs_path STRING, train_window STRING, val_window STRING, metrics_json STRING,
  created_at TIMESTAMP)
PARTITIONED BY (model_name STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/model_registry_pq/';

CREATE EXTERNAL TABLE IF NOT EXISTS ml_labels_pq (
  run_id STRING, entity_id STRING, event_ms BIGINT, label_cutoff_ms BIGINT,
  label_status STRING, label DOUBLE, evaluated_at_ms BIGINT)
PARTITIONED BY (model_name STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/ml_labels_pq/';

CREATE EXTERNAL TABLE IF NOT EXISTS ml_evaluation_pq (
  run_id STRING, model_version STRING, split STRING, n_mature BIGINT, n_pending BIGINT,
  brier DOUBLE, brier_base_rate DOUBLE, brier_skill DOUBLE, mae DOUBLE,
  calibration_json STRING, evaluated_at TIMESTAMP)
PARTITIONED BY (model_name STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/ml_evaluation_pq/';
