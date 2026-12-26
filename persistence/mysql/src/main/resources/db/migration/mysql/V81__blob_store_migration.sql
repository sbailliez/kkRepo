-- Online File-to-S3 blob store migration tables and Docker upload chunk store tracking.
-- MySQL auto-commits each DDL statement, so every alteration is guarded via information_schema.

SET @kkrepo_docker_chunk_store_sql = (
  SELECT IF(
    COUNT(*) = 0,
    'ALTER TABLE docker_upload_chunk ADD COLUMN blob_store_id BIGINT UNSIGNED NULL AFTER session_uuid',
    'SELECT 1')
  FROM information_schema.columns
  WHERE table_schema = DATABASE()
    AND table_name = 'docker_upload_chunk'
    AND column_name = 'blob_store_id'
);
PREPARE kkrepo_docker_chunk_store_stmt FROM @kkrepo_docker_chunk_store_sql;
EXECUTE kkrepo_docker_chunk_store_stmt;
DEALLOCATE PREPARE kkrepo_docker_chunk_store_stmt;

SET @kkrepo_docker_chunk_store_idx_sql = (
  SELECT IF(
    COUNT(*) = 0,
    'ALTER TABLE docker_upload_chunk ADD INDEX idx_docker_upload_chunk_blob_store (blob_store_id), ALGORITHM=INPLACE, LOCK=NONE',
    'SELECT 1')
  FROM information_schema.statistics
  WHERE table_schema = DATABASE()
    AND table_name = 'docker_upload_chunk'
    AND index_name = 'idx_docker_upload_chunk_blob_store'
);
PREPARE kkrepo_docker_chunk_store_idx_stmt FROM @kkrepo_docker_chunk_store_idx_sql;
EXECUTE kkrepo_docker_chunk_store_idx_stmt;
DEALLOCATE PREPARE kkrepo_docker_chunk_store_idx_stmt;

SET @kkrepo_docker_chunk_store_fk_sql = (
  SELECT IF(
    COUNT(*) = 0,
    'ALTER TABLE docker_upload_chunk ADD CONSTRAINT fk_docker_upload_chunk_blob_store FOREIGN KEY (blob_store_id) REFERENCES blob_store (id) ON DELETE SET NULL',
    'SELECT 1')
  FROM information_schema.table_constraints
  WHERE table_schema = DATABASE()
    AND table_name = 'docker_upload_chunk'
    AND constraint_name = 'fk_docker_upload_chunk_blob_store'
);
PREPARE kkrepo_docker_chunk_store_fk_stmt FROM @kkrepo_docker_chunk_store_fk_sql;
EXECUTE kkrepo_docker_chunk_store_fk_stmt;
DEALLOCATE PREPARE kkrepo_docker_chunk_store_fk_stmt;

CREATE TABLE IF NOT EXISTS blob_store_migration_job (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  source_blob_store_id BIGINT UNSIGNED NULL,
  source_blob_store_name VARCHAR(200) NOT NULL,
  target_blob_store_id BIGINT UNSIGNED NULL,
  target_blob_store_name VARCHAR(200) NOT NULL,
  status VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  phase VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  concurrency INT NOT NULL DEFAULT 4,
  bandwidth_limit_bytes_per_sec BIGINT NOT NULL DEFAULT 0,
  backfill_missing_sha256 BOOLEAN NOT NULL DEFAULT FALSE,
  verify_sample_percent INT NOT NULL DEFAULT 100,
  total_blobs BIGINT UNSIGNED NOT NULL DEFAULT 0,
  total_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
  migrated_blobs BIGINT UNSIGNED NOT NULL DEFAULT 0,
  migrated_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
  failed_blobs BIGINT UNSIGNED NOT NULL DEFAULT 0,
  skipped_blobs BIGINT UNSIGNED NOT NULL DEFAULT 0,
  verified_blobs BIGINT UNSIGNED NOT NULL DEFAULT 0,
  cleaned_blobs BIGINT UNSIGNED NOT NULL DEFAULT 0,
  cleaned_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
  switched_at DATETIME(3) NULL,
  completed_at DATETIME(3) NULL,
  rolled_back_at DATETIME(3) NULL,
  cleaned_up_at DATETIME(3) NULL,
  created_by VARCHAR(255) NULL,
  last_error VARCHAR(2048) NULL,
  preflight_json JSON NULL,
  report_json JSON NULL,
  switched_repository_ids_json JSON NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  KEY idx_blob_store_migration_job_status (status, updated_at),
  KEY idx_blob_store_migration_job_source (source_blob_store_id),
  KEY idx_blob_store_migration_job_target (target_blob_store_id),
  CONSTRAINT fk_bsm_job_source_store FOREIGN KEY (source_blob_store_id) REFERENCES blob_store (id) ON DELETE SET NULL,
  CONSTRAINT fk_bsm_job_target_store FOREIGN KEY (target_blob_store_id) REFERENCES blob_store (id) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS blob_store_migration_lock (
  blob_store_id BIGINT UNSIGNED NOT NULL,
  job_id BIGINT UNSIGNED NOT NULL,
  role VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (blob_store_id),
  KEY idx_bsm_lock_job (job_id),
  CONSTRAINT fk_bsm_lock_store FOREIGN KEY (blob_store_id) REFERENCES blob_store (id) ON DELETE RESTRICT,
  CONSTRAINT fk_bsm_lock_job FOREIGN KEY (job_id) REFERENCES blob_store_migration_job (id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS blob_store_migration_item (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  job_id BIGINT UNSIGNED NOT NULL,
  asset_blob_id BIGINT UNSIGNED NOT NULL,
  source_blob_store_id BIGINT UNSIGNED NOT NULL,
  source_blob_ref VARCHAR(1024) NOT NULL,
  source_object_key VARCHAR(2048) NOT NULL,
  source_object_key_hash BINARY(32) NOT NULL,
  target_blob_store_id BIGINT UNSIGNED NOT NULL,
  target_blob_ref VARCHAR(1024) NULL,
  target_object_key VARCHAR(2048) NULL,
  target_object_key_hash BINARY(32) NULL,
  target_multipart_id VARCHAR(512) NULL,
  sha256 CHAR(64) NULL,
  size BIGINT UNSIGNED NOT NULL,
  status VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  attempt_count INT NOT NULL DEFAULT 0,
  lease_owner VARCHAR(255) NULL,
  lease_until DATETIME(3) NULL,
  last_error VARCHAR(2048) NULL,
  copied_at DATETIME(3) NULL,
  verified_at DATETIME(3) NULL,
  cleaned_at DATETIME(3) NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  UNIQUE KEY uk_bsm_item_job_blob (job_id, asset_blob_id),
  KEY idx_bsm_item_claim (job_id, status, lease_until, id),
  KEY idx_bsm_item_status (job_id, status),
  CONSTRAINT fk_bsm_item_job FOREIGN KEY (job_id) REFERENCES blob_store_migration_job (id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS blob_store_migration_node (
  node_id VARCHAR(255) NOT NULL,
  app_version VARCHAR(128) NOT NULL,
  schema_version VARCHAR(64) NOT NULL,
  last_heartbeat_at DATETIME(3) NOT NULL,
  probe_results_json JSON NULL,
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (node_id),
  KEY idx_bsm_node_heartbeat (last_heartbeat_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
