CREATE TABLE IF NOT EXISTS data_source_registry (
 source_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 channel VARBINARY(64) NOT NULL,
 project VARBINARY(512) NOT NULL,
 owner_node VARBINARY(255),
 owner_until DATETIME(6),
 UNIQUE KEY origin (channel, project)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS data_candidate (
 item_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 source_id BIGINT UNSIGNED NOT NULL,
 kind VARBINARY(64) NOT NULL,
 native_key VARBINARY(2048) NOT NULL,
 url TEXT NOT NULL,
 rights_url TEXT NULL,
 domain VARCHAR(255) NULL,
 primary_language VARCHAR(128) NULL,
 type VARCHAR(128) NULL,
 expected_bytes BIGINT UNSIGNED NULL,
 public_date DATE NULL,
 author VARCHAR(255) NULL,
 vuln_related TINYINT(1) NULL,
 metadata_note JSON NULL,
 native_key_sha256 BINARY(32) NOT NULL,
 text_id BIGINT UNSIGNED,
 lease_until DATETIME(6),
 next_run_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 rights_location TEXT,
 status VARCHAR(32) NOT NULL DEFAULT 'queued',
 worker VARCHAR(255),
 reason TEXT,
 attempts INT NOT NULL DEFAULT 0,
 raw_location TEXT,
 boundary_note JSON,
 processing_note JSON,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
 UNIQUE KEY native_object (source_id, kind, native_key_sha256),
 KEY queue (status, item_id),
 KEY source_queue (source_id, status, item_id),
 KEY ready (status, next_run_at),
 KEY by_text (text_id),
 KEY expired (status, lease_until)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS data_collection_attempt (
 attempt_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 item_id BIGINT UNSIGNED NOT NULL,
 worker VARCHAR(255) NOT NULL,
 started_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 ended_at DATETIME(6),
 outcome VARCHAR(32) NOT NULL DEFAULT 'working',
 reason TEXT,
 requests INT NOT NULL DEFAULT 0,
 bytes_in BIGINT UNSIGNED NOT NULL DEFAULT 0,
 rights_requests INT UNSIGNED NOT NULL DEFAULT 0,
 rights_bytes_in BIGINT UNSIGNED NOT NULL DEFAULT 0,
 raw_key TEXT,
 rights_key TEXT,
 boundary_note JSON,
 KEY by_item(item_id,attempt_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS data_text (
 text_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 text_sha256 BINARY(32) NOT NULL UNIQUE,
 text_bytes BIGINT UNSIGNED NOT NULL,
 line_breaks BIGINT UNSIGNED NOT NULL,
 token_count BIGINT UNSIGNED NOT NULL,
 text_location VARCHAR(128) NOT NULL,
 content_status VARCHAR(32) NOT NULL DEFAULT 'pending_review',
 dedup_state ENUM('pending','checked') NOT NULL DEFAULT 'pending',
 KEY pending (dedup_state,text_id),
 KEY by_length (text_bytes,line_breaks)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS data_text_signature (
 text_id BIGINT UNSIGNED PRIMARY KEY,
 sig_blob VARBINARY(4096) NOT NULL,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS data_pair_review_task (
 task_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 text_id_a BIGINT UNSIGNED NOT NULL,
 text_id_b BIGINT UNSIGNED NOT NULL,
 sha_a BINARY(32) NOT NULL,
 sha_b BINARY(32) NOT NULL,
 evidence_key VARCHAR(255) NULL,
 evidence_sha256 BINARY(32) NULL,
 hit_summary JSON NULL,
 status VARCHAR(32) NOT NULL DEFAULT 'queued',
 worker VARCHAR(255),
 attempt_no INT UNSIGNED NOT NULL DEFAULT 0,
 lease_until DATETIME(6),
 next_run_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 last_error TEXT,
 result_review_id BIGINT UNSIGNED,
 UNIQUE KEY pair (text_id_a,text_id_b),
 KEY by_second (text_id_b,status),
 CHECK (text_id_a < text_id_b),
 KEY ready (status,next_run_at),
 KEY expired (status,lease_until)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS data_review (
 review_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 item_id BIGINT UNSIGNED,
 text_id BIGINT UNSIGNED,
 related_text_id BIGINT UNSIGNED,
 related_item_id BIGINT UNSIGNED,
 check_name VARCHAR(64) NOT NULL,
 result VARCHAR(32) NOT NULL,
 reason MEDIUMTEXT NOT NULL,
 checked_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 KEY by_item (item_id,text_id,check_name),
 KEY by_text (text_id),
 KEY by_related (related_text_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS data_selection (
 text_id BIGINT UNSIGNED PRIMARY KEY,
 item_id BIGINT UNSIGNED NOT NULL UNIQUE,
 review_id BIGINT UNSIGNED NOT NULL,
 selected_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS output_delivery_batch (
 batch_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 name VARBINARY(128) NOT NULL UNIQUE,
 directory VARBINARY(2048) NOT NULL UNIQUE,
 scope VARCHAR(32) NOT NULL,
 status VARCHAR(32) NOT NULL DEFAULT 'writing',
 rows_per_part INT UNSIGNED NOT NULL,
 requested_ids JSON NOT NULL,
 external_status VARCHAR(32) NOT NULL DEFAULT 'not_submitted',
 reason TEXT,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS output_delivery_sample (
 item_id BIGINT UNSIGNED PRIMARY KEY,
 text_id BIGINT UNSIGNED NOT NULL UNIQUE,
 batch_id BIGINT UNSIGNED NOT NULL,
 review_id BIGINT UNSIGNED NOT NULL,
 part_no INT UNSIGNED NOT NULL,
 line_no INT UNSIGNED NOT NULL,
 UNIQUE KEY position (batch_id,part_no,line_no)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS output_delivery_part (
 batch_id BIGINT UNSIGNED NOT NULL,
 part_no INT UNSIGNED NOT NULL,
 status VARCHAR(32) NOT NULL DEFAULT 'writing',
 row_count BIGINT UNSIGNED,
 file_bytes BIGINT UNSIGNED,
 total_tokens BIGINT UNSIGNED,
 PRIMARY KEY (batch_id,part_no)
) ENGINE=InnoDB;
