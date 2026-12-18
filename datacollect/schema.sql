CREATE TABLE IF NOT EXISTS data_source_registry (
 source_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 channel VARBINARY(64) NOT NULL,
 project VARBINARY(512) NOT NULL,
 UNIQUE KEY origin (channel, project)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS data_candidate (
 item_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 source_id BIGINT UNSIGNED NOT NULL,
 kind VARBINARY(64) NOT NULL,
 native_key VARBINARY(2048) NOT NULL,
 url TEXT NOT NULL,
 rights_url TEXT NOT NULL,
 domain VARCHAR(255) NOT NULL,
 primary_language VARCHAR(128) NOT NULL,
 type VARCHAR(128) NOT NULL,
 expected_bytes BIGINT UNSIGNED NOT NULL,
 public_date DATE NULL,
 author VARCHAR(255) NULL,
 vuln_related TINYINT(1) NULL,
 metadata_note JSON NULL,
 sample_group VARCHAR(32) NOT NULL DEFAULT 'pilot',
 status VARCHAR(32) NOT NULL DEFAULT 'queued',
 worker VARCHAR(255),
 reason TEXT,
 attempts INT NOT NULL DEFAULT 0,
 raw_location TEXT,
 text_location TEXT,
 boundary_note JSON,
 processing_note JSON,
 text_bytes BIGINT UNSIGNED,
 line_breaks BIGINT UNSIGNED,
 token_count BIGINT UNSIGNED,
 duplicate_of BIGINT UNSIGNED,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
 UNIQUE KEY native_object (source_id, kind, native_key),
 KEY queue (status, item_id),
 KEY text_candidates (text_bytes, line_breaks),
 FOREIGN KEY (source_id) REFERENCES data_source_registry(source_id)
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
 FOREIGN KEY (item_id) REFERENCES data_candidate(item_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS data_review (
 review_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 item_id BIGINT UNSIGNED NOT NULL,
 related_item_id BIGINT UNSIGNED,
 check_name VARCHAR(64) NOT NULL,
 result VARCHAR(32) NOT NULL,
 reason TEXT NOT NULL,
 checked_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 FOREIGN KEY (item_id) REFERENCES data_candidate(item_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS data_selection (
 item_id BIGINT UNSIGNED PRIMARY KEY,
 review_id BIGINT UNSIGNED NOT NULL,
 status VARCHAR(32) NOT NULL,
 selected_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 FOREIGN KEY (item_id) REFERENCES data_candidate(item_id),
 FOREIGN KEY (review_id) REFERENCES data_review(review_id),
 KEY inventory (status,item_id)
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
 batch_id BIGINT UNSIGNED NOT NULL,
 review_id BIGINT UNSIGNED NOT NULL,
 part_no INT UNSIGNED NOT NULL,
 line_no INT UNSIGNED NOT NULL,
 UNIQUE KEY position (batch_id,part_no,line_no),
 FOREIGN KEY (item_id) REFERENCES data_candidate(item_id),
 FOREIGN KEY (batch_id) REFERENCES output_delivery_batch(batch_id),
 FOREIGN KEY (review_id) REFERENCES data_review(review_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS output_delivery_part (
 batch_id BIGINT UNSIGNED NOT NULL,
 part_no INT UNSIGNED NOT NULL,
 status VARCHAR(32) NOT NULL DEFAULT 'writing',
 row_count BIGINT UNSIGNED,
 file_bytes BIGINT UNSIGNED,
 total_tokens BIGINT UNSIGNED,
 PRIMARY KEY (batch_id,part_no),
 FOREIGN KEY (batch_id) REFERENCES output_delivery_batch(batch_id)
) ENGINE=InnoDB;
