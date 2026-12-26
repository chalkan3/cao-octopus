ALTER TABLE plans ADD COLUMN verify_cmd TEXT NULL;
ALTER TABLE plans ADD COLUMN verify_timeout_seconds INT UNSIGNED NOT NULL DEFAULT 300;
ALTER TABLE tasks MODIFY COLUMN status ENUM('pending','leased','succeeded','retry_wait','dead','verification_failed');
