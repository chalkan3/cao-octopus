CREATE TABLE IF NOT EXISTS edit_claims (
    claim_id CHAR(64) NOT NULL,
    session_id VARBINARY(32) NOT NULL,
    repository_id CHAR(64) NOT NULL,
    task_id VARCHAR(128) NOT NULL,
    attempt INT UNSIGNED NOT NULL,
    file_path VARCHAR(512) NOT NULL,
    file_path_hash CHAR(64) NOT NULL,
    scope VARCHAR(255) NOT NULL,
    scope_hash CHAR(64) NOT NULL,
    owner VARCHAR(128) NOT NULL,
    worktree_path VARCHAR(1024) NOT NULL,
    branch_name VARCHAR(128) NOT NULL,
    base_commit CHAR(64) NOT NULL,
    base_blob_sha CHAR(64),
    intent_summary VARCHAR(1024) NOT NULL,
    patch_sha CHAR(64),
    state VARCHAR(24) NOT NULL,
    ready_at DATETIME(6),
    created_at DATETIME(6) NOT NULL,
    updated_at DATETIME(6) NOT NULL,
    PRIMARY KEY (claim_id),
    UNIQUE KEY edit_claim_identity
        (session_id, task_id, attempt, file_path_hash, scope_hash),
    INDEX edit_claim_overlap
        (session_id, repository_id, file_path_hash, state, ready_at),
    INDEX edit_claim_queue
        (repository_id, state, ready_at, claim_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS file_leases (
    session_id VARBINARY(32) NOT NULL,
    repository_id CHAR(64) NOT NULL,
    file_path VARCHAR(512) NOT NULL,
    file_path_hash CHAR(64) NOT NULL,
    task_id VARCHAR(128) NOT NULL,
    attempt INT UNSIGNED NOT NULL,
    owner VARCHAR(128) NOT NULL,
    worktree_path VARCHAR(1024) NOT NULL,
    branch_name VARCHAR(128) NOT NULL,
    base_commit CHAR(64) NOT NULL,
    base_blob_sha CHAR(64),
    intent_summary VARCHAR(1024) NOT NULL,
    lease_token CHAR(32) NOT NULL,
    fencing_token BIGINT UNSIGNED NOT NULL,
    lease_expires_at DATETIME(6) NOT NULL,
    state VARCHAR(16) NOT NULL,
    created_at DATETIME(6) NOT NULL,
    updated_at DATETIME(6) NOT NULL,
    PRIMARY KEY (repository_id, file_path_hash),
    INDEX file_lease_expiry (lease_expires_at, state),
    INDEX file_lease_task (session_id, task_id, attempt, owner)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS edit_claim_events (
    event_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    session_id VARBINARY(32) NOT NULL,
    repository_id CHAR(64) NOT NULL,
    task_id VARCHAR(128) NOT NULL,
    attempt INT UNSIGNED NOT NULL,
    claim_id CHAR(64),
    file_path VARCHAR(512) NOT NULL,
    actor VARCHAR(128) NOT NULL,
    action VARCHAR(48) NOT NULL,
    details_json JSON NOT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (event_id),
    INDEX edit_events_session_task (session_id, task_id, attempt, event_id),
    INDEX edit_events_repository_file (repository_id, file_path, event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS integration_locks (
    repository_id CHAR(64) NOT NULL,
    session_id VARBINARY(32) NOT NULL,
    task_id VARCHAR(128) NOT NULL,
    owner VARCHAR(128) NOT NULL,
    target_branch VARCHAR(128) NOT NULL,
    lease_token CHAR(32) NOT NULL,
    fencing_token BIGINT UNSIGNED NOT NULL,
    lease_expires_at DATETIME(6) NOT NULL,
    updated_at DATETIME(6) NOT NULL,
    PRIMARY KEY (repository_id),
    INDEX integration_lock_expiry (lease_expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
