ALTER TABLE outcomes MODIFY COLUMN run_id VARCHAR(128) NULL;
ALTER TABLE outcomes ADD COLUMN session_name VARCHAR(255) NULL;
ALTER TABLE outcomes ADD COLUMN workflow_name VARCHAR(255) NULL;
ALTER TABLE outcomes ADD COLUMN agent_profile VARCHAR(128) NULL;
ALTER TABLE outcomes ADD COLUMN source_terminal_id VARCHAR(8) NULL;
CREATE INDEX outcomes_session_created ON outcomes(session_name, created_at);
