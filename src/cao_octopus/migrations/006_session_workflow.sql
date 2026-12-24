ALTER TABLE plans ADD COLUMN session_id VARBINARY(32) NOT NULL DEFAULT '', DROP PRIMARY KEY, ADD PRIMARY KEY (session_id, plan_id);
ALTER TABLE tasks ADD COLUMN session_id VARBINARY(32) NOT NULL DEFAULT '', ADD COLUMN parent_task_id VARCHAR(128), ADD COLUMN root_task_id VARCHAR(128), DROP PRIMARY KEY, ADD PRIMARY KEY (session_id, task_id), ADD INDEX session_task_order (session_id, updated_at, task_id);
ALTER TABLE leases ADD COLUMN session_id VARBINARY(32) NOT NULL DEFAULT '', DROP PRIMARY KEY, ADD PRIMARY KEY (session_id, task_id);
