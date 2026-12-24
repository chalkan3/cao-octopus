ALTER TABLE audit_events ADD COLUMN session_id VARBINARY(32) NULL;
CREATE INDEX audit_events_session_target ON audit_events(session_id, target, event_id);
