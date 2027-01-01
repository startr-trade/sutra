-- sutra:no-transaction
-- The indexes of named audit points, over the point rows only: by key and by correlation key.
-- No statement here blocks reads or writes, and each can be repeated.
DROP INDEX CONCURRENTLY IF EXISTS audit_event_point_key;
CREATE INDEX CONCURRENTLY audit_event_point_key ON audit_event (point_key, id) WHERE point IS NOT NULL;
DROP INDEX CONCURRENTLY IF EXISTS audit_event_point_correlation;
CREATE INDEX CONCURRENTLY audit_event_point_correlation
  ON audit_event USING gin (correlation_json jsonb_path_ops) WHERE point IS NOT NULL;
