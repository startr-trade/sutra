-- sutra:no-transaction
-- The indexes of rows by engine: the age retention reads one engine's rows in the order of their
-- time, and the rows without an engine are found without reading the others. The index on
-- (deployment_id, at) is replaced by the first. No statement here blocks reads or writes, and each
-- can be repeated.
DROP INDEX CONCURRENTLY IF EXISTS audit_event_engine_at;
CREATE INDEX CONCURRENTLY audit_event_engine_at ON audit_event (deployment_id, engine, at);
DROP INDEX CONCURRENTLY IF EXISTS audit_event_without_engine;
CREATE INDEX CONCURRENTLY audit_event_without_engine ON audit_event (deployment_id, instance_id) WHERE engine = 0;
DROP INDEX CONCURRENTLY IF EXISTS audit_event_tenant_at;
