-- sutra:no-transaction
-- The replay dedup of the engine's events takes the attempt as well. An instance can write one
-- number twice in different passes (a resumed instance that had failed, an engine database
-- restored to an earlier moment), and both passes are kept; a record shipped twice carries the
-- same attempt and is still dropped. Events a transport writes, and the engine's events whose type
-- carries a '.', stay outside it.
--
-- The new index exists before the old one goes. It is weaker than the old one, so its build cannot
-- fail on stored rows. The two partial indexes serve the removal of an undecided cancel and of
-- records written in clear.
--
-- Runs outside a transaction so the indexes are built without blocking reads or writes. Every
-- statement is safe to repeat. PostgreSQL only.
DROP INDEX CONCURRENTLY IF EXISTS audit_event_seq_attempt_unique;
CREATE UNIQUE INDEX CONCURRENTLY audit_event_seq_attempt_unique ON audit_event
  (deployment_id, instance_id, seq, COALESCE(attempt_id, '')) WHERE event_type NOT LIKE '%.%';
DROP INDEX CONCURRENTLY IF EXISTS audit_event_seq_unique;
DROP INDEX CONCURRENTLY IF EXISTS audit_event_undecided;
CREATE INDEX CONCURRENTLY audit_event_undecided ON audit_event (deployment_id, instance_id) WHERE undecided IS NOT NULL;
DROP INDEX CONCURRENTLY IF EXISTS audit_event_clear;
CREATE INDEX CONCURRENTLY audit_event_clear ON audit_event (deployment_id, id) WHERE redaction_off AND clear_erased_at IS NULL;
