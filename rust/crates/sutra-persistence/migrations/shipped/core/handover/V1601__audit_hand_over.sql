-- Audit records of committed steps on their way to their audit store: written by the step's own transaction, deleted once the
-- store has them. One row a pass and store. No store of audit: rows live for one shipping round.
CREATE TABLE audit_hand_over (
  sink          VARCHAR(16)  NOT NULL,
  id            BIGINT       GENERATED ALWAYS AS IDENTITY,
  deployment_id VARCHAR(64)  NOT NULL,
  instance_id   UUID         NOT NULL,
  record_count  INTEGER      NOT NULL,
  byte_count    INTEGER      NOT NULL,
  records       TEXT         NOT NULL,
  handed_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
  PRIMARY KEY (sink, id)
) WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 5000, autovacuum_vacuum_cost_delay = 0,
        autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 5000,
        toast.autovacuum_vacuum_scale_factor = 0, toast.autovacuum_vacuum_threshold = 5000,
        toast.autovacuum_vacuum_cost_delay = 0);
-- What an erasure, a migration and a reader that waits ask for.
CREATE INDEX audit_hand_over_instance ON audit_hand_over (instance_id);
-- One row a store: how far its shipping is. `source` names the stream of these records where a store tells streams apart.
CREATE TABLE audit_hand_over_state (
  sink           VARCHAR(16) PRIMARY KEY,
  source         UUID        NOT NULL DEFAULT gen_random_uuid(),
  last_reference VARCHAR(64),
  last_id        BIGINT      NOT NULL DEFAULT 0,
  shipped_at     TIMESTAMPTZ
) WITH (fillfactor = 50);
ALTER TABLE audit_hand_over ENABLE ROW LEVEL SECURITY;
CREATE POLICY audit_hand_over_deployment_iso ON audit_hand_over
  USING (deployment_id = current_setting('sutra.deployment_id', true));
