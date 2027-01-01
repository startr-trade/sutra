-- The deployments the audit database holds rows of, so that retention can reach a deployment the
-- engine no longer serves. The engine's role is bound by row-level security on audit_event and
-- cannot list the ids from there; this table holds opaque ids, a time and a database identity, so
-- it carries no row-level security of its own.
--
-- engine_database says which engine database the rows' instances are in; 'several' once more than
-- one engine database has written rows of the deployment.
CREATE TABLE audit_deployment (
  deployment_id   VARCHAR(64) PRIMARY KEY,
  last_written_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  engine_database VARCHAR(64)
);

-- It writes only when there is something to write: the filter is in the SELECT. A filter on
-- DO UPDATE alone would still lock the deployment's row at every call and hold it to the commit,
-- so all writers of a deployment would run one after another. The row is refreshed at most once an
-- hour. SECURITY DEFINER: a role that writes audit rows needs no right on the table.
CREATE FUNCTION audit_touch_deployments(ids text[], db text) RETURNS void
  LANGUAGE sql SECURITY DEFINER SET search_path FROM CURRENT AS $$
  INSERT INTO audit_deployment AS d (deployment_id, last_written_at, engine_database)
  SELECT i.id, now(), db FROM (SELECT DISTINCT unnest(ids) AS id) i
   WHERE NOT EXISTS (SELECT 1 FROM audit_deployment k WHERE k.deployment_id = i.id
                       AND k.last_written_at >= now() - interval '1 hour'
                       AND (db IS NULL OR k.engine_database IN (db, 'several')))
   ORDER BY i.id
  ON CONFLICT (deployment_id) DO UPDATE SET last_written_at = now(),
    engine_database = CASE WHEN EXCLUDED.engine_database IS NULL THEN d.engine_database
                           WHEN d.engine_database IS NULL THEN EXCLUDED.engine_database
                           WHEN d.engine_database = EXCLUDED.engine_database THEN d.engine_database
                           ELSE 'several' END
$$;

-- For writers that do not call the function themselves.
CREATE FUNCTION audit_event_register_deployment() RETURNS trigger
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
  PERFORM audit_touch_deployments(
    ARRAY(SELECT DISTINCT deployment_id::text FROM written), NULL);
  RETURN NULL;
END
$$;

-- Created before the first fill, in the same transaction: creating it blocks writers of
-- audit_event until the commit, so no row falls between the two.
CREATE TRIGGER audit_event_register_deployment AFTER INSERT ON audit_event
  REFERENCING NEW TABLE AS written FOR EACH STATEMENT
  EXECUTE FUNCTION audit_event_register_deployment();

-- The first fill jumps from one deployment id to the next on the index audit_event_tenant_at, one
-- probe per deployment, so the block on writers is short on a large table.
WITH RECURSIVE ids(id) AS (
  (SELECT deployment_id FROM audit_event ORDER BY deployment_id LIMIT 1)
  UNION ALL
  SELECT (SELECT a.deployment_id FROM audit_event a
           WHERE a.deployment_id > i.id ORDER BY a.deployment_id LIMIT 1)
    FROM ids i WHERE i.id IS NOT NULL
)
INSERT INTO audit_deployment (deployment_id) SELECT id FROM ids WHERE id IS NOT NULL;
