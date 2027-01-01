-- An erasure leaves a mark for the instance, and a row of a marked instance is emptied as it is
-- written, by whoever writes it: rows of an erased instance can arrive afterwards, carried over by
-- a migration or shipped by a replica that still held them in its spool.
--
-- PostgreSQL only, like V202 to V210. No lock is taken on audit_event.
CREATE TABLE audit_erasure (instance_id UUID PRIMARY KEY, erased_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX audit_erasure_at ON audit_erasure (erased_at);
-- Opaque ids and a time, so no row-level security. The functions run with the owner's rights: a role that writes audit
-- rows needs no right on the table. Any role may ask; only a role that may empty a payload by hand may set a mark, and
-- only one that may delete audit rows may take marks away. session_user is the role that logged in: current_user is the
-- owner in here.
CREATE FUNCTION audit_mark_erased(erased uuid) RETURNS void
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
  IF NOT has_column_privilege(session_user, 'audit_event', 'payload_json', 'UPDATE') THEN
    RAISE EXCEPTION 'role % may not mark an instance as erased: it has no UPDATE on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  INSERT INTO audit_erasure (instance_id) VALUES (erased)
    ON CONFLICT (instance_id) DO UPDATE SET erased_at = now();
END $$;
CREATE FUNCTION audit_is_erased(asked uuid) RETURNS boolean
  LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
  RETURN EXISTS (SELECT 1 FROM audit_erasure e WHERE e.instance_id = asked);
END $$;
CREATE FUNCTION audit_forget_erased(older_than double precision) RETURNS bigint
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
DECLARE gone bigint;
BEGIN
  IF NOT has_table_privilege(session_user, 'audit_event', 'DELETE') THEN
    RAISE EXCEPTION 'role % may not forget erasures: it has no DELETE on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  DELETE FROM audit_erasure WHERE erased_at < now() - make_interval(secs => older_than);
  GET DIAGNOSTICS gone = ROW_COUNT;
  RETURN gone;
END $$;

-- The statement trigger of V208, which now also empties the rows of erased instances. A mark is
-- applied after each insert statement, by one probe for all the instances of the statement; a probe
-- for each row costs too much. Every row of an instance holds the instance's journal lock by then
-- (the row trigger of V203), which the erasure takes before it sets the mark. The function is
-- VOLATILE, so each query in it has a snapshot of its own and sees a mark committed since the
-- writer's transaction began. The UPDATE stands here and not in a function of its own: one with the
-- owner's rights that takes row ids could be called by any role that can connect, and a trigger
-- function cannot be called.
CREATE OR REPLACE FUNCTION audit_event_register_deployment() RETURNS trigger
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
DECLARE ids uuid[];
BEGIN
  PERFORM audit_touch_deployments(ARRAY(SELECT DISTINCT deployment_id::text FROM written), NULL);
  ids := ARRAY(SELECT DISTINCT w.instance_id FROM written w WHERE w.instance_id IS NOT NULL);
  -- By array, so that the primary key serves however many marks there are.
  ids := ARRAY(SELECT m.instance_id FROM audit_erasure m WHERE m.instance_id = ANY(ids));
  IF cardinality(ids) > 0 THEN
    UPDATE audit_event a SET
      -- A media reference stays: it points to an object that is still to be deleted.
      payload_json = CASE WHEN a.payload_json LIKE '{"media":%' THEN a.payload_json ELSE '{}' END,
      diagnostic_json = CASE WHEN a.event_type = 'INSTANCE_FAILED' AND a.diagnostic_json IS NOT NULL
        THEN '{"error":"[' || COALESCE(a.diagnostic_code,
          substring(a.diagnostic_json from '^\{"error":"\[([A-Za-z0-9_.-]+)\]'), '') || ']"}'
        ELSE a.diagnostic_json END,
      clear_erased_at = CASE WHEN a.redaction_off THEN COALESCE(a.clear_erased_at, now()) ELSE a.clear_erased_at END
     WHERE a.id = ANY(ARRAY(SELECT w.id FROM written w WHERE w.instance_id = ANY(ids)));
  END IF;
  RETURN NULL;
END $$;
