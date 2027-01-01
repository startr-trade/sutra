-- A row of an erased instance that is written afterwards loses its point's key, fields and
-- correlation keys too; the point's name and node stay. And the view that readers of points use.
-- One transaction. No row of audit_event is read or changed.
CREATE OR REPLACE FUNCTION audit_event_register_deployment() RETURNS trigger
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
DECLARE ids uuid[]; former text;
BEGIN
  PERFORM audit_touch_deployments(
      ARRAY(SELECT DISTINCT w.deployment_id::text FROM written w WHERE w.engine = e.engine), e.engine)
    FROM (SELECT DISTINCT engine FROM written ORDER BY engine) e;
  ids := ARRAY(SELECT DISTINCT w.instance_id FROM written w WHERE w.instance_id IS NOT NULL);
  -- By array, so that the primary key serves however many marks there are.
  ids := ARRAY(SELECT DISTINCT m.instance_id FROM audit_erasure m WHERE m.instance_id = ANY(ids));
  IF cardinality(ids) > 0 THEN
    former := COALESCE(current_setting('sutra.audit_across', true), '');
    PERFORM set_config('sutra.audit_across', 'on', true);
    UPDATE audit_event a SET
      -- A media reference stays: it points to an object that is still to be deleted.
      payload_json = CASE WHEN a.payload_json LIKE '{"media":%' THEN a.payload_json ELSE '{}' END,
      diagnostic_json = CASE WHEN a.event_type = 'INSTANCE_FAILED' AND a.diagnostic_json IS NOT NULL
        THEN '{"error":"[' || COALESCE(a.diagnostic_code,
          substring(a.diagnostic_json from '^\{"error":"\[([A-Za-z0-9_.-]+)\]'), '') || ']"}'
        ELSE a.diagnostic_json END,
      point_key = NULL,
      fields_json = NULL,
      correlation_json = NULL,
      clear_erased_at = CASE WHEN a.redaction_off THEN COALESCE(a.clear_erased_at, now()) ELSE a.clear_erased_at END
     WHERE a.id = ANY(ARRAY(SELECT w.id FROM written w WHERE w.instance_id = ANY(ids)
                              AND EXISTS (SELECT 1 FROM audit_erasure m
                                           WHERE m.instance_id = w.instance_id AND m.engine = w.engine)));
    PERFORM set_config('sutra.audit_across', former, true);
  END IF;
  RETURN NULL;
END $$;

-- The view readers use. Its columns are a contract; the table's are not.
CREATE VIEW audit_point AS
  SELECT id, engine, deployment_id, instance_id, seq, at, node_id, point AS name, point_key AS key,
         fields_json AS fields, correlation_json AS correlation, trace_id, diagnostic_json AS diagnostic,
         undecided, redaction_off, spool_ref
    FROM audit_event WHERE point IS NOT NULL;
