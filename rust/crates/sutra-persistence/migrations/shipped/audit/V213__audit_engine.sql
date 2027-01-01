-- Every audit row names the engine that wrote it, and the database keeps engines that share it
-- apart. A deployment id is derived from the package, so two engines that serve one package share
-- it, and the deployment alone separates nothing. 0 means that no engine is known: a row an older
-- version wrote. The column has a constant default, so no row is rewritten and the exclusive lock
-- lasts for a catalog change only.
--
-- A later audit script that reads or changes rows of audit_event begins with
-- SELECT set_config('sutra.audit_across', 'on', true); the policy below binds its role too.
ALTER TABLE audit_event ADD COLUMN engine BIGINT NOT NULL DEFAULT 0;

-- Who wrote without an engine, and when: an older version. The first entry stands for whatever
-- wrote before this script. It is made here, before the policy: from there on this script itself
-- would get the error below.
CREATE TABLE audit_older_writer (
  login           VARCHAR(63) NOT NULL,
  client          VARCHAR(64) NOT NULL,
  last_written_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (login, client)
);
INSERT INTO audit_older_writer (login, client)
  SELECT 'any', 'before the upgrade' WHERE EXISTS (SELECT 1 FROM audit_event);

-- The engine this session works for; 0 when it has not said.
CREATE FUNCTION audit_scope_engine() RETURNS bigint LANGUAGE sql STABLE AS $$
  SELECT COALESCE(NULLIF(current_setting('sutra.audit_engine', true), ''), '0')::bigint
$$;

-- Whether this session reads over engines and deployments. Raises when it has set neither that, nor
-- an engine, nor a deployment: the policy would hide every row, and a report or a backup would be
-- empty without a word. An older version sets the deployment and no engine. It calls no other
-- function of ours: pg_dump works with an empty search_path.
CREATE FUNCTION audit_scope_across() RETURNS boolean LANGUAGE plpgsql STABLE AS $$
BEGIN
  IF current_setting('sutra.audit_across', true) = 'on' THEN RETURN true; END IF;
  IF COALESCE(current_setting('sutra.audit_engine', true), '') = ''
     AND COALESCE(current_setting('sutra.deployment_id', true), '') = '' THEN
    RAISE EXCEPTION 'audit_event: this session has not said which engine it reads for'
      USING ERRCODE = 'insufficient_privilege',
            DETAIL = 'Row-level security would hide every row.',
            HINT = 'For a report or a backup over all engines set sutra.audit_across to on, for example PGOPTIONS=''-c sutra.audit_across=on''. pg_dump needs --enable-row-security as well.';
  END IF;
  RETURN false;
END $$;

-- One policy in place of the deployment one. Each value is read once for each statement (a
-- subselect), not for each row. Without a deployment the first half is never true, so the second is
-- always asked, and raises. Without WITH CHECK the same expression judges new rows.
DROP POLICY audit_event_deployment_iso ON audit_event;
CREATE POLICY audit_event_scope ON audit_event
  USING ((engine = (SELECT audit_scope_engine())
          AND deployment_id = (SELECT current_setting('sutra.deployment_id', true)))
         OR (SELECT audit_scope_across()));
ALTER TABLE audit_event FORCE ROW LEVEL SECURITY;

-- The row trigger numbers only what comes without a number: rows of an older version, transport
-- events, carried rows. The batch statement numbers its own (audit_open_journals).
DROP TRIGGER audit_event_ordinal ON audit_event;
CREATE TRIGGER audit_event_ordinal BEFORE INSERT ON audit_event FOR EACH ROW
  WHEN (NEW.ordinal IS NULL AND NEW.instance_id IS NOT NULL) EXECUTE FUNCTION audit_event_assign_ordinal();

-- The engines that have written, by the key on their rows and the name of their engine database.
CREATE TABLE audit_engine (
  engine                BIGINT PRIMARY KEY CHECK (engine <> 0),
  engine_database       VARCHAR(64) NOT NULL UNIQUE,
  first_seen_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_seen_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  seen_from             TEXT,        -- the server of the engine database: its address and start time
  seen_from_before      TEXT,
  moved_at              TIMESTAMPTZ, -- when seen_from last changed
  settled_at            TIMESTAMPTZ, -- when it had taken over the old rows of all its own instances
  adoption_done_at      TIMESTAMPTZ, -- when the adoption of rows without an engine had done its work
  adopted_rows          BIGINT NOT NULL DEFAULT 0,
  adopted_rows_reported BIGINT NOT NULL DEFAULT 0,
  adopted_deployments   TEXT[] NOT NULL DEFAULT '{}', -- of the rows not reported yet, as the two below
  adopted_oldest        TIMESTAMPTZ,
  adopted_newest        TIMESTAMPTZ
);

-- Notes the writers that set no engine: an older version.
CREATE FUNCTION audit_note_older_writer() RETURNS trigger
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
DECLARE who text := session_user; place text := COALESCE(host(inet_client_addr()), 'local');
BEGIN
  -- Once a minute, and never waiting for another writer: a note is not worth a deadlock.
  IF NOT EXISTS (SELECT 1 FROM audit_older_writer w WHERE w.login = who AND w.client = place
                   AND w.last_written_at > now() - interval '1 minute')
     AND pg_try_advisory_xact_lock(hashtextextended('audit_older_writer', 0)) THEN
    INSERT INTO audit_older_writer (login, client) VALUES (who, place)
      ON CONFLICT (login, client) DO UPDATE SET last_written_at = now();
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER audit_event_older_writer BEFORE INSERT OR UPDATE OR DELETE ON audit_event FOR EACH STATEMENT
  WHEN (COALESCE(current_setting('sutra.audit_engine', true), '') = ''
        AND COALESCE(current_setting('sutra.audit_across', true), '') <> 'on')
  EXECUTE FUNCTION audit_note_older_writer();

-- The list of deployments is one entry for each deployment and engine. Entries from before start
-- without an engine: what an older version recorded of engine databases proves only that one engine
-- served the deployment.
ALTER TABLE audit_deployment DROP CONSTRAINT audit_deployment_pkey, DROP COLUMN engine_database,
  ADD COLUMN engine BIGINT NOT NULL DEFAULT 0, ADD PRIMARY KEY (deployment_id, engine);
ALTER TABLE audit_erasure DROP CONSTRAINT audit_erasure_pkey,
  ADD COLUMN engine BIGINT NOT NULL DEFAULT 0,    -- the engine whose rows are emptied
  ADD COLUMN marked_by BIGINT NOT NULL DEFAULT 0, -- the engine that made the erasure
  ADD PRIMARY KEY (instance_id, engine, marked_by);

-- Functions that need more than the session's rows set sutra.audit_across for the statements that
-- need it and put the former value back before they return; an error rolls the setting back with
-- the transaction.

-- The number of a row without one, over all engines: an instance can have rows of several owners,
-- and a number counted without them would meet the unique index and drop the row.
CREATE OR REPLACE FUNCTION audit_event_assign_ordinal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE former text := COALESCE(current_setting('sutra.audit_across', true), '');
BEGIN
  IF NEW.instance_id IS NOT NULL THEN
    PERFORM pg_advisory_xact_lock(
      hashtextextended('audit_event:' || NEW.deployment_id || ':' || NEW.instance_id::text, 0));
    PERFORM set_config('sutra.audit_across', 'on', true);
    -- A new statement, so a new snapshot: it sees the rows of the writer this lock waited for.
    -- An ordered read of one row and not MAX(): a plan made while the table is small must still
    -- take the index of the instance's numbers. It cannot with MAX(), where an index on the
    -- deployment alone costs the same, and reads all the deployment's rows for each new one.
    NEW.ordinal := COALESCE((SELECT a.ordinal FROM audit_event a
        WHERE a.deployment_id = NEW.deployment_id AND a.instance_id = NEW.instance_id
          AND a.ordinal IS NOT NULL
        ORDER BY a.ordinal DESC LIMIT 1), 0) + 1;
    PERFORM set_config('sutra.audit_across', former, true);
  END IF;
  RETURN NEW;
END $$;

-- Takes the journal locks of the instances, in id order, then gives the last number of each over
-- all engines.
CREATE FUNCTION audit_open_journals(dep text, ids uuid[]) RETURNS TABLE (instance_id uuid, last_ordinal bigint)
  LANGUAGE plpgsql ROWS 50 AS $$
#variable_conflict use_column
DECLARE former text := COALESCE(current_setting('sutra.audit_across', true), '');
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended('audit_event:' || dep || ':' || i.id::text, 0))
    FROM (SELECT DISTINCT unnest(ids) AS id ORDER BY 1) i;
  PERFORM set_config('sutra.audit_across', 'on', true);
  -- A new query, so a new snapshot: it sees the rows of the writers the locks waited for.
  -- An ordered read of one row, for the reason given in audit_event_assign_ordinal().
  RETURN QUERY SELECT i.id, COALESCE((SELECT a.ordinal FROM audit_event a
      WHERE a.deployment_id = dep AND a.instance_id = i.id AND a.ordinal IS NOT NULL
      ORDER BY a.ordinal DESC LIMIT 1), 0)
    FROM (SELECT DISTINCT unnest(ids) AS id) i WHERE i.id IS NOT NULL;
  PERFORM set_config('sutra.audit_across', former, true);
END $$;

-- Puts the deployments on the list for one engine, writing only when there is something to write.
DROP FUNCTION audit_touch_deployments(text[], text);
CREATE FUNCTION audit_touch_deployments(ids text[], own bigint) RETURNS void
  LANGUAGE sql SECURITY DEFINER SET search_path FROM CURRENT AS $$
  INSERT INTO audit_deployment AS d (deployment_id, engine, last_written_at)
  SELECT i.id, own, now() FROM (SELECT DISTINCT unnest(ids) AS id) i
   WHERE NOT EXISTS (SELECT 1 FROM audit_deployment k WHERE k.deployment_id = i.id AND k.engine = own
                       AND k.last_written_at >= now() - interval '1 hour')
   ORDER BY i.id
  ON CONFLICT (deployment_id, engine) DO UPDATE SET last_written_at = now()
$$;

-- The proof that an engine wrote an instance's rows without an engine is that it works on the
-- instance. Takes the locks of all the instances, not only of those with such rows: the inserts
-- that follow lock all of a batch, and two batches could otherwise each hold what the other waits
-- for.
CREATE FUNCTION audit_adopt_instances(dep text, ids uuid[]) RETURNS bigint
  LANGUAGE plpgsql AS $$
DECLARE
  own bigint := audit_scope_engine();
  former text := COALESCE(current_setting('sutra.audit_across', true), '');
  taken bigint := 0;
BEGIN
  IF own = 0 THEN
    RAISE EXCEPTION 'audit_adopt_instances: this session has no engine' USING ERRCODE = 'insufficient_privilege';
  END IF;
  PERFORM set_config('sutra.audit_across', 'on', true);
  IF EXISTS (SELECT 1 FROM audit_event a
              WHERE a.deployment_id = dep AND a.instance_id = ANY(ids) AND a.engine = 0) THEN
    PERFORM pg_advisory_xact_lock(hashtextextended('audit_event:' || dep || ':' || i.id::text, 0))
      FROM (SELECT DISTINCT unnest(ids) AS id ORDER BY 1) i;
    UPDATE audit_event a SET engine = own
     WHERE a.deployment_id = dep AND a.instance_id = ANY(ids) AND a.engine = 0;
    GET DIAGNOSTICS taken = ROW_COUNT;
    PERFORM audit_touch_deployments(ARRAY[dep], own);
  END IF;
  PERFORM set_config('sutra.audit_across', former, true);
  RETURN taken;
END $$;

-- Which of the spool records are stored under this session's engine or under none, in the session's
-- deployment: a record an older version stored before the spool was handed on is a repeat.
CREATE FUNCTION audit_stored_spool_refs(refs text[]) RETURNS SETOF text
  LANGUAGE plpgsql AS $$
DECLARE former text := COALESCE(current_setting('sutra.audit_across', true), '');
BEGIN
  PERFORM set_config('sutra.audit_across', 'on', true);
  RETURN QUERY SELECT a.spool_ref::text FROM audit_event a
   WHERE a.spool_ref = ANY(refs)
     AND a.deployment_id = current_setting('sutra.deployment_id', true)
     AND a.engine IN (0, audit_scope_engine());
  PERFORM set_config('sutra.audit_across', former, true);
END $$;

-- The list entries, and the marks of an erasure, for the rows just written. A row is emptied when
-- there is a mark with its instance and its engine.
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
      clear_erased_at = CASE WHEN a.redaction_off THEN COALESCE(a.clear_erased_at, now()) ELSE a.clear_erased_at END
     WHERE a.id = ANY(ARRAY(SELECT w.id FROM written w WHERE w.instance_id = ANY(ids)
                              AND EXISTS (SELECT 1 FROM audit_erasure m
                                           WHERE m.instance_id = w.instance_id AND m.engine = w.engine)));
    PERFORM set_config('sutra.audit_across', former, true);
  END IF;
  RETURN NULL;
END $$;

-- Enters the engine, or notes that it was seen. A key that stands for another name is refused.
-- True when two servers use one name in turn: the server seen before is back within an hour.
CREATE FUNCTION audit_engine_seen(own bigint, db text, place text) RETURNS boolean
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
DECLARE entry audit_engine%ROWTYPE; turn boolean := false;
BEGIN
  IF NOT has_table_privilege(session_user, 'audit_event', 'INSERT') THEN
    RAISE EXCEPTION 'role % may not enter an engine: it has no INSERT on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  -- No column is named: the table has two unique ones, and two replicas that start together can
  -- meet in either. Naming one would leave only its conflict to the other writer.
  INSERT INTO audit_engine (engine, engine_database, seen_from) VALUES (own, db, place)
    ON CONFLICT DO NOTHING;
  SELECT * INTO entry FROM audit_engine e WHERE e.engine = own FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'audit_engine: the engine database % is entered under another key than %', db,
      own USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  IF entry.engine_database <> db THEN
    RAISE EXCEPTION 'audit_engine: the key % stands for the engine database %, not for %', own,
      entry.engine_database, db USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  IF place IS NOT NULL AND entry.seen_from IS NULL THEN
    UPDATE audit_engine e SET seen_from = place WHERE e.engine = own;
  ELSIF place IS NOT NULL AND entry.seen_from <> place THEN
    turn := COALESCE(place = entry.seen_from_before AND entry.moved_at > now() - interval '1 hour', false);
    UPDATE audit_engine e SET seen_from = place, seen_from_before = entry.seen_from, moved_at = now()
     WHERE e.engine = own;
  END IF;
  UPDATE audit_engine e SET last_seen_at = now() WHERE e.engine = own;
  RETURN turn;
END $$;

CREATE FUNCTION audit_engine_settled(own bigint) RETURNS void
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
  IF NOT has_table_privilege(session_user, 'audit_event', 'INSERT') THEN
    RAISE EXCEPTION 'role % may not mark an engine: it has no INSERT on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  UPDATE audit_engine e SET settled_at = now() WHERE e.engine = own;
END $$;

-- Adds one batch of the adoption to the engine's entry.
CREATE FUNCTION audit_adoption_step(own bigint, taken bigint, deps text[], oldest timestamptz, newest timestamptz,
    done boolean) RETURNS void
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
  IF NOT has_table_privilege(session_user, 'audit_event', 'INSERT') THEN
    RAISE EXCEPTION 'role % may not mark an engine: it has no INSERT on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  UPDATE audit_engine e SET
    adopted_rows = e.adopted_rows + taken,
    adopted_deployments = CASE WHEN deps <@ e.adopted_deployments THEN e.adopted_deployments
      ELSE ARRAY(SELECT DISTINCT d FROM unnest(e.adopted_deployments || deps) AS d ORDER BY d) END,
    adopted_oldest = LEAST(e.adopted_oldest, oldest),
    adopted_newest = GREATEST(e.adopted_newest, newest),
    adoption_done_at = CASE WHEN done THEN COALESCE(e.adoption_done_at, now()) ELSE e.adoption_done_at END
   WHERE e.engine = own;
END $$;

-- The rows up to `upto` have been reported; said twice, it counts once.
CREATE FUNCTION audit_adoption_reported(own bigint, upto bigint) RETURNS void
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
  IF NOT has_table_privilege(session_user, 'audit_event', 'INSERT') THEN
    RAISE EXCEPTION 'role % may not mark an engine: it has no INSERT on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  UPDATE audit_engine e SET
    adopted_rows_reported = GREATEST(e.adopted_rows_reported, upto),
    adopted_deployments = CASE WHEN e.adopted_rows <= upto THEN '{}' ELSE e.adopted_deployments END,
    adopted_oldest = CASE WHEN e.adopted_rows <= upto THEN NULL ELSE e.adopted_oldest END,
    adopted_newest = CASE WHEN e.adopted_rows <= upto THEN NULL ELSE e.adopted_newest END
   WHERE e.engine = own;
END $$;

CREATE FUNCTION audit_adoption_reopen(own bigint) RETURNS void
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
  IF NOT has_table_privilege(session_user, 'audit_event', 'INSERT') THEN
    RAISE EXCEPTION 'role % may not mark an engine: it has no INSERT on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  UPDATE audit_engine e SET adoption_done_at = NULL WHERE e.engine = own;
END $$;

-- Takes away the marks of these instances for one engine, whoever set them: the removal of that
-- engine's rows, by a role that has no right on the table of marks.
CREATE FUNCTION audit_remove_marks(ids uuid[], of_engine bigint) RETURNS bigint
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
DECLARE gone bigint;
BEGIN
  IF NOT has_table_privilege(session_user, 'audit_event', 'DELETE') THEN
    RAISE EXCEPTION 'role % may not remove marks: it has no DELETE on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  DELETE FROM audit_erasure e WHERE e.instance_id = ANY(ids) AND e.engine = of_engine;
  GET DIAGNOSTICS gone = ROW_COUNT;
  RETURN gone;
END $$;

CREATE FUNCTION audit_older_writers(within_seconds double precision)
  RETURNS TABLE (login text, client text, last_written_at timestamptz)
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
  IF NOT has_table_privilege(session_user, 'audit_event', 'SELECT') THEN
    RAISE EXCEPTION 'role % may not read the writers: it has no SELECT on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  RETURN QUERY SELECT w.login::text, w.client::text, w.last_written_at FROM audit_older_writer w
    WHERE w.last_written_at > now() - make_interval(secs => within_seconds)
    ORDER BY w.last_written_at DESC;
END $$;

CREATE FUNCTION audit_engines() RETURNS SETOF audit_engine
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
  IF NOT has_table_privilege(session_user, 'audit_event', 'SELECT') THEN
    RAISE EXCEPTION 'role % may not read the engines: it has no SELECT on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  RETURN QUERY SELECT * FROM audit_engine e ORDER BY e.engine;
END $$;

-- For each engine on the list: its deployments, its rows counted up to cap, and its oldest row.
CREATE FUNCTION audit_rows_by_engine(cap bigint)
  RETURNS TABLE (engine bigint, engine_database text, last_seen_at timestamptz, deployments bigint,
                 records bigint, capped boolean, oldest timestamptz)
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
#variable_conflict use_column
DECLARE former text := COALESCE(current_setting('sutra.audit_across', true), ''); l record;
BEGIN
  IF NOT has_table_privilege(session_user, 'audit_event', 'SELECT') THEN
    RAISE EXCEPTION 'role % may not count rows: it has no SELECT on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  PERFORM set_config('sutra.audit_across', 'on', true);
  FOR l IN SELECT d.engine AS own, array_agg(d.deployment_id::text) AS deps
             FROM audit_deployment d GROUP BY d.engine ORDER BY d.engine LOOP
    RETURN QUERY
      SELECT l.own, (SELECT e.engine_database::text FROM audit_engine e WHERE e.engine = l.own),
             (SELECT e.last_seen_at FROM audit_engine e WHERE e.engine = l.own),
             cardinality(l.deps)::bigint,
             LEAST(c.n, cap), c.n > cap,
             (SELECT MIN((SELECT a.at FROM audit_event a
                           WHERE a.deployment_id = i.id AND a.engine = l.own ORDER BY a.at LIMIT 1))
                FROM unnest(l.deps) AS i(id))
        FROM (SELECT count(*) AS n FROM (SELECT 1 FROM audit_event a
               WHERE a.deployment_id = ANY(l.deps) AND a.engine = l.own LIMIT cap + 1) x) c;
  END LOOP;
  PERFORM set_config('sutra.audit_across', former, true);
END $$;

-- One mark for each engine whose rows are emptied, set by the engine of this session.
DROP FUNCTION audit_mark_erased(uuid);
CREATE FUNCTION audit_mark_erased(erased uuid, engines bigint[]) RETURNS void
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
  IF NOT has_column_privilege(session_user, 'audit_event', 'payload_json', 'UPDATE') THEN
    RAISE EXCEPTION 'role % may not mark an instance as erased: it has no UPDATE on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  INSERT INTO audit_erasure (instance_id, engine, marked_by)
    SELECT DISTINCT erased, e, audit_scope_engine() FROM unnest(engines) AS e
    ON CONFLICT (instance_id, engine, marked_by) DO UPDATE SET erased_at = now();
END $$;

DROP FUNCTION audit_is_erased(uuid);
CREATE FUNCTION audit_is_erased(asked uuid, of_engine bigint) RETURNS boolean
  LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
  RETURN EXISTS (SELECT 1 FROM audit_erasure e WHERE e.instance_id = asked AND e.engine = of_engine);
END $$;

-- Takes away the marks this session's engine has set. Those of an engine that is gone stay: it can
-- come back with records in its spool.
CREATE OR REPLACE FUNCTION audit_forget_erased(older_than double precision) RETURNS bigint
  LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
DECLARE gone bigint;
BEGIN
  IF NOT has_table_privilege(session_user, 'audit_event', 'DELETE') THEN
    RAISE EXCEPTION 'role % may not forget erasures: it has no DELETE on audit_event', session_user
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  DELETE FROM audit_erasure WHERE marked_by = audit_scope_engine()
    AND erased_at < now() - make_interval(secs => older_than);
  GET DIAGNOSTICS gone = ROW_COUNT;
  RETURN gone;
END $$;
