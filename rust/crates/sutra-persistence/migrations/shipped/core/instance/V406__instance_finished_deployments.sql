-- PostgreSQL only, like V403 and V404.
-- The deployments that hold finished instances. The engine's role is bound by row-level security on instance_state and
-- cannot list them; the function gives opaque ids only. It jumps from one id to the next on the index
-- instance_state_terminal_at: one probe per deployment.
CREATE FUNCTION instance_finished_deployments() RETURNS SETOF text
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path FROM CURRENT AS $$
  WITH RECURSIVE ids(id) AS (
    (SELECT s.deployment_id::text FROM instance_state s WHERE s.terminal_at IS NOT NULL ORDER BY s.deployment_id LIMIT 1)
    UNION ALL
    SELECT (SELECT s.deployment_id::text FROM instance_state s
             WHERE s.terminal_at IS NOT NULL AND s.deployment_id > i.id ORDER BY s.deployment_id LIMIT 1)
      FROM ids i WHERE i.id IS NOT NULL)
  SELECT id FROM ids WHERE id IS NOT NULL
$$;
-- The deployment that holds this finished instance, if one does: one statement, however many deployments there are.
CREATE FUNCTION instance_finished_deployment_of(id uuid) RETURNS text
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path FROM CURRENT AS $$
  SELECT d.dep FROM instance_finished_deployments() AS d(dep)
   WHERE EXISTS (SELECT 1 FROM instance_state s
                  WHERE s.deployment_id = d.dep AND s.instance_id = $1 AND s.terminal_at IS NOT NULL)
   LIMIT 1
$$;
