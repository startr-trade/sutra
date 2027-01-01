-- sutra:no-transaction
-- The open instances of a deployment by id, for the open-work call's counts and pages. It also
-- serves the count of a deployment's open instances that decides whether a draining one may
-- retire. On a large table it is built with one scan of the table and blocks neither reads nor
-- writes. Each statement can be repeated.
DROP INDEX CONCURRENTLY IF EXISTS instance_state_live;
CREATE INDEX CONCURRENTLY instance_state_live ON instance_state (deployment_id, instance_id)
  WHERE terminal_at IS NULL;
