-- The members of a named audit point: its name, its key, its fields, the instance's correlation
-- keys when it was recorded, and the trace it belongs to. All are null on every other row. A change
-- of the catalog only: no row is rewritten and the exclusive lock lasts milliseconds.
ALTER TABLE audit_event
  ADD COLUMN point            VARCHAR(128) COLLATE "C",
  ADD COLUMN point_key        VARCHAR(512) COLLATE "C",
  ADD COLUMN fields_json      JSONB,
  ADD COLUMN correlation_json JSONB,
  ADD COLUMN trace_id         VARCHAR(32);
