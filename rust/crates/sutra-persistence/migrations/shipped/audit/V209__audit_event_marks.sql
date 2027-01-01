-- The marks of an audit record, one statement so the table is locked once. Only the catalog
-- changes: no row is rewritten (the one default is a constant).
--
-- undecided: why nobody could decide whether the step the record describes committed; null when
--   the outcome is known.
-- masked_json: what was masked in the record; null when nothing was. A column and not a member of
--   payload_json, because subject erasure empties the payload and the list holds no value.
-- redaction_off: the record holds values in clear.
-- clear_erased_at: when those values were removed again.
--
-- PostgreSQL only, like V202 to V208.
ALTER TABLE audit_event
  ADD COLUMN undecided VARCHAR(32), ADD COLUMN masked_json TEXT,
  ADD COLUMN redaction_off BOOLEAN NOT NULL DEFAULT false, ADD COLUMN clear_erased_at TIMESTAMPTZ;
