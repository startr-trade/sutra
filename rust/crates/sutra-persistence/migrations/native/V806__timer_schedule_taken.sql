-- Schema addendum, Rust engine only: which engine has taken an occurrence of a timer start.
--
-- The row lock of the due-schedule claim ends with the claim's own transaction, while the start it
-- leads to can take long (a synchronous call). `taken_by` is the replica id of the engine that is
-- starting the occurrence and `taken_due_at` the occurrence it took, so that the mark belongs to
-- that one occurrence: a row that was moved on by someone who knows no marks is free again.
-- Both are empty while nobody starts the occurrence. No row is rewritten.

ALTER TABLE timer_schedule
  ADD COLUMN taken_by     VARCHAR(128),
  ADD COLUMN taken_due_at TIMESTAMP WITH TIME ZONE;
