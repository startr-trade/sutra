-- The names this engine database has had. The audit store marks each row with the current one. A
-- database that was loaded from a dump finds the name of the one it came from here, and takes a new
-- one: it can be a move or a copy, and a copy must not act on the original's audit rows.
CREATE TABLE engine_identity (
  engine_database VARCHAR(64) PRIMARY KEY,
  server_identity VARCHAR(64),
  taken_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  left_at         TIMESTAMPTZ
);
CREATE UNIQUE INDEX engine_identity_current ON engine_identity ((true)) WHERE left_at IS NULL;
