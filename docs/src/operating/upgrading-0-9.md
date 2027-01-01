# Upgrading to 0.9: audit is declared, and stored apart

0.9 changes what a package must say to be audited, and where audit is kept. Nothing about how
instances run changes. Work through the list once per package and once per engine.

0.9.3 and 0.9.4 do change how some flows run; read [section 8](#8-moving-to-093) and, for 0.9.4,
[sections 9 to 16](#9-moving-to-094-plan-the-upgrade) too.

## 1. No tag, no audit

In 0.8 every process was audited, whether or not it said so. From 0.9 a process is audited only
when its BPMN carries `<q:audit>`. The manifest and the engine configuration decide where audit
goes, never whether. A process without the tag deploys and runs, and its audit is silent. Deploy
logs one info line per such process (`SUTRA.DEPLOY.AUDIT.NOT_DECLARED`), and a deploy response
lists them under `diagnostics`.

To find them and add the tag:

```bash
sutra lint my-package --audit                      # which processes are undeclared, and why
sutra lint my-package --fix audit --dry-run        # the diff the codemod would apply
sutra lint my-package --fix audit --events all     # apply it; `all` reproduces 0.8's trail
```

`--events points` (the default) records fewer events: see the next item.

## 2. A bare tag has defaults

`<q:audit/>` means `events="points" capture="metadata"`. `points` records the nodes where something
observable happens (events, waits, message exchanges, calls) and skips routing gateways and local
computation. Use `events="all"` to keep 0.8's every-element trail. A tag that has only `capture`
now gets `events="points"`, which is a smaller trail than 0.8 wrote: add `events="all"` where you
need the old one (`--fix audit` does this when you pass `--events all`). The XSD default text for
`capture` is corrected to `metadata`, which is what the engine always did.

## 3. `sink` and `target` on `<q:audit>` are a load error

A flow no longer names its storage. `<q:audit sink="jsonl"/>` fails to load with
`SUTRA.BPMN.AUDIT.SINK_REMOVED`, at the process and at an element. Name the store in the manifest
instead (`audit.sink`, or `audit.sinks` for several), or set the engine's
`sutra.audit.default-sink`. `sutra lint --fix audit` moves the value for you. The manifest's
`audit.capture` was never honoured over the BPMN's; it is now ignored and the codemod removes it.

A process whose store cannot be resolved is not refused: deploy warns, and the events are counted
as `sutra.audit.undeliverable`.

## 4. Audit never lives in the engine's database

0.8 wrote `audit_event` into the engine's own database (`SUTRA_AUDIT_SQL=true`). 0.9 keeps audit
in a store of its own: a separate audit database, or the JSONL file store.

- `SUTRA_AUDIT_SQL=true` **without** `SUTRA_AUDIT_SQL_URL` is a startup error
  (`SUTRA.CONFIG.AUDIT.SQL_URL_REQUIRED`). Point `SUTRA_AUDIT_SQL_URL` at a database of its own and drop
  the old flag. The URL naming the engine's database is refused (`SUTRA.CONFIG.AUDIT.SHARES_ENGINE_DB`);
  another database on the same server only warns (`SUTRA.CONFIG.AUDIT.SAME_SERVER`). The
  examples' compose stacks use a second database on the engine's server to stay small; in
  production give the audit database an instance of its own.
- The engine applies the audit migrations to that database at boot. `sutra migrate --audit-url <URL>`
  does it ahead of time.
- From 0.9.4 the SQL store needs the engine's own datasource: without one the engine refuses to start
  (`SUTRA.AUDIT.ENGINE_UNKNOWN`).
- From 0.9.4 a step's records pass through the engine's database on their way to the store; none is
  kept there. See [below](#11-moving-to-094-audit-records-pass-through-the-engines-database).
- To keep 0.8's history, copy it after 0.9's first start has migrated the audit database:

  ```sh
  export PGOPTIONS='-c sutra.audit_across=on'
  pg_dump --data-only --inserts --enable-row-security -t audit_event <engine-db> | psql <audit-db>
  ```

  From 0.9.4 the audit table's row-level security binds the role that owns it. So the option is
  set on both sides, the rows go in as `INSERT`s (`COPY` does not load into such a table), and
  `--enable-row-security` keeps the dump from switching row security off for the load.
  Copied rows name no engine: set
  [`sutra.audit.sql.adopt-unowned`](several-engines-one-audit-database.md) to have the engine take
  them over. The engine's own copy of the table is left where it is.
- The features that read or amend audit need the SQL store. With only the file store,
  `/admin/instances/{id}/history` answers 409 (`SUTRA.ADMIN.AUDIT.NO_SQL_STORE`); subject erasure
  answers `auditRedacted: false` with the reason `no SQL audit store`; the retention sweeper deletes
  expired media objects but cannot mark the audit rows; an instance migration carries no journal
  (`auditRows: 0`). Read the files with `sutra audit-replay` or `jq`. The linter warns when a process
  captures `payload` or `media` into the file store, because those lines cannot be redacted later.

## 5. The spool: mount it on persistent storage

Each engine appends audit events to a local spool (`sutra.audit.spool.dir`, default
`/var/lib/sutra/audit-spool`) and syncs it before the step commits. A shipper loads the spool into
the stores. From 0.9.4 the records of most steps are handed over in the engine's database instead;
the spool takes [the rest](../building/recording-audit-points.md#how-records-reach-a-store), so it is
still needed. Mount that directory on a volume that outlives the container (a PVC per replica, under a
StatefulSet), or crash durability is only as good as the container's disk.

If the spool cannot be written, or holds more than `sutra.audit.spool.max-bytes` unshipped, the
engine's readiness goes DOWN and the steps that need it fail until it recovers. This is deliberate:
an event is durable or its step did not commit, so audit is never lost. Watch `sutra.audit.spool.healthy`
and `sutra.audit.spool.unshipped_bytes`. A spool directory that cannot be opened at startup is a
startup error. A deployment with no audit store configured opens no spool.

## 6. A fired boundary event now records `NODE_LEFT`

0.8 never reported a boundary event that fired (error, escalation, cancel, timer). 0.9 records
`NODE_LEFT` for it, always, because it is an audit point. A trail with `events="all"` gains those
lines; a consumer that counted events per instance will see a few more.

## 7. Transport events and the JSONL files

Only committed steps are audited. A store receives a step's events only once the step's commit is
confirmed; a step that did not commit (its
commit failed, or the engine stopped before it) never reaches a store, and its re-run is
recorded instead. An engine event now carries the pass that recorded it (`attemptId`,
`attemptBase`, `attemptAt` in a JSONL line; `attempt_id`, `attempt_base`, `attempt_at` columns,
migration V206; `sutra.audit.attempt_*` OTLP attributes). From 0.9.4 a later pass from the
same point replaces an earlier one only where it is unknown whether the earlier one committed (see
[Recording audit points](../building/recording-audit-points.md#4-read-the-audit-files)). 0.8 recorded attempts that never
committed.

Transport audit events (`<transport>.<EVENT>`) carry `seq` 0 and are never deduplicated. A JSONL
line can carry the extra keys `diagnosticJson` and `spoolRef`; readers ignore keys they do not know.
`sutra.audit.jsonl.path` still works but is deprecated: use `sutra.audit.jsonl.dir`, and not both.

The keys are listed under *Audit sinks* in [Configuration keys](configuration.md#audit-sinks).
For a first run, see [Recording audit points](../building/recording-audit-points.md).

## 8. Moving to 0.9.3

**Security.** With at-rest encryption configured, earlier releases could store a value marked sensitive
in clear: an instance whose first park had nothing to encrypt stored sensitive values it received
later unencrypted, and left them out of the subject index, so an erasure request did not find them.
From 0.9.3 every park encrypts and indexes them. An instance parked by an earlier release is corrected
at its next park, or that park is refused where no key can be derived. Until then its stored row stays
as the earlier release wrote it, and an instance that finishes instead of parking keeps its last row
unchanged for `sutra.instance.retention`. Copies in backups and in the write-ahead log are outside the
engine's reach.

Before you upgrade, run `sutra lint` from 0.9.3 on your packages, and check these:

- **A wait inside a sub-process, or a call activity to a process that waits, is refused** by
  `sutra lint`, `sutra package` and a deploy (`SUTRA.CONFIG.BPMN.WAIT_UNSUPPORTED_SCOPE`). A wait is a
  user task, a receive task, a message or timer catch event, a channel call, `<q:retry>` or
  `<q:reply continue="true">`. The engine never waited there: the flow went on. Move the wait to the
  top level of the process.
- **A package already deployed keeps loading.** An instance that reaches such a wait now fails with
  `SUTRA.DISPATCH.WAIT.UNSUPPORTED_CONTEXT`, and a `<q:retry>` task that fails in a called process
  fails the instance.
- **A loop marker the engine cannot run is refused** (`SUTRA.CONFIG.BPMN.LOOP_NOT_APPLICABLE`): on a
  user task, a receive task, a catch event, a transaction, an event sub-process, or an activity directly
  inside an ad-hoc sub-process. A package already deployed keeps loading and runs as before.
- **A park that has sensitive values and no tenant label to derive a key from is refused**
  (`SUTRA.RUNTIME.SNAPSHOT.KEY_ANCHOR_MISSING`). This can happen only to a package whose `tenant` label
  is set to an empty value. With envelope encryption, provision a key for every tenant first. Rows of
  finished instances are not rewritten.
- **A snapshot may carry the key `sutra.keyAnchor`.** An engine from 0.6.7 on reads such a snapshot
  and ignores the key. Its next park drops the key, and the old encryption behaviour applies while that
  engine runs. 0.9.3 recovers the anchor at its next load.

## 9. Moving to 0.9.4: plan the upgrade

This section and the ones after it are for the upgrade from 0.9.3 to 0.9.4. Start here; the others go
into one topic each. Coming from an earlier version, work through the sections above first.

1. Run `sutra lint` of 0.9.4 on every package, and read [Flows](#13-moving-to-094-flows).
2. Check the settings that can refuse the start:
   - a SQL audit store without an engine datasource is refused (`SUTRA.AUDIT.ENGINE_UNKNOWN`);
   - `sutra.instance.claim-timeout` longer than `PT1H` needs `sutra.instance.max-pass-duration` at
     least as long, or `PT0S`.
3. Change the backup jobs of the audit database: `pg_dump` needs `--enable-row-security` and
   `sutra.audit_across` ([the audit database](#10-moving-to-094-the-audit-database)).
4. Decide on `sutra.audit.sql.adopt-unowned`, `sutra.audit.retention` and `sutra.instance.retention`
   before the first start: retention now reaches records it used to miss.
5. On large tables, run the migrations while 0.9.3 still runs: `sutra migrate` for the engine's
   database and `sutra migrate --audit-url <URL>` for the audit database.
6. Upgrade all replicas of an engine, and all engines that share a database, close together.

**Migrations**

| Database | Script | What it does |
|---|---|---|
| Engine | `V406` | Two functions that list the deployments with finished instances |
| | `V407` | One index on `instance_state`, built without blocking in one scan of the table |
| | `V806` | Two empty columns on `timer_schedule`; a lock for a change of the catalog only |
| | `V1501` | The table `engine_identity`: the name of this engine database in the audit database |
| | `V1601` | The tables `audit_hand_over` and `audit_hand_over_state`, empty |
| | `V1602` | A policy on `audit_hand_over`, for a role that row-level security binds |
| Audit | `V207`, `V209`, `V213`, `V215` | New columns, the row-level security and the view `audit_point`. An exclusive lock on `audit_event` for a change of the catalog: milliseconds, after the transactions that run on the table have ended |
| | `V208`, `V212` | The list of deployments, and the marks of erased instances |
| | `V210`, `V214`, `V216` | Seven indexes, built without blocking reads or writes. On tens of millions of rows `V210` can take from minutes to hours and needs the disk space of one more index meanwhile |

An engine applies what is missing before it serves, so on a large table its first start would wait.

**Roles that do not own the tables** need, in the engine's database, `SELECT, INSERT, UPDATE` on
`engine_identity`, `SELECT, INSERT, DELETE` on `audit_hand_over` and `SELECT, INSERT, UPDATE` on
`audit_hand_over_state`. They do not need `BYPASSRLS`. Without the rights on the last two the engine
works over the spool ([the hand-over](../building/recording-audit-points.md#how-records-reach-a-store)). In the
audit database they need the rights in
[Several engines on one audit database](several-engines-one-audit-database.md#rights).

**While 0.9.3 and 0.9.4 run side by side**

- A 0.9.3 replica can still write a step over a cancelled instance or over the progress of another
  replica. Avoid cancelling until every replica runs 0.9.4, or check a cancelled instance afterwards.
- A 0.9.3 replica keeps a repeated completion in a loop only once, so a later compensation misses it.
- Make erasures on an upgraded replica, or repeat them after the upgrade.
- Engines of 0.9.3 that share a host name and a database all lead until each is replaced. Stop them
  all, then start the new ones.

**Going back to 0.9.3** works with the migrated databases:

1. Do not go back while a [redaction-off window](../building/recording-audit-points.md#turning-redaction-off-for-a-while)
   is open, and remove its clear values first.
2. Set `sutra.audit.hand-over.enabled=false`, restart, and wait until `sutra.audit.hand_over.rows` is 0.
3. Let the spool drain: with `GET /admin/audit/position?settle=PT30S` until it answers
   `"settled":true`. The shipper of 0.9.3 would drop the members it does not know, among them those of
   a named point.
4. Change the version. A package with named points still deploys and records those nodes as
   `NODE_LEFT`.

## 10. Moving to 0.9.4: the audit database

For 0.9.4 and engines with the SQL audit store. The behaviour is shown step by step in
[Several engines on one audit database](several-engines-one-audit-database.md).

- Each audit record now belongs to the engine that wrote it, and engines that share an audit
  database no longer see, change or delete each other's records. Records from earlier versions have
  no engine. The engine takes over those of instances it still knows. For the rest set
  `sutra.audit.sql.adopt-unowned: true` (`SUTRA_AUDIT_SQL_ADOPT_UNOWNED=true`) in the
  configuration you upgrade with: the engine adopts them once, in the background, two hours after
  the last engine before 0.9.4 wrote. Without it the engine runs and warns at each start; the
  records are not in the history and no retention deletes them. Take the key out when the engine
  says that it is done. A new installation does not need it.
- `sutra.audit.retention` applies to adopted records. If you want to keep records older than that,
  raise it first. It now also deletes the records of deployments that are no longer active, which
  used to stay for ever.
- After an engine database was restored, the store keeps both histories of an instance: a rerun no
  longer replaces the records of the pass it repeats. The history gives the attempt of each event.
- With several engines on one audit database, upgrade all of them before the two hours have passed,
  and set the key on one. An engine before 0.9.4 that has no `sutra.audit.retention` and only
  waiting instances cannot be seen: if it is left running, its records are adopted, and can be
  deleted with its recordings.
- On a large table run `sutra migrate --audit-url` first
  ([the migrations](#9-moving-to-094-plan-the-upgrade)).
- The SQL audit store needs the engine's own datasource, whose database names the engine on its
  records. An engine with `sutra.audit.sql.url` and no `sutra.datasource.url` now refuses to start
  (`SUTRA.AUDIT.ENGINE_UNKNOWN`). So does one whose database cannot be named: grant its role `SELECT`,
  `INSERT` and `UPDATE` on the table `engine_identity`.
- Row-level security on `audit_event` now also binds the role that owns the table. A report, a
  `COPY … TO` or a script that logs in as this role stops with `this session has not said which
  engine it reads for` until it sets `sutra.audit_across` to `on`, for example with
  `PGOPTIONS='-c sutra.audit_across=on'`. `pg_dump` needs that option **and**
  `--enable-row-security`, or a role with `BYPASSRLS`; with anything less it stops with an error
  and writes no dump you could take for a backup. Change your backup jobs before the upgrade. A
  script that sets only `sutra.deployment_id`, as before, sees the records without an engine and no
  others: set `sutra.audit_across` there too.
- If the engine's audit role is a superuser or has `BYPASSRLS`, row-level security does not hold an
  old replica back: its retention deletes the records of every engine in its deployments. Stop all
  0.9.3 replicas of every engine on the audit database before you start the new version.
- A subject erasure no longer reaches records that another engine wrote for the same instance. The
  answer and the audit event name them in `otherEngineRecords`: make the call on that engine too.
- A copy of an engine database, for a test system or from a snapshot, needs an audit database of
  its own. With the original's audit database it would delete the original's records.
- While 0.9.3 replicas still run, make erasures on an upgraded replica, or repeat them after the
  upgrade.
- After you load the engine database from a dump, as for a new major version of PostgreSQL, the
  engine has a new name in the audit database. It warns at start; adopt the records of the former
  name with `POST /admin/audit/engines/adopt`.

## 11. Moving to 0.9.4: audit records pass through the engine's database

A step now writes its audit records into the engine's database with its own transaction, and a
shipper moves them to the audit store. Steps no longer wait for the spool's disk.
[How records reach a store](../building/recording-audit-points.md#how-records-reach-a-store) describes it. It is on
by default; `sutra.audit.hand-over.enabled=false` keeps the way of 0.9.3.

- **The engine's database holds the masked audit records of its last steps** in the table
  `audit_hand_over` until they are shipped, and its write-ahead log and backups hold them for as long
  as you keep those. Records made while redaction is off are not among them: they take the spool.
- **Leave room on its disk.** While a store is away, up to 1 GiB of records for it wait there
  (`sutra.audit.hand-over.max-bytes`), then the spool takes over.
- **Engines that share an engine database need the same audit stores.** A waiting row names no engine:
  whichever engine has its store ships it.
- A SQL audit store on the engine's own server and disk makes the slowest steps slower, by 11 ms at
  the 99th percentile in one measured flow. Give it a server with a disk of its own where that matters.
- **Keep the spool's volume.**
- **A damaged spool file is no longer moved to `quarantine/`.** It stays in the spool until every store
  has passed it, and `quarantine/` holds a copy. Only the damaged line is skipped. Check an alert or a
  runbook that relies on the move.
- `spoolRef` (`sutra.audit.spool_ref`) of a handed-over record has another make. Treat the value as
  opaque; it is still unique.
- Records that no step waits for are synced to the spool within 100 ms instead of 5. Set
  `sutra.audit.spool.idle-sync-ms=5` if a machine that stops may not cost more than before.
- While the spool cannot write, a pass that needs it does not start: HTTP answers `503`
  (`SUTRA.AUDIT.SPOOL.SYNC_FAILED`), brokers get the delivery back and timers wait. Passes that hand
  their records over go on. `sutra.audit.spool.sync-timeout` is now how long a step waits for the
  spool in all.

## 12. Moving to 0.9.4: what the audit records say

- **Named audit points replace a log of your own.** A node can declare `<q:audit point="…" key="…">`
  with `q:field` children ([the declaration](../building/q-namespace.md#named-audit-points)). If a flow writes a
  table only so that a test, a dashboard or an auditor can read it, declare points instead and read
  them [from the audit store](../building/recording-audit-points.md#named-audit-points). Such a node is recorded
  with the event type `POINT` **in place of** `NODE_LEFT`: a reader of `NODE_LEFT` must take both. A
  package without points keeps its records as they are. A point carries the instance's correlation
  keys, masked; whoever may read the record can read them.
- **Masking reaches further.** A failure text no longer shows values of sensitive variables, in
  audit, stored details, dead letters, answers and logs: an alert that matches on such a value must
  match on the code. Where a source masks its message, `validation`, correlation aliases and message
  attributes are masked and encrypted at rest too. Flows read the real values as before. Instances
  that were parked before the upgrade keep showing them until they receive a new message or end.
- **Each masked record lists what was masked** in `masked`: the path, the reason code and the redactor.
- **Records in doubt are kept** and marked `undecided`. Some of them used to be dropped.
- **`diagnosticCode` is filled for failed instances.** A dashboard that counts records without a code
  shows other numbers.
- **The OpenTelemetry store receives more:** the event's own time, the cause, and the captured payload
  of a process with `capture="payload"`, masked. Lower the capture if the collector must not hold it.
  A record over `sutra.audit.otel.max-record-bytes` (2 MiB) has its message text cut in this store only.
- Its records carry the resource attribute `service.instance.id`, one value for each source. Where it
  is a stream label, as in Loki, each source becomes a stream of its own. A dashboard that selects by
  `service.name` is not affected, and a value you set yourself stays.
- **Check the collector in front of an audit environment.** One that batches or queues in memory
  answers "accepted" before the record is stored, and what is refused after that is lost. The settings
  in [`deploy/observability`](https://github.com/startr-trade/sutra/tree/main/deploy/observability) avoid it.
- **A redaction-off window that has ended, or was removed, does not open again** for the same or an
  earlier instant. Configure a later one.
- The engine warns at start about each audit store without a retention
  (`SUTRA.CONFIG.AUDIT.NO_RETENTION`).

## 13. Moving to 0.9.4: flows

The engine now follows BPMN where it used to pass over an element or run too much. Look through your
flows for these elements; a package that uses none of them runs as before.

**Joins**

- A parallel join needs a token on each of its incoming flows. Two tokens over the same flow used to
  open it. In a flow that relied on this, what follows the join no longer runs, and an instance that
  reaches no other end event fails with `SUTRA.RUNTIME.UNEXPECTED`. Give the join only the flows that
  really arrive.
- An inclusive join opens once, when no other token of its scope can still reach it, a waiting branch
  included. It could open several times, so that what follows ran twice. If each token is to pass by
  itself, use an exclusive gateway.

**End events**

- An end event with an escalation, compensation, message or signal definition does what it says. It
  used to end the path silently. Compensation handlers will run, escalation boundaries will fire, and
  a `q:send` on the end event is sent. A new deploy refuses a message end event without `q:send`.
- A terminate end event, and an event sub-process that catches an error, end the instance also when
  another branch waits. Instances already parked in that state stay parked; cancel them if they are
  not wanted.

**Errors and escalations**

- An error boundary on an ad-hoc sub-process or on a call activity, and an event sub-process of the
  calling process, catch errors raised inside. Such an error used to fail the instance. Check that the
  path behind the boundary is the one you want.
- An escalation boundary on a sub-process or on a call activity catches escalations thrown inside it,
  at any depth, and no longer one thrown beside it. An interrupting one stops the sub-process, and a
  transaction is rolled back. The path of a non-interrupting one runs to its end or first wait before
  its scope ends.

**Compensation**

- A compensation handler runs every activity on its path and sends its messages. It used to run
  service tasks only, without their messages. A gateway in it chooses its path; every branch used to
  run.
- A handler drawn the standard way, with an association from the boundary event, now runs. It used to
  be ignored. A deploy refuses a compensation boundary event without a handler.
- A throw also compensates activities completed before the instance last waited, each completion once.
  Every run of the handler reads the variables as they are at that moment: after a loop, take the item
  to undo from a list and not from a variable the loop overwrites. An instance that was already
  compensated before the upgrade and throws again repeats those handlers.
- A handler with a user task, a receive task or another wait on its path is refused at deploy, and an
  instance of a stored package that reaches the wait fails.

**Ad-hoc sub-processes, loops and transactions**

- A service task with a loop marker sends its `q:send`, and its `q:reply` with a destination, once for
  each iteration. It used to send nothing. A flow that worked around this with a separate send task
  would now send twice.
- An ad-hoc sub-process follows the sequence flows drawn inside it. An activity that two others lead to
  runs once for each; put a parallel gateway in front of it if it is to run once.
- A service task with `<q:reply continue="true">` directly inside an ad-hoc sub-process or in a
  compensation handler fails the instance with `SUTRA.DISPATCH.WAIT.UNSUPPORTED_CONTEXT`. Remove
  `continue`, or move the task to the top level of the process.
- Store writes made in a sub-process, a called process or a nested transaction inside a `<transaction>`
  belong to that transaction: they are rolled back with it, seen by others only when it commits, and
  their rows stay locked until then. A write that must survive a cancel goes after the transaction, for
  example behind the cancel boundary. A store type without transactions cannot be used there.
- A cancelled transaction is no longer listed as a completed node; its cancel boundary is.

**Data stores and coverage**

- `sutra lint` and a new deploy refuse a `NOT NULL` column with a `DEFAULT` for an optional member of a
  record (`SUTRA.CONFIG.DATASTORE.COLUMN_NOT_NULLABLE`). The engine already refused such a store when a
  flow first used it. Drop `NOT NULL` in a new migration.
- Coverage counts for the cycle that was active when an instance started, not when it ended. An
  instance started before a cycle was activated counts for none, and one started by another over a
  channel inside the engine counts for the cycle of that one. A closed cycle's figures can still rise
  until its instances have ended.

## 14. Moving to 0.9.4: steps, claims and leaders

- **A running task keeps its instance.** Another replica used to start the same work again when a task
  ran longer than `sutra.instance.claim-timeout`. It now does so only when the pass has lasted longer
  than `sutra.instance.max-pass-duration` (new, `PT1H` by default). Set it above your longest task;
  `PT0S` sets no limit. Until then a hung task holds its instance; a cancel ends the instance at once.
- **If `sutra.instance.claim-timeout` is longer than `PT1H`, set the new key at least as long**, or the
  engine does not start.
- With `ack-mode: on-complete` the delivery that started an instance is settled after the last step is
  committed. It used to be settled just before. An instance cancelled while a step runs rejects its
  delivery.
- The metrics `sutra.instance.completed` and `sutra.instance.suspended` also count a pass whose step is
  then refused.
- **After a crash, up to 30 seconds without a leader.** An engine leads under its replica id and no
  longer under the host name, so an engine that starts again waits until the lease of its predecessor
  has ended. Timers, timer starts, sweeps and channels with `singleton: true` pause; steps, other
  channels and the outbox go on, and what came due is done afterwards. After an orderly stop there is
  no wait. The first start of 0.9.4 over an engine that was killed waits the same way.
- **After a crash, the marks of synchronous calls in flight and the unstored slots of capacity pools
  are released about 31 seconds after the next start**, not at once. Until then a redelivery of such a
  message is answered as in doubt and tried again. Nothing is lost or run twice.
- The column `holder` of the table `lease` holds the replica id
  (`<host>-<process id>-<8 characters>`). A query that compares it with a host name compares the
  beginning. A running engine also holds a lease named `engine:<replica id>`.

- **A stop takes longer when there is work.** An engine that stops finishes the steps it has begun,
  ships their audit records and closes its database connections. That is bounded at about 25 seconds
  (3 for the outbox, 7 for the steps, `sutra.audit.shutdown-timeout` for the audit stores, 5 for the
  connections), beside the time its message consumers need to stop. In the worst case a stop can
  take up to about 30 seconds. An idle engine stops in milliseconds. Set the grace period of your
  container (`terminationGracePeriodSeconds` on Kubernetes, `stop_grace_period` in compose) to 45
  seconds or more, and above that if your consumers stop slowly or you raised the audit timeout. A
  kill during the stop loses nothing: the engine recovers as after a crash.

## 15. Moving to 0.9.4: retention, erasure and the admin API

- **`sutra.instance.retention` now also applies to deployments that are no longer active.** The first
  sweep deletes what was kept from earlier versions once it is older than the retention. Raise the
  setting first if you still need it. Engines that share an engine database purge each other's
  finished instances, each with its own retention.
- Inspect, history and erasure find the finished instances of such deployments.
- **Erasing a data subject can answer `503`** when it cannot be sure to have reached everything: an
  instance that is being migrated, or records that wait for a store that is away. Repeat the call. It
  now also cuts the failure texts of the instances. An erased instance stays erased: records that
  arrive later are emptied as they are written.
- **`POST /sutra/instances/{id}/cancel` needs the admin credential once admin authentication is on**
  (`401` or `403` without it). Give it to scripts that call this route. With admin authentication off
  nothing changes.
- A cancel writes the audit event `SUTRA.INSTANCE_CANCELLED`. Cancelling an instance of an audited
  process answers `503` when its record can go neither into the engine's database nor into the spool.
- Inspecting an instance can answer `500` while it is being moved and the move does not end.

## 16. Moving to 0.9.4: code that links the engine

Only for a distribution or a program that builds its own extensions. Implementations of the public
traits compile unchanged: every new method has a default.

**Look at these first**

| Extension | What to do |
|---|---|
| An inline caller of your own that keeps state of an engine | Override `InlineCaller::for_engine`. Without it the state is shared by every engine of the process |
| A transport that records audit events | `InboundIntake::transport_audit()` in place of `transport_audit()`, which answers for one engine of the process only |
| A transport that elects a leader itself | Pass `InboundIntake::lease_identity()` as the identity |
| A sink that pools connections, or wraps another sink | Override or forward `MessageSink::drain`, which the engine calls when it stops. `drain_all_sinks` of `sutra-transport-amqp` is gone |
| A redactor | Optionally declare `ContentRedactor::classes`. `sutra lint` warns about one that declares none |
| A lease store | Optionally answer `LeaseHandle::remaining`, so that a follower takes over as soon as a lease ends |
| A data store with transactions | Implement the three new methods of `DataStoreTx` for transactions inside transactions. The defaults refuse them |
| A reader of audit records | The store offers no function that lists points. Read the view `audit_point`, the files or the exported records |

[Several engines in one process](several-engines-one-process.md) has the details of the first four.

**Stopping:** `RunningEngine::shutdown` now waits for its message consumers, for at most five seconds,
and for the steps in progress; with the bounds of [steps, claims and leaders](#14-moving-to-094-steps-claims-and-leaders)
that is at most about 30 seconds. `drain` waits for the consumers as long as they take. When either returns, the
engine's database connections are closed.

**Changed and removed**

| Item | 0.9.4 |
|---|---|
| `capacity::{install_configured_pools, configured_pools, install_shared_store, shared_store}` | Gone. `declared_pools` answers `DeclaredPools`, which is passed on |
| `capacity::validate_pool_references`, `capacity::build_capacity_store` | Take the `DeclaredPools`; the second also the replica id that holds the slots |
| `stores::shared_cache` | Gone. `StoreCaches` of the engine |
| `media::install_object_stores`, `media::erase_media` | The first answers the engine's `ObjectStores`, the second takes it. A `TerminalRetentionSweeper` you build needs `with_object_stores`; without it every recording is kept |
| `audit_sinks::{init_audit_otel, flush_audit}` | Gone. `OtelAuditSink::open(runtime, audit, shortened)` opens the store; `shortened` is an `Arc<AtomicU64>` that counts the records it had to shorten |
| The `register_*` functions of `otel` for the engine's meters | First parameter `&EngineMeters`. `register_audit_spool_meters(meters, figures, healthy)` takes an `AuditFigures`; `register_transport_audit_meters` takes the engine's `TransportAuditRegistry` too |
| `UncorrelatedRelayRecord::report`, `DeliveryDropRecord::{report, audit}` | Take the `TransportAuditRegistry` first. A `ChannelEngine` you build gets it by `with_transport_audit` |
| `PgTimerScheduleStore::{claim_due, advance, resolve}` | `take_due` with the holder, and `settle`. `TimerPollerConfig` has `holder` |
| `PgWaitStateStore::defer_timer` | Takes the due time the timer was claimed for |
| `StepWrite`, `PersistenceError`, `CommitGate` | `StepWrite` has `instance_row`. New errors `InstanceEnded` and `ClaimLost`. `commit_step_with_timers_releasing` and `commit_step_with_timers_releasing_retiring` are gone: the step carries its claim owner |
| `SpoolReader::{skip_segment, quarantine_segment}` | Gone: a reader passes over a damaged line by itself |
| `DeferredAckListener` | Gone: the dispatcher settles the registry |
| `AuditEvent`, `InstanceEvent`, `TokenEvent`, `EngineConfig` | New members. `AuditEvent` has a `Default`; `EngineConfig::boot` is a `BootSettings` |
| `DbLeaderElection` with `identity: None` | The replica id, not `HOSTNAME`. A store call that hangs is a failed poll |
| `PersistenceBridge`, `StuckInstanceScanner` you build yourself | Give them the engine's id (`with_replica_id`, `with_holder`) and the scanner a `RunningLease`, or another engine takes what they hold for left over |
| `llm_channels()`, `resolve_media()` | Serve one engine of the process. `LlmTransport::publishing_to` and `resolve_media_from` take the engine's own. A program that takes the `llm` inline caller from its factory asks it `for_engine` |
