# Changelog

All notable changes to the Sutra Rust workspace are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This is the changelog for the **Rust-native** engine (`rust/` workspace). It begins at
`0.2.0-rc.1`, the first release candidate of the ground-up Rust rewrite. The earlier
`v0.1.0` line belonged to the retired reference baseline and is unrelated version history.

## [Unreleased]

## [0.9.4] — 2027-01-01

Steps no longer wait for the audit disk, nodes can be recorded as named audit points, several engines
can share an audit database or a process, and many elements run as BPMN describes them. Optional `q:`
additions; migrations of both databases, with which 0.9.3 still runs.

### Before you upgrade

These notes are for the upgrade from 0.9.3. Coming from an earlier version, read
[Upgrading to 0.9](https://sutra.startr.trade/operating/upgrading-0-9.html) first. Run `sutra lint` of
0.9.4 on every package, go through the settings below, and upgrade all replicas of an engine, and all
engines that share a database, close together.

**What can stop the engine from starting, or a job from running**

- **A SQL audit store needs the engine's own datasource.** Without `sutra.datasource.url` the engine
  refuses to start (`SUTRA.AUDIT.ENGINE_UNKNOWN`).
- **A `sutra.instance.claim-timeout` longer than `PT1H`** needs `sutra.instance.max-pass-duration` at
  least as long, or `PT0S`. The engine does not start otherwise.
- **Dumps of the audit database** need `--enable-row-security` and `sutra.audit_across=on` (for example
  `PGOPTIONS='-c sutra.audit_across=on'`), or a role with `BYPASSRLS`. Row-level security on
  `audit_event` now also binds the role that owns the table: change your backup jobs and reports before
  the upgrade. With anything less they stop with an error.
- **`POST /sutra/instances/{id}/cancel` needs the admin credential** once admin authentication is on.

**Migrations**

- The engine's database gets `V406`, `V407`, `V806`, `V1501`, `V1601` and `V1602`; the audit database gets
  `V207` to `V210` and `V212` to `V216`. None blocks for longer than a change of the catalog, but
  indexes are built: on large tables run `sutra migrate` and `sutra migrate --audit-url` first, while
  0.9.3 still runs. `V210` is the slow one: on tens of millions of audit rows it can take from minutes
  to hours, without blocking reads or writes, and needs the disk space of one more index meanwhile.
- A role that does not own the tables needs new grants. In the engine's database:
  `SELECT, INSERT, UPDATE` on `engine_identity`, without which an engine with a SQL audit store does not
  start; and for the hand-over below `SELECT, INSERT, DELETE` on `audit_hand_over` and
  `SELECT, INSERT, UPDATE` on `audit_hand_over_state`, without which it works over the spool. Neither
  needs `BYPASSRLS`. In the audit database: `SELECT, INSERT, UPDATE, DELETE` on `audit_event`, `USAGE`
  on `audit_event_id_seq`, and `SELECT, DELETE` on `audit_deployment`.

**The audit database**

- **Each audit record now belongs to the engine that wrote it.** Engines that share an audit
  database no longer see, change or delete each other's records. Records from earlier versions have
  no engine. The engine takes over those of instances it still knows; for the rest set
  `sutra.audit.sql.adopt-unowned: true` in the configuration you upgrade with. It adopts them once, in
  the background, two hours after the last engine before 0.9.4 wrote, and says when the key can go.
  Without the key they are not in the history and no retention deletes them.
- **`sutra.audit.retention` applies to adopted records, and to deployments that are no longer active.**
  Raise it first to keep older ones.
- **With several engines on one audit database,** upgrade all of them within two hours and set the
  key on one.
- **A role that is a superuser or has `BYPASSRLS`:** stop all 0.9.3 replicas on the audit database
  before you start the new version.
- **A subject erasure no longer reaches records that another engine wrote.** The answer names them
  in `otherEngineRecords`: make the call on that engine too.
- **A copy of an engine database needs an audit database of its own.**
- **While 0.9.3 replicas still run,** make erasures on an upgraded replica.
- **After loading the engine database from a dump,** adopt the records of its former name
  with `POST /admin/audit/engines/adopt`.
- **After an engine database was restored,** the store keeps both histories of an instance.

**Audit records pass through the engine's database**

- **The masked audit records of a step are written into the engine's database** (`audit_hand_over`,
  from `V1601`) and deleted there once the audit store has them. The write-ahead log and the backups
  of that database hold them too. Records made while redaction is off take the spool instead.
- **Leave up to 1 GiB for each audit store on the engine database's disk,** for the time a store is
  away, or lower `sutra.audit.hand-over.max-bytes`.
- **Engines that share an engine database need the same audit stores.**
- **Keep the spool's volume.** It still takes the records that belong to no database step.
- **Records that no step waits for are synced within 100 ms** instead of 5
  (`sutra.audit.spool.idle-sync-ms`).
- **A damaged spool file is no longer moved to `quarantine/`:** it stays until every store has passed it,
  and `quarantine/` holds a copy. Check an alert or a runbook that relies on the move.
- **Going back to 0.9.3** works with the migrated databases. Close any redaction-off window and remove
  its clear values first. Then set `sutra.audit.hand-over.enabled=false`, restart, and wait until
  `sutra.audit.hand_over.rows` is 0 and `GET /admin/audit/position?settle=PT30S` answers
  `"settled":true`. Then change the version.

**What the audit records say**

- **A node with a named audit point is recorded as `POINT` in place of `NODE_LEFT`.** Nothing changes
  for a package without points.
- **Failure texts, `validation`, correlation aliases and message attributes are masked** where the
  values they come from are. Alerts that match on such a value must match on the code.
- **The OpenTelemetry audit store receives the captured payload,** masked, and the resource attribute
  `service.instance.id`, which adds log streams where it is a stream label.
- **To open a redaction-off window again** after one has ended or was removed, configure a later instant.
- **Check the collector in front of an audit environment:** one that queues in memory can lose records.

**Flows**

The engine now follows BPMN where it used to pass over an element or run too much. A package that uses
none of these elements runs as before.

- **A parallel join needs a token on each incoming flow, and an inclusive join opens once.** Two tokens
  over one flow used to open a parallel join. Where a flow relied on that, what follows the join no
  longer runs: give the join only the flows that really arrive. An inclusive join could open several
  times; if each token is to pass by itself, use an exclusive gateway.
- **An end event with an escalation, compensation, message or signal definition now does what it says.**
  It used to end the path silently. A new deploy refuses a message end event without `q:send`.
- **A terminate end event, and an event sub-process that catches an error, end the instance** also when
  another branch waits. Instances already parked in that state stay parked: cancel them if they are not
  wanted.
- **Error and escalation boundaries on sub-processes, ad-hoc sub-processes and call activities catch
  what is thrown inside.** Such an error used to fail the instance. An escalation boundary no longer
  catches what is thrown beside its activity.
- **Compensation handlers run every activity, send their messages and choose at gateways,** and a throw
  also reaches what ran before the last wait. A wait in a handler is refused.
  Every run of a handler reads the variables as they are at that moment: after a loop, take the item to
  undo from a list.
- **Looped service tasks send their `q:send` and `q:reply`** once for each iteration. They
  used to send nothing: a flow with a separate send task as a workaround would now send twice.
- **An ad-hoc sub-process follows the flows drawn inside it.** An activity that two others lead to runs
  once for each.
- **Store writes in scopes inside a `<transaction>` belong to it** and are rolled back with it. A write
  that must survive a cancel goes after the transaction.
- **`sutra lint` and a new deploy refuse a `NOT NULL` column with a `DEFAULT`** for an optional member.
- **Coverage counts for the cycle that was active when an instance started.**

**Steps, leaders and retention**

- **A running task keeps its instance** until `sutra.instance.max-pass-duration` (`PT1H`). Set it above
  your longest task.
- **After a crash no engine leads for up to 30 seconds:** timers, sweeps and `singleton` channels pause,
  steps go on.
- **After a crash, the marks of synchronous calls in flight are released about 31 seconds after the
  next start,** not at once. A redelivery until then is answered as in doubt and tried again.
- **Upgrade engines that share a host name and a database together.**
- **A stop waits for the steps in progress and their audit records,** and can take up to about 30
  seconds in the worst case. Set the container's grace period (`terminationGracePeriodSeconds`,
  compose `stop_grace_period`) to 45 seconds or more. A kill during the stop loses nothing: the engine
  recovers as after a crash.
- **Avoid cancelling instances while 0.9.3 replicas still run.**
- **With `ack-mode: on-complete`** the first delivery is settled after the last step is committed.
- **`sutra.instance.retention` now reaches deployments that are no longer active.** Raise it first to
  keep their finished instances.
- **Erasing a data subject can answer `503`** when it cannot be sure to have reached everything; repeat it.

**Code that links the engine**

- **An inline caller of your own that keeps state must override `InlineCaller::for_engine`** in a
  program with several engines; otherwise they share that state.
- **`RunningEngine::shutdown` now waits for its message consumers,** for at most five seconds, and for
  the steps in progress.
- **Implementations of the public traits compile unchanged.** Several functions have a new parameter
  or are gone: see *Changed* and *Removed*.
- **A transport that records audit events** uses `InboundIntake::transport_audit()`, one that elects a
  leader itself passes `InboundIntake::lease_identity()` as the identity, and a sink that pools
  connections or wraps another sink overrides or forwards `MessageSink::drain`.

### Added

- **Named audit points.** A flow node can declare `<q:audit point="…" key="…">` with `q:field` children.
  The audit record then carries the name, a lookup key and the fields, in every audit store, for a test
  runner, a dashboard or an auditor to read in place of a log table of your own. The `q:` additions are
  optional; every earlier document stays valid. `examples/audit-points` is a complete example.
- **Message text at a point,** in the field `message`, off by default: `sutra.audit.message-text`,
  `sutra.audit.message-text-max-bytes`.
- **The SQL view `audit_point`** for readers of points.
- **`GET /admin/audit/position`:** how far the records have come into each store. `settle=PT30S`
  waits, for at most that long, until every store has what was recorded before the call, and `settled`
  says whether it has.
- **The audit hand-over:** `sutra.audit.hand-over.enabled`, `sutra.audit.hand-over.max-bytes`, the
  gauges `sutra.audit.hand_over.rows`, `.bytes`, `.oldest_seconds` and `.open`, and the log codes
  `SUTRA.AUDIT.HAND_OVER.*`. A step writes its audit records with its own transaction into the engine's
  database; a shipper for each store moves them on and deletes them there. A record is there exactly if
  its step committed. Where this cannot be used, the spool is, as before.
- **Several engines on one audit database,** each with its own records:
  `sutra.audit.sql.adopt-unowned`, and `GET /admin/audit/engines`, `POST
  /admin/audit/engines/adopt` and `POST /admin/audit/engines/remove`.
- **Several engines in one process,** for programs that link the engine: each has its own
  pools, caches, object stores, `llm` channels, connections, replica id and audit journal. Every engine
  after the first reports its metrics with `engine.number`.
- **A single-image observability stack** for development and tests, for the audit records and the
  engine's telemetry: `deploy/observability`.
- **Redaction can be turned off until a set instant,** at most 7 days ahead: `sutra.audit.redaction`,
  with `.off-until`, `.off-reason` and `.deployments`. Every such record is marked, and
  `POST /admin/audit/clear-records/erase` removes the values afterwards, on each replica by itself.
- **A record lists what was masked in it,** in `masked`: path, reason code and redactor. A redactor can
  declare its classes of content; `sutra redactors` and `sutra lint --audit` show them, and lint warns
  about one that declares none (`SUTRA.LINT.REDACTOR.NOT_DECLARED`).
- **A cancel is audited:** `SUTRA.INSTANCE_CANCELLED`, with who, when, the route and the previous status.
- **`GET /sutra/deployments/{id}/open-work`** (and under `/admin`): what a deployment still has to do.
- **`sutra.instance.max-pass-duration`** and the gauge `sutra.instance.claims_overdue`.
- **`sutra.audit.otel.max-record-bytes`** (2 MiB): the largest exported audit record.
- **A start-up warning** for each audit store without a retention (`SUTRA.CONFIG.AUDIT.NO_RETENTION`).
- **Counters** `sutra.audit.attempts_undecided`, `sutra.audit.rows_dropped` and
  `sutra.audit.records_truncated`.
- **For extension authors:** `InlineCaller::for_engine`, `InboundIntake::transport_audit`,
  `InboundIntake::lease_identity`, `MessageSink::drain`, `LeaseHandle::remaining`,
  `ContentRedactor::classes`, `EngineScope` with `EngineHandle::scope`, and `EngineConfig::boot`. Each
  new trait method has a default.

### Security

- **The Kafka client's TLS library is OpenSSL 4** (4.1.1) in place of 3.6.3, which no longer gets fixes in
  the crate that carries it. With 3.6.3 a server's certificate could make the client allocate hundreds
  of megabytes in a handshake (CVE-2026-35189, low).

### Changed

- **The audit hand-over works for a role that neither owns the tables nor has `BYPASSRLS`;** it needs the
  grants on its two tables only (migration `V1602`).
- **A step no longer waits for the audit spool.** On one lane an audited flow runs at 0.93 to 0.95 of the
  rate without audit, where it ran at 0.41 (measured on one laptop disk, with syncs).
- **An engine leads under its replica id,** never under the host name, and leases are written and judged
  by the database's clock.
- **The history and the files show more:** the attempt of each event, `undecided` and `masked`.
  `diagnosticCode` is filled for failed instances.
- **Migrations and erasures are recorded in whichever audit store is configured.**
- **While the spool cannot write, a pass that needs it does not start:** HTTP answers `503`
  (`SUTRA.AUDIT.SPOOL.SYNC_FAILED`), brokers get the delivery back, timers wait.
- **A batch for an audit store is bounded by bytes too,** not only by its number of records.
- **`sutra coverage init` and `check`** follow boundary events and link events.
- **Code that links the engine:** `validate_pool_references`, `build_capacity_store`, `erase_media`,
  `install_object_stores`, the `register_*` functions of the engine's meters,
  `UncorrelatedRelayRecord::report`, `DeliveryDropRecord::{report, audit}` and
  `PgWaitStateStore::defer_timer` have new signatures; the OpenTelemetry audit store is opened by
  `OtelAuditSink::open`, which takes the counter of shortened records.

### Fixed

*Instances and steps*

- **A cancel is final.** A message or timer in progress can no longer write over a cancelled or erased
  instance, or still send its messages.
- **A step can no longer overwrite the progress of another replica** after it lost its claim.
- **A step whose commit was answered by a broken connection is recognised as committed,** and a step
  that only sends no longer sends twice.
- **An occurrence of a timer start is started once,** also when the lead changes during the start.
- **A late timer fire no longer ends or postpones a newer wait** of the same node, as in a loop or a retry.
- **Two engine processes with one host name on one database** no longer both lead, and no longer release
  each other's calls in flight, which let a redelivery run a second time.
- **A leader whose database connection hangs stops leading** when its lease ends.
- **Cancelling, inspecting or erasing an instance while it is migrated** finds it.
- **Inspect, history and erasure find finished instances of deployments that are no longer active,** and
  the retention deletes them.
- **An erasure or a migration waits only for its own instances,** not for every long step of the replica.
- **An engine that stops finishes the steps it has begun,** ships their audit records and closes every
  database connection it opened. It used to keep some for the life of the process.

*Flows*

- **An instance whose values changed between two waits** no longer fails, or takes a join too early.
- **A join behind a boundary event completes** also when the instance has waited in between.
- **An error that leaves a scope reaches the boundary on that scope,** and an escalation the boundaries
  outside it.
- **A sub-process, a transaction or a looped activity directly inside an ad-hoc sub-process runs.** It
  was skipped.
- **A sub-process inside a transaction no longer hangs** when it writes a row the transaction has written.
- **An activity marked `isForCompensation` inside an ad-hoc sub-process** no longer runs as an ordinary one.
- **A resume no longer marks coverage paths** the instance did not take.

*Audit*

- **The trail is complete** after a failed instance is resumed or migrated, after a commit whose answer
  was lost, after a restore of the engine database, and after a crash inside a synchronous call chain,
  which ends with `SUTRA.INSTANCE_INTERRUPTED`. Records whose outcome cannot be known are kept and marked.
- **A failing spool disk no longer holds database rows and connections.**
- **A damaged line in the audit spool costs that one record.** Those before and after it reach every
  store, and the engine starts. A batch or the rest of the file could be lost.
- **The masked form of a message goes with its value.** When a later message of an instance comes from a
  source without redactors, audit and the instance view show that message, not the masked form of an
  earlier one. A masked message that resumes a wait under another source name, or through a declared
  output of a channel call, stays masked.
- **A redaction-off window that has ended, or was taken out of the configuration, does not open again**
  for the same instant, also when the clock was set back before a restart.
- **The audit retention deletes its batches by primary key.** Depending on the table's statistics it
  could read the whole table for each batch.
- **The OpenTelemetry store no longer loses records** when a collector refuses them, and its records
  carry the time and the cause of the event.
- **A channel call that failed with nothing catching it records `INSTANCE_FAILED`,** and its text is masked.
- **Records that arrive after an erasure are emptied** as they are written.
- **Audit retention reaches deployments that are no longer active.**
- **Two replicas that start together on a new audit database** are both entered in it, and an adoption is
  reported once.

*Several engines in one process*

- **They no longer share** capacity pools, data-store caches, the HTTP body limit, object stores, `llm`
  channels, the audit journal and exporter, claims, leases, pooled AMQP 1.0 connections and metrics. The
  engine started last used to replace or close those of the others.
- **The read caches of a retired deployment version are freed.** They were kept until the process ended.

### Removed

For code that links the engine:

- `drain_all_sinks` of `sutra-transport-amqp`: an engine's stop drains its own sinks, through
  `MessageSink::drain`.
- `capacity::{install_configured_pools, configured_pools, install_shared_store, shared_store}`:
  `declared_pools` answers a `DeclaredPools`, which is passed on.
- `stores::shared_cache`: the engine's `StoreCaches`.
- `audit_sinks::{init_audit_otel, flush_audit}`: `OtelAuditSink::open`.
- `DeferredAckListener`: the dispatcher settles the registry.
- `PgTimerScheduleStore::{claim_due, advance, resolve}`: `take_due` with the holder, and `settle`.
- `SpoolReader::{skip_segment, quarantine_segment}`: a reader passes over a damaged line by itself.

## [0.9.3] — 2026-12-30

A maintenance release: no `q:` namespace or migration change from 0.9.2; one optional snapshot key
is added, which 0.6.7 and later ignore.

### Before you upgrade

- **`sutra lint`, `sutra package` and a deploy refuse a package that has a wait inside a sub-process,
  or a call activity to a process that waits** (`SUTRA.CONFIG.BPMN.WAIT_UNSUPPORTED_SCOPE`). A wait is
  a user task, a receive task, a message or timer catch event, a channel call, `<q:retry>` or
  `<q:reply continue="true">`. The engine never waited there: the flow went on. Move the wait to the
  top level of the process.
- **A package already deployed keeps loading.** An instance that reaches such a wait now fails with
  `SUTRA.DISPATCH.WAIT.UNSUPPORTED_CONTEXT` instead of passing it, and a `<q:retry>` task that fails in
  a called process fails the instance instead of being ignored. Run `sutra lint` on your packages
  before you upgrade.
- **A loop marker the engine cannot run is refused by `sutra lint`, `sutra package` and a deploy** with
  `SUTRA.CONFIG.BPMN.LOOP_NOT_APPLICABLE`: on a user task, a receive task, a catch event, a
  transaction, an event sub-process, or an activity directly inside an ad-hoc sub-process. On a wait the
  marker was ignored, so three approvals were one. A package already deployed keeps loading and runs as
  before.
- **A park that has sensitive values and no tenant label to derive a key from is refused** with
  `SUTRA.RUNTIME.SNAPSHOT.KEY_ANCHOR_MISSING` instead of being stored in clear. This can happen only to
  a package whose `tenant` label is set to an empty value. With envelope encryption, provision a key for
  every tenant first. Rows of finished instances are not rewritten; they leave with
  `sutra.instance.retention`.
- **A snapshot may now carry the key `sutra.keyAnchor`.** An engine from 0.6.7 on reads such a snapshot
  and ignores the key. Its next park drops the key, and the old encryption behaviour applies while that
  engine runs. The new engine recovers the anchor at its next load.

### Security

- **With at-rest encryption configured, a value marked sensitive could be stored unencrypted.** An
  instance whose first park had nothing to encrypt stored sensitive values it received later in clear,
  and left them out of the subject index, so an erasure request did not find them. Every park now
  encrypts and indexes them. An instance parked by an earlier release is corrected at its next park, or
  that park is refused where no key can be derived. Until then its stored row stays as the earlier
  release wrote it, and an instance that finishes instead of parking keeps its last row unchanged for
  `sutra.instance.retention`. Copies in backups and in the write-ahead log are outside the engine's
  reach.

### Fixed

- **Fixed: a schema folder's rule-language files (`.srl`) now travel with the deployment package**,
  so a schema bundle whose manifest names one deploys.
- **A sensitive value an instance receives after its first park is encrypted at rest and indexed** (see
  Security).
- **A null element in a multi-instance collection sets the item variable to null.** That iteration used
  to run with the previous element's value.
- **A loop marker on a send task, a business rule task, a data task or an ad-hoc sub-process runs.** It
  used to load and then fail the instance.
- **Cancelling an instance is one transaction.** A crash in the middle could leave an instance that
  nothing could resume. A cancel no longer overwrites a step that completed at the same moment, and it
  frees the instance's place under a channel's concurrency cap.

### Changed

- **A wait inside a sub-process or a called process is refused at deploy, and fails an instance that
  reaches it** (see Before you upgrade).
- **A loop marker the engine cannot run is refused at deploy** (see Before you upgrade).
- **The release builds the macOS CLI on the newest hosted macOS image** (`macos-latest`).

## [0.9.2] — 2026-12-28

**2026-12-28.** A patch release: a schema bundle can name its own codec, and the package check
judges a bundle by what it declares. No `q:` namespace, migration or snapshot format change.

### Before you upgrade

- **The package check now judges a schema bundle by its own declarations** (message types,
  attributes and shapes), no longer by the built-in codec of the same name. A package that passed
  before can now be told about a message type or attribute its bundle does not have. Such a message
  would have failed at run time.
- **`urn:<bundle folder>` in a channel is now reported "not found"** for a schema bundle. The check
  used to accept it for a folder holding XSD files, and every message then failed at run time.
  Write `urn:sutra:codec:<folder>`, or the bundle's own `urn`. A data store's `structure.schema`
  still accepts `urn:<folder>`.
- **While a bundle manifest is at fault, a channel's codec is not reported "not found".** The check
  reports the manifest's fault instead. Fix it and run the check again.
- **A codec extension must answer its declarations without secrets.** `declared_message_types`,
  `declared_attributes` and `shape_of` are now asked on a codec that was never given
  `bind_refs`.

### Added

- **A schema bundle's `codec-manifest.yaml` may declare `urn` and `aliases`.** The codec answers to
  each inside its own deployment, ahead of a built-in of the same name. An alias still resolves and
  is reported `SUTRA.CONFIG.CODEC.DEPRECATED_REFERENCE`, by `sutra lint` and at deploy. See
  [Naming a package codec](https://sutra.startr.trade/building/naming-a-package-codec.html).
- **A data store's `structure.schema` may name a bundle** by its `urn` or an alias; the columns come
  from the XSD files in the bundle's folder.
- Diagnostics `SUTRA.CONFIG.CODEC.REFERENCE_CONFLICT`, `.DEPRECATED_REFERENCE` and
  `.RETIRED_FOLDER`.

### Changed

- Moving a channel from an alias to the bundle's `urn` in a new version is not reported as a
  changed codec. Changed schema files still are.

## [0.9.1] — 2026-12-15

**2026-12-15.** A patch release: dependency advisories, and the security scans made to fail where
they used to report. No `q:` namespace, migration, archive or snapshot format change. A 0.9.0
deployment upgrades by changing the image.

### Security

- **`serde_json` 1.0.157** (RUSTSEC-2026-0649, -0650, -0659: a stack overflow parsing a value from
  untrusted input, and two validation gaps). Every inbound JSON body goes through this parser.
- **`kube` 4.2.1** (RUSTSEC-2026-0600). The advisory is about the crate's OpenSSL TLS backend;
  `sutra deploy` builds the rustls one, so this is the fixed version taken, not an exposure closed.
- **The GCP secret resolver refuses a token endpoint that is not `https://`.** A service-account
  key file whose `token_uri` is plain http was accepted, and the signed assertion would have been
  posted in the clear. The key file is now refused when it is read.
- `serde` and `pin-project-lite` move off yanked versions. `minimatch` 11.0.13 in the VS Code
  extension's lockfile.
- Triaged, with the reason recorded beside each: RUSTSEC-2026-0620 (`curve25519-dalek`'s AVX-512
  backend, compiled only by a nightly compiler), CVE-2023-49092 (`rsa`, no private-key decryption
  path), and the base image's `libc6` findings in `.trivyignore.yaml`.

### Changed

- **The local scans and the hosted ones are the same scans.** `make scan-deps` now includes the
  Dockerfile and OpenTofu checks the hosted run always had, and `make codeql` runs the CodeQL
  bundle the workflow is pinned to (2.27.7). Before, the hosted runs raised findings no local gate
  could show.
- **A finding fails the run.** The weekly Trivy and CodeQL workflows failed only on an error; they
  now fail on a finding, as the local gates do.
- **CodeQL has a triage record,** `scripts/codeql-triage.tsv`, applied by `scripts/codeql-gate.sh`
  locally and in the workflow: a finding is a defect or a line there with its reason, and a line
  that matches nothing fails too.
- **Nightly:** the steady-rate timer test offers 100 new instances a second on the hosted runner
  (`TIMER_LAG_RATE`), which delivers 120 to 135 and so failed the default 200 about every second
  night. Its work-count assertions are unchanged.

## [0.9.0] — 2026-11-24

**2026-11-24.** A minor release. **Audit is declared in the BPMN and kept apart from the engine's
database.** A `q:` change (the `sink` / `target` attributes of `q:audit` are removed) and a
migration family of its own for audit (V204, V205, V206). Read
[Upgrading to 0.9](https://sutra.startr.trade/operating/upgrading-0-9.html) first.

### Upgrading to 0.9

- **No tag, no audit.** A process is audited only when its BPMN carries a process-level
  `<q:audit>`; a process without one records nothing, whatever the engine or the manifest say.
  Deploy logs `SUTRA.DEPLOY.AUDIT.NOT_DECLARED` per undeclared process; `sutra lint --fix audit`
  adds the tag.
- **A bare `<q:audit/>` has defaults:** `events="points"` (the audit points in
  `xsd/audit-point-rules.json`) and `capture="metadata"`. `events="all"` keeps 0.8's full trail;
  `events="instance"` records the lifecycle only. The XSD default text of `capture` now says
  `metadata`.
- **The `sink` and `target` attributes of `<q:audit>` are removed:** a BPMN that still carries
  either fails to load with `SUTRA.BPMN.AUDIT.SINK_REMOVED`. The store is chosen in the manifest
  (`audit.sink`, `audit.sinks`) or by `sutra.audit.default-sink`; with one store configured it is
  that one. `sutra lint --fix audit` moves the value. The manifest's `audit.capture` is ignored.
  A store that cannot be resolved warns (`SUTRA.DEPLOY.AUDIT.SINK_MISSING`) and its events are
  counted in `sutra.audit.undeliverable`, never re-routed.
- **`SUTRA_AUDIT_SQL=true` needs `SUTRA_AUDIT_SQL_URL`:** audit never shares the engine's
  database. Without the URL the engine refuses to start (`SUTRA.CONFIG.AUDIT.SQL_URL_REQUIRED`);
  a URL naming the engine's own database is refused (`SUTRA.CONFIG.AUDIT.SHARES_ENGINE_DB`). The
  audit migrations (V2xx) are applied to the audit database only; 0.8's rows stay where they are
  (the upgrading page gives the copy command).
- **A spool that cannot be written stops work:** every audit event is fsynced to a local spool
  before its step commits. If the spool cannot sync, or holds more than
  `sutra.audit.spool.max-bytes` unshipped, readiness goes DOWN and step commits fail (the delivery
  is retried) until it recovers. Mount `sutra.audit.spool.dir` on persistent storage.
- A fired boundary event (error, escalation, cancel, timer) now records `NODE_LEFT`.
- **Only committed steps are audited.** A step's events are durable in the spool before it
  commits, and reach a store only once the commit is confirmed (a commit marker in the spool;
  after a crash, the step transaction's status). A step that did not commit never reaches a
  store, and its re-run is recorded instead: no trail of an attempt that never committed,
  including a start whose retry got a new instance id. Every engine event carries its pass
  (`attemptId`, `attemptBase`, `attemptAt`; V206 columns; `sutra.audit.attempt_*` OTLP
  attributes); `sutra.audit.attempts_aborted` counts the dropped records. 0.8 recorded attempts
  that never committed.
- **Durable audit spool and shipper** (`sutra.audit.spool.*`, `sutra.audit.batch-*`): one path for
  every store. Linger defaults: `sutra.audit.spool.sync-linger-ms` 5 ms,
  `sutra.audit.batch-linger-ms` 5 ms (measured at 0, 2, 5 and 10 ms; 0 is the one value that loses throughput).
- **JSONL file store** (`sutra.audit.jsonl.dir`, `.rotate-bytes`, `.rotate-interval`,
  `.dedup-window`, `.retention`).
- **SQL audit store on a database of its own** (`sutra.audit.sql.url`, `.username`, `.password`,
  `.max-connections`), `sutra migrate --audit-url`, and audit retention (`sutra.audit.retention`,
  `sutra.audit.retention-sweep-interval`, shared by the database sweeper and the file store,
  `sutra.audit.retention-batch`).
- `sutra lint --audit`, `sutra lint --fix audit [--events] [--dry-run]`; `sutra audit-replay`
  deduplicates and ignores unknown keys; the deploy response lists `diagnostics`.
- The lint warns a catch-all start on a broker queue with no dedup key
  (`SUTRA.CHANNEL.NO_IDEMPOTENCY_KEY`).
- The outbox and timer work counters are exported as metrics (`sutra.outbox.*`, `sutra.timer.*`).
- Diagnostics: `SUTRA.BPMN.AUDIT.{SINK_REMOVED,EVENTS_INVALID}`,
  `SUTRA.DEPLOY.AUDIT.{NOT_DECLARED,SINK_MISSING,SINK_DEFAULTED,VERSION_PIN_AUDITS}`,
  `SUTRA.LINT.AUDIT.{NOT_DECLARED,VERSION_PIN_AUDITS,PAYLOAD_IN_FILE_STORE}`, `SUTRA.AUDIT.SPOOL.*`,
  `SUTRA.AUDIT.UNDELIVERABLE`, `SUTRA.ADMIN.AUDIT.NO_SQL_STORE`,
  `SUTRA.CONFIG.AUDIT.{SQL_URL_REQUIRED,SQL_CONFLICT,SHARES_ENGINE_DB,SAME_SERVER}`.

### Fixed

- The audit listener no longer keeps a per-instance entry for every instance it has seen: memory
  grew with every instance for the life of the process.
- The terminal-retention sweep's media lookup reads a partial index (V204) instead of scanning the
  whole audit journal every tick.
- The in-memory audit queue in front of the SQL writer was unbounded, so a slow audit database
  grew the engine without limit. Audit now goes through the spool: each step waits for its own
  events to reach disk before it commits, so only the events of the steps in flight wait in
  memory, and the unshipped backlog on disk is capped by `sutra.audit.spool.max-bytes` (over it,
  work stops; audit is never dropped).

### Documentation

- New: [Upgrading to 0.9](https://sutra.startr.trade/operating/upgrading-0-9.html), [Recording audit points](https://sutra.startr.trade/building/recording-audit-points.html).
- The examples declare `<q:audit/>`; the compose stacks give the SQL audit store a database of its own.

## [0.8.5] — 2026-11-23

**2026-11-23.** A patch release. **A flow can record the exact message each outbound hop sent.**
No `q:`, migration, archive or snapshot change.

**Before you upgrade:** a `<q:send channel>` with no `codec` of its own, on a step a timer or a
failed channel call resumed, is now validated and sealed against the channel's codec. 0.8.4 sent
it unchecked and unsealed. A flow that relied on that gap now fails that step with
`SUTRA.OUTBOUND.VALIDATION_REJECT`.

### Fixed

- **A `<q:send channel>` on a step resumed by a timer or a failed channel call is now held to the
  channel's codec.** On a step a timer fire resumed (a timer catch, a timer boundary, a
  `<q:retry>` re-drive, the tail after `<q:reply continue="true">`) or a channel-call failure
  resumed (its timeout or a poisoned delivery), the commit looked the channel up under an empty
  module key. It found nothing, so a send that did not state its own `codec` was neither validated
  nor sealed, and the message went out unsealed (unsigned, say). A send that stated `codec` was
  unaffected. Sealing now runs at the emitting node against the channel the executor resolved, so
  these sends are validated and sealed like every other one.

### Added

- **`sent`, the view of what an outbound hop put on the wire.** After a `<q:send>` (send task,
  message throw event, or a task carrying one), a `<q:reply>` with a destination, or a
  channel-call request, the instance variable `sent` holds `body` (the sealed bytes as text; plus
  `bodyBase64` when they are not UTF-8), `contentType`, `destination`, `outboxKey`, `mode`, `node`,
  `kind` and the declared `headers`. A later BPMN step records it, for example a data task that
  writes it to a data store. In the CloudEvent modes it is the pre-envelope body. An instance that
  masks anything (any `sensitive` declaration or `<v>.redacted` companion) also gets
  `sent.redacted`, which audit and inspect show instead. `sent` is a reserved name.
- **`OutboundSealSeam`** (`sutra-executor`), with `TokenExecutor::builder().with_outbound_seal_seam`
  and `ResolvedOutboundChannel::with_codec`. `Emission` gains `outbox_key` and `sealed`.

### Changed

- **Outbound sealing runs at the emitting node** instead of at the step commit, through the new
  seam, so `sent` holds the bytes the outbox row carries. A refusal fails the step with
  `SUTRA.OUTBOUND.VALIDATION_REJECT` / `SUTRA.OUTBOUND.SEAL_FAILED` and nothing is sent, as before.
  The one difference is the fix above: sends on timer- and channel-call-failure-resumed steps
  are now checked too. The outbox key is minted when the message is emitted.

## [0.8.4] — 2026-11-22

**2026-11-22.** A patch release. **An AMQP 1.0 channel recovers after a broker restart** even when
its reconnect lands on an address that never answers, **the inbound HTTP request-body limit is
configurable**, **process-level audit `capture="none"` is honoured** for node and instance
events, and **`url` 2.5.9** fixes RUSTSEC-2026-0592. One configuration key, one HTTP
channel property and two diagnostic codes are added; no `q:`, migration, archive or snapshot
change.

### Fixed

- **Process-level audit capture none now suppresses node and instance events.** A process's
  `<q:audit capture="none"/>`, or a manifest-level `audit.capture: none` it inherits, switched off
  only its transport audit events; its `INSTANCE_*` and `NODE_*` events were still written at
  metadata level, to the process's sink or the engine default. They are now suppressed too, as
  `xsd/q.xsd` documents (`none: no audit event`). A process that relied on the old behaviour sets
  `capture="metadata"`.
- **AMQP 1.0 inbound attach and teardown are bounded.** The inbound supervisor awaited the
  connection open, session begin and receiver attach with no timeout, so a reconnect that landed
  on a listener which never answered held it forever: after a queue-manager restart
  `OUTAGE_STARTED` was logged and `OUTAGE_ENDED` never came. Each step now runs under the
  transport's operation timeout (30 s); a timeout is a coded `CONNECTION_FAILED` and the
  supervisor retries with backoff. Teardown is bounded too, a stop no longer waits for an attach in
  progress, and an outage window starts at the failure.

### Added

- **`sutra.http.max-body-bytes`** (`SUTRA_HTTP_MAX_BODY_BYTES`, default `2097152`, clamped to
  1 KiB..1 GiB with a WARN) and the HTTP channel property **`max-body-bytes`** set the inbound
  request-body limit, which was fixed at axum's 2 MiB. A body over it answers 413
  `SUTRA.INBOUND.BODY_TOO_LARGE` in the problem shape (it was a plain-text 413); a body that
  breaks off mid-read answers 400 `SUTRA.INBOUND.BODY_UNREADABLE`. The codec payload cap
  (`sutra.codec.max-payload-bytes`, 10 MiB) still applies after it.

### Security

- `url` 2.5.8 → 2.5.9 (`form_urlencoded` 1.2.3) for RUSTSEC-2026-0592.

## [0.8.3] — 2026-11-22

**2026-11-22.** A patch release for throughput under load. **Outbound delivery no longer queues
behind a slow destination**, **AMQP 1.0 channels process deliveries concurrently**, and **FEEL**
no longer copies the whole variable scope per item. Three outbox keys, one AMQP 1.0 channel
property and three metrics are added; no `q:`, migration, archive or snapshot change.

### Changed

- **Outbound delivery no longer queues behind a slow destination.** Deliveries were spread over a
  fixed set of workers by instance, so one slow send held up every row behind it, whatever its
  destination. Each instance now has its own ordered chain, under a global bound
  (`sutra.outbox.workers`, now the most sends in flight, default 32, was the lane count and at
  least 8) and a per-destination bound (new `sutra.outbox.destination-concurrency`, default 32;
  the authority is scheme + host + port). The claimer waits only for buffer room (new
  `sutra.outbox.max-buffered`, 4096); pooled rows keep their oldest-first lane off the claimer.
  One instance's messages still go out in order; retry, poison and incident handling are
  unchanged. On a 3,500-row burst with 30% of instances bound for a 500 ms destination, the fast
  destination's p99 lag went from 73.9 s to 166 ms and the drain from 84.5 s to 16.5 s.
- **AMQP 1.0 channels process deliveries concurrently** (new channel property `max-in-flight`,
  default 16; `1` keeps the one-at-a-time behaviour). A message is still accepted only after it
  is persisted, and duplicates are still absorbed by the inbox. One binding: 223 → 513 messages/s
  on the intake bench.
- **`prefetch-count` now sets the AMQP 1.0 link credit** (`max(prefetch-count, 2 × max-in-flight)`,
  32 by default); it was parsed but ignored, so the client default of 200 applied.
- **FEEL** filters, quantifiers, `for` loops, context literals and function calls evaluate against
  a layered scope instead of a copy of every variable; results are identical (DMN TCK unchanged).
  At 500 payload items: filter 217×, `some` 354×, `for` 2,311×, `sort` with a lambda 159× faster.
- Defaults: `sutra.datasource.dispatch-max-connections` 2 → 4; AMQP 1.0 sink connections per
  broker (`SUTRA_SINK_AMQP_MAX_CONNECTIONS`) 8 → 32.

### Added

- `sutra.outbox.lag-warn` (default `PT10S`, `PT0S` = off): one WARN a minute while delivered rows
  exceed it.
- Metrics `sutra.outbox.delivery.lag` (histogram, ms, by scheme), `sutra.outbox.in-flight`,
  `sutra.outbox.buffered`.
- `tools/sutra-load-test/relay-bench.sh BURST=<rows>`: the outbound burst bench.

### Security

- The base image's no-fix findings (glibc `iconv`, `glob`; OpenSSL `libssl3`) were re-verified as
  unreachable on the 0.8.3 binary; their `.trivyignore.yaml` entries cite it.

## [0.8.2] — 2026-11-21

**2026-11-21.** A patch release with two fixes. **A message the engine had accepted is no longer
lost when its database restarts:** a data task that cannot reach its store's database now refuses
the delivery for a retry instead of dead-lettering it. **The AMQP 1.0 sink keeps its connections**
instead of opening one per message. One configuration key (`SUTRA_SINK_AMQP_MAX_CONNECTIONS`) and
one diagnostic code (`SUTRA.RUNTIME.DATASTORE.UNAVAILABLE`) are added; no `q:`, migration, archive
or snapshot change.

### Fixed

- **An accepted message is no longer lost across a database restart.** When a data task's store
  could not reach its database (a pooled connection the restart had broken, a pool timeout, a
  server shutting down or not yet accepting connections), the step failed like any execution
  error. A process that does not declare itself idempotent (the default) then dead-lettered the
  delivery and consumed it. For an in-process hop that meant the outbox row was deleted as
  delivered although its target never ran, after the sender had already been answered: the
  message was gone. Such a failure is now coded `SUTRA.RUNTIME.DATASTORE.UNAVAILABLE` and refused
  for a retry whatever the process declares: nothing is committed, the instance stays where it
  was, and the delivery comes again (HTTP answers 503, a broker delivery is released for
  redelivery, an in-process hop is retried with the outbox's backoff, a timer fires again after
  the poller's backoff). It is never dead-lettered, and a resumed instance is never recorded as
  FAILED for it. The engine's own tables already behaved this way; the flush-deferred bookkeeping
  writes (the instance claim, the outbox claim and its lease, the delete of delivered rows) are
  unchanged and were not the cause: losing one only redelivers. A new tier-2 suite
  (`tc_db_restart`) restarts, and separately kills, PostgreSQL under load and checks that every
  accepted order reaches its second process exactly once. `DataStoreError::is_transient` is the
  new seam.
- **A delivery that ran during a database outage is no longer run twice.** A dispatch that
  completed without a step to carry its inbox dedup record wrote it afterwards and only logged a
  failure, so the delivery was acknowledged with no record; when the outbox's delete of the row
  was lost too, the redelivery ran the process again. The step commits (park, re-park, terminal,
  sync emissions) and that write now ride out an unreachable database for up to 30 s before
  giving up, so a step that has run is recorded rather than run again.

### Changed

- **The AMQP 1.0 sink keeps its connections.** It used to open a connection, a session and a
  sender link for every message and close them after the broker settled it. It now keeps, per
  broker (scheme, host, port and credentials), a pool of at most 8 connections
  (`SUTRA_SINK_AMQP_MAX_CONNECTIONS`), each with its one session (IBM MQ's AMQP channel allows one
  per connection) and a sender link per target address. A send takes an idle connection, reuses
  its link or attaches one, and returns the connection once the broker has settled the message;
  with every connection busy it waits for one, for at most the operation timeout. A connection
  that fails a send is dropped; a send that failed on a reused connection is tried once more on a
  fresh one at once, so a broker restart is ridden out without an outage. A connection idle for
  two minutes is closed, and the transport's drain closes them all at shutdown. The delivery
  guarantee is unchanged: delivered only on the broker's `accepted`, every other outcome retried
  by the outbox, receivers dedupe on `sutra-outbox-key`. Measured with the tier-2
  benchmark (Apache ActiveMQ Artemis on loopback, a durable queue, 400 messages): one at a time
  22.3 → 227 messages/s (p50 44.8 → 4.2 ms), eight at a time 177 → 1,209 messages/s.
  `AmqpMessageSink::with_max_connections`, `connections_opened`, `idle_connections` and
  `drain_all_sinks` are new.

### Security

- **CVE-2026-126765 (libc6 glob functions) is triaged in `.trivyignore.yaml`** until 2026-12-16:
  no fixed Debian package; the engine does not import `glob`, `globfree` or `fnmatch`
  (`readelf --dyn-syms` on the 0.8.2 binary), and the image has no shell.

## [0.8.1] — 2026-11-19

**2026-11-19.** A patch release. **The SQL audit sink writes in batches**, so on a durable
PostgreSQL the audit journal keeps up with a busy engine instead of falling minutes behind. Audit
stays best-effort and behind execution, as before. No configuration, `q:`, migration, archive or
snapshot change.

### Changed

- **The SQL audit sink writes in batches, one commit per batch.** With `sutra.audit.sql` on, the
  audit writer used to give every event its own transaction and commit (about sixteen per process
  instance), one at a time; on a durable PostgreSQL it topped out near 280 events a second and
  fell ever further behind a busy engine. It now writes whatever queued while its previous write
  ran (up to 256 events) as one multi-row insert per deployment in one transaction. Audit is still
  written behind execution, best-effort, in each instance's order, deduplicated per
  `(deployment, instance, seq)`, with dense journal ordinals; a failed batch is written again
  event by event, so a bad row costs only itself. Measured on the relay workload (durable
  PostgreSQL, metadata capture, 50 orders/s): rows still unwritten at the last settle 85,770 →
  0 (the journal was 303 s behind), commits per order 47.9 → 18.3 (15.0 with audit off), engine +
  database CPU per order 21.3 → 8.8 ms, settle p99 156 → 54 ms. `AuditSink::emit_batch` (with a
  one-by-one default) is the new seam; `tools/sutra-load-test/relay-bench.sh` takes `AUDIT=<capture>`
  and reports the audit backlog.
- **The local Trivy scans can refresh their vulnerability database first.** `make scan-deps
  RELEASE=1` and `make scan-image RELEASE=1` (`TRIVY_FRESH_DB=1` for `scripts/security-scan.sh`)
  replace the cached database with the latest published one before scanning; a database fetched
  in the last 15 minutes (`TRIVY_FRESH_DB_MAX_AGE_S`) is reused, so the two scans of one release
  gate download it once. Without the flag the cached database is used, as before. Every scan now
  prints the database's `UpdatedAt`, so a gate's output says how current it was. A local green
  had predated the advisory the hosted image scan then found.

### Security

- **CVE-2026-84786 (libssl3, DANE client NULL dereference) is triaged in `.trivyignore.yaml`**
  until 2026-12-16: no fixed Debian package; the engine never loads libssl3 (re-checked with
  `readelf -d` on the 0.8.1 binary) and nothing in it enables DANE.

## [0.8.0] — 2026-11-19

**2026-11-19.** **A synchronous HTTP answer sets its own status and headers**
(`<q:reply status>` and the reply's `<q:header>` children). It adds an attribute to the frozen
`q:` namespace (`xsd/q.xsd`, `urn:sutra:q:1.0`), which is why this is 0.8.0; the addition is
backward compatible and existing packages load and run unchanged. **Broker outages can reach the
deployment as messages.** **FEEL durations keep fractional seconds** (a fraction on any other unit
is now refused, and `.seconds` returns the fraction). No migration, no archive or snapshot format
change. **There is no 0.7.0 engine image or GitHub Release:** the 0.7.0 release run stopped at the
image scan on CVE-2026-95690, so 0.7.0 image users move straight to 0.8.0, which carries every
0.7.0 change.

### Added

- **A synchronous HTTP answer sets its own status and headers** (`q:` namespace addition;
  backward compatible). `<q:reply status="201">` takes digits or a FEEL
  expression (`"if found then 200 else 404"`); `null` keeps 200. The `<q:header>` children of a
  `<q:reply>` with no `destination` become the response's headers, and a reply that declares
  either answers with them even with no body, so a flow can answer 201 with `Location`, 401 with
  `WWW-Authenticate`, or an auth check's 200 with identity headers. A status is 200–599, a 3xx
  needs a `Location`, and a 204 or 304 is sent with no body. The flow may not set
  `Connection`, `Keep-Alive`, `Proxy-Connection`, `Transfer-Encoding`, `TE`, `Trailer`,
  `Upgrade`, `Content-Length`, `Content-Type` or any `Sutra-*` header. `sutra lint` refuses a bad
  literal status or header name (`SUTRA.OUTBOUND.REPLY_STATUS_INVALID`,
  `SUTRA.OUTBOUND.REPLY_HEADER_INVALID`). An expression that evaluates to an invalid status, or a
  header value with a control character, is a 500 with the same codes, naming the header and
  never its value. Applies at the end of a flow, at `<q:reply continue="true">` and on a relayed
  turn's answer. An `ack-mode: on-persist` channel still answers 202 (the headers are added), and a
  non-HTTP intake has no status. `sutra lint` warns about either
  (`SUTRA.CHANNEL.REPLY_STATUS_IGNORED`). Without the attribute and headers, answers are
  unchanged.
- `sutra_channels::reply_head` (the status and header rules, shared by the lint and the HTTP
  answer); `SyncReply` gains `status`, `headers` and `has_body`; `ReplyBinding` gains `status`.

- **Broker connectivity events reach the deployment.** With
  `sutra.engine.connectivity-events.channel` (env `SUTRA_CONNECTIVITY_EVENTS_CHANNEL`) set, each
  broker outage start and end a transport sees on a deployment's channel is delivered to that
  deployment as a JSON message on the channel of that name (declare it `transport: local`,
  `codec: json`): `code`, `channel`, `direction`, `state` (`down`/`up`), `startedAt`, and on `up`
  also `endedAt` and `ms`, plus `detail`. The AMQP transport reports its intakes and each send
  channel that sent during an outage. Best effort: 1024 events queue per deployment, the oldest
  dropped past that (`SUTRA.CONNECTIVITY.EVENTS_DROPPED`). No change to the `q:` namespace or to
  any stored format.
- Transport SPI: `ConnectivityReporter`, `ConnectivityEvent` and `current_send()` in
  `sutra_channels::connectivity` (re-exported by `sutra-transport-spi`), plus the default
  method `InboundIntake::connectivity()`, a no-op unless the engine installs a sink. Existing
  transports compile unchanged and report nothing.

### Fixed

- **FEEL durations keep fractional seconds.** `duration("PT0.001S")` evaluated to zero, since the
  parser dropped everything after the decimal point. A days-and-time duration now holds its seconds
  to the nanosecond (digits past the ninth are truncated) through parsing, `string()`
  (`PT0.001S`, `P1DT2H3M4.123456789S`), comparison, arithmetic with dates, times and other
  durations, multiplication and division by a number, and the `seconds` accessor, which now returns
  the fraction (`duration("PT4.5S").seconds` is `4.5`). Seconds accept XML Schema's decimal forms
  (`PT0.5S`, `PT.5S`, `PT0.S`). A fraction on any other unit (`PT1.5H`) is refused instead of being
  cut to its integer part. Duration timers already kept sub-second precision; a FEEL timer
  expression that returns `duration("PT0.001S")` now schedules 1 ms instead of 0.

### Security

- CVE-2026-95690 (libssl3, DTLS, in the distroless base; no fixed Debian package) is time-boxed in
  `.trivyignore.yaml` to 2026-12-16: the engine never loads libssl3 (`readelf -d` on the 0.8.0
  binary lists libgcc_s, libm, libc and the loader only, and the binary names no libssl to load)
  and speaks no DTLS.

## [0.7.0] — 2026-11-19

**2026-11-19.** **A data task can delete a store row** with `<q:store key="…" delete="true"/>`. It
adds an attribute to the frozen `q:` namespace (`xsd/q.xsd`, `urn:sutra:q:1.0`), which is why this
is 0.7.0; the addition is backward compatible and existing packages load and run unchanged. **A
data-store row's revision now starts from the database clock,** so a row deleted and created again
never reuses a revision: rows created after the upgrade start from a large revision, not 1. **A
message that correlates to no live instance is recorded,** and a channel can route it to a process
(`uncorrelated: { start: … }`). **The AMQP transport works with IBM MQ.** Codecs can seal what they
send and resolve references of their own. One PostgreSQL migration, V103, builds an index
concurrently. There is no archive or snapshot format change.

### Added

- **q-namespace addition — row delete from a data task.** `<q:store key="…" delete="true"/>` on a
  write removes the key's row; the data output association needs no `<sourceRef>`. Deleting a
  missing key is a no-op. With `expect="unchanged"` the delete applies only while the row's revision
  is the one the instance read (never read: only while the key is still absent), else
  `SUTRA.RUNTIME.DATASTORE.CONFLICT`, catchable by an error boundary. A delete runs where a write
  runs (on the `<bpmn:transaction>` scope's store transaction, else autocommit), waits behind a
  `forUpdate` row lock, and invalidates the read cache like a write. It works on key/value and typed
  stores on PostgreSQL, MySQL, MariaDB and SQL Server. `@delete` with `@field`, `@forUpdate`,
  `expect="absent"` or any key-query attribute, or a delete reference used as a read, is refused with
  the new `SUTRA.PARSE.STORE.DELETE_INVALID`.
- Data-store SPI: `DataStore::delete_if_revision` / `DataStoreTx::delete_if_revision` (default: an
  unconditional delete that reports applied), implemented by the in-memory store, the read cache and
  the three SQL dialects.
- **A message that correlates to no live instance is recorded.** When a message on a channel a
  wait subscribes to finds no instance carrying its correlation key
  (`SUTRA.RUNTIME.RELAY.CORRELATION_NOT_FOUND`, for example a reply after its instance ended), the
  engine logs a WARN with `SUTRA.INBOUND.RELAY_UNCORRELATED` and appends an
  `inbound.RELAY_UNCORRELATED` record to the deployment's audit journal, on every transport. Both
  carry the channel, message type, dedup key and the correlation keys tried (masked when sensitive
  or redacted), never the body or headers. Before, an HTTP sender got a 500 and nothing else
  recorded it.
- **`uncorrelated: { start: <processId> }` on an inbound channel** (`channels.yaml`; no `q:`
  change) sends such a message to a process of the package instead of refusing it. That process's
  start events on the channel are reserved for uncorrelated messages, and the instance reads
  `event.uncorrelated` (`code`, `keys`, `ended`). A message that correlates still resumes its
  instance. A malformed block fails to load, and `sutra lint` reports a `start` naming no process
  or one with no start event on the channel, both as `SUTRA.CONFIG.CHANNEL.UNCORRELATED_INVALID`.
- **The `amqp` (AMQP 1.0) transport works with IBM MQ's AMQP channel**, proven at tier 2 against two
  IBM MQ 10.0.1 queue managers (local queues, a remote queue definition over a mutual-TLS channel pair,
  a topic with administrative subscriptions, TLS, SASL PLAIN, concurrent sends, a queue-manager
  restart). New, all off by default:
  - inbound channel property `address-type: queue | topic`, and destination query `type=queue|topic`:
    sent as the link's terminus capability. IBM MQ reads an address without one as a topic string.
  - destination query `durable=true|false`, `ttl-ms=<n>` (the message header), `body=text|binary` (the
    payload as one AMQP string or binary value instead of a `data` section: IBM MQ stores them as `MQSTR`
    and `MQFMT_NONE`, CCSID 1208, and a `data` section as an embedded AMQP message, `MQAMQP`), and
    `property-names=identifier` (application-property names rewritten to identifiers, for receivers that
    accept no other: `sutra-outbox-key` is sent as `sutra_outbox_key`; the source reads both), and
    `application-properties=none` (no application properties at all, so an IBM MQ application reading a
    default queue gets a plain message, not one behind an MQRFH2 header).
  - the `x-amqp-message-id`, `x-amqp-correlation-id`, `x-amqp-reply-to` and `x-amqp-subject` headers:
    the source writes the AMQP message properties into them, and the sink sends them back as those
    properties.
  - outage windows: `SUTRA.{INBOUND,OUTBOUND}.AMQP.OUTAGE_STARTED` when the broker is lost and
    `..._ENDED` when it is back, with `outage_started`, `outage_ended` and `outage_ms`.
- **Codecs can seal what they send and resolve references of their own.** Two default methods
  on `PayloadCodec` (`sutra-codec-spi`), both inert unless a codec overrides them:
  - `seal(body, content_type)`: the governing codec's last transform of an outbound message,
    called after its read-back passed and before the outbox commit, for `<q:send>` emissions
    and for both forms of reply (a render and an encoded object). `Ok(Some(bytes))` replaces the
    body; an error refuses the message with the new `SUTRA.OUTBOUND.SEAL_FAILED`. This is what
    lets an extension codec sign template-rendered messages, which never pass through `encode`.
  - `bind_refs(resolver)`: called once when a deployment's bundle codec is minted at plan time
    on the runtime host, with the engine's envref resolver (`env:`, `secret:`, `vault:`, `${…}`),
    so a codec's bundle files can name secrets as references. An error refuses the deployment
    with the new `SUTRA.CODEC.BIND_REFS_FAILED`. The bound instance is shared by every
    activation of that plan.
  - `InboundChain::seal_outbound` beside `validate_outbound`; `CodecRefResolver` in
    `sutra-codec-spi`.

  Existing codecs are unchanged.

### Fixed

- **A deployment flip could serve an older set of versions, or route a channel to a version whose
  lanes were not yet built.** With the database deployment source, the deploy API, the
  `LISTEN sutra_deployments` convergence loop (which also hears the replica's own deploys) and the
  quiescence sweep each re-activated the served set with no mutual exclusion, so one flip's lane
  rebuild could land between another's lane rebuild and transport rewire: a request for a channel
  of the new version answered 404 (`RESOLVE.CHANNEL.UNKNOWN`), or a broadcast briefly had one
  subscriber, until the next notification. Re-activations are now serialized, each reading the
  store afresh, so the last one serves the latest committed set.
- **`make image` could ship another tree's engine code.** The engine Dockerfile's shared cargo
  target cache and the file times of a reused `COPY` layer let cargo take changed workspace crates
  as fresh. The build now decides freshness by content (a sha256 manifest of the last good build's
  sources in the cache), so an image always carries the tree it was built from. Published images
  were built from a cold cache and are not affected.
- The `CORRELATION_NOT_FOUND` refusal for a key whose instances have all ended no longer carries
  `sutra.waitPending=true`; the mark stays only while an instance may still reach the wait. A
  `local://` delivery for an ended instance therefore takes the poison posture at once instead of
  being retried for about four minutes.
- **The AMQP transport opened every connection under one container id** (`sutra-amqp-sink` for every
  send, `sutra-amqp-source-<channel>` for every replica). A broker that takes the container id as the
  client's identity closes the open connection when another opens with the same id: IBM MQ does
  (`amqp:link:stolen`), so concurrent sends, and replicas of one channel, cut each other off. Each
  connection now has its own id.
- **The AMQP sink did not set the message's `to` property.** IBM MQ refuses such a message
  (`AMQXR0032E`), so no send reached it; `to` now repeats the target address.

### Changed

- **A data-store row's first revision is the database clock, not 1.** An insert now seeds `rev`
  with the database's own clock in microseconds since the epoch (never below 1, read in the insert
  statement so every replica shares one clock); each write still adds 1. Revisions are strictly
  increasing per row but not dense, and a key deleted and created again never reuses a revision.
  That keeps another replica's read cache from serving the old row and keeps an
  `expect="unchanged"` write or delete that read the old row from applying. Rows written before
  this release keep their revisions and are unaffected; the `rev` column must be a 64-bit integer
  (`BIGINT`), as every shipped migration declares it. It holds while the database clock moves
  forward: a clock stepped backwards between a delete and the re-create can break it.
- The AMQP sink sets the `message-id` property to the outbox key (it sent none before).
- The AMQP source renders a binary message id that is not printable text as lower-case hex. It decoded
  it as UTF-8 before, which maps different ids onto the same replacement characters, so two messages
  from a broker with binary ids (IBM MQ's 24-byte `MsgId`) could share an idempotency key.
- The AMQP source drops trailing blanks from `reply-to` and `subject` (IBM MQ pads `ReplyToQ` to 48
  characters) and treats an all-zero binary correlation or message id as none (MQ's `MQCI_NONE`).
- A destination query value the AMQP sink cannot take (`type=exchange`, `durable=yes`, …) is a permanent
  `SUTRA.OUTBOUND.AMQP.CONFIG_INVALID`; `type=topic` was read but had no effect before.

### Migration

- PostgreSQL: V103 builds the partial index `alias_index_retired_lookup` concurrently (blocks no
  writes), which the ended-key check reads. A completing instance writes one more index entry per
  correlation key it retires.

## [0.6.25] — 2026-11-19

**2026-11-19.** **Templates gain an `xmlEscape` helper** for free text relayed into XML. **Timers no
longer fall behind under sustained load:** the engine fired at most about 64 timers a second,
whatever the shard count. A distribution's same-line build suffix no longer leaks into image tags.
There is no migration, and no archive format, deploymentId or snapshot format change.

### Added

- Template helper `xmlEscape`: `{{xmlEscape value}}` renders the string form of `value` with
  `&` `<` `>` `"` `'` replaced by `&amp;` `&lt;` `&gt;` `&quot;` `&apos;`, so relayed free
  text (names, free-text notes) stays well-formed inside XML element content and attribute
  values. A null or missing value renders empty; all other characters, including non-Latin
  scripts, pass through unchanged. Default `{{x}}` interpolation is unchanged and still
  renders verbatim — escaping is opt-in per value. The template analyzer treats `xmlEscape`
  as a helper, so its argument is reported as the model reference.

### Fixed

- The timer poller fired at most 32 due timers per deployment per 500 ms tick, about 64 a second
  for the whole cluster, so above that rate every parked timer fired later than the one before it
  (follow-up p99 78 s at 400 new instances a second). Each tick now keeps claiming while claims come
  back full, round-robin across deployments, within a one-second drain budget and the leader gate;
  up to `max(shards, 16)` timers fire at once. Follow-up p99 0.5 s in the same test. No new
  configuration key; delivery stays at-least-once. **Deployments expecting timer surges should run
  more than one shard (`sutra.engine.shards`):** with one shard the drained timer work shares the
  lane with new work, and new-instance latency rises while a backlog drains.
- `sutra_cli::product_version()` returned a distribution's first version line verbatim; it now
  reads the version up to the first ` (`, so `2.0.0-rc.6 (1a2b3c4, built 2026-11-16)` gives
  `2.0.0-rc.6` for the runtime image tag, the scaffolded release tag and `codecs`.

### Security

- Six advisories published 2026-11-17 against the distroless base, none with a Debian fix, triaged
  in `.trivyignore.yaml` until 2026-12-16: three glibc iconv converter over-reads
  (CVE-2026-121757, CVE-2026-121758, CVE-2026-124024; the engine imports no iconv function) and
  three libssl3 issues (CVE-2026-107493, CVE-2026-124709, CVE-2026-35190; the engine does not
  load libssl3, and the Kafka client's compiled-in OpenSSL is a TLS client that uses none of the
  affected paths).

## [0.6.24] — 2026-11-16

**2026-11-16.** The same code as 0.6.23, released because the 0.6.23 release run stopped at the
engine image's security scan.

### Security

- CVE-2026-125709 (libstdc++ streambuf, MEDIUM, no Debian fix) triaged in `.trivyignore.yaml` until
  2026-12-16: reported against libstdc++ in the distroless base, which the engine does not link.

## [0.6.23] — 2026-11-15

**2026-11-15.** **`sutra --version` and `sutra-engine --version` name the build they came from:**
the commit and that commit's date, so a bug report or a running engine can be traced to its
source. **`sutra self-update` picks the newest release** from a file-store listing whatever order
the listing is in, never offers an older release as an update, and asks for the running binary's own
libc. There is no migration, and no archive format, deploymentId or snapshot format change.

## Before you upgrade

**Check these against what you run:**

- **`sutra --version` prints more than the version.** It now reads
  `sutra 0.6.23 (1a2b3c4, built 2026-11-15)`. A script that took the last word of that line as the
  version now gets `2026-11-15)`; take the second word, or use `sutra version --format json` and
  its `version` field.

## Build information

- **The text.** `sutra 0.6.23 (1a2b3c4, built 2026-11-15)`: the short commit, with `-dirty` when
  tracked files differed from it at build time, and the commit's UTC date. Neither comes from the
  wall clock, so two builds of one commit print the same line.
- **Where it comes from.** `SUTRA_BUILD_COMMIT` and `SOURCE_DATE_EPOCH` when set, else git. A part
  that cannot be found is left out, so a build from a source archive without git prints the bare
  version, as before.
- **`sutra version --format json`** gains `commit` and `built`, each present only when known.
- **The engine.** `sutra-engine --version` prints the same line, and the `sutra-engine starting`
  log line carries `version`, `commit` and `built` fields. The image build takes
  `SUTRA_BUILD_COMMIT` and `SOURCE_DATE_EPOCH` build arguments (`make image` passes them from the
  checkout), and the published image and CLI archives are stamped with the release commit.

## Fixes

- **`self-update` picked the wrong release from a file-store listing.** The first matching entry
  in the listing won, so with `v2.0.0-rc.1` listed before `v2.0.0-rc.4` the older one was
  installed. The newest release is now chosen by version. Pre-release identifiers compare dot by
  dot, numbers as numbers, so `rc.10` is above `rc.9`, and a release is above its own release
  candidates. Only `--version` can install an older release than the one running.
- **`self-update` on a glibc build asked for a musl asset.** It now asks for the running binary's
  own libc first, and falls back to the other libc of the same architecture. sutra's own release
  binaries are musl builds and are unchanged.
- **`examples/ai-advanced/live-check.sh`** read the CLI version as the last word of `--version`,
  which the build suffix broke; it reads the second word.

## Known

- **`SUTRA.INBOUND.CAPABILITY_MISMATCH` answers HTTP 500.** A body the channel's codec or format
  contract cannot take is the caller's fault, and a later release will answer it with 415. Nothing
  changes in 0.6.23.

## [0.6.22] — 2026-11-15

**2026-11-15.** **A message now answers the instance waiting for it before it
starts anything**, with one version of a package and across versions while an older one drains.
**A retry that spans a version flip is a duplicate.** A repeated Kafka TLS or SASL failure is logged
once with a count instead of hundreds of times. Large templates compile once per process. The
engine image's CA bundle no longer trusts two roots Debian distrusted (DLA-4845-1). Two additive
migrations run at first boot: V305 and V306 (inbox). There is no archive format, deploymentId or
snapshot format change.

## Before you upgrade

**Check these against what you run:**

- **A channel with both a start event and a wait of a compatible message type.** A message that
  correlates to a parked instance now resumes it and starts nothing, also with one version.
  `sutra lint` already warns these with `SUTRA.CONFIG.CHANNEL.START_AND_WAIT`. A flow that re-sent a
  business key on such a channel to start a second instance now answers the first.
- **A message whose key names a running instance that has not reached its wait yet** is refused with
  a retryable `WAIT_PENDING` answer instead of starting a new instance.
- **A retry across an upgrade is a duplicate** (202, naming the original instance). A changed key
  header, `dedupKey` path or channel name produces another key, and that message runs again.
- **A non-owning database role** needs `SELECT, INSERT` on the new `deployment_owner` table, which
  `inbox_seen`'s row-security policy reads.
- **`inbox_seen` gets an index built concurrently at first boot** (V306). It adds I/O in proportion
  to the table and blocks no writes. Two replicas booting together build it once.

## Waits first

Before a start event is resolved, the engine asks whether the message answers a wait an instance of
the channel's owner is parked at, in any of the owner's live versions. A hit resumes that instance
and is the whole delivery. A miss is dispatched exactly as before.

- **A resume is processed as the version it is parked on**: its own binding, codec, validators and
  reply codec, under the address and auth of the version that serves the channel. A message that
  version 2's codec refuses can still resume a parked version 1 instance under version 1's codec; it
  can never start anything.
- **A second process waiting on one channel is now tried**; before, only the first was.
- **On a `broadcast: true` channel** the process holding the correlated wait resumes and does not
  start; every other process's start on the channel still runs.
- **Cost:** nothing on a channel no live version waits on (an index answers in a few hash lookups).
  On a channel with a wait of a compatible type, one correlation lookup per live version that waits.

**Measured** (the neutral relay benchmark, `tools/sutra-load-test/relay-bench.sh`, 500/s for 60 s,
32 lanes, a pool of 40, 32 outbox workers, durable PostgreSQL; two runs each, interleaved, on one
machine; release-it builds):

| build | settles/s | settle p50 | settle p99 | WAL flushes/settle | commits/settle | CPU ms/settle (engine+PG) |
|---|---|---|---|---|---|---|
| 0.6.21 | 497.7 / 498.5 | 26 / 27 ms | 116 / 130 ms | 0.59 / 0.57 | 13.2 / 13.2 | 6.18 / 6.61 |
| 0.6.22 | 498.6 / 498.7 | 27 / 26 ms | 200 / 76 ms | 0.58 / 0.59 | 13.2 / 13.3 | 6.68 / 6.62 |

Every order settled exactly once in every run. The differences are within run-to-run noise (p99
spans 76 to 200 ms across the four runs).

## Dedup per owner

A dedup record now carries its owner, so a key version 1 recorded is a duplicate on version 2, and
two versions racing one key commit it once. Records written before the upgrade dedupe within their
own deployment only (no backfill), so a retry spanning both the engine upgrade and a version flip can
run again.

## Fixes

- **Kafka:** against a wrong CA, librdkafka reported every reconnect, each time with different text,
  and the engine logged about 740 `BROKER_TLS_FAILED` lines in 20 s. The first failure under a code is
  now logged in full, and repeats at most once per 30 s with their count, until a success resets it.
- **Templates:** compiling a Handlebars template costs time in proportion to the square of its size
  (about 0.8 s for 100 KB and 3.4 s for 200 KB). Each engine lane compiled each template again on its
  first render after every activation. A deployment's templates are now compiled when it is
  deployed (logged as `deployment templates precompiled`, with the time it took), once per process,
  so the first message pays nothing: a 210 KB template's first message answered in 16 ms. A
  template that does not compile is refused by `sutra lint` as before, and fails at render as
  before if it reaches one.
- **AMQP 1.0 sends are bounded.** Opening the connection (TLS and SASL included), beginning the
  session, attaching the sender and waiting for the broker to settle the message each get at most
  `SUTRA_SINK_AMQP_OPERATION_TIMEOUT_MS` (default 30000). A broker that stops answering fails the
  attempt with the retryable `SUTRA.OUTBOUND.AMQP.SEND_TIMEOUT` and the outbox sends again; before,
  one delivery could wait forever. A send that timed out waiting for the broker to settle it may already have
  been accepted, so the retry can deliver it twice: receivers dedupe on `sutra-outbox-key`.
- **CA bundle:** the image carries a CA bundle that no longer trusts "AAA Certificate Services" and
  "emSign ECC Root CA - G3" (DLA-4845-1).
- `rustix` 1.1.6 (RUSTSEC-2026-0486).

## Known

- **`SUTRA.INBOUND.CAPABILITY_MISMATCH` answers HTTP 500.** A body the channel's codec or format
  contract cannot take (a nested body on a flat `csv` channel, a content type the codec does not
  accept) is the caller's fault, and a later release will answer it with 415. Nothing changes in
  0.6.22.

## [0.6.21] — 2026-11-13

**2026-11-13.** **The `kafka` and `amqp` (AMQP 1.0) transports connect to TLS brokers natively, with no sidecar,** and authenticate with SASL: Kafka with PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512, AMQP 1.0 with PLAIN. Brokers are verified by default. **FEEL gains `password hash` and `password verify`** (argon2id), so a flow can sign a user in against a password hash in a typed store without storing or logging the password. **The CLI's `self-update` works on macOS,** and paths printed on Windows no longer carry a `\\?\` prefix. There is no migration, and no archive format, deploymentId or snapshot format change.

## Before you upgrade

**Check these against what you run:**

- **Kafka's `kafka.*` passthrough now refuses `sasl.*`, `ssl.*` and `enable.ssl.certificate.verification`.** A channel that sets one of them stops at startup. Use the typed properties below instead. They could not have secured a connection before, because the engine's Kafka client was built without TLS.
- **A Kafka `sasl.username`, `sasl.password` or `tls-ca-pem` written as a literal is refused** with `SUTRA.STARTUP.REFUSED.HARDCODED_SECRET`, like the AMQP and RabbitMQ credentials. Write a reference.
- **A plaintext AMQP sink whose credentials the broker refuses now reports `SUTRA.OUTBOUND.AMQP.BROKER_AUTH_FAILED`,** where it reported `SEND_FAILED`. Update an alert that matches the old code.
- **The engine binary now includes its own OpenSSL 3.6.3, for the Kafka client** (librdkafka has no other TLS backend). The engine still loads no system libssl: `readelf -d` lists only libgcc_s, libm, libc and the loader. **An image scanner cannot see this copy;** it is tracked through `rust/Cargo.lock`, so `cargo audit` reports an advisory filed against the `openssl-src` crate. The image is about 8 MB larger. **Building from source now needs `perl`**, for OpenSSL's build.

## TLS and SASL on Kafka and AMQP 1.0

For an inbound channel:

| Property | Transport | Meaning |
|---|---|---|
| `security.protocol` | kafka | `PLAINTEXT` (default), `SSL`, `SASL_PLAINTEXT` or `SASL_SSL` |
| `sasl.mechanism` | kafka | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` |
| `sasl.username`, `sasl.password` | kafka | References, never literals |
| `tls: true` | amqp | Use TLS. The default port becomes 5671 |
| `username`, `password` | amqp | References. SASL PLAIN is used when both are set |
| `tls-ca-file` | both | A PEM bundle used in place of the system CAs. Takes references, like an address |
| `tls-ca-pem` | both | A reference to PEM text, used in place of the system CAs |
| `tls-insecure-skip-verify` | both | `true` turns off the certificate and host-name checks |

- **Verification is on by default,** against the system CAs (`SSL_CERT_FILE` and `SSL_CERT_DIR` are honoured), unless a CA setting replaces them. `tls-insecure-skip-verify: true` is the only way to turn it off, and the engine logs a warning whenever it applies.
- **A setting that could not take effect stops the channel at startup** instead of being ignored: a CA setting without TLS, `sasl.*` without a SASL protocol, both CA settings at once, or SASL GSSAPI or OAUTHBEARER.
- **The protocol switches stay literal.** `tls`, `security.protocol`, `sasl.mechanism` and `tls-insecure-skip-verify` do not expand references; addresses, credentials and `tls-ca-file` do.
- **Outbound sends** use one engine-wide setting per transport, from the environment: `SUTRA_SINK_KAFKA_SECURITY_PROTOCOL`, `SUTRA_SINK_KAFKA_SASL_MECHANISM`, `SUTRA_SINK_KAFKA_SASL_USERNAME`, `SUTRA_SINK_KAFKA_SASL_PASSWORD`, `SUTRA_SINK_KAFKA_TLS_CA_FILE`, `SUTRA_SINK_KAFKA_TLS_INSECURE_SKIP_VERIFY`; and for `amqp10s://` destinations `SUTRA_SINK_AMQP_TLS_CA_FILE` and `SUTRA_SINK_AMQP_TLS_INSECURE_SKIP_VERIFY`, with the existing `SUTRA_SINK_AMQP_USERNAME` and `SUTRA_SINK_AMQP_PASSWORD`.
- **New diagnostics:** `SUTRA.INBOUND.KAFKA.BROKER_TLS_FAILED`, `SUTRA.INBOUND.KAFKA.BROKER_AUTH_FAILED`, the same two under `OUTBOUND.KAFKA`, `INBOUND.AMQP` and `OUTBOUND.AMQP`. `BROKER_TLS_FAILED` means the broker's certificate is not trusted or does not name the host, or the trust settings could not be read; `BROKER_AUTH_FAILED` means the broker refused the credentials. Neither prints a password or anything the broker sent back during SASL. A consumer keeps retrying and an outbound message stays in the outbox, so both recover once the setting is corrected. The AMQP consumer backs off between attempts; the Kafka client retries quickly and logs each attempt, so a wrong CA gives dozens of lines a second: alert on the code, not the line count.
- **What it was tested against:** Apache Kafka 3.8 and Apache ActiveMQ Artemis, in local containers. Managed Kafka services and Azure Service Bus have not been tested and are not claimed to work; Azure Service Bus's CBS token flow is not implemented. Client certificates (mTLS) are not supported.

The book page "Connecting to a TLS and SASL broker" walks a message through both brokers, with a refused login and an untrusted CA.

## Password hashing in FEEL

- **`password hash(password)`** returns an argon2id hash in PHC string form (`$argon2id$v=19$m=19456,t=2,p=1$…`), with a fresh 16-byte salt from the operating system. The parameters are fixed in code. An empty or non-string password gives `null`.
- **`password verify(password, hash)`** returns `true` or `false`, comparing in constant time. It returns `null` for a malformed hash, one that is not argon2id, or one that asks for more than m = 65 536 KiB, t = 10 or p = 4, so a stored hash cannot make a verify arbitrarily expensive.
- **`password hash` is denied where an expression must give the same answer on replay,** like `uuid()`: `sutra lint` refuses it there with `SUTRA.FEEL.DETERMINISM.UNSAFE_BUILTIN`. `password verify` is deterministic and allowed everywhere.
- **Cost:** one verify takes about 22 ms (criterion median 22.3 ms, range 21.1 to 23.8 ms, on an Intel i7-10750H laptop, release build).
- **Keep the plaintext out of every surface** by reading the sign-in message into a variable marked `transient` and `sensitive`: it is then neither persisted nor written to the audit log or the engine log. The book page "Signing a user in against a store" builds such a flow, and checks the database dump, the audit file and the engine log for the password.
- New dependency: `argon2` 0.5 (with `password-hash` and `blake2`), with default features off.

## CLI on macOS and Windows

- **`sutra self-update` works on macOS.** It passed GNU tar's `--wildcards`, which macOS's bsdtar refuses. It now unpacks the archive into a scratch folder and takes the binary from there.
- **Windows paths are printed without the `\\?\` prefix.** Package loading, `sutra lint`, `sutra create` and the documentation generators resolve paths without it, so a printed path or a path comparison matches what you typed. The catalog's JSON `repoRoot` showed it.
- **`sutra compat-baseline` against a git reference** gives `tar` a relative archive name, because GNU tar, which Git for Windows puts first on `PATH`, reads `C:\…` as a remote host.
- These were tested on Linux, which exercises the Linux-visible half of each. A new hosted job, `cli-portability`, runs the CLI and package-loader tests and clippy on macOS 15 and Windows Server 2025 for every change; its first run is this release's.

## Building and CI

- **`make ci`** runs the hosted pipeline's checks locally, cheapest first: `make fmt-check`, `make lint`, `make cross`, `make test`, `make audit` and `make scan-deps`.
- **`make test` runs cargo-nextest** when it is installed, plus the doctests, and otherwise `cargo test`; both run every test before reporting. The hosted pipeline installs nextest.
- **`make cross`** runs clippy for the CLI and its workspace crates against Windows (MSVC) and both macOS targets, skipping a target whose C toolchain the host lacks.
- **The workflows pin every action by commit and every runner by version,** and are checked with actionlint. A new architecture test fails the build when a workflow's Rust toolchain differs from `rust-toolchain.toml`.
- **`.gitattributes`** makes text files LF in every checkout. The BPMN and DMN schemas published by the OMG are kept byte for byte as published.

## Security

- **The image scan configuration's justifications for the base image's libssl3** now say why: the engine links no libssl, and its Kafka client's OpenSSL is compiled in (see "Before you upgrade").
- **Seven new base-image findings are ignored, time-boxed,** with their reasons in `.trivyignore.yaml`: five in libssl3 (CMS, QUIC and AES-GCM-SIV), which the engine never loads and whose code paths its compiled-in OpenSSL does not use for TLS over TCP, and two in glibc (regex and the wide `scanf` family). Debian ships no fix for any of them.
- **`quinn-proto` 0.11.19 and `quinn-udp` 0.5.16** in `Cargo.lock`, for RUSTSEC-2026-0523, RUSTSEC-2026-0524 and RUSTSEC-2026-0538. Neither crate is compiled into the engine or the CLI; they are in the lockfile only as an optional dependency of `reqwest` that no crate enables (`cargo tree -i quinn-proto -e all --target all` is empty).

## For extension authors

- `sutra_transport_spi::is_secret_reference` is new: whether a value is a whole secret reference (any registered scheme, `${…}`, or `k8s:secret/<name>#<key>`).
- `sutra-transport-amqp` gains `AmqpTlsProperties`, `register_amqp_sink_with_tls`, `sink_tls_settings_from_env` and `AmqpMessageSink::with_tls_settings`, and `AmqpChannelProperties` a `tls_settings` field.
- `sutra-transport-kafka` gains `KafkaBrokerSecurity`, `KafkaSinkSecurity`, `register_kafka_sink_with_security` and `KafkaMessageSink::with_security`, and `KafkaChannelProperties` a `security` field.
- `BrokerFailureRecorder` is new. Code that builds `AmqpChannelProperties` or `KafkaChannelProperties` with a struct literal must add the new field.

## [0.6.20] — 2026-11-10

**2026-11-10.** **A superseded version now keeps serving the channels only it declares, until it retires,** where 0.6.18 and 0.6.19 drained it whole. **Another owner is refused such an endpoint until then.** **A literal `local://` send to another package, or to another version of the same package, is refused at lint and deploy.** **The engine uses about half the CPU it did under load**: evaluation no longer copies the variables, and jemalloc is the allocator. **Coverage can be checked against requirements, in named compliance cycles.** RabbitMQ and AMQP broker credentials accept `secret:` references. Two additive migrations run at boot: V1003 (deployments) and V904 (coverage, at the store's next first use). There is no archive format, deploymentId or snapshot format change.

## Before you upgrade

**Check these against what you run:**

- **A `q:send` to a literal `local://` address that is not one of the package's own `transport: local` channels.** Another package, another version of this package, and a bare `local://<name>` are now refused by `sutra lint`, `sutra package` and every deploy path, with `SUTRA.CONFIG.SEND.LOCAL_DESTINATION_CROSSES_PACKAGE`. A destination containing `${` is not judged. A stored `db` deployment with such a send keeps running and logs the error at each load. **A file in a deployments folder with one goes `Failed` at the next scan, including the first boot after the upgrade.** Replace the send with an outbound channel the other package listens on.
- **A `calledElement`, or a `<q:dispatch>` case or default, that names no process of the package** is refused the same way, with `SUTRA.CONFIG.CALL_ACTIVITY.UNKNOWN_CALLED_ELEMENT`, with the same exemption for stored rows and the same effect on a folder. A `calledElement` that a `<q:dispatch>` replaces is never used, so it is not checked.
- **An old version can now hold an endpoint for as long as it has running instances.** If you move an endpoint from one module to another (another owner) while the old module's previous version is draining, the deploy is refused until that version retires. A version with instances parked indefinitely holds its channels indefinitely. `/sutra/deployments` shows the count under `drainingInstances`.
- **New traffic can start on the old version after the flip,** on the channels it keeps. Moving that traffic to the new version is up to your integration.
- **New warnings.** `SUTRA.CONFIG.PROPERTY.BLANK_REFERENCE`, `SUTRA.DEPLOY.ENDPOINT.CHANNEL_CHANGED`, `SUTRA.DEPLOY.ENDPOINT.START_ON_WAIT` and the lint warning `SUTRA.CONFIG.CHANNEL.START_AND_WAIT` are described below. None of them refuses anything.

## Upgrading a deployment in place

When a new version of a tenant and module takes over, the old version drains as before: it takes no new work on the channels the new version has, and its running instances finish on it. **New in 0.6.20, an inbound channel that no newer version declares, by name or on any of its endpoints, stays served by the old version, starts included, until the old version retires** at zero running instances and zero pending outbox. `SUTRA.DEPLOY.ENDPOINT.SUPERSEDED` names those endpoints, and the timer starts that stop at the drain:

```text
[WARN] SUTRA.DEPLOY.ENDPOINT.SUPERSEDED — deployment acme--orders--2.0.0 takes over from acme--orders--1.0.0, an earlier deployment of the same tenant and module. acme--orders--1.0.0 drains: it takes no new work, and its running instances finish on it. Channels only it declares stay served by it until it retires: POST /orders/release, POST /orders/legacy.
```

- **What the old version keeps is recomputed at every change.** Undeploying the new version gives the old one back every channel it declares, the ones it shared with the new version included, until it retires; then they stop. Undeploying the old version itself, while it is active, stops them.
- **Retirement is rechecked.** A version that just retired is checked again until it is quiet twice; one that had work arrive after all goes back to draining.
- **A version that keeps feeding itself over its own channel never retires.** The engine does not stop it. `GET /sutra/deployments` now shows each draining version's running instances under `drainingInstances` (`{"<deploymentId>": n}`), and `GET /sutra/deployments/{id}` gains `instances` for a draining version. The `draining` array is unchanged.
- **Versions already draining when you upgrade the engine stop serving as before.** Only a version superseded on 0.6.20 keeps channels.
- **In a deployments folder,** removing the old version's file stops its channels, and the answer survives a restart.

**Another owner is refused an endpoint a draining version keeps,** until it retires:

```text
[SUTRA.DEPLOY.ENDPOINT.COLLISION] http endpoint 'POST /orders/release' stays with draining deployment acme--orders--1.0.0 (2 running instances) until it retires
```

0.6.19 let another owner take it at once. `POST /admin/deployments/check` gives the same answer.

**Upgrade warnings.** These name what changes and how many instances are parked on it, and never print an auth value:

- `SUTRA.DEPLOY.ENDPOINT.CHANNEL_CHANGED`: the deploy changes a channel an older version has instances parked on: its inbound auth, codec, schema, address or transport, or "renamed or replaced" when its endpoint is now served under another channel name.
- `SUTRA.DEPLOY.ENDPOINT.START_ON_WAIT`: a new start event listens where the older version waits. Start events are tried first, so a reply meant for a parked instance starts a new one.
- `SUTRA.CONFIG.CHANNEL.START_AND_WAIT`: `sutra lint` warns about the same shape within one package.

**Unchanged:** a resume on a channel the new version changed is processed with the new version's binding; an old instance parked on a channel the new version serves under another name is still unreachable from it (now warned); a retry across a version flip still runs again.

**Schema:** migration V1003 adds `deployment_archive.retains_channels` on PostgreSQL, MySQL and SQL Server. It is `FALSE` for rows drained before it existed.

The guide page "One endpoint, one deployment" describes how the other deployment paths behave during an upgrade.

## Less engine CPU under load

- **Expressions evaluate without copying the variables.** A FEEL dotted path walks nested values by reference and copies only the value it ends on. Data tasks, exclusive gateways and `q:param` inputs evaluate against the live variables, and each operation still sees the previous one's result. A strict template engine gets a render model built without null entries in one pass, with the same JSON and key order.
- **jemalloc is the engine's allocator.** It is a default feature, `jemalloc`, of `sutra-dist`, and is never linked on MSVC targets. A build with `--no-default-features` drops it, along with the other defaults, and uses the system allocator. jemalloc fixes its page size when it is built: an arm64 image build sets `JEMALLOC_SYS_WITH_LG_PAGE=16` (64 KiB), so the binary also runs on kernels with 16 or 64 KiB pages. If you build your own arm64 binary, set it too, or the binary aborts at start on such a kernel. amd64 is unaffected.
- **Measured** on a laptop at 200 messages/s for 60 s, every message completed, none duplicated: steady engine CPU fell from about 316% to about 139% of one core, roughly 42% from the evaluation change and a further 24% from jemalloc. With database writes off, 267% to 121%. jemalloc used less CPU than mimalloc and had the lower p99. The runs were bound by the laptop's disk, so their latencies are only indicative; the CPU figures are the reliable ones. A relay benchmark at 500 messages/s showed no change.

## Coverage against requirements, in compliance cycles

- **A requirements map.** A package can ship `coverage/requirements-map.yaml`, mapping each declared path to requirement ids, a weight (default 1, above zero) and the test cases that walk it. `sutra coverage check` then adds a `compliance` object: per-requirement and weighted percentages, uncovered paths with their cases, the cases to run, and paths with no cases or no mapping. `--threshold` gates the weighted percentage. Every declared path counts; there is no way to exclude one. A package with no map reports as before. Lint: `SUTRA.CONFIG.COVERAGE.MAPPING_ROUTE_UNKNOWN` (error, a key that matches no declared path) and `SUTRA.CONFIG.COVERAGE.MAPPING_ROUTE_UNMAPPED` (warning, a declared path the map leaves out, counted at weight 1).
- **Cycles.** `sutra coverage cycle declare|activate|deactivate <LABEL>` and `sutra coverage cycle list`, plus `--cycle` on `coverage check` and `coverage reset`. While a cycle is active, every mark for that deployment records to it, including the `coverage:report` and `coverage:reset` operations. A mark belongs to the cycle active when its instance completes. One cycle can be active per deployment: a second activation is refused (`SUTRA.RUNTIME.COVERAGE.CYCLE_ALREADY_ACTIVE`), as is activating an undeclared label (`CYCLE_UNDECLARED`); reactivating a cycle continues it. With none active, coverage records as before, and `check` and `reset` without `--cycle` read the marks recorded outside any cycle. Cycles belong to a deployment id, so a changed package starts with none. The `sutra.coverage.percent` gauge and the path counter are not cycle-aware.
- **To re-run a case,** send `<cycle>:<case>:<attempt>` as the idempotency key on a channel that declares `idempotency-key-header`: a repeat of an attempt does nothing, the next attempt runs.
- **Schema:** V904 adds four coverage tables (`coverage_cycle`, `coverage_active_cycle`, `coverage_cycle_metric`, `coverage_cycle_fragment`) on PostgreSQL, MySQL/MariaDB and SQL Server. Existing rows are untouched and read as "no cycle".

## Connection references

- **RabbitMQ and AMQP broker credentials accept `secret:KEY` and `${secret:KEY}`.** `username` and `password` now take exactly the whole-value forms the reference resolver resolves, plus `k8s:secret/<name>#<key>`. 0.6.19 refused the two `secret:` forms there. A literal, or text with a reference inside it such as `pre${X}`, is still refused with `SUTRA.STARTUP.REFUSED.HARDCODED_SECRET`.
- **RabbitMQ now accepts a lowercase `${name}` in credentials,** as AMQP already did. It used to refuse it.
- **A reference that resolves to blank now warns** `SUTRA.CONFIG.PROPERTY.BLANK_REFERENCE`, naming the channel, the property and the reference as written, never a value. 0.6.19 applied the transport's default silently: RabbitMQ `host` became `localhost`, Kafka `group.id` became `sutra-<channel>`. That still happens, and a blank required property is still refused, now after the warning. The explicit-empty forms `${NAME:}` and `${secret:KEY:}` do not warn, so write an optional setting that way. This covers the connection properties of `kafka`, `rabbitmq`, `amqp`, `gcp-pubsub`, `file` and `aws-sqs`, not credentials or data-store URLs.

## Delivery and data stores

- **Each failed delivery attempt that will be retried now logs a WARN** with the destination, the cause's code and message, the attempt number and `next_attempt_at`. Before, a retried attempt logged nothing, so a callback that arrived seconds late gave no cause.
- **A closed in-process hand-off no longer delays delivery by 30 seconds.** Outbox rows are inserted due after a short grace for the in-process hand-off. When the hand-off had closed before the commit, its rows waited out that grace. Now exactly those rows are made due at once, if they are still as inserted (never a leased, deferred or poisoned row), and the dispatcher is woken, so the next poll tick delivers them. Delivery stays at-least-once with the same dedup.
- **A coded data-store refusal keeps its code.** An edited migration that was already applied refuses the store with `SUTRA.RUNTIME.DATASTORE.MIGRATION_CHECKSUM`, but the step failed with `SUTRA.RUNTIME.UNEXPECTED`, so the dead letter's `cause_code` and its log line never showed the cause. It now fails with the store's code and logs at ERROR, naming the store and the script, never the key. Routing is unchanged: a non-idempotent flow is still dead-lettered, an idempotent one requeued.

## Fixed in the documentation

- `sutra.outbox.retry.base-delay` defaults to `PT1S`, as the code always had it; the configuration guide said `PT5S`.
- The 0.6.18 notes said a dropped delivery's audit record has an empty `instance_id`. No instance owns it, so it is NULL: select it with `instance_id IS NULL`.

## Tooling

- **Load steps report resources.** `tools/sutra-load-test` `run.sh` and `relay-bench.sh` now report engine CPU and RSS and PostgreSQL CPU, IOPS (`pg_stat_io`) and WAL volume for each step, from `step-metrics.sh`, as a table and a `.metrics.json`. A metric it can't read prints `unavailable`, never 0.

## Security

- **RUSTSEC-2026-0459 is ignored in `cargo audit`, time-boxed.** It is in `libsqlite3-sys` 0.30.1, which is in `Cargo.lock` only because `sqlx` declares its optional SQLite driver through a weak feature. No crate enables SQLite, so it is compiled into nothing: `cargo tree -i libsqlite3-sys -e all --target all` is empty, and `cargo deny`, which resolves the real graph, does not see it. No `sqlx` release allows the fixed 0.39 yet. The ignore is dropped when one does.

## For extension authors

- `sutra_envref_spi::is_whole_reference` (whether a value is exactly one whole reference form) and `is_explicit_empty_default` are new.
- `StoreError::with_code` and `StoreError::code` are new in `sutra-executor`; a store adapter that keeps a refusal's code passes it through them.
- `OutboxSignal::hand_off` in `sutra-channels` now returns the ids it could not hand off.
- `sutra-channels` gains `wait_subscriptions` and `message_types_can_overlap`.

## [0.6.19] — 2026-11-05

**2026-11-05.** **A flow can keep a message as raw text in a typed store column and read it back decoded.** Capture with `event.body`. The new `<q:decode>` data-task step, an additive, optional part of `urn:sutra:q:1.0`, parses held text with a registered codec. `event.bodyLossy` marks a body whose bytes weren't valid UTF-8. Raw-body lint now follows a store by name across a package. **The connection properties of `kafka`, `rabbitmq`, `amqp`, `gcp-pubsub` and `file` channels now expand references, where 0.6.18 refused them.** There is no migration, archive format, deploymentId or snapshot format change.

## Before you upgrade

**Check these against what you run:**

- **A connection property that starts with a secret scheme and a colon.** `env:`, `secret:`, `vault:`, `aws-secrets:`, `azure-kv:` and `gcp-secret:` now mean a reference in the properties listed below, so a Kafka broker called `vault` written `bootstrap.servers: vault:9092`, or a queue called `env:orders`, now fails to resolve and stops the channel. Write such a value through a default: `${BROKER:vault:9092}`. Other text with a colon, such as `kafka:9092`, is unaffected.
- **A `${NAME}` that 0.6.18 refused.** It now resolves, so the channel starts. Before 0.6.18 such a value was used as a literal name, so if you move a Kafka `group.id` from a literal `${NAME}` to a resolved one, it is a new consumer group and starts from `auto.offset.reset` (default `earliest`), not from the old group's offsets.
- **`RAW_BODY_UNMASKED` and `RAW_BODY_STORED` warn in more places.** They now also fire on a flow that reads a store a masking flow wrote raw text to. These are warnings, and `RAW_BODY_UNMASKED` becomes an error in a later release.

## Keeping a message as text

`event.body` already holds the message. To keep it, declare a typed store whose schema has an `xs:string` field on a text column, and write it on the step after the intake. To read it, a data task reads the row and parses the text:

```xml
<q:decode name="message" expression="row.body" codec="json" contentType="row.contentType"/>
```

- **The element.** `<q:decode name expression codec [contentType]>`, with optional `<q:redactors>`, on a data task only. The step runs its reads, then its decodes, then its assignments, then its writes. The codec is resolved in the instance's pinned deployment. The cap is the engine's global payload cap, or 10 MiB when that is `0`.
- **Failures can be caught, and never quote the input.** `SUTRA.RUNTIME.DECODE.NOT_TEXT`, `SUTRA.RUNTIME.DECODE.FAILED` and `SUTRA.RUNTIME.DECODE.TOO_LARGE` are BPMN errors a boundary event catches.
- **Text only.** There is no binary form. `event.bodyLossy` is true when converting the body to UTF-8 replaced bytes, so a flow can route such a message away instead of storing the replaced text.
- **Authoring errors.** `SUTRA.PARSE.Q_DECODE.INCOMPLETE` and `SUTRA.PARSE.Q_DECODE.NOT_ON_DATA_TASK` at load. `SUTRA.CONFIG.DECODE.CODEC_UNKNOWN`, `SUTRA.CONFIG.DECODE.REDACTOR_UNKNOWN` and `SUTRA.CONFIG.DECODE.REDACTORS_MISSING` at lint. The last one fires when a masking flow decodes raw message text into a variable that isn't `sensitive` and the step has no `<q:redactors>`.
- **Masking.** A store column stays cleartext. In a masking package, mark the row and the decoded variable `sensitive`, or give the step `<q:redactors>`.

The walkthrough is the guide page "Keeping a message as text".

## References in connection properties

The walkthrough is the guide page "References in connection properties".

An inbound channel on any of these transports now resolves references in the properties below. 0.6.18 refused a `${` in them, and read `env:` and `secret:` as literal text. `aws-sqs` has done this since 0.6.18, through the same code, and behaves the same way.

| Transport | Properties that may be a reference |
|---|---|
| `kafka` | `bootstrap.servers`, `topic`, `group.id` |
| `rabbitmq` | `host`, `port`, `virtual-host`, `queue`, `exchange` |
| `amqp` | `host`, `port`, `queue`, `topic` |
| `gcp-pubsub` | `project-id`, `subscription`, `topic`, `endpoint-override` |
| `file` | `spool.dir`, `directory` |
| `aws-sqs` | `region`, `queue.url`, `endpoint-override`, `wait-time-seconds`, `max-messages`, `visibility-timeout-seconds` |

**The forms** are `${NAME}`, `${NAME:default}`, `${secret:KEY}`, and a whole value of `env:NAME`, `secret:KEY` or a vendor scheme your build links. `${…}` can sit inside other text, as in `${BROKER_HOST}:9092`. The other properties of these channels, such as `prefetch-count`, stay literal.

**What an unresolved reference does:**

- **At boot,** the engine does not start. The error is the transport's `CONFIG_INVALID` code (`SUTRA.INBOUND.KAFKA.CONFIG_INVALID`, for example), naming the channel and the property. It may name the variable or the secret key, and it never holds a resolved value. The same applies to a port reference that does not resolve to a port, on `rabbitmq` and `amqp`.
- **On an activation in a running engine,** the activation succeeds and that channel's consumer does not run, as in 0.6.18. If that channel had a running consumer, it stops. The code is logged as a WARN, and nothing starts on the literal text. The next activation in which the reference resolves starts the consumer. This is unchanged. It now has a test on the file transport, and was run on RabbitMQ.

**A reference that resolves to blank is the property left unset,** so `${NAME:}` is how to write an optional setting. An environment variable that is set but empty counts too. Where a property is required, the transport refuses the channel: Kafka `bootstrap.servers` and `topic`, RabbitMQ `queue`, AMQP `host`, Pub/Sub `project-id`, the file spool directory. Where it has a default, the default applies with no warning: RabbitMQ `host` becomes `localhost`, and Kafka `group.id` becomes `sutra-<channel>`. If a deployment sets these from a variable that could be empty, check for that before you start it.

**A changed value restarts the consumer at the next activation,** because values are compared after they resolve. This applies to a rotated `secret:` file too. An activation is what reads it again; nothing watches the value in between.

**These are connection settings, not credentials.** A resolved host, queue, topic or group appears in the transport's connection log lines and connection errors, as a literal one does. Keep credentials in `username`, `password` and `inbound-auth`. Only the wiring refusal is held to never quoting a value.

**Three limits of this release.**

- **Endpoint claims still compare references as written.** Two deployments on one queue through `${A}/q` and `${B}/q` with the same value are not caught, and neither are `${A}/q` and the literal. A claim is computed where no secrets are to hand, including in the CLI, and its text appears in refusal messages and in the `deployment_endpoint_holder` table, so it can't hold a resolved value. Don't reach one queue from two deployments under different names.
- **Outbound is unchanged.** Sink settings come from the environment and `bind` already resolves.
- **Broker credentials keep their own, narrower rule.** On `rabbitmq` and `amqp`, `username` and `password` must be `${NAME}`, `env:NAME` or `k8s:secret/<name>#<key>`. A `secret:KEY` or `${secret:KEY}` there is refused with `SUTRA.STARTUP.REFUSED.HARDCODED_SECRET`, as in earlier versions.

## Fixed

- The `aws-sqs` numeric properties quoted a value they could not read, which could have come from a reference. The message now names the property instead, and the code is unchanged.
- A Kafka consumer that could not be built quoted its bootstrap servers in a `CONFIG_INVALID` message. It no longer does.

## For extension authors

- **`sutra_transport_spi::refuse_unexpanded_references` is gone.** It was added in 0.6.18 for the guard this release replaces. Use `resolve_channel_properties`.
- **`sutra_transport_spi::require_resolved_port`** is new. It refuses a port that came from a reference and is not a port, without quoting it, so run it before a parser that quotes what it could not read.
- **`for_wiring` is replaced by a public `resolved(def, resolver)`** on the channel properties of the five transports, matching `SqsChannelProperties::resolved`.
- **`Builder::with_message_decode_seam` and `MessageDecodeSeam`** are new in `sutra-executor`, and `MessageDecodeFailure` is new with them. An embedder that builds its own executor and wants `<q:decode>` provides the seam; `InboundChain` implements it.

## [0.6.18] — 2026-11-05

**2026-11-04.** **A second deployment claiming a taken endpoint is now refused at deploy, with the first still serving.** An HTTP `METHOD path`, a queue, a subscription or a Kafka consumer group belongs to one deployment; only topics are shared. **A new version that takes a route from an older one drains the older version whole: for now, every channel of the old version stops taking new work, including one the new version doesn't have.** **An `on-persist` HTTP channel now answers with an acceptance receipt that names the instance, so a `202` that used to be empty has a JSON body. A duplicate names its original.** **A declared `<q:source dedupKey>` now always dedupes, and a new package with an unrecognised form is refused.** **With admin auth on, reading `GET /sutra/instances` now takes the admin key; without it a client gets `401`.** Two deployments that would share a data store's rows now get a warning. The `<q:receipt>` element is an additive, optional part of `urn:sutra:q:1.0`. **A broker message with no content type on a channel with a codec is now decoded by that codec; earlier versions deleted it silently.** **A synchronous HTTP flow with no `<q:reply>` now answers an empty body; earlier versions returned its variables, including the caller's key.** Two additive migrations run at boot: V304 and V1002. There is no archive format, deploymentId or snapshot format change.

## Before you upgrade

**A superseded version drains whole in 0.6.18.** Versions of one tenant and module count as one owner, so a
new version may take an endpoint from an older one. New requests reach the new version, and the old version
finishes the instances it already has. It stops taking new work on every channel it has, not only the ones the
new version took. Before you deploy a new version over an old one, check for a channel that only the old version
has. `SUTRA.DEPLOY.ENDPOINT.SUPERSEDED` warns and names what stops being served.

**Check these against what you run:**

- **Two deployments on one queue.** On the `db` source, the one activated first keeps the queue. The later one
  stops being active, and is listed under `failed` until the next deployment change. Its running instances keep
  their definition.
- **Two archives on one endpoint in a deployments folder.** With no record of a holder, both report `Failed` and
  neither deploys; everything else boots. This used to refuse boot for HTTP. Remove one and the other lands.
- **Two deployments sharing a Kafka consumer group,** including two that share one because an unset `group.id`
  defaults from the channel name. They keep running, with `SUTRA.DEPLOY.ENDPOINT.ALREADY_SHARED` logged as an error.
  Any new deploy claiming that group is refused, including new content for one of them, so give each channel its
  own `group.id` the next time you change it. A new group starts from its own offsets.
- **A flow that declared `dedupKey="header.<name>"` or `dedupKey="ce.id"`, or any key on a wait.** It dedupes now.
  A repeat that used to run answers as a duplicate.
- **A caller that relied on an empty `202`.** The body is now the receipt, when the flow replied nothing.
- **A client reading instances with no key.** This is a behaviour change. `GET /sutra/instances`, its `?alias=` search
  and `GET /sutra/instances/{id}` now sit behind the admin gate when admin auth is on (`sutra.admin.auth.*` or
  `sutra.admin.oidc.*`). No credential or a wrong one gets `401`, and a valid OIDC token without the admin role gets
  `403`. Send what `/admin/*` takes: the admin key in `X-API-Key` or your configured header, or the bearer token. With
  admin auth off, including an engine that never configured it, these routes answer as before.
  `POST /sutra/instances/{id}/cancel` is not part of this change.
- **A package with no `tenant` or `module` label** on the `db` source gets a slot of its own, and no longer replaces
  another unlabeled package. To change one on a route, undeploy the old one first, or label it.
- **A caller that read the answer of a flow with no `<q:reply>`.** This is a behaviour change. On a synchronous HTTP
  channel (`ack-mode: on-complete`, the default), a flow with no `<q:reply>` now answers `200` with an empty body. Every
  earlier version, from 0.2.0-rc.1 through 0.6.17, returned the instance's whole variable map as JSON: `event.body`, the
  request's headers including the caller's `X-Api-Key`, and every variable the flow set. A flow that returns data
  declares `<q:reply>`, and a client stops reading anything else. If a log, a proxy or a client stored those answers,
  they hold those credentials, so rotate the keys. A declared reply, and status codes, are unchanged.
- **A sender that stated `application/octet-stream` to a channel with a codec.** It is refused as before, now loudly. A
  message that states no type is the one that changed: see below.

## A message with no content type, and what a refused delivery leaves behind

**Earlier versions lost these messages silently.** From 0.2.0-rc.1 through 0.6.17, a broker message with no content type
on a channel declaring a codec, or a format such as `json`, was deleted with nothing recorded: no instance, no log line,
no audit record. The source filled in `application/octet-stream`, the codec's capability gate refused that, and the only
trace of the refusal was a decision to drop. What the drop did depended on the transport:

| Transport | What happened to it | Where a copy can still be |
|---|---|---|
| `aws-sqs` | deleted | nowhere, unless the sender keeps its own |
| `kafka` | offset committed past it | in the topic, until retention removes it |
| `gcp-pubsub` | acked | in a snapshot or a seek window, if you keep one |
| `rabbitmq`, `amqp` | rejected without requeue | in the dead-letter route, if the broker has one |

The same silence covered every other permanent refusal on these transports: a body the codec refused, a stated type it
does not accept, a message no start event matched, a tenant quota. HTTP, dapr and knative answered the sender with a status.
The file transport moved the file to `.failed/`.

**To check for losses,** compare what your senders sent with the instances and rows the engine produced for that
channel, over the time it ran an earlier version. On Kafka, compare the topic's offsets with the same counts, and replay
what is missing with `content-type` set. There is no record in the engine to query, because none was written.

**What it does now.** A message with no content type is decoded with the channel's codec. If the codec refuses it, it
follows the normal reject path. A message stating a type the codec does not accept is still refused. A channel with no
codec reads a message with no type as raw bytes, as before; the one visible difference is that `event.contentType` is
now empty there rather than `application/octet-stream`, the same as on HTTP and file channels.

**Every permanent refusal on a broker or file channel now leaves two things:**

- a WARN with `code` `SUTRA.INBOUND.DELIVERY_DROPPED`, the refusal's own code as `cause_code`, the channel, and the
  dedup key, never the body;
- when an audit sink is on, a record `inbound.DELIVERY_DROPPED` in the deployment's journal, whose `diagnostic_code` is
  the refusal's and whose `diagnostic_json` names the channel. No instance owns it, so its `instance_id` is NULL, not empty. The
  body is not kept: on SQS, a refused message is still deleted.

**Two limits of this release.** A refused body is not captured: on SQS it is deleted, and nothing in the engine can
redrive it. And `sutra.audit.sql` is off by default, so an engine with no audit sink writes no audit record, and the WARN
is the only trace. Turn a sink on if you need the record.

A rejected credential gets the same audit record, beside the WARN the transport already wrote. A message settled as a
duplicate is not a drop, and now logs at INFO with `SUTRA.INBOUND.DUPLICATE_DELIVERY`. A deferred nack for a failed
instance (`SUTRA.ACK.DEFERRED_NACKED`) is raised from INFO to WARN.

## References in an SQS channel's properties

An inbound `aws-sqs` channel now resolves `${NAME}`, `${NAME:default}`, `env:NAME` and `secret:` references in `region`,
`queue.url`, `endpoint-override`, `wait-time-seconds`, `max-messages` and `visibility-timeout-seconds`. Earlier versions
read them as written and polled a queue literally named `${...}`, retrying forever with "failed to construct request". An
unresolved reference now stops the channel at wiring with `SUTRA.INBOUND.AWS_SQS.CONFIG_INVALID`, naming the property.

**This covers `aws-sqs` only.** The inbound connection properties of the other transports do not expand references yet,
so a value containing `${` in one of them is now refused when the channel is wired, with that transport's
`CONFIG_INVALID` code (`SUTRA.INBOUND.KAFKA.CONFIG_INVALID`, for example). The message names the channel and the
property and says references there arrive in a later release; it does not repeat the value. Use literal values.

| Transport | Properties that refuse `${` |
|---|---|
| `kafka` | `bootstrap.servers`, `topic`, `group.id` |
| `rabbitmq` | `host`, `port`, `virtual-host`, `queue`, `exchange` |
| `amqp` | `host`, `port`, `queue`, `topic` |
| `gcp-pubsub` | `project-id`, `subscription`, `topic`, `endpoint-override` |
| `file` | `spool.dir`, `directory` |

- **At boot** the engine does not start. **On an activation in a running engine** the activation succeeds, that channel's
  consumer does not run, and the code is logged as a WARN. `aws-sqs` behaves the same way for an unresolved reference.
- **This can stop a channel that ran before.** Earlier versions used the text as a literal name: some failed with a
  repeating WARN, but kafka `group.id` consumed under a group literally named `${NAME}`, file `spool.dir` polled a
  directory with that name, and amqp `queue` or `topic` attached to that name and received nothing on a broker that
  creates addresses on demand. A new literal `group.id` is a new consumer group, so it starts from `auto.offset.reset`
  (default `earliest`), not from the old group's offsets.
- **Only `${` is detected.** `env:NAME` and `secret:` forms in these properties are still read as written.
- **Unchanged:** credentials, `inbound-auth` and outbound `bind` resolve references as before.

## Endpoint exclusivity

| Endpoint | Who can hold it |
|---|---|
| HTTP `METHOD path` | one deployment |
| Queue (RabbitMQ, SQS, AMQP 1.0) | one deployment |
| Pub/Sub subscription | one deployment |
| Kafka consumer group, on any topic | one deployment |
| File spool directory | one deployment |
| LLM callback route | one deployment |
| A channel's name, under a package's tenant, module and version | one deployment |
| Topic (Dapr, Knative subscription, AMQP 1.0) | any number; each receives its own copy |

**On the `db` source,** the check runs before the deployment is stored. A refusal is HTTP `409` with
`SUTRA.DEPLOY.ENDPOINT.COLLISION`. Nothing is stored, and the old state keeps serving.

**On a folder source,** a refused archive is listed under `failed`, and the engine serves the rest. File names and
arrival order decide nothing:

- The deployment holding an endpoint keeps it across restarts and on new pods. The holder is recorded in the
  engine's database (`deployment_endpoint_holder`, migration V1002), so every replica reads the same answer.
- The highest version of one owner wins, comparing versions rather than text, so a restart never rolls a route
  back. To roll back, remove the newer file. A superseded version's parked instances keep resuming after a restart.
- A pod that can't verify the holder's file doesn't give the endpoint away. It passes on only when the file is gone.
- A refused archive that used to serve keeps its parked instances after a restart.
- One archive with a label or endpoint the record can't store fails alone, with
  `SUTRA.DEPLOY.ENDPOINT.UNRECORDABLE`.

**You can ask before you deploy.** `POST /admin/deployments/check` judges an archive against the active set and
changes nothing. `sutra lint --active-set <PATH>...` and `sutra lint --engine-url <URL>` run the same check.
`sutra deploy` runs it before touching a ConfigMap. The CLI links only the HTTP transport, so `--active-set` reports
a channel on any other transport as `SUTRA.DEPLOY.ENDPOINT.UNCHECKED`; `--engine-url` covers them all.

**Other warnings.** `SUTRA.DEPLOY.ENDPOINT.OUTRANKED`: a folder target wouldn't serve an older version.
`SUTRA.DEPLOY.ENDPOINT.SHADOWED`: a channel binds under a path another transport serves.
`SUTRA.DEPLOY.ENDPOINT.SAME_VERSION_ELSEWHERE`: `sutra lint --active-set` found this version under another file name.

**Topics.** Dapr and Knative channels on one topic now all receive each event, where a second claim used to be
refused. A push gets one answer, the worst of the subscribers'. A redelivery reaches every subscriber, and each
one's inbox absorbs what it has seen by CloudEvents id or declared key. `SUTRA.CHANNEL.NO_IDEMPOTENCY_KEY` now warns
on a broadcast subscriber that declares no key, because a redelivery can run it twice. On a Dapr topic an event goes
only to its component's subscribers, and a raw one no component can be attributed to on a shared topic is answered
`404`.

**What wasn't run.** Claim identities for Kafka, SQS, Pub/Sub, AMQP and file have unit tests, with no broker behind
them. RabbitMQ and an HTTP route were run end to end. Dapr fan-out was driven by a direct POST with no sidecar, and
Knative fan-out has unit tests only. The ConfigMap path was run against a mocked Kubernetes API. The advisory lock
has no concurrent-replica race test.

## Shared data store connections

`SUTRA.DEPLOY.DATASTORE.SHARED_CONNECTION` warns when two deployments would use one connection with the same store
names, because rows are keyed by store name and key, so they would read and write each other's rows. Sharing can be
a legitimate choice, so this never refuses a deploy. It names the other deployment and the stores, never the
connection.

`sutra lint` with no target also warns when a `sql` store's connection reference names neither the tenant nor the
module, since any co-hosted copy of the package would share it. Lint still exits 0.

## Acceptance receipts

An HTTP channel with `ack-mode: on-persist` now answers `202` with `Sutra-Instance-Id` and `Sutra-Receipt` headers.
When the flow replied nothing, the receipt is also the JSON body. A body the flow authored with
`<q:reply continue="true">` is unchanged, and the receipt rides only in the headers.

```json
{"deploymentId":"dep-…","labels":{"module":"cases","tenant":"default","version":"1.0.0"},"duplicate":false,"instanceId":"…","aliases":{"orderId":"O-100"},"attributes":{"caseId":"C-7"},"idempotencyKey":"try-1"}
```

- **A duplicate names its original.** A duplicate on any HTTP channel, including `on-complete`, gets a `202` with a
  JSON receipt carrying `duplicate: true` and `originalInstanceId`. It names none if the first delivery ended without
  an instance, or was recorded before this release.
- **Aliases are automatic.** A correlation alias's value reaches the caller without the author opting in, masked
  when it is sensitive. An alias built from the payload shows that value to the caller.
- **`<q:receipt>` declares the flow's own values.** `<q:attribute name expression>` children on the process's
  `extensionElements` are evaluated at the answer, over the variables the reply would render against. Values are
  strings. A null is left out. An expression that fails is logged and left out, because the work is already accepted.
- **Masking applies.** A sensitive input masks the value, and lint warns with `SUTRA.CONFIG.RECEIPT.ATTRIBUTE_SENSITIVE`.
  A duplicate attribute name is `SUTRA.CONFIG.RECEIPT.ATTRIBUTE_DUPLICATE`, a lint error. A missing name or expression
  is a load error.
- **Limits.** `Sutra-Receipt` is one line of ASCII JSON; over 4 KiB it keeps only the identifying fields and adds
  `"truncated": true`. Queue transports have no synchronous answer, so they get no receipt. Two deliveries racing
  before either commits still behave as before: the loser gets `SUTRA.INBOUND.DUPLICATE_CONCURRENT`.

**Finding an instance after a lost `202`.** `GET /sutra/instances?alias=<name>:<value>` finds a live instance, split
at the first colon. `includeTerminal=true` also finds a finished one, and walks the deployment's alias rows with no
index, so don't poll it. With admin auth on, it takes the admin key like any admin route, because knowing an alias
value would otherwise be enough to find an instance. See "Before you upgrade".

## A declared `dedupKey` always dedupes

The recognised forms are `header.<name>`, `ce.id`, `body.<path>` and `amqp.message-id`. Each is read at dispatch, on
a start event and on a wait, whatever the channel's `cloudevents-mode` or `idempotency-key-header` say. A check that
fails refuses the delivery. A message missing the declared key runs as one with no key, with a warning in the log. A
key on a wait stops a repeat of an answer being taken for the next answer.

**A new package with any other form is refused,** with `SUTRA.PARSE.Q_SOURCE.DEDUP_KEY_UNRECOGNISED` at lint, sealing
and deploy. `dedupKey="payload.id"`, say, used to be accepted and ignored. A package already deployed with one keeps
running: it dedupes nothing as before, its parked instances resume, and the engine logs the code as an error at boot
and on reload. A folder can't tell whether a file was ever deployed, so any file in one loads this way.

**Don't key on a secret header.** The value is stored in `inbox_seen`, and it can appear in refusal text and in the
log when a check fails.

## Fixed

- A hot flip whose HTTP routes couldn't be built only warned: the new deployment reported Active while the old routes
  kept serving. The flip is now refused whole, and LLM callbacks the same way. A failed folder flip reports what the
  engine really serves.
- A deploy that stored its row and then failed to flip answered as a refusal. It now answers `500` with
  `SUTRA.DEPLOY.ACTIVATE.FLIP_FAILED`, because a restart serves what was stored.
- `POST /admin/deployments` answers `400` for an archive that can't be planned, such as one with an unset env
  reference. It used to store the archive and silently drop it from the flip.
- Waiting deploys could exhaust the pool under the deploy they waited for. A deploy now uses one connection.
- A folder rejects an archive whose routes couldn't be served when it reads it, so the archive can't displace what is
  serving, and no longer stops the engine booting.
- Two unlabeled packages with one channel name reached a registry collision that took the engine down. They are now
  refused, because a channel's name is an endpoint.
- `sutra lint` no longer passes a target check it couldn't run, and a file named after the package no longer hides
  another owner's archive. `sutra deploy --engine-url` times out after 30 seconds and says why it got no verdict.

## For extension authors

- **`EndpointClaimFactory` in `sutra-transport-spi`** declares a transport's claims through `inventory`. It's additive:
  a transport that submits nothing keeps working, and is reported as `SUTRA.DEPLOY.ENDPOINT.UNCHECKED`. Its `claims`
  function must be pure, with no I/O or secrets, since it runs in the CLI too. An identity must tell two endpoints
  apart and must never hold a credential, because it appears in refusal messages.
- **`TransportChannels::prepare_rewire`** is a new default method. Override it if a rewire can fail as a whole.
- **Source-breaking changes in `sutra-channels` and `sutra-persistence`:** `DispatchOutcome::Duplicate` now has
  `{ original_instance_id, dedup_key }`, `DispatchOutcome::Completed` gains `acceptance`, `InboxStore::settle` gains
  `instance_id`, and `record_inbox_seen_in` gains an instance parameter. `InboxStore::original_instance` is added with
  a default.

## Migrations

- **V304** adds a nullable `inbox_seen.instance_id` on PostgreSQL, MySQL and SQL Server. There is no index. The MySQL
  and SQL Server inbox stores have the column but don't fill it, because the engine runs on PostgreSQL.
- **V1002** creates `deployment_endpoint_holder` on PostgreSQL.

## [0.6.17] — 2026-11-04

**2026-11-04.** **Senders see a new retryable refusal during a database problem:** a delivery with an explicit event id or a declared body-path `dedupKey` that can't be checked for a duplicate is now refused instead of processed unchecked. **It also closes a masking leak: in a flow that declares masking, the raw message and every inbound header, including credentials such as an API key, showed in audit, inspect and snapshots.** **It also stops a message on one owner's channel resuming another owner's draining instance.** This release also adds `bpmn-svg`, a standalone library that draws BPMN diagrams as SVG, and renews the image scan's time-boxed entries. There is no `urn:sutra:q:1.0` change, no archive format, deploymentId or snapshot format change, and no migration.

## Security: a message could resume another owner's draining instance

**What could happen.** A message on one owner's channel could resume an instance parked under another
owner's draining deployment. That instance then ran on, with the sender's payload, as if it had been
answered by its own owner. A session-ending message could also release the other owner's session the same
way. In the test that shows this, tenant `t1`'s message completed tenant `t2`'s instance and the sender got
a normal `200`.

**The conditions, all at once:**

- Two owners, a different tenant or module, share one engine.
- The other owner's deployment is draining: replaced or undeployed, with an instance still parked.
- A wait in that deployment subscribes to a channel with the same name as the channel the message came in
  on.
- The message's correlation value matches the alias that instance parked on.

A deployment on an engine with a single owner isn't affected.

**Since when.** Every public release from `v0.2.0-rc.1` to `v0.6.16`. That comes from reading the source of
those tags, where the fallback takes every draining deployment with no owner check. The defect was only run
on the code just before this fix.

**What changed.** A message only falls back to draining deployments with the same tenant and module labels as
its channel's deployment. A message that matches nothing gets the same error as any message that correlates to
nothing. A parked older version of the same owner still resumes after a newer one takes the route.

**A change for packages with no labels.** A package missing its `tenant` or `module` label has no owner to
compare, so it no longer falls back at all. An instance parked under such a package stops correlating once
the package is replaced. Give packages both labels before you upgrade them.

**What to do.** On a multi-owner engine, check your audit trail for instances of a draining deployment that
resumed from a channel of another deployment. The engine records no field that says so directly, so look for
resumes of an old deployment you didn't expect.

## Security: the raw message and inbound headers leaked past masking

**What leaked.** `event.body` holds the raw inbound message, and `event.headers` and `header` hold every
inbound header, including `X-Api-Key` and `Authorization`. In a flow that declares masking, with
`<q:redactors>` on a `q:source` or a `sensitive` payload variable, only the payload variable was masked.
These were not:

| Surface | What it showed |
|---|---|
| `<q:audit capture="payload">` output | The raw body and headers in clear. |
| The inspect API, `GET /sutra/instances/{id}` | The raw body and headers in clear. |
| The stored snapshot, `instance_state` | The raw body and headers unencrypted, even with a master key set. |

Running the unfixed code showed all three in a flow with a `sensitive` payload and a master key. The
`<q:redactors>` case comes from reading the same code paths, and is covered by a tier-1 test of the fix.

**Since when.** From reading the source of the published tags, the same code is in every public release
from `v0.2.0-rc.1` to `v0.6.16`. Only the code just before this fix was actually run, so older releases
are by reading, not by test.

**What changed, for a flow that declares masking.** Its source now also stores masked copies of `event`
and `header`. In those, `body`, every header value, the CloudEvent attributes and the dedup key are masked
whole; header names stay. Audit and inspect show the copies, and `event` and `header` are encrypted in the
snapshot when a master key is set.

The flow still reads the real values, so routing, `q:alias`, `dedupKey`, inbound auth and tracing work as
before. An alias built from a masked value now shows as masked in the audit trail.

**Flows that declare no masking are unchanged: their inbound headers and body, including API keys, still
reach audit (with `capture="payload"`), inspect and the snapshot in clear.** To avoid that:

- Declare masking on the flow: a `sensitive` payload variable is enough, and needs no redactor.
- Set a master key (`sutra.crypto.master-key`), or snapshots stay unencrypted even with masking.
- Avoid `capture="payload"` on a flow that doesn't declare masking.
- Limit who can reach the inspect API and the database.
- Or remove credentials before the engine: end authentication at a gateway that strips the header.

**What this doesn't cover:**

- With no master key, snapshots stay unencrypted, as a masked payload's always have.
- A `q:alias` value is stored in clear in `alias_index`, and isn't masked on the inspect API. So an alias
  built from a header holds that header's value.
- An explicit event id is stored in clear in `inbox_seen`.
- The trace id from `traceparent` is stored in clear with an outbound send, because tracing needs it.
- A copy of the body in another variable isn't masked unless that variable is `sensitive`. Lint now warns
  about this, below.
- Raw payload captured with a dead-letter incident wasn't reviewed.

**What to do about data already written:**

- **Audit records:** treat anything written with `capture="payload"` by a flow that declares masking as
  holding the raw message. This release doesn't rewrite it. Apply your own retention or redaction to those
  audit files, tables or exports.
- **Snapshots of instances parked before you upgrade:** these are not fixed by upgrading. Such an instance
  keeps showing the old raw body and headers and storing them unencrypted, until a later delivery to it replaces
  `event` and `header` on a source that declares masking. To clear them, let them finish or cancel them. Finished
  instances keep their stored row until `sutra.instance.retention` removes it, 7 days by default.
- **Database backups and replicas** of those tables hold the same data.
- **Rotate any credential sent as an inbound header to a flow on these surfaces.** That applies to flows
  that declared masking and to ones that didn't. Anyone who could read audit output, the inspect API, the
  database or its backups could read it.
- If raw messages held other secrets, treat those as exposed to the same people.

**New lint warnings, in a flow that declares masking.** Neither fails a build in this release. **The first
becomes an error in a later release.**

- `SUTRA.CONFIG.BPMN.RAW_BODY_UNMASKED`: a variable holds raw `event.body` text and isn't `sensitive`.
- `SUTRA.CONFIG.BPMN.RAW_BODY_STORED`: raw `event.body` text is written to a data store. Store columns
  have no at-rest encryption.

The lint follows assignments within one process. It doesn't follow a value into a store and out in another
process.

## Changed: what senders see during a database problem

- **A delivery with an explicit event id or a declared `dedupKey="body.<path>"` is never processed
  without its duplicate check.** It used to fail open: when the check failed, the delivery ran with no duplicate protection and left no
  record, so a redelivery ran again. It is now refused with
  `SUTRA.INBOUND.DEDUP_CHECK_UNAVAILABLE`, nothing runs, and a retry with the same id is safe. **This
  includes flows that don't otherwise touch the database, which used to keep answering during an
  outage and now answer `503`.**

  | Transport | What happens |
  |---|---|
  | HTTP | `503` with a problem document carrying the code. There's no `Retry-After` header. |
  | Dapr, Knative | `500`, which the sender's own retry policy treats as retryable. |
  | RabbitMQ | `basic.nack(requeue=true)`. |
  | AMQP 1.0 | The delivery is released, so the broker redelivers it. |
  | Kafka | The consumer seeks back to the record, so the next poll reads it again. |
  | SQS | The message stays in flight, and returns after its visibility timeout. |
  | Pub/Sub | The message is nacked, and redelivered after its ack deadline. |
  | File | The file moves back to the spool root for a later poll. |
  | `local://` hops | Retried with the outbox's backoff. |

- **A retry during a synchronous-call chain is now refused, not answered as a duplicate.** While a
  chain still holds an event's record, its outcome isn't known, so a repeat gets
  `SUTRA.INBOUND.DEDUP_IN_DOUBT`, with the same retry behaviour as above. A sender used to get a
  duplicate's normal answer. The refusal ends when the chain ends. **If the chain's process is gone, or
  it failed and couldn't release the record, it lasts until the sweep releases it: up to 15 minutes by
  default (`sutra.instance.inflight-chain-max-age`).**
- **A delivery with neither isn't refused.** It never reaches the check, and a repeat of it is a new
  delivery. On queue transports only the engine's own outbox key counts as an explicit id, so a message
  from another producer proceeds unless its flow declares a `dedupKey`.

## Fixed

- **`tc_outbox_relay_recovers_from_a_postgres_crash_mid_flight` no longer fails intermittently.** The
  known issue listed in 0.6.16 was the fail-open check described above. Locally the test failed 5 of 10
  runs before this release, and passed 10 of 10 after it, with no change to the test. In all 10 runs
  every accepted order called back.
- **A failed synchronous-call chain could delete an earlier delivery's dedup record,** so a third
  delivery ran as new. A chain now writes its keys in one transaction with its in-flight marker, and
  releases only keys it wrote. A key that's already recorded stops the chain before it makes a call.
- **A record a failed chain couldn't release could swallow a redelivery as a duplicate,** losing it.
  The chain's marker now stays until the sweep releases both, and a redelivery is refused and retried
  meanwhile.

## Added

- **`bpmn-svg` 0.1.0, a new library crate.** It draws BPMN 2.0 process diagrams as self-contained SVG
  from files with no BPMN-DI, using a layered auto-layout. Its only dependency is `quick-xml`, and it
  uses no other crate from this workspace, so other projects can use it alone.
  - `bpmn_svg::parse` reads standard BPMN into a small model and ignores BPMN-DI and vendor extensions.
  - `bpmn_svg::render` draws that model. The same input always gives byte-identical SVG.
  - The `css_variables` option writes each colour as a CSS variable, so a page can follow its light
    and dark themes. The default output is unchanged.

  The release workflow publishes it to crates.io alongside `sutra-feel` and `sutra-dmn`. See its
  [README](https://github.com/startr-trade/sutra/blob/main/rust/crates/bpmn-svg/README.md).

## Also changed

- `sutra docgen` draws its diagrams through `bpmn-svg`. It still parses with the engine's own loader,
  so its pages keep showing what the engine loads. Every `.bpmn` file in this repository regenerates
  byte-identical SVG.
- `.trivyignore.yaml` is renewed to 2026-12-09 after a re-triage of all 46 entries against the
  0.6.17 engine binary. None could be dropped, and the base image digest is unchanged:
  - The current `cc-debian12` digest ships the same `tzdata` and `libssl3` as the pinned one, so it
    clears nothing, and it adds one `ca-certificates` finding the pinned digest doesn't have.
  - Six `libssl3` entries said Debian had no fix. Debian now has one, which reaches this image only
    when the distroless base is rebuilt. The engine never loads `libssl3`, and the entries now say so.
  - The `glibc` and other entries that gave no reason now give one. The engine does import `regcomp`,
    `regexec` and `sscanf` through the bundled Kafka client and other C code, so those entries now say
    what keeps the flaws out of reach. The engine doesn't read the base image's `tzdata`: its time-zone
    rules are compiled into the binary.

## [0.6.16] — 2026-11-03

**2026-11-03.** A patch release that repairs the public nightly test run. The nightly was red because a test fixture never reached the public tree. The engine's source code is unchanged from 0.6.15; the only change to what ships is one dependency bump in the lockfile, below. There is no `urn:sutra:q:1.0` change, no archive format, deploymentId or snapshot format change, and no migration.

## Fixed

- **The nightly tier-2 run had failed since 0.6.10 because a fixture was missing from the public
  tree.** Three `tc_store_features` tests failed while assembling their package, with
  `SUTRA.DEPLOY.MIGRATIONS.LAYOUT_INVALID`, because
  `rust/crates/sutra-conformance/fixtures/store-features/default--storefeat--1.0.0/migrations/results/V001__data_store.sql`
  was not there. The public export excluded every folder named `results` at any depth, when it only
  meant load-test and bench output, and the tree comparison used to check the export skipped the
  same name, so it reported the two trees in sync. Only this test fixture was affected: no engine
  code, published image or binary was missing anything.
- **The excludes now name the real output folders**, `rust/bench/results/` and
  `tools/sutra-load-test/results/`. A folder called `results` anywhere else is exported. The two
  tracked placeholders in those output folders, a `.gitignore` and a `.gitkeep`, were dropped the
  same way and are now in the public tree too.
- **A silent drop now fails the export.** Every file tracked in the exported trees must reach the
  public tree and must not be ignored there, except for a short documented list of export tooling.

## Changed

- `async-executor` moves from 1.14.0 to 1.14.1 in `rust/Cargo.lock`. Version 1.14.0 was yanked from
  crates.io after 0.6.15, which made `cargo deny check` fail. It reaches the engine through the
  RabbitMQ transport's client library.
- `.trivyignore.yaml` gains three time-boxed entries for new libstdc++ advisories (CVE-2026-114690,
  CVE-2026-114691, CVE-2026-115455) reported against the image's base packages. Debian ships no fix, and
  the engine does not link libstdc++.

## Known issue

- `tc_outbox_relay_recovers_from_a_postgres_crash_mid_flight` can still fail intermittently, so a
  nightly run can still go red on it. This release does not fix it. When PostgreSQL dies mid-flight,
  an inbound hop's duplicate check can fail on the dying connection. That check fails open: the hop
  is processed, and no dedup record is written for it. The test then finds one record fewer than
  settled orders (`every hop recorded (1498 < 1499)`). In these failures every accepted order still
  called back. A redelivery of such a hop would not be recognised as a duplicate.

## [0.6.15] — 2026-11-01

**2026-11-01.** A patch release with one engine fix, found on a real phone line: a failed synchronous channel call can now be caught. There is no `urn:sutra:q:1.0` change, no archive format, deploymentId or snapshot format change, and no migration. A flow with a boundary on such a call behaves differently: the boundary now fires. A flow with no boundary behaves as before.

## Fixed

- **A failed synchronous channel call could not be caught.** The book said a rejected model call
  "fails the task (an error boundary can catch it)". It did not: the failure failed the whole
  flow, and a boundary error event on the task never fired. A stored instance went `FAILED`
  (`SUTRA.DISPATCH.INSTANCE_FAILED`); a start was dead-lettered or requeued, and its HTTP caller got
  a 500. On a real call, a refused post-call analysis lost the call's record. Now a permanent failure of any synchronous channel call (`on-complete`), or a retry
  budget spent on one, raises a BPMN error on the task:
  - the code is the failure's own diagnostic code: `SUTRA.LLM.CALL.FAILED` for a model call,
    `SUTRA.OUTBOUND.SEND.FAILED` for an HTTP call, `SUTRA.DISPATCH.CHANNEL_CALL.TIMEOUT` for a timeout
    under `<q:retry>`;
  - a boundary on that code, a boundary with no code, or a process-level error event sub-process
    catches it, as for any BPMN error;
  - the HTTP caller waiting on the flow gets the recovery path's reply;
  - a loop from the boundary back to the call starts on a fresh `<q:retry>` budget.

  With nothing to catch it, nothing changes: the same code and message, the same durable `FAILED`
  instance, the same HTTP 500, and `SUTRA.RUNTIME.RETRY.EXHAUSTED` when a policy was spent.
- **The flow can read the reason.** The engine had no error-data mechanism, so the catching path now
  reads a new variable, `callFailure`, with `code`, `message` and `node`. For a model call `message`
  is what 0.6.14 stores: channel, provider and model, HTTP status, the provider's code and its
  message cut to 300 characters, with credentials redacted. Prompts and answers never appear: when a
  call's own contract refuses its answer, `message` says only that. A flow's own variable of that
  name is overwritten. The HTTP caller's failure reason no longer shows a destination's credentials
  or query values.
- **A caught branch was lost at a later join.** A branch that left a task through an error boundary
  was not counted when a later pass of the instance rebuilt a converging gateway's arrivals, so the
  join never fired and the instance failed with `SUTRA.RUNTIME.UNEXPECTED`. This affected every
  error boundary, including those on timeouts and registered tasks. The route a boundary took is now
  kept in the instance's completed nodes.
- **A poisoned async delivery, partly.** With `sutra.outbox.retry.max-attempts` set, a terminally
  poisoned channel-call request is now caught the same way, under
  `SUTRA.OUTBOUND.DELIVERY_ATTEMPTS_EXHAUSTED`, once any `<q:retry>` is spent; a call with no policy
  is woken at once when something catches it. Without that setting a refused async delivery stays
  redrivable and the task's `<q:timeout>` is what the flow catches. The provider's own code does not
  reach an async task.

## Changed

- `examples/ai-advanced`'s stub variant has four `refused-*` flows, and the stub model server refuses
  any model id containing `refuses` with HTTP 400.
- The book's Failures table is corrected, with a new section and walkthrough on catching a failed
  call.
- The public export takes file modes from the source's git index, so it gives the same tree from a
  worktree as from the main checkout.

## [0.6.14] — 2026-10-31

A **patch** release with two `llm` transport fixes, both found on a real phone line: OpenAI audio
models can now give a JSON answer, and a failed model call logs the provider's reason. There is no
`urn:sutra:q:1.0` change, no archive format, deploymentId or snapshot change, and no migration.

### Fixed

- **OpenAI audio models failed every call that asked for JSON.** The `openai` adapter sent
  `response_format: {type: json_object}` (Chat Completions; `text.format` on Responses) to every
  model. The audio chat models (`gpt-audio…`, `gpt-4o-audio-preview`, any model id containing
  `audio`) refuse it with HTTP 400 "Invalid parameter: 'response_format' of type 'json_object' is
  not supported with this model." A channel with `require: [audio-understanding, json-output]`
  picked such a model, so every call failed. For these models JSON is now asked for in the system
  text (*Respond with a single JSON object and nothing else.*) and no `response_format` is sent;
  the transport parses the answer. They still declare `json-output`, so `require: [json-output]`
  still selects them.
- **The JSON modes refused a request that never said "JSON".** OpenAI's JSON mode returns HTTP 400 when no message mentions JSON. When a call has `json: true` and neither its
  system text nor any message says "JSON", the `openai` adapter now adds the same instruction to
  the system text and still sends `response_format`. A request that already says JSON is sent as
  before.
- **A JSON answer inside prose was not parsed.** A model asked for JSON in words often answers
  with the JSON in a fenced block between sentences. The reply's `json` is now read from the first
  ` ```json ` (or bare ` ``` `) block when the whole answer is not JSON; a block in another
  language is not taken.
- **A failed model call did not log why.** A failed sync `llm` call logged only
  `SUTRA.DISPATCH.INSTANCE_FAILED` / `SUTRA.LLM.CALL.FAILED`, even at `debug`; a permanent failure
  (a 4xx) was not logged at all, so with the admin API off the provider's reason was nowhere. Now,
  for sync, async (outbox), job and channel-handle calls:
  - each failed candidate attempt is logged at `WARN` (`llm candidate failed: <reason>`) with
    `channel`, `provider`, `model`, `candidate`, `class`, `http_status`, `provider_code` and
    `fall_back`;
  - the call's failure is logged at `WARN` (`llm call failed: <diagnostic>`) with the same fields,
    `trace_id` and, when the engine stamped it, `instance`, under `code=SUTRA.LLM.CALL.FAILED` —
    the `cause_code` of the instance-failed line, so one search finds both;
  - the reason (HTTP status, the provider's error code, its message on one line cut to 300
    characters) is in the diagnostic the engine stores with a failed instance or a dead-lettered
    start, with `http_status` and `provider_code` attributes, instead of the raw error body.

  URLs in a reason have their query values and credentials redacted (`redact_url`), and the
  candidate's key is replaced wherever a provider echoes it; it is replaced in the failure detail
  before anything else sees it. Prompts and answers are never logged.

### Changed

- The `examples/ai-summarize` stub model server refuses `response_format` for an audio model and a
  JSON-mode request that never says "json", as the real API does, and answers an audio model asked
  for JSON in words with a fenced block in prose.
- `examples/ai-advanced` has a `hear-json` flow (audio in, a parsed JSON answer out, on an OpenAI
  audio model); `live-check.sh` checks it on `gpt-audio` (`OPENAI_AUDIO_MODEL` overrides).

### Security

- `tools/sutra-vscode`: `minimatch` under `vscode-languageclient` raised from 5.1.9 to 11.0.3 with
  an npm override (CVE-2026-118764, denial of service through a crafted glob; no
  `vscode-languageclient` release takes a fixed `minimatch`). The client only uses its
  `Minimatch` class, which 11 still exports. Extension tests 72/72, build green.
- The engine image's new glibc finding, CVE-2026-84243 (message-catalog lookup through the
  `LANGUAGE` variable), has no Debian fix and is not reachable: the engine never calls
  `setlocale`, so it runs in the C locale, and the base image has no locale data. It is triaged in
  `.trivyignore.yaml` with the other base-image entries (re-triage on 2026-11-09).

Tests: tier-1 `audio_model_json_is_asked_in_words_not_response_format`,
`json_mode_adds_the_word_json_when_the_request_never_says_it` (sutra-llm-openai);
`a_fenced_answer_in_prose_yields_json`, `failed_inline_call_logs_its_reason_without_secrets`,
`failed_async_call_logs_its_reason_and_redacts_an_echoed_key` and the `failure_reason` unit tests
(sutra-transport-llm); tier-2 `tc_ai_advanced_audio_understanding_json_answer` (the stub refuses
`response_format` for the audio model, so it passes only when JSON is asked in words).

## [0.6.13] — 2026-10-31

A **feature** release for authors who run one module in several combinations (customer, edition,
environment) and keep typed data stores. Key queries work on typed stores, module-store migrations
run once through a ledger and take placeholders, and `lint`/`package`/`deploy` accept a deployment
manifest. No `urn:sutra:q:1.0` element or attribute change (annotation text only), no archive
format, deploymentId or snapshot change. **Behaviour change:** module-store migration scripts now
run once per database instead of on every first use; existing databases adopt the ledger on the
first boot (see below).

### Added

- **Key queries and aggregates on typed (projected) stores.** `<q:store query="prefix|range">`
  and its `<q:aggregate sum=… groupBy=…/>` children now run on a store that declares a
  `structure`, not only on key/value stores. The query reads the store's own table on `store_key`
  (bytewise order, paging with `next`), rows come back as the typed record, and `count`/`sum`/
  `groupBy` are real SQL aggregates over declared columns. `sum` and `groupBy` name one declared
  field; a nested path, an unknown field or a sum over a date/boolean/time column is refused by
  `sutra lint` and at runtime (`SUTRA.RUNTIME.DATASTORE.QUERY_UNSUPPORTED`). Before its first
  query the table is checked for a bytewise `store_key` collation and an index led by
  `store_key` (`QUERY_KEY_ORDER`/`QUERY_KEY_INDEX`). PostgreSQL, MySQL/MariaDB and SQL Server.
- **Migration ledger for module stores.** Each database gets a `sutra_store_migrations` table
  (store, version, script, checksum, applied_at). A script runs exactly once, in order (`V<n>__`
  files numerically), serialized across replicas under the existing migration lock; on PostgreSQL
  and SQL Server a script and its ledger row commit in one transaction. An already-applied script
  whose content changed is refused (`SUTRA.RUNTIME.DATASTORE.MIGRATION_CHECKSUM`): add a new
  `V<n+1>__` script instead. Two files with one version are refused
  (`SUTRA.CONFIG.DATASTORE.MIGRATION_VERSION_DUPLICATE`).
  **Adoption:** a database with no ledger rows runs every script once more (they had to be
  idempotent until now) and records it, so existing deployments keep working. A script that cannot
  run inside a transaction (PostgreSQL `CREATE INDEX CONCURRENTLY`) now fails on PostgreSQL and SQL
  Server.
- **Migration placeholders.** `${package.tenant}`, `${package.module}`, `${package.version}`,
  `${store.name}` and `${store.table}` are substituted in migration SQL before it runs and before
  its checksum; `$${` writes a literal `${`; any other `${…}` is refused
  (`SUTRA.CONFIG.DATASTORE.MIGRATION_PLACEHOLDER`). `sutra lint` replays migrations with the
  substitution. A script using `${package.version}` changes checksum with every version bump, so
  use it only in scripts written for one release.
- **Deployment manifests.** `sutra lint`, `sutra package` and `sutra deploy` accept a manifest
  file (`deploy/<any-name>.yaml`) in place of a package dir: a `package:` block (labels, engine,
  properties — becomes the sealed `package.yaml`), ordered `layers:` (`path`, optional `at:`,
  relative to the manifest) and an optional `target:` (the deploy flags). It is pure de-sugaring:
  sealing from a manifest gives the same bytes and deploymentId as sealing the merged tree by
  hand. A layer may carry a `.ignore` (gitignore syntax, relative to the package root, `!`
  negation) that removes paths contributed by lower layers before the layer's own files are added;
  `package.yaml` can't be ignored, an unmatched pattern warns
  (`SUTRA.DEPLOY.PACKAGE.IGNORE_UNMATCHED`) and `.ignore` is never sealed. No layer may contain
  `package.yaml`. Lint prints the resolved stack, every overridden path with the layer that won,
  and every removal. `--overlay` flags stack above the manifest's layers; command-line deploy
  flags win over `target:`.

Tests: tier-2 typed-query suites on PostgreSQL (6,000 rows, EXPLAIN shows no sequential scan),
MySQL, MariaDB and SQL Server; tier-2 ledger suites on all four (re-boot runs nothing, a new
version runs once, an edited script is refused, a two-replica race applies once, adoption,
placeholders); tier-1 manifest suite (seal equality, `.ignore`, order, `at:`, refusals, flag
precedence, a mock-engine deploy).

## [0.6.12] — 2026-10-30

A **patch** release: two outbox fixes found under load, a data-store first-use race, and resource
attributes on the OTLP audit records. No `urn:sutra:q:1.0`, migration or snapshot change. Two optional configuration keys are
new. The engine opens one more database connection than before.

### Fixed

- **The outbox batch delete no longer deadlocks with the claim-lease renewal** (0.6.8–0.6.11). The
  renewal of every in-flight row and the batch delete of delivered rows locked overlapping rows,
  each in its own plan's order, and PostgreSQL aborted one with `deadlock detected`: a lost delete
  was retried row by row (`outbox delete failed: deadlock detected`, nothing lost), a lost renewal
  renewed no lease that round. The renewal now locks rows in key order and skips any row another
  transaction holds (only transactions that end the lease on purpose hold one), so it never waits
  and cannot deadlock. Delivered rows waiting for their delete are no longer renewed.
- **Lease renewal no longer takes seconds when the engine falls behind.** It ran as one statement
  over every in-flight row (1–3 s at saturation, mostly lock waits). It now runs in sorted
  transactions of at most 1024 rows, never waits for a lock, and has its own one-connection pool.
  A round slower than 5 s is logged at `warn`. Leases are unchanged: 30 s, renewed every 10 s.

- **Data stores that share a table no longer race their first-use migration.** The migration
  lock was keyed by store name, so stores sharing a table ran `CREATE TABLE IF NOT EXISTS` at once
  and the loser's request failed with HTTP 500 (`pg_type_typname_nsp_index`). The lock is now one
  per database (per server on MySQL/MariaDB). Tier-2
  `stores_sharing_a_table_migrate_concurrently_without_racing` fails on 0.6.11.

### Added

- **Resource attributes on the OTLP audit records.** The audit pipeline builds its resource like
  the engine telemetry: `OTEL_RESOURCE_ATTRIBUTES`, plus the new `sutra.telemetry.resource-attributes`
  (`SUTRA_TELEMETRY_RESOURCE_ATTRIBUTES`, `key=value,…`, also applied to every telemetry signal).
  `service.name` stays `sutra-audit` unless the new `sutra.audit.otel.service-name`
  (`SUTRA_AUDIT_OTEL_SERVICE_NAME`) sets it; `OTEL_SERVICE_NAME` never renames the audit stream.
- `tools/sutra-load-test/relay-bench.sh` reports the outbox renewal and delete statements (calls,
  rows, mean and max time) and the deadlocks of the run; `PG_LOG_OUT` keeps the PostgreSQL log
  (lock waits over 1 s are logged), `PG_EXTRA_CONF` adds server settings.

### Investigated

- `runtime dropped the dispatch task` in a parallel test run is hyper's error for a request whose
  connection task died with its tokio runtime: a test harness shared one HTTP client between
  `#[tokio::test]`s. Not an engine fault; `rust/TESTING.md` now forbids the pattern.

Tests: tier-2 `concurrent_batch_deletes_and_lease_renewals_never_deadlock` (fails on the 0.6.11
statements) and `a_renewal_skips_a_locked_row_without_waiting_and_renews_the_rest`; tier-1
`the_lease_renewal_skips_rows_already_delivered` and
`resource_attributes_parse_and_reach_the_resource`; the conformance audit-sink suite checks the
resource attributes the collector receives.

## [0.6.11] — 2026-10-30

A **patch** release with one correctness fix. Every earlier release is affected, up to and
including 0.6.10. No configuration, `urn:sutra:q:1.0`, migration or snapshot change.

### Fixed

- **A failed start's sends no longer leak into the next request on the engine lane.** A
  wait-state process (one whose graph has a wait anywhere) that performed a `<q:send>` and then
  failed in its first pass left that send buffered on its lane. The next request on the same lane
  took it as its own:
  - if that request's process parked, its park commit was refused with `outbox entry … does not
    belong to step instance …`, and an unrelated caller got an HTTP 500;
  - if that request's process ran to its end, the failed process's send was committed with it and
    delivered.

  The failed step's sends are now dropped with it, as they already were for a run-to-end process
  and for resumed instances. A park whose reply cannot be rendered now drops its sends too. As a
  safeguard, every step now starts with an empty buffer: anything an earlier step left behind is
  discarded, never delivered, and logged at error level.

  Tests: `failed_step_emission_test` (tier 1, 4 tests) and the conformance suite `tc_lane_leak`
  (tier 2). The tier-2 suite fails on the 0.6.5, 0.6.6 and 0.6.10 images.

## [0.6.10] — 2026-10-30

A **patch** release with one additive feature: data-store key queries, plus insert-if-absent
writes, a relay routing fix and lint and FEEL parser fixes. The `urn:sutra:q:1.0` changes are
additive (new optional attributes, a new optional child element, a new `expect` value). No
migration and no snapshot change.

### Added

- **Key queries on a data store** (`<q:store query="prefix|range">`). On a data-task read, a key
  query returns every row of a key/value `sql` store whose key starts with `@key`, or lies in
  `[@key, @to)`. Keys are compared bytewise. The query can also compute aggregates over every
  matching row (`<q:aggregate fn="count|sum" field groupBy>`), whatever the page size. Rows come
  back in key order, at most `@limit` per page (default 1000, maximum 10 000), with `@after` for
  paging. The target variable receives `{rows, aggregates, truncated, next}`. Sums are exact
  decimals over JSON numbers and decimal strings: a missing or null field is skipped, and any other
  value fails with `SUTRA.RUNTIME.DATASTORE.QUERY_NOT_NUMERIC`. No match gives zeros, not null. The
  query runs as one index range (PostgreSQL, MySQL/MariaDB and SQL Server). It takes no locks,
  reads committed rows and never uses the read cache. Before a store's first query, the engine
  checks that the key column sorts bytewise and that an index leads with
  `(store_name, store_key)`. If not, the query fails with `QUERY_KEY_ORDER` or `QUERY_KEY_INDEX`,
  naming the DDL that fixes it.
- **`<q:store expect="absent">`** makes a data-store write an insert that applies only when the key
  does not exist yet: an atomic "claim once" across replicas. A `forUpdate` read of a missing key
  locks nothing, so read-then-write could not do this.
- **A data-store conflict can be caught.** `SUTRA.RUNTIME.DATASTORE.CONFLICT` (from
  `expect="absent"` or `expect="unchanged"`) is raised as a BPMN error when an error boundary on the
  data task, or an event sub-process, catches it. Uncaught, it still fails the instance.

### Fixed

- **A relay honours a wait's declared message type.** With several waits on one channel, a relay
  picked a wait by channel and predicate only, so waits that differed by `messageTypeValue` could
  take each other's messages. Relays now select waits the way start events are selected: exact type,
  then pattern, then untyped. The resume goes to the most specific compatible wait the instance is
  parked at.
- **FEEL: `parse` accepts spaced builtins.** `context put(...)`, `list contains(...)`,
  `string length(...)` and the other builtins whose names contain a space failed to parse wherever
  no runtime context was at hand (the package lint, precompiled sites), although they evaluated.
  For example, `x != null and not(list contains(...))` in a flow condition was refused. The DMN TCK
  still passes in full (L2 126/126, L3 3365/3365 attempted).
- **Lint: a multi-instance loop item is a template input.** A template rendered inside a
  multi-instance activity may read its `<inputDataItem>` (or the default item) and `loopCounter`.
  Before, it was flagged `CONFIG_TEMPLATE_INPUT_UNSATISFIED`.
- **Lint parses assignment-side FEEL.** Data-task `<assignment>` expressions, store keys, key-query
  bounds, `<q:param>` expressions and multi-instance completion conditions are now parse-checked
  like flow conditions, including flow conditions inside sub-processes.

## [0.6.9] — 2026-10-30

A **patch** release. It carries everything 0.6.8 brought, because the `v0.6.8` tag was created but
never released: its engine image failed the release image scan on a tzdata advisory (DLA-4867-1)
published the same day, after our local scan had passed. On top of that, 0.6.9 fixes two audit
sinks and adds the instance's correlation keys to every audit event. Use 0.6.9.

### Fixed

- **`SUTRA_AUDIT_OTEL_ENDPOINT` no longer panics the engine at start** ("there is no reactor
  running"). Each executor lane built the dedicated audit OTLP exporter on its own thread, outside
  the tokio runtime, and the gRPC exporter needs the runtime when it is built. The audit logs
  pipeline is now built once, on the runtime, before the lanes start; every lane shares the one
  provider, and shutdown flushes it. The audit records arrive on the `sutra.audit` scope as
  documented.
- **The JSONL audit sink no longer writes two events on one line.** Each lane opened its own sink
  on the same file, with its own lock, and wrote the line and its newline as two writes, so under
  load (about 3% of lines at 300 instances/s) two lanes interleaved. Every sink open on one file now
  shares a single handle and lock, and each event is one append of the whole line, newline
  included.

### Added

- **Audit events carry the instance's correlation keys.** Each audit event, in the OTLP and JSONL
  sinks, now carries the `<q:alias>` names and values the process declares: one
  `correlation.<name>` attribute per key on the OTLP record, and a `correlation` object on the JSONL
  line. The values come from the instance's own variables (a start alias is bound under its name),
  so no database read is added per event. Redaction holds: a key whose alias, or whose input, is
  declared `sensitive` shows `***REDACTED***`, and a key read from a redactor-controlled input shows
  the masked projection. The SQL audit row is unchanged.

### Security

- `.trivyignore.yaml` accepts **DLA-4867-1** until 2026-11-09, the same position and expiry as
  DLA-4792-1 and DLA-4854-1: the distroless base ships tzdata 2026b and 2026f-0+deb12u1 is fixed,
  but this is a timezone-data refresh, not an exploitable code path, and a distroless image has no
  package manager. The newest `gcr.io/distroless/cc-debian12` digest (re-pulled 2026-10-30,
  `sha256:e5d81ddd…`) still ships 2026b, so a base bump does not clear it.

### What 0.6.8 brought (released for the first time here)

- **Replicas sharing one database no longer send an outbound message twice** (0.6.5–0.6.7 did).
  The outbox claim now leases the rows it claims for 30 s, and the claiming engine renews the lease
  every 10 s while the rows are in flight. A dead replica's rows are redelivered after the lease
  lapses (at-least-once, as before).
- **Per-table autovacuum settings on PostgreSQL** for the high-churn tables (`outbox_entry`,
  `instance_state`, `waiting_event`, `alias_index`, `inbox_seen`), so dead rows no longer stall the
  outbox claim at high rates.

See [0.6.8](#068--2026-10-30) below for the full notes.

## [0.6.8] — 2026-10-30

A **patch** release that fixes duplicate outbound deliveries when two or more engine replicas share
one database, and adds per-table autovacuum settings for the high-churn tables on PostgreSQL.
Durability is unchanged: no commit was added or made asynchronous. The table definitions are
unchanged; five new migrations only set storage parameters. The snapshot format and the `q:`
namespace are untouched. A single engine behaves exactly as in 0.6.7, except that after a crash the rows it had
claimed are redelivered within 30 s instead of at once.

### Fixed

- **Replicas sharing one database sent the same outbound message twice (0.6.5–0.6.7).** An outbox
  claim locks the rows it picks with `FOR UPDATE SKIP LOCKED`, but the locks end when the claim's
  transaction commits, before the rows are delivered. While one replica was still delivering a row,
  another replica's claim could find the row due and deliver it again. Since 0.6.5 the dispatcher
  claims on every enqueue instead of on a 5 s timer, so this happened all the time. With two
  engines on one database, about half of a local relay's HTTP callbacks arrived twice, and nothing
  was logged. No message was lost and every instance still completed exactly once; only the sends
  were duplicated. A single engine was not affected.
  - The claim now also **leases** each row it returns: it moves the row's due time 30 s ahead, so
    no other claim returns the row. The claiming engine renews the lease every 10 s while the row
    waits for a worker or is being delivered. Delivery deletes the row, and a failed attempt's
    backoff replaces the lease.
  - If the engine dies while it holds a row, the lease lapses and any replica delivers the row:
    at-least-once, as before. The bound is 30 s, the same one in-process `local://` hand-offs
    already had.
  - Releases before 0.6.5 use the same claim on the 5 s timer. They could duplicate a send only
    when two replicas' polls overlapped a delivery, and the new two-replica test saw no duplicate
    on a 0.6.4 build.
  - The bug was found by a downstream two-replica load test: 9,995 duplicate callbacks for 12,001
    requests at 200/s. The new conformance test reproduces it on the published 0.6.5 and 0.6.6
    images and on 0.6.7, where 318, 338 and 333 of 600 orders were called back twice. It passes on
    0.6.8.

### Changed

- **Per-table autovacuum for the high-churn tables (PostgreSQL).** At high rates PostgreSQL's
  default autovacuum let dead row versions pile up in the outbox queue. In one measured run at
  about 1,700 requests a second, the outbox claim took 1–1.6 s every two and a half minutes,
  throughput fell below 100 a second for some 40 s, and p99 latency reached 38 s. New migrations
  set storage parameters on five tables:
  - `outbox_entry` (V607) is vacuumed after a fixed 5,000 dead rows, unthrottled.
  - `instance_state` (V405), `waiting_event` (V805), `alias_index` (V102) and `inbox_seen` (V303)
    are vacuumed at 1% plus 5,000 rows, at the server's cost throttle.

  At low rates these settings rarely trigger. `autovacuum_naptime` is server-wide and cannot be
  set per table, so the throughput-tuning guide recommends lowering it (for example to `1s`) for
  high-rate deployments; with that and an unthrottled global autovacuum, 2,500/s ran ten minutes at
  p99 329 ms. MySQL/MariaDB and SQL Server have no per-table equivalent and get no migration.

### Added

- A PostgreSQL test that checks the five tables carry their autovacuum parameters after
  migration.
- Two conformance tests that run two engines on one database:
  - `tc_outbox_relay_two_replicas_deliver_each_callback_once` posts the relay workload to both
    engines and checks that every order is called back exactly once.
  - `tc_outbox_relay_two_replicas_recover_from_a_crash_mid_flight` kills one replica during the
    load and checks that the survivor completes every accepted order.

## [0.6.7] — 2026-10-29

A **patch** release: a binary container for instance snapshots, two fewer costs per completed
instance, and a fix for local deliveries poisoned by a database restart. Durability is unchanged —
no commit was added or made asynchronous; one separate transaction per completed instance is now
part of the instance's own terminal commit. The database schema is unchanged (no migration) and
the `q:` namespace is untouched. Measured on the relay workload at 500/s: 8.3 → 8.0 CPU ms per settle against 0.6.6 in paired runs (10.4 on 0.6.5 in the same session), one database transaction fewer per settle (14.2 → 13.1); on a CPU-bound downstream XML workload at 400/s offered, 362 → 400 settles/s (300 on 0.6.5).

### Upgrade note — read before upgrading

- **Snapshots are now written in a binary container (format 5).** 0.6.7 reads every snapshot an
  earlier release wrote and rewrites it in format 5 the next time its instance commits. **A release
  before 0.6.7 cannot read format 5**: it refuses such a row ("failed to decode persisted instance
  snapshot: malformed \uXXXX encoding") and leaves the instance untouched.
  - Upgrade the whole fleet at once — stop every older replica, then start 0.6.7. Do not run 0.6.7
    next to older replicas on one database.
  - Rolling back to 0.6.6 or earlier works only for instances no 0.6.7 engine has committed;
    finish or cancel the others first.

### Fixed

- **A local delivery was poisoned when the database restarted under it.** A `local://` delivery
  whose step failed because the database connection was reset (or the pool timed out, or the
  server was shutting down) took the generic `SUTRA.RUNTIME.UNEXPECTED` refusal and waited at the
  poison horizon for five minutes. Such failures are now marked `sutra.transient` and retried with
  the outbox backoff; the step either did not commit or committed with its inbox dedup record, so
  the retry is processed at most once. Found by the PostgreSQL-crash test, which failed on the
  published 0.6.5 and 0.6.6 images in every run here and passes on 0.6.7.

### Changed

- **Binary snapshot container (format 5).** The same key/value map as before (keys, typed values,
  the `sutra.snapshot` generation, encryption and its key id), stored as length-prefixed UTF-8
  behind the marker `\uSNAPSHOT/5\n` instead of Properties text. Identical state still produces
  identical bytes; a truncated or malformed container is a decode error, never a partial instance.
- **The per-channel admission row is released inside the terminal commit.** A completing
  instance's `channel_instance` row is deleted in the same transaction as the rest of its terminal
  step, instead of in a separate transaction after it; it is deleted for every instance, capped
  channel or not.
- **Templates render with less copying.** The template model converts the instance's variables
  once instead of twice, and is no longer deep-copied to strip null entries when it has none.

## [0.6.6] — 2026-10-29

A **patch** release: one lost-message fix, one boot failure under file-descriptor pressure, and
less CPU per completed relay. Durability is unchanged — no commit was added, removed or made
asynchronous. The snapshot format and the database schema are unchanged (no migration), and the
`q:` namespace is untouched. On the same laptop and durable PostgreSQL as 0.6.5, the relay
workload at 500/s costs 6.3 ms of CPU per settle instead of 8.1 (engine 2.18 → 1.48 cores), at
the same 0.60 WAL flushes per settle and p99.

### Fixed

- **A local answer that reached its target before the target parked was lost.** In-process
  (`local://`) deliveries are handed over the moment the sender commits, so an answer could reach
  an instance that had committed its request at one park and had not yet reached the wait that
  takes the answer (a `q:reply continue="true"`, a timer, any earlier wait in between). The engine
  refused it (`SUTRA.RUNTIME.RELAY.CORRELATION_NOT_FOUND`, or `RESUME.NOT_WAITING` /
  `RESUME.NOT_SUSPENDED`) and the delivery went to the poison horizon, five minutes away. Those
  refusals are now marked `sutra.waitPending`; the local sink holds such a delivery and offers it
  again (after 5–80 ms, 155 ms in all), then retries it with the outbox backoff for up to 8
  attempts before it takes the poison posture as before. Nothing is lost either way. A finished
  instance is never wait-pending. Other transports are unchanged.
- **An HTTP client build could panic a lane when file descriptors ran out.** Every outbound HTTP
  client read the CA bundle when it was built (one per lane, plus each sink); under EMFILE the
  build panicked and the lane's deliveries were dead-lettered. The bundle is now read once per
  process and shared (`sutra_channels::shared_client_tls_config`).

### Changed

- **Less CPU per step.** A pooled database connection is pinged before use only after a second
  idle (it is still pinged when returned); `BEGIN` and the deployment-scope `set_config` go in one
  round trip; a stored instance is parsed once per load, not two or three times; FEEL expressions,
  `matches()` patterns and SRL rulesets are parsed or compiled once per thread instead of per
  evaluation; the outbox dispatcher's memory of recently delivered rows expires in time order
  instead of rescanning itself; the XSD validator counts columns incrementally (it was quadratic
  on a one-line document).
- `tools/sutra-load-test/relay-bench.sh` also reports PostgreSQL CPU and CPU milliseconds per
  settle.

## [0.6.5] — 2026-10-29

A **patch** release about durable throughput, plus two small fixes. Durability is unchanged:
every state change is committed synchronously before it is acknowledged, delivery stays
at-least-once with idempotency keys, inbox dedup stays exactly-once, and an engine that crashes
mid-flight is recovered from the durable rows. The snapshot format and the database schema are
unchanged (no migration), and the `q:` namespace is untouched. Measured on one laptop with a
consumer NVMe (~325 fsync/s) and PostgreSQL on durable settings, a relay of two processes (HTTP
intake, local forward, local answer, HTTP callback) went from 13.7 to 499 completed relays per
second at a p99 of 250 ms.

### Added

- **A concurrent outbox dispatcher.** Deliveries run on `sutra.outbox.workers` workers (default:
  the lane count, at least 8). One instance's deliveries always go to one worker, in order; the
  rows of different instances go out in parallel. A step that enqueues wakes the dispatcher at
  once, so `sutra.outbox.tick-interval` now only paces retries and rows another replica enqueued.
  Delivered rows are deleted in batches. Retry, backoff, the attempts ceiling, poison handling
  and incidents behave exactly as before. `sutra.outbox.batch-size` (default 50) replaces the
  hardcoded claim size.
- **In-process hand-off of `local://` deliveries.** A local delivery is still a durable outbox
  row committed with the sender's step; once that commit is durable the engine hands the row to
  its dispatcher directly instead of claiming it back. The row becomes claimable only after a
  30-second grace, so after a crash any engine delivers it; the receiver's inbox dedup absorbs a
  repeat.
- **Fair lanes.** Each lane serves deliveries that continue admitted work (local hand-offs,
  resolved resumes) before new intake, so a burst of intake meets backpressure instead of starving
  the hops that finish what it started.
- **Configurable engine pools.** `sutra.datasource.max-connections` (default 8, the old fixed
  size) sizes the pool the lanes use; `sutra.datasource.dispatch-max-connections` (default 2) is a
  separate pool for the dispatcher and the timer poller.
- **A data-store read cache**, opt-in per store in `datastores.yaml`:
  `cache: {enabled, maxEntries, ttl}`. With the default `ttl: PT0S` a cached key costs one
  revision check instead of a full read, and any write through any engine applies to the next
  read. A positive `ttl` serves a key with no query for that long.
- `tools/sutra-load-test/relay-bench.sh`: the relay workload end to end against a throwaway
  durable PostgreSQL, reporting settles/s, latency, commits and WAL flushes per settle, with an
  optional CPU profile.

### Fixed

- **A delivery could be lost after a crash.** The inbox dedup record was committed before the
  delivery was processed, so a crash (or a `CLAIM_HELD` bounce) between the two left a record
  with no effects behind, and the redelivery was dropped as a duplicate. The record is now written
  in the same transaction as the step's effects. An in-process delivery that the engine refuses as
  retry-safe (`SUTRA.RUNTIME.RESUME.CLAIM_HELD`) is now retried with backoff instead of parked at
  the poison horizon. Two deliveries of one event at the same moment: the second step rolls back
  with `SUTRA.INBOUND.DUPLICATE_CONCURRENT`.

### Changed

- **Fewer durable commits.** The inbox dedup record of a delivery is written in the transaction of
  the step that processes it, instead of in its own. Bookkeeping that a crash cannot hurt no
  longer waits for its own WAL flush: the instance ownership claim, the outbox claim and the
  delete of delivered rows. The per-channel
  concurrency gauge is written only for a channel that declares `max-concurrent-instances`. A data
  task reads a value and its revision in one statement. Together: 12 WAL flushes per completed
  relay down to about 3 at low load and under 1 at high load.
- **A timer expression that reads an unknown name is refused.** A timer body, `q:timeout` or
  `q:retry` expression whose root name nothing in scope provides — not `config`, a declared
  variable or data object, the payload, or a variable the process sets — is a lint, package and
  deploy error (`SUTRA.CONFIG.BPMN.TIMER_EXPRESSION_UNKNOWN_NAME`) instead of a null at run time.
  A mistyped duration literal now names the literal that was meant ("did you mean PT10S?").
- **`sutra test simulate` no longer hangs during boot.** With a package in `--deployments` and a
  log level that logs while the engine boots (`-v`, `RUST_LOG`), the command stopped after
  "schema up to date" and ignored `--timeout`: the CLI held the terminal's stderr lock for the
  whole command, and the engine's first log line from a runtime thread waited on it forever. The
  CLI now writes to stderr without holding it, and `--timeout` also bounds the boot.
- **SQL Server driver**: tiberius 0.13 (rustls 0.23). This removes rustls 0.21 and rustls-webpki
  0.101 from the build and the six time-boxed advisories that came with them. rustls is now
  compiled with two crypto providers, so the engine and the CLI select ring explicitly.

## [0.6.4] — 2026-10-28

A **patch** release that adds one backward-compatible feature: a timer's interval can come from a
FEEL expression. Every literal timer behaves exactly as before. The snapshot format is unchanged,
and an instance parked by a 0.6.3 engine resumes under 0.6.4. The `q:` namespace change is
additive (`<q:retry>` delays widen from `xsd:duration` to duration-or-expression).

### Added

- **Timer intervals from FEEL.** The body of a `<timeDuration>`, `<timeDate>` or `<timeCycle>`, a
  `<q:timeout duration>` and the `<q:retry initialDelay|maxDelay>` may each be a FEEL expression
  instead of an ISO-8601 literal. The rule is literal first, else FEEL. A text that parses as a
  literal is that literal. A text that looks like a literal but is written wrong (`PT5X`,
  `2026-03-01`) keeps its load error. Any other text that parses as FEEL is evaluated once, when
  the timer is armed, against the instance variables plus `config`. A duration may be an ISO-8601
  string or a FEEL days-and-time duration, a date an instant string with a zone or a zoned FEEL
  date and time, and a cycle a repeating-interval string. Only the instant it resolves to is
  stored, so a resume, a replay or a restart never evaluates the expression again.
- **`properties:` in `package.yaml`**, the deployment configuration a timer expression reads as
  `config.<key>`. Values are literals or `env:NAME` / `${NAME}` / `${NAME:default}` references.
  The archive seals them unresolved, and the engine resolves them when it activates the
  deployment, so one archive can run with different intervals in each environment. Secret
  references are refused. A timer **start event** may use an expression that reads `config`
  only (`SUTRA.CONFIG.BPMN.TIMER_START_EXPRESSION_SCOPE`). A `config.<key>` that `properties:`
  does not declare is a lint, package and deploy error (`SUTRA.CONFIG.BPMN.TIMER_CONFIG_UNDECLARED`),
  and an unset reference refuses the deployment (`SUTRA.DEPLOY.PROPERTY_UNRESOLVED`).
- **One failure, never a default.** An expression that returns null, the wrong type, an
  unparseable string, or a negative, calendar-length or zone-less value when its timer is armed
  fails the instance once with `SUTRA.RUNTIME.TIMER.EXPRESSION_INVALID`. It is not retried by
  `<q:retry>` and not caught by an error boundary. On a start event, the deployment refuses to
  activate instead.
- `examples/delivery-window`: a receive task whose delivery window comes from the order, or
  from `config.defaultWindow`.

### Changed

- `sutra lint` in the editor also reads `package.yaml`, for its `properties:`.
- A timer text that is not literal-shaped and is valid FEEL (`tomorrow`, `soon`) used to be a load
  error. It now loads as an expression, and the instance fails when the timer is armed if the
  expression does not produce a usable value.

## [0.6.3] — 2026-10-27

A **patch** release with no engine change: the `ai-advanced` example's model stub no longer carries
a signing secret in its source. No `q:` namespace change and no migration.

### Fixed

- **A dev-only webhook secret in the `ai-advanced` example matched a provider secret pattern.**
  GitHub secret scanning flagged `STUB_WEBHOOK_SECRET` in `examples/ai-advanced/deploy/compose.yaml`
  and the `WEBHOOK_SECRET` constant in the conformance suite, because the value began with the
  `whsec_` prefix of a payment provider's webhook signing secret. It was never a credential: it only
  let the example's local model stub sign webhooks that the engine verified. The compose file now
  reads `${STUB_WEBHOOK_SECRET:-<dev-only-default>}`, where the default is plain base64 with no
  provider prefix, and the quick start still runs with no exports. The `tc_ai_` conformance suite
  generates a fresh random secret for each run instead of keeping a literal. The verifier accepts
  the secret with or without a `whsec_` prefix, so nothing else changed.

## [0.6.2] — 2026-10-27

A **patch** release with one fix: a resumed step that the engine refuses to commit now fails
the instance, once. Before, a timer resume retried that step every few seconds, forever. No `q:`
namespace change, no migration, and the snapshot format is unchanged; an instance parked by a
0.6.1 engine resumes under 0.6.2.

### Fixed

- **A refused send after an early reply left the instance SUSPENDED, re-running its tail
  forever.** Before a resumed step commits, the engine runs its own checks. One of them reads
  back every `<q:send>` with the codec it names and refuses a message that breaks that codec's
  contract (`SUTRA.OUTBOUND.VALIDATION_REJECT`). That refusal is deterministic, but on a timer
  resume it was handled like a database error. The step was never marked FAILED, and the timer
  poller fired it again every 5 s with no limit. Each fire re-ran the tail up to the refused send
  and repeated its audit events and any external calls, while the instance stayed SUSPENDED. A
  `<q:reply continue="true">` flow hit this most often, because everything after the early reply
  runs on a timer resume. It also hit a timer catch, a timer boundary and a `<q:retry>` backoff
  re-drive. On a relay resume, the error went back to the sender and a broker redelivered it
  indefinitely. Now a step the engine refuses to commit fails the instance the way an executor
  failure does. It is persisted as FAILED with the refusal's code (shown as `failureCode` on
  `GET /sutra/instances/{id}`), its wait and timer rows are resolved so nothing fires again, and
  listeners receive one `INSTANCE_FAILED`. That event is the audit journal's entry, and an
  `on-complete` acknowledgement settles on it. The same applies when a relay reply cannot render
  or a fresh wait's `<q:alias>` cannot be evaluated. A database error while committing is still
  retried exactly as before.

## [0.6.1] — 2026-10-26

A **patch** release with one fix: a message now reaches a process waiting at a `<receiveTask>`.
No `q:` namespace change, no migration, and the snapshot format is unchanged; an instance parked
by a 0.6.0 engine resumes under 0.6.1.

### Fixed

- **A `<receiveTask>` never received its message.** A receive task parks like an intermediate
  message catch event, but when the correlated message arrived on its `<q:source>` channel the
  engine did not recognise the receive task as the waiting node. The message was treated as one
  that should start a process, and with no start event on that channel it was rejected with
  `SUTRA.INBOUND.NO_START_EVENT_FOR_MESSAGE_TYPE` (HTTP 500) while the instance stayed parked
  until its timer, if any, fired. It hit every receive task, including the "wait for a message,
  or time out" pattern: a receive task with an interrupting timer boundary, often in a loop. A
  receive task now behaves exactly like a message catch for that message: the `<q:source>`
  filter and intake validation apply, correlation tries the task's own `<q:alias>` first and
  then the start event's `onConflict="correlate"` alias, and a resume retires the task's timer
  boundary in the same step. An event-based gateway arm that is a receive task is fixed by the
  same change.
- `sutra coverage init` now lists a `<q:send>` into a receive task's channel as a relay hop, as
  it already did for a message catch or a user task.

## [0.6.0] — 2026-10-26

A **minor** release: a process can work with sound, images and stored recordings, share a
limited number of slots across deployments, end a session before its instance ends, and loop back
to a wait as many times as it needs. The `q:` namespace gains one value, additively
(`capture="media"` on `<q:audit>`). Four migrations run on upgrade (V202 and V203 on the audit
journal, V703 and V704 for capacity pools); the snapshot format is unchanged, and instances
parked by a 0.5 engine resume under the new rules. Two new crates: `sutra-objectstore` and
`sutra-llm-gemini`.

### Preview

- **Live audio sessions and video understanding are preview** in this release: `AudioSession`
  (the OpenAI Realtime and Gemini Live adapters, `require: [realtime]`, live sessions opened
  through an `llm` channel) and video understanding (clips, frames, images). Both were run
  against the real Gemini and OpenAI APIs on 2026-10-26, as well as against in-process stand-ins
  of the provider APIs, and stay preview: their shapes may still change. Audio on a turn-based
  call (`audio`, `audioOutput`, `voice: pipeline`) is not preview.

### Telephony and video live in sutra-voice

- **Telephony and video are not part of this engine.** They were built during the 0.6 cycle and
  moved, before this release, into the separate open-source repository
  [sutra-voice](https://github.com/startr-trade/sutra-voice) (MIT OR Apache-2.0), which consumes
  this engine as a git submodule and ships its own engine image: the `voip` transport, the WebRTC
  media worker, and the voice, IVR, meeting and video examples with their suites. The engine
  keeps every generic piece they build on, listed below.

### Added — audio in the `llm` transport and the provider SPI

- **Audio stays audio.** A user turn may carry `audio` (`{data: <base64>, format: <media type>}`)
  or `video` (a clip, or sampled frames; preview), and `audioOutput` asks for a spoken answer. The
  reply adds `audio`, `transcript` and `audioPreserved`. A candidate that cannot take what the
  call carries is skipped — the audio is never dropped for a text-only call.
- **Formats are media types** (`audio/wav`, `audio/L16;rate=<hz>`, `audio/PCMU`, `audio/PCMA`,
  and pass-through compressed formats). The transport converts between the call's formats and
  the provider's in pure Rust: WAV wrap/unwrap, G.711 µ-law / A-law, linear resampling.
- **`voice: pipeline`** with an `llm.speech` provider: speech-to-text, a text model, then
  text-to-speech, for models without audio. Its replies say `audioPreserved: false`.
- **`require:`** gains `audio-input`, `audio-output`, `audio-understanding` (the model hears the
  voice itself), `video-understanding` and `realtime`.
- **`openai`** (only that id, only audio chat models): `input_audio` parts and spoken answers;
  transcription and speech for the pipeline; a live `AudioSession` over the Realtime WebSocket
  API (preview), with G.711 at 8 kHz passed straight through, and a transcription-only session.
  A refused Realtime session says why in OpenAI's own words: a refused handshake carries the
  response body, and an `error` event its code (`invalid_api_key`, `model_not_found`).
- **SPI** (`sutra-llm-spi`): `AudioFormat`, `LlmAudio`, `LlmVideo`, the `audio` conversion module,
  capability flags `audio_input`, `audio_output`, `audio_understanding`, `video_understanding`,
  `realtime`, `transcription`, `speech_synthesis`, and provider methods `transcribe`,
  `synthesize` and `open_audio_session` (all defaulting to "unsupported", so existing adapters
  are unchanged); `AudioSessionConfig.transcription_only`; session events `SpeechStarted` /
  `SpeechStopped` (audio offsets). New diagnostic code `SUTRA.LLM.AUDIO.UNSUPPORTED`.

### Added — native Gemini, structured answers

- **Gemini Live turn detection** waits for the end of a sentence: with server turn detection a
  session asks for a low end-of-speech sensitivity and 800 ms of silence, so a short pause after
  the first word no longer ends the caller's turn (the model answered the fragment).
- **`gemini`** provider (`sutra-llm-gemini`, bundled by default: the `llm-gemini` feature) —
  Gemini's native API, with audio, images and video (preview) that the compatible
  `google-gemini` route cannot carry, and a Gemini Live `AudioSession` (preview). Gemini Live has
  no listen-only session: a transcription-only setup asks the model to stay silent.
- **Structured answers.** A model call that asks for JSON (`json: true`) gets the parsed answer
  under `json` in the reply, so a flow reads its fields directly. When it does not parse, the
  reply says why under `jsonError` — cut off at `max-output-tokens` (a reasoning model's thinking
  counts against that limit; the Gemini examples now allow 2048), or not JSON at all.

### Added — model channels other transports can call

- **`sutra-llm-spi`**: `LlmChannelHandle` (`complete`, `open_audio_session`, `capabilities`),
  `LlmChannelRegistry` and the process-wide `llm_channels()`. The `llm` transport publishes every
  live `mode: call` channel to it at spawn and on each activation flip (`RoutedChannelHandle`,
  `channel_handles`, `publish_channels`, `LlmTransport::publishing`), so a media transport opens
  its model sessions through a named channel of its deployment — with the channel's ordered
  candidates and fallback, `require:` filtering, key references, `concurrency` limit and
  `sutra.llm.call` span — instead of calling a provider directly. A live session opens on the
  first candidate with `realtime` that satisfies `require:`, falls back on `fallback-on`, and
  holds one of the channel's `concurrency` permits while it is open.
- **`llm` channels**: `require:` now applies whole to every call on the channel. A candidate may
  name a `transcription-model` for live sessions opened on it.

### Added — object stores, media references and recordings

- **`sutra-objectstore`** (new, neutral): the `ObjectStore` seam, an S3-compatible client
  (Signature V4, path-style for a self-hosted store, pure Rust over hyper + rustls/ring), an
  in-memory store, and the sealed-object format — an object encrypted at rest with a fresh data
  key wrapped under a key-encryption key (`sutra-crypto` envelope encryption), its AAD bound to
  the object key. `ObjectStore::delete` (S3 `DELETE`; a provided default refuses).
- **Streamed, crash-recoverable writes.** Multipart uploads (`create_upload`, `upload_part`
  answering the part's ETag, `complete_upload` over ordered `UploadedPart`s, `abort_upload`,
  `list_uploads` answering `PendingUpload`s, `list_parts`), a ranged read (`get_range`), and a
  paginated listing of the objects under a prefix (`list_objects` answering `ListedObject`s).
  `S3ObjectStore` and `MemoryObjectStore` implement all of it; for any other implementor the new
  methods default to a refusal, so it keeps compiling. `S3Config::list_page_size` (default 1000)
  sets the page a listing asks for. Some S3-compatible stores (MinIO among them) list the uploads
  in progress only for an exact key, so a caller that must find its uploads after a crash keeps
  a marker object per upload and lists the markers by prefix; the trait documents the pattern.
- **Named object stores** in the engine configuration: `sutra.object-stores.<name>.{uri,
  endpoint, region, access-key, secret-key, encryption, kek, key-id}` (env
  `SUTRA_OBJECT_STORES_<NAME>_<FIELD>`, or the name in `sutra.object-stores`). Secrets are
  references resolved at boot; `encryption: envelope` (the default) opens sealed objects with
  `kek`. A store that cannot be built refuses startup. The process-wide `registry` (`NamedStore`,
  `StoreSettings`, `ObjectRef`, `install`, `register`, `named`, `for_uri`).
- **Media references in `llm` requests.** A user turn's `audio`, `video` (clip or each frame)
  and the new `image` part (a one-frame video) may give `{ref: <object URI>, sha256}` instead of
  `data`. The channel names the store it reads (`llm.media-store`; `llm.media-max-bytes`,
  default 20 MiB, caps one object); the transport reads, checks the SHA-256 and the size, opens
  a sealed object, and sends the content as if inline. Refusals are permanent
  `SUTRA.LLM.MEDIA.REFUSED` (no media store, a reference outside it, a missing object, over the
  limit, a digest mismatch, a sealed object that does not open); an undeclared store is
  `SUTRA.LLM.CONFIG.INVALID`; an unreachable store is retryable.
- **`q:audit capture="media"`** (an additive value of `xsd/q.xsd#AuditCapture`, semver-minor):
  metadata-level events, plus every request the process sends is marked
  (`sutra-audit-capture: media`) so a media transport records the session, and each audit event
  carries the media REFERENCES found among the instance's variables (objects with `kind:
  "media"`, a `uri` and a `sha256`) under `media` — never the media. Accepted in `<q:audit>` and
  in a package's `audit.capture`.
- **Erasure and retention delete recordings.** Subject erasure deletes every object the erased
  instances' `q:audit` media events reference, and terminal retention does so for the instances
  it purges (retained rows past the window, and finished instances whose row is already gone).
  Each media event is amended to `{"media": [{kind, uri, sha256, bytes, erased: true}],
  "mediaErasure": {at, reason, objects}}`. A recording no declared store holds, or a refused
  delete, is never skipped: erasure answers 500 and changes nothing for that instance (re-run
  once resolved); retention keeps the instance and retries. `PgAuditEventStore` gains
  `list_media_for_instance`, `list_expired_media`, `amend_payload`,
  `redact_instance_payloads_amending`; `PgInstanceStore` gains `purge_terminal_except`.

### Added — audit events from transports

- **A transport can write to the audit journal.** `sutra_channels::transport_audit()` is a
  process-wide registry the engine installs its journal into at boot; a transport appends a
  `TransportAuditEvent` to an instance's journal (with the `TransportAuditContext` the engine
  leaves on the requests it serves, when it answers `writes_audit_events()`) or to its
  deployment's journal (by module key). The instance's `<q:audit>` level applies: nothing is
  written for a process that is not audited, fields are kept only at `payload` level, and a field
  the transport marks sensitive is recorded as the redaction placeholder. A transport's event
  types are `<transport>.<EVENT>` and can never be an engine type. An append never blocks: the
  queue is bounded and a drop is counted in `sutra.audit.transport.dropped`. Until a journal is
  installed (a transport's own tests, an engine with no audit sink) an append is a no-op;
  `CapturingTransportAuditJournal` records appends for a transport's tests.
- **Lossless instance-history paging.** Migration V203 adds a per-instance journal `ordinal`,
  assigned in commit order under a per-instance lock; `GET /admin/instances/{id}/history` takes
  `?afterOrdinal=`, answers `ordinal` per event and `nextAfterOrdinal`, and pages by ordinal when
  no cursor is given. `?afterSeq=` keeps working as before. (A transport event takes the seq of
  the engine event it followed, so a client paging by `afterSeq` could miss one written later.)

### Added — session slots and capacity pools

- **`session-end:`** on an inbound channel ends an instance's session before it reaches End:
  `on-message: <channel>` (a correlated message on another inbound channel of the file — accepted
  for the release alone when no wait takes it) and/or `on-reply: true` (the flow's reply on the
  channel). The instance's `max-concurrent-instances` slot and pool slot are released; the
  instance runs on. Malformed blocks fail to load (`SUTRA.CONFIG.CHANNEL.SESSION_END_INVALID`).
- **Capacity pools**: `sutra.capacity-pools.<name>.{slots, reserve.inbound, reserve.outbound,
  tenants}` in the engine configuration, referenced by `pool: <name>` from channels of any
  deployment. An inbound start takes a slot or is rejected busy (`SUTRA.INBOUND.POOL.EXHAUSTED`,
  HTTP 503); an outbound request waits in the outbox without counting an attempt until its
  call holds a slot (`SUTRA.OUTBOUND.POOL.WAITING`), oldest first. One slot per active call — an
  instance bridging two legs holds two; `pool-call-key: header.<name>` names the header that
  identifies a call (else the delivery's or the outbox entry's own identity). A
  `session-end: on-message` carrying a call key ends that call alone; End, failure or a cancel
  release everything the instance still holds; a park releases nothing. A request delivered (or
  given up on) after its instance finished returns its slot at once. An outbound request queued
  for a slot when its instance's session ends is sent without one (the session end is recorded
  in `capacity_session_end`, migration V704; `CapacityPoolStore` gains `end_session` and
  `session_ended`, with defaults, and `SlotAcquisition::SessionEnded`). A channel naming an
  undeclared pool or a pool its tenant may not use fails to load
  (`SUTRA.CONFIG.CHANNEL.POOL_UNDECLARED`, `SUTRA.CONFIG.CHANNEL.POOL_TENANT_NOT_ALLOWED`); a
  malformed `pool-call-key`, or one on an unpooled channel, fails with
  `SUTRA.CONFIG.CHANNEL.POOL_CALL_KEY_INVALID`.
- **Schema**: `V703__capacity_slot.sql` (`capacity_pool`, `capacity_slot`); the instance sweep
  also returns slots of finished or vanished holders.

### Added — examples and test support

- **New examples**, each with a walkthrough run against the bundled stub model server:
  `media-recordings` (media references, audited by reference, deleted on erasure and retention),
  `capacity-pools` (shared slots and sessions that end before their instance) and `review-loop`
  (a process that waits at the same nodes round after round). `ai-advanced` gains `voice`,
  `voice-pipeline` and vision flows, and its `live-check.sh` covers every native Gemini path.
- **`sutra-testkit`**: `EngineBuilder::mount_read_only` bind-mounts a host path into the engine
  container (prompts, CA bundles) for a conformance suite.

### Changed

- **A process instance can wait at the same node any number of times.** A loop that brings the
  token back to a message catch, a receive task, a user task, a channel-call (async or
  synchronous), a timer catch or an event-based gateway used to find that node already done: the
  token ran past it, or the instance could not park there again. Each iteration now parks a NEW
  wait — its own wait row, timer and `<q:timeout>` rows, `<q:retry>` budget and `<q:alias>` rows
  — and the step that answers an iteration resolves its rows and retires its correlation keys, so
  a late relay for a past iteration no longer resumes the instance. Behind it, a resume now
  continues from the satisfied node itself instead of replaying the graph from the start event:
  nothing upstream runs again, the other parked waits carry over untouched, and a converging
  gateway regains its earlier arrivals from a side-effect-free walk over the completed nodes. That
  walk is not reported to listeners; the satisfied wait records `NODE_LEFT`, so a loop's audit
  history reads round by round.
- **A failure an HTTP caller caused is answered with its cause.** A dead-lettered inbound answers
  the cause's code and message, with the incident code under `incident`, and the status the cause
  deserves: `422` for a code an extension registers as the caller's fault
  (`sutra_channels::http::CallerFaultCode`; the `llm` transport registers
  `SUTRA.LLM.MEDIA.REFUSED`), `500` otherwise. It used to answer
  `500 SUTRA.INBOUND.NON_IDEMPOTENT_FAILURE` with the cause only in the log.
- **`SUTRA_CRYPTO_MASTER_KEY` is resolved as a secret reference** (`env:`, `secret:`, `vault:`,
  `${…}`, …), as its documentation said and as every other secret key is. It was used as raw
  bytes. A literal value is still accepted as the raw key, so data already encrypted under it
  stays readable, and a warning is logged at boot; an unresolvable reference refuses to boot.
- **`require:` on an `llm` channel applies whole to every call on the channel.**
- **Migration V202** narrows `audit_event`'s `(deployment_id, instance_id, seq)` uniqueness to
  the engine's own event types, so a transport event never takes a number the engine writes next.
  The engine's replay dedup is unchanged.
- The outbox claims due entries in `next_attempt_at, created_at` order, and `OutboxRowStore`
  gains `requeue` (put back without counting an attempt).
- A channel declaring `pool:` is never a synchronous outbound channel; `ack-mode: on-complete`
  on it takes the outbox path.

### Fixed

- An **event-based gateway** resumed by its winning arm continues along that arm; the resume used
  to re-arm the losing arms and strand the token at the gateway.
- A relay on a channel that **several wait nodes of one process** subscribe resumes the node the
  instance is parked at, not the first subscriber in the model.
- A wait node's own `<q:alias>` (on a message catch, receive task or user task) is indexed when
  the node parks, so a relay correlates by it — previously only a channel-call's alias was.
- A relay that correlates to an instance but names a wait the instance is not parked at is
  refused before anything runs (`SUTRA.RUNTIME.RESUME.NOT_WAITING`); it used to run that node's
  continuation again.
- A parallel join inside a loop waits for a full set of tokens each time round instead of
  passing on the first arrival after its first firing.
- **A relay correlates through a start-event alias when the wait binds its payload under another
  name.** With `<q:source name="x">` on the wait, `payload.<field>` in the start event's
  `<q:alias>` did not resolve and the relay failed with
  `SUTRA.RUNTIME.RELAY.CORRELATION_NOT_FOUND`.
- A synchronous call chain over a stored instance no longer re-takes a channel admission slot
  the instance had given up, and an aborted chain no longer frees the slot of the instance that
  stays parked.
- **`GET /admin/instances/{id}` and `/admin/instances/by-alias/…` inspect an instance whose
  `sensitive` variable is encrypted at rest** (`SUTRA_CRYPTO_MASTER_KEY` set). They answered
  `500 "snapshot decode failed"`; they now decrypt with the engine's key and redact the value as
  for any other instance.
- **Tenant-wide subject erasure covers every live deployment of the tenant**, including those
  from a watched deployments directory; it scanned only the deployment archive table, which a
  watched directory leaves empty.
- `sutra lint` no longer reports as inert (`SUTRA.CONFIG.CHANNEL.INERT`) a channel whose messages
  only resume a waiting instance, or one used by another channel's `session-end: on-message`.

### Security

- **The Gemini API key is never sent in a URL.** The Live API documents the key only as a
  `?key=` query parameter on the WebSocket, so a live session mints a single-use ephemeral token
  (`POST /v1beta/auth_tokens` with the key in the `x-goog-api-key` header) and opens the
  constrained Live endpoint with `Authorization: Token <token>`. `sutra_llm_spi::redact_url`
  blanks query values and user-info wherever the shared HTTP client or the OpenAI Realtime
  connect prints a URL in a failure.

## [0.5.1] — 2026-10-24

A **patch** release, and the first complete release of the 0.5 line. The `v0.5.0` release run
stopped at the engine-image scan, after `sutra-feel` and `sutra-dmn` 0.5.0 had already reached
crates.io (a published version is immutable) and before any image tag, CLI archive or GitHub
release was published. 0.5.1 is the `v0.5.0` tree plus the one change below; the [0.5.0] entry
describes the release itself.

### Security

- DLA-4854-1 (tzdata 2026b → 2026e in the distroless base) accepted, time-boxed to 2026-11-09:
  a timezone-data refresh, not an exploitable path; the newest `cc-debian12` digest still ships
  2026b. This is the finding that stopped the 0.5.0 release run.

## [0.5.0] — 2026-10-24

A **minor** release: a process can call a language model, synchronously or asynchronously, and
stream the answer to its caller. Model calls are ordinary channel calls, so they get `<q:timeout>`,
`<q:retry>`, boundary events and correlation with no new BPMN element. One additive `q:` attribute
(`q:stream`).

### Added

- **Sync and async outbound calls, chosen by the outbound channel's declared `ack-mode`.**
  `on-complete` = **sync**: the call is made inline, its response is merged into the variables and the
  flow continues — no park, no outbox row, no database write for the hop. Parallel branches' sync
  calls are in flight together; responses are applied one at a time. Works on a start, on a relayed
  turn, on a timer-driven pass and on a scheduled start. `on-persist` (the outbound default) =
  **async**: outbox, durable park, the callback arrives on a declared inbound channel and resumes by
  correlation. Only an explicitly declared `ack-mode` counts on an outbound channel, so no existing
  channel changes behaviour.
- **`InlineCaller`** SPI (`sutra-channels`, registered through `sutra-transport-spi`'s
  `InlineCallerFactory`), implemented by the `llm` transport and by the `http` transport (sync REST).
  A sync channel on a transport without one fails at load (`SUTRA.CHANNEL.SYNC_CALLER_MISSING`).
- **The `llm` transport** (`sutra-transport-llm`): ordered model candidates with fallback on
  rate-limit / outage / timeout, `require` capability filtering, `system`, `max-output-tokens`,
  `temperature`, `timeout-seconds`, `concurrency`. Sync channels need no reply channel; async ones
  deliver to `reply-channel` with the request echoed so `<q:alias>` can correlate on it.
- **Provider-native async jobs** (`llm.mode: job`): submit and return at once; completion by
  polling or by **signed webhooks** (served under `/llm/…`); a durable, row-claimed `llm_job` table.
- **Streaming to the caller**: an inbound HTTP channel declaring `reply-stream: sse` streams a
  `q:stream="true"` model call as `event: chunk` frames, then `event: reply` (or `event: error`, code
  only); `event: reset` if a fallback candidate takes over mid-stream. Chunks are never logged.
- **`q:stream`** attribute on `<bpmn:serviceTask>` (additive to the frozen `q:` namespace).
- **A provider SPI** (`sutra-llm-spi`) — neutral request/response/failure types, optional
  streaming, job and callback methods, a shared JSON/SSE HTTP client — held to the domain-neutrality
  gate. **Providers:** `openai`, `anthropic`, `aws-bedrock` (Converse API, Bedrock API-key auth),
  and through the Chat Completions adapter `google-gemini`, `mistral`, `deepseek`, `xai`, `kimi`,
  `meta-llama`. Jobs: `openai` (background responses + webhooks), `anthropic` (Message Batches,
  polled). Streaming: all except `aws-bedrock`. `sutra-dist` features `llm-openai`,
  `llm-anthropic`, `llm-bedrock`, all in the default build.
- **A relayed turn on an `on-complete` HTTP channel answers with that turn's reply**, so a
  multi-turn conversation over HTTP gets each answer on its own request.
- **`ReplySinkFactory`** hook in `sutra-transport-spi` for a sink that answers by re-entering the
  engine; bare `<scheme>://<channel>` binds are qualified for it as for `local://`.
- **Crash recovery for in-memory chains**: an `inflight_sync_chain` marker and a sweep release a
  crashed chain's inbox-dedup rows and admission slot (`sutra.instance.inflight-chain-max-age`,
  default PT15M). A failed chain releases its dedup row at once, so a client retry re-runs.
- `sutra-docgen` documents `llm:` channels (secret references shown only by scheme).
- Example packages `examples/ai-summarize` (sync, streamed and async summaries; variants
  `stub-openai`, `stub-anthropic`, `openai`, `anthropic`, `gemini`) and `examples/ai-advanced`
  (cross-provider fallback, JSON mode, a tool call, OpenAI background jobs polled and
  webhook-completed, an Anthropic Message Batch; variants `stub`, `live`). Flows are kept once under
  `shared/` and each provider is one `channels.yaml` under `variants/`, composed with
  `sutra package <variant> --overlay <shared>`. A shared stub model server speaks the OpenAI and
  Anthropic wire formats, and `examples/ai-advanced/live-check.sh` runs both examples against the
  real APIs with your keys.
- Tier-2 tests (`sutra-conformance`, `tc_ai_examples`) run both examples end to end without keys:
  the stub variants, composed through the overlay path, on a real engine and PostgreSQL against the
  stub — sync, SSE-streamed and async calls over both the OpenAI and Anthropic wires, cross-provider
  fallback (Anthropic down, then up), JSON mode, a tool call, an OpenAI background job polled and
  one completed by a signed webhook, and an Anthropic Message Batch — checking replies, SSE frames,
  sink deliveries and the `instance_state` and `llm_job` rows. A tier-1 test lints every variant.

### Changed

- **A destination-less `<q:reply>` reached before a park now answers the request**, for a start
  and for a relayed turn; previously only `continue="true"` did, and a start that replied then
  parked returned `200` with an empty body.
- `<q:alias>` is no longer required on a channel-call task by the BPMN loader; the deploy-time lint
  requires it only when the target channel is async (same `ALIAS_REQUIRED` code).
- An instance inside an in-memory sync chain holds its `max-concurrent-instances` slot from the
  first call until the chain ends.
- **A structured request or send body is sent as JSON.** A channel-call `requestBody`, and a
  `<q:send>` / destination-bearing `<q:reply>` body, that is a FEEL context or list is now serialised as
  JSON instead of FEEL's canonical text (`{a=1}`), which no counterpart could parse. String bodies
  are unchanged.

### Known limitations

- Async held calls (`mode: call` on an `on-persist` channel) still hold the outbox's serial
  delivery for the call's duration; use `mode: job` or a sync channel to avoid it.
- A crash after a model answered but before the result was recorded can call the model again.
- No token budget or rate limiter beyond `concurrency`; no IAM request signing for Bedrock;
  broker-routed job callbacks and Bedrock/Gemini jobs are not implemented; broadcast fan-out keeps
  sync calls on the async path. The `llm_job` and in-flight-marker stores are PostgreSQL-only.
- A failed sync call without `<q:retry>` fails the instance rather than routing to a boundary.

### Fixed

- **Anthropic: a rejected `temperature` is retried once without it.** Newer Claude models reject
  sampling parameters with HTTP 400 ("`temperature` is deprecated for this model"); a channel's
  `temperature` is a preference, so the adapter drops it rather than failing the call.

### Verified against real providers

- `examples/ai-summarize` (sync, streamed, async) passed end to end against OpenAI
  (`gpt-4o-mini`), Anthropic (`claude-haiku-5-5`) and Google Gemini (`gemini-2.5-flash`) on
  2026-10-24. Against OpenAI also: candidate fallback (an unreachable first candidate, then
  OpenAI), JSON mode, tool calls, and a background job completed both by polling and by a signed
  webhook through a public tunnel; and an Anthropic Message Batches job (`mode: job`, polled).
- `live-check.sh` ran all 16 checks green against the real APIs: both examples on OpenAI,
  Anthropic and Gemini; cross-provider fallback (Anthropic answering, then Anthropic unavailable and
  OpenAI answering); JSON mode on OpenAI; a tool call on Anthropic; the OpenAI background job,
  polled and webhook-completed; an Anthropic Message Batch. Not run live: JSON mode on Anthropic
  (covered in tier 2 against the stub).

## [0.4.0] — 2026-10-23

A **minor** release: BPMN standard convergence. Where BPMN 2.0 already spells something the
engine does, the engine now accepts the standard spelling and maps it onto existing behaviour.
Four of the five flow nodes it used to reject now load, and the rejected list is down to one —
`<event>`, which is `abstract="true"` in the BPMN 2.0 XSD and so cannot be implemented by anyone.

Purely additive: no element that loaded before loads differently, and nothing in the `q:` surface
changed (it is frozen; a change there would be semver-major). What is new is that conformant models
which previously failed to load now work, and that a model authored in a BPMN tool stops losing its
data declarations silently.

### Added

- `<task>` and `<implicitThrowEvent>` load (both concrete in the BPMN 2.0 XSD, so rejecting them
  was a conformance gap). `Node::ManualTask` gained `untyped` to carry the authored spelling to
  `sutra lint`, which warns on the untyped form — the loader has no warning channel of its own.
- `Node::ReceiveTask` — a wait-capable ACTIVITY, so timer boundaries attach.
- `Node::EventBasedGateway` — arms its targets rather than parking itself; first-wins retirement
  widens `resolved_waits_for`, so the losing arms resolve in the same transaction as the winner.
  The wait group is static model structure (the gateway's outgoing targets), so nothing has to
  survive the park: no snapshot field, no counter.
- Non-interrupting timer boundaries, and unbounded `<timeCycle>` on them, reusing
  `advance_cycle()` so the boundary and the schedule poller share one catch-up policy.
- BPMN data declarations (`<property>`, `<dataObject>`/`<dataObjectReference>`,
  `itemDefinition`) merge into `ProcessDefinition::declared_variables`;
  `shadowed_bpmn_variables` records a collision for lint.

### Fixed

- `bpmn-support.md`'s REJECTED table claimed to be "verbatim from the loader's reject arm" and
  nothing checked it — the existing tests pin the `Node` enum against the page, not the LOADER
  against it, so when two elements began loading the page went on calling them rejected while
  every gate stayed green. A test now loads a minimal process per listed element and requires the
  rejection, with the converse for the accepted spellings.

## [0.3.0] — 2026-10-23

**Minor, not patch**, because of the second item: it changes what an existing package returns to
its caller.

### Added

- **A start event can select on codec-reported message attributes** — `<q:source
  filterExpression>`, a FEEL predicate over attributes a codec reports per message, composing
  with the message-type tiers by conjunction. Codecs declare their vocabulary through
  `PayloadCodec::declared_attributes` (defaulted, so no codec is forced to change) and report
  per-message facts through `DecodeResult.attributes`. `sutra lint` refuses a predicate reading a
  key the bound codec can never emit, and refuses two subscribers it cannot prove disjoint.
- **A message a flow produces is validated before it leaves** — the codec's decode step is its
  validator, so the engine reads back what the flow produced. `<q:send codec>` / `<q:reply codec>`
  state the governing contract. What may be INFERRED is asymmetric: a send infers the codec of the
  channel it names, a reply infers nothing (a channel's codec is the contract its requests
  satisfy, and a reply is a different message).
- `sutra lint` classifies a template's own unrendered text against the governing codec and
  compares it to `template-manifest.yaml` (`outputMessageType`, `outputAttributes`).

### Changed

- **A render is no longer a synchronous reply unless `<q:reply>` is declared.** `responseBody` is
  the only slot the executor has for a render, so a terminal task rendering bytes for a
  `<q:send>` filled it without asking to answer anyone — and since an on-persist ack began
  carrying a flow's receipt, that made an asynchronous channel deliver the same message twice.
  A package whose caller depended on the implicit reply will see its response body change.
- Outbound validation is fail-closed by default on contract-bearing egress
  (`SUTRA.OUTBOUND.VALIDATION_REJECT`); schema-less egress is unaffected.

### Security

- `zip` 8 → 9 (a high-severity archive-extraction advisory the engine is exposed to, since it
  extracts `.sutra` archives), plus quinn-proto, rustls 0.23.46, rustls-webpki 0.103.16,
  webpki-roots/root-certs and ctutils 0.4.5 (RUSTSEC-2026-0385).

## [0.2.0-rc.4] - 2026-10-12

### Added — macOS CLI binaries, both architectures

`aarch64-apple-darwin` and `x86_64-apple-darwin` join the published targets, built natively on a
runner per architecture (the Apple SDK is not redistributable, so cross-building from Linux would
need osxcross and a self-supplied SDK). No source change was required: the CLI's only native-code
dependency is `ring`, and its platform-specific paths are `#[cfg(unix)]`, which macOS satisfies.

`scripts/install.sh` resolves `Darwin/arm64` and `Darwin/x86_64` to those targets, where it
previously refused macOS outright. The engine image is unchanged and remains Linux-only.

## [0.2.0-rc.3] - 2026-10-12

### Added — a package can be composed from layers (`--overlay`)

`sutra package <variant> --overlay <shared>` and `sutra lint <variant> --overlay <shared>` compose
the layers first and validate and seal the composed tree. Each `--overlay` is a BASE layer applied
in the order given; the package directory is applied last and wins, and a later overlay wins over
an earlier one. The archive is sealed under the package directory's own name and is
**byte-identical** to one sealed from a hand-merged directory of the same content, so the
`deploymentId` does not depend on how the tree was assembled.

Fail-closed: an overlay may not carry `package.yaml`, no layer may contain a symlink, and a
file-versus-directory clash between layers is an error. Composition only adds and replaces — a
layer cannot delete a file a lower layer provides. Every shadowed path is reported as
`SUTRA.DEPLOY.PACKAGE.OVERLAY_OVERRIDE`, naming the layer that won.

New in `sutra-loader`: `compose_overlays`, `assemble_dir_with_overlays`, `lint_dir_with_overlays`
and `ComposedPackage`. `sutra-testkit`'s `compose_variant` delegates to the same code, so the
conformance suites and the CLI compose a variant exactly one way.

### Added — a BKM can be invoked directly

`Drg::evaluate_bkm` evaluates a business knowledge model by name. A BKM that no decision
references was previously unreachable from outside the decision graph — exactly the case a
conformance harness has to exercise.

### Added — the security scanners are local gates

`make scan-deps` (Trivy over the source tree), `make scan-image` (Trivy over the engine image) and
`make codeql` (CodeQL for Rust) fail on any finding, unlike the scheduled workflows that only
report. Tiered by cost like the test tiers; CodeQL's scope is `scripts/codeql-config.yml`, which
excludes test code because it never ships.

### Changed — a `date` is accepted where a `date and time` is declared

FEEL's shape coercion refused the value; DMN 1.5 requires the implicit conversion (midnight, UTC).
A decision typed `date and time` now accepts a `date` input instead of failing the invocation.

### Changed — a secret reference's fields are named for what they are

In the GCP and Azure `envref` crates, `secret` and `secret_url` read as though they held secret
material; they hold a name and a URL, and they are `name` and `access_url` now. Positional
construction is unaffected; a named-field construction needs the new names.

### Changed — a scaffolded app's compose stack is scoped to that app

Every app from `sutra create app` resolved to the same compose project name, so
`docker compose down -v` in one app's deploy directory could tear down another app's stack and its
volumes.

### Fixed — DMN model imports and `functionItem` output types

A named import carries the imported model's input data under its alias, an import with an empty
name is merged unqualified, and a diamond import resolves once. A BKM whose `functionItem`
declares an `outputTypeRef` conforms its result to that type. DMN-TCK standing against the current
corpus: 3365 of 3385 assertions at compliance level 3 (99.4%), the 20 skipped ones being 14 cases
that need an external Java function and 6 with a nine-digit year.

### Fixed — the tier-3 Elasticsearch used percentage disk watermarks

A single node on a developer filesystem can sit above Elasticsearch's 85% low watermark with over
100 GB free; Elasticsearch then refuses to allocate shards, the cluster goes red, fluent-bit's
writes fail, and the k8s observability suite fails as "timed out waiting for all three OTLP
signals". The IT cluster sets absolute watermarks now (20 GB / 10 GB / 5 GB).

### Fixed — the fixture reaper reaps only fixtures

`make docker-clean` had host-wide prunes that would remove a developer's stopped compose stack and
its volumes. Removal now requires both a fixture-image match and the absence of a
`com.docker.compose.project` label; the host-wide prunes are behind an explicit `--deep`.

### Security

- **rustls 0.23.45** for RUSTSEC-2026-0285, with `rustls-webpki` 0.103.15.
- **Base-image CVEs re-triaged**, with reachability checked against the shipped binary's own
  tables (`readelf -d`, `nm -D --undefined-only`) rather than only against the distribution's
  "no fix" status. Every suppression is time-boxed.
- **Developer-tooling lockfiles** updated — `brace-expansion` 2.1.7, `js-yaml` 4.3.2,
  `source-map-js` 1.2.2, `vitest` 4.1.11 — clearing eight advisories.

## [0.2.0-rc.2] - 2026-09-06

Sectioned after the fact: the rc.2 cut wrote release notes but left this file's entries under
*Unreleased*. Everything below shipped in rc.2.

### Fixed — three defects the `call-log-load` example only exposed when it was actually run

All three sat behind the same blind spot: the example's end-to-end test booted the engine with no
datasource, so every valid upload stopped at the persistence check and nothing downstream of intake
ran. The codec half was well covered; the load half was structurally unreachable. A new tier-2
suite (`call_log_load_it`) now boots the same archive against a real PostgreSQL and asserts the
receipt, the transformed rows, and that a re-uploaded batch converges.

- **A `<bpmn:dataObject>` declared on a process was invisible inside its sub-processes**, so a data
  association referencing one from a nested scope silently resolved to the raw element id instead of
  the variable name. BPMN scopes a data object to its container *and everything nested in it*; the
  loader indexed each container in isolation. A store write inside a multi-instance loop therefore
  wrote `null` for every item — and reported it as `VALUE_NOT_A_RECORD` against a correctly
  resolved key, pointing at the transform rather than at the association that dropped the value.

- **`ack-mode: on-persist` discarded a respond-and-continue reply.** The ack mode settles *when* the
  caller is answered; it was also silently settling *what* with, throwing away a `<q:reply
  continue="true">` render that a process had produced deliberately before parking. An HTTP channel
  under `on-persist` now answers `202 Accepted` carrying that receipt, and a bare `202` only when
  the process replied nothing. This makes the two declarations composable, which is what a
  long-running intake needs: answer immediately, with a document, and load detached.

- **Every intake rejection that was the caller's fault answered `500`.** The status map keyed on the
  literal `REJECTED.` segment, which `SUTRA.INBOUND.VALIDATION_REJECT` does not carry — so a batch
  refused for malformed cells told the sender the engine had broken and the identical bytes were
  worth retrying. Caller faults are now `400`, with `409` for an alias conflict, `413` for an
  oversized payload, `429` for quota, and `503` for channel capacity. Anything unmapped keeps `500`:
  a wrong `4xx` is worse than an honest `5xx`.

### Changed — the generators moved under one `generate` verb (BREAKING)

`sutra docgen`, `sutra catalog` and `sutra schemagen` are replaced by

```
sutra generate docs           --input <folder>  [--output <dir>] [--check]
sutra generate catalog        --repo-root <dir> [--output <dir>] [--check]
sutra generate schema-handler <schemas> <out>   [--full] [--check]
```

**No aliases are kept** — the old spellings are gone, so any Makefile, pre-commit hook or
pipeline that invokes them must move. Every invoker in this repository already has.

The three are siblings in the way that matters to a caller: each recomputes output that is
derived rather than authored, and each offers the same `--check` drift gate. Grouping them also
draws the line against `sutra create`, which scaffolds files that become *yours* — a scaffold is
headed "edit freely — this file is yours" and needs `--force` to overwrite your edits, while a
generated page is headed "Do not edit above the MANUAL NOTES sentinel" and `--check` fails the
build if you edited it. Opposite guarantees, so they stay under different verbs.

`schema-handler` also drops its `generate` / `check` sub-verbs for the shared `--check` flag —
under the new parent they would have read `sutra generate schema-handler generate …`. The
`SUTRA.DOCGEN.*` / `SUTRA.CATALOG.*` / `SUTRA.SCHEMAGEN.*` diagnostic codes are unchanged: they
are an output contract, not a command name.

### Added — BPMN diagrams in the generated catalog

`sutra generate docs` now opens each BPMN page with a diagram in BPMN notation, auto-laid-out
from the process graph (authored BPMN carries no `<bpmndi:BPMNDiagram>`, and needs none). The SVG
is embedded scaled to the column and linked to a full-size copy written beside the page.

### Added — a schema codec can bind any non-opaque built-in format (csv included)

The `format × schema` composition the SPI already carried (`MessageFormat` + `MessageSchema` →
`SchemaBoundCodec`) is now reachable from a `codec-manifest.yaml`. Previously the two builders
were hardcoded — an XSD codec accepted `xml`/`json`/`yaml` and a JSON-schema codec was pinned to
`JsonNodeFormat` — so a CSV upload could only be a bare format, i.e. a bag of untyped strings with
nothing asserted. Design: ``.

- **`formats:` widens.** `schemaKind: xsd` accepts `xml`/`json`/`yaml`/**`csv`**/**`fixed-width`**;
  `schemaKind: json-schema` accepts `json`/`yaml`/**`csv`**/**`fixed-width`** — deliberately not `xml`, which belongs to XSD
  under the standing two-kinds ruling. An `Opaque`-shaped format (`raw-text`, `raw-bytes`) is
  refused with a message saying why: there is no map under raw bytes for a schema to type.
- **A tabular body is a BATCH, validated row-wise.** Each row is checked as one instance of the
  declared root, in a single decode before any process runs, and each violation carries a
  row-indexed path (`value[3].durationSec`). An unparseable *file* is `FATAL`; any row's violation
  is `SOFT_ERRORS`, so the payload still projects and `<q:onValidation>` decides the posture. The
  batch projects under `value`, matching the JSON-schema path.
- **Format layout is manifest config, not schema.** An optional `csv:` block carries `delimiter` /
  `header`; both default, so a header-bearing comma file needs no block. This is the home the
  deleted fixed-width codec lacked.
- **New:** `PayloadCodecFormat` (any `PayloadCodec` as a `MessageFormat`, so a format added later
  is bindable without a new impl), `JsonSchemaCodec::with_formats` (content-type negotiation
  across several parsers), `StructuralCodec::compile_with_layout`.
- **Moved:** `content_type::accepts` from `sutra-channels` to `sutra-codec-spi` (re-exported), so
  the codec layer negotiates by content-type the same way a channel does.

### Fixed — the engine ignored `codec-manifest.yaml` entirely

The assembly hardcoded `["xml","json","yaml"]` and never opened the manifest, so a
`formats: [csv]` (or `[fixed-width]`) codec was inert at RUNTIME: the package sealed cleanly,
lint passed, the codec unit tests passed — and a running engine then refused every upload as an
unsupported content-type. `schema_codec_loader::compile_module_codec` is now the single entry
point both `sutra lint` and the engine assembly build through, so what a package declares is what
a deployment honours. Guarded end to end by `call_log_csv_e2e`, which boots a real engine on the
committed example archive and posts both samples.

Consequences:

- **A manifest fault is a package-time ERROR** (`SUTRA.CONFIG.CODEC_MANIFEST.REJECTED`): an
  unknown format, a tabular format declared without its layout block, or a fixed-width layout
  whose columns disagree with the bound type. Lint had no other owner for these — its codec passes
  read the XSDs and never opened the manifest.
- **A layout fault is distinguished from an unsupported-XSD fault** (`LayoutCompileError`), so the
  "serve a shape-only codec" fallback that legitimately covers the latter cannot swallow the
  former.

### Changed — a codec may declare BOTH tabular formats

`formats: [csv, fixed-width]` is supported: their content types are disjoint (`text/csv` /
`application/csv` against `text/plain` / `application/x-fixed-width`), so an inbound body selects
its parser unambiguously and one schema serves a CSV feed and a fixed-width feed over the same
channel. Declaration order decides only the no-content-type fallback. (An earlier cut refused
this on the incorrect premise that both were indistinguishable plain text.)

### Added — `fixed-width` is reinstated, schema-bound

The format deleted in the `sutra-formats` carve-out is back, with the manifest layout block it
lacked — the stated reason for its removal was "no xsd/json way to express its column layout".

```yaml
schemaKind: xsd
formats: [fixed-width]
fixed-width:
  fields: [{name: recordId, width: 12}, {name: msisdn, width: 16}]
```

It registers **no** `BuiltinFormat` and so cannot be bound bare on a channel: without the widths a
line is an undifferentiated string. Declaring the format without the block is a manifest error.
`encode` is implemented (left-aligned, space-padded); an overlong value is an error rather than a
truncation, because truncating a fixed-width field shifts every column after it.

**The layout is verified against the schema at package time** — the one check csv cannot have,
since a fixed-width record's columns are its only field names. A column the bound type does not
declare, or a required element with no column, fails to compile.

### Fixed — an empty tabular cell is absence, not an empty value

A tabular row has a cell for every column whether or not it carries a value. An empty cell for an
element the type declares `minOccurs="0"` now reads as ABSENT; previously it emitted `<x></x>` and
failed the element's own facets, which made optional elements unusable with any tabular format. An
empty cell for a REQUIRED element is untouched and still reported.

Found by decoding the `call-log-load` example's own sample against its own schema — the package
lints clean, because lint never decodes anything. That round-trip is now a test.

### Fixed — a batch issue path no longer leaks a synthesised-XML offset

The XSD validator reports a position (`line 1:362`) into the one-line fragment the batch decoder
synthesises for a row. That offset is meaningless to whoever sent the file, so it is dropped rather
than appended: the path is `value[3]`, and the message already names the element.

### Added — `csv` encodes

`CsvCodec::encode` is implemented (rows → RFC 4180 bytes), so a csv channel can answer in csv and
an error can come back as a table. Column order is alphabetical: a decoded row is a `BTreeMap`, so
the source header's order is already gone — `decode(encode(rows)) == rows` holds, while
`encode(decode(bytes))` returns the same table with columns sorted.

### Changed — validation fails CLOSED when the flow declares no posture

An intake carrying a validation **contract** — a schema-backed codec, or a declared
`<q:validators>` chain — that declares no `<q:onValidation>` now **refuses** a failing payload
instead of passing it to the flow. Previously `apply_decoded` returned `Proceed` whenever no
policy was declared, whatever the issues were; with no `DecodeOutcome` check anywhere in the
dispatch path, that included a `FATAL` decode starting a process with a null payload.

The default is `reject`, not `error`: `error` raises a BPMN error into a process that by
definition declared no handler for it, reporting "uncaught BPMN error" instead of naming the
offending field.

**Migration:** declare `<q:onValidation mode="route"/>` to keep the previous pass-through, or
`mode="reject"` to state the new behaviour. `sutra lint` emits
`SUTRA.CONFIG.VALIDATION.POSTURE_UNDECLARED` (WARNING) on every affected intake, naming both.
**Schema-less ingress is unaffected**: a bare format has no contract to fail, and the format layer
is fail-open by construction.

### Changed — the RFC 7807 problem document is rendered in the caller's format

The problem *model* is unchanged and remains the contract. Its *serialisation* now follows the
inbound content-type: `application/problem+json` (default and fallback), `application/problem+xml`,
`application/problem+yaml`, and `text/csv` — where a batch's per-cell violations come back as a
table the sender can diff against the file they posted, instead of JSON they must re-parse to find
row 4,217.

### Fixed — multi-instance loop variables are visible to the linter

`sutra-loader`'s `variable_writers` did not enumerate `Node::MultiInstance`'s
`<bpmn:inputDataItem>` or `loopCounter`, so declaring the loop item variable — which is
*mandatory*, since an undeclared root fails the template-input check — produced a false
`SUTRA.CONFIG.VARIABLE.NEVER_INITIALIZED`. The two names now live in `sutra-bpmn`
(`DEFAULT_LOOP_ITEM_VARIABLE`, `LOOP_COUNTER_VARIABLE`) and are read by both the executor that
binds them and the linter that checks them, so they cannot drift. A cardinality-only loop binds no
item variable, so the warning still fires there.

### Added — the `call-log-load` example

A third public example: a CSV batch of call detail records, validated whole against an inbound
XSD by the codec, transformed record by record by a Handlebars script task, and written to a
projected data store whose columns are a second XSD's type. One channel, one process, two schemas.
Covered by the examples packaging gate.

### Changed — the workspace ships no message-standard codec

Every business codec left this workspace for a proprietary repository that composes it as a
submodule: the message-standard codecs, their schema corpora, the financial validators and the
domain redactors. **`builtin_codecs()` is now empty in `sutra-dist`** — the built-in set is the
six schema-less formats (`json`, `xml`, `yaml`, `csv`, `raw-text`, `raw-bytes`), and
`sutra-dist`'s bundle test asserts that emptiness as the link-time half of the neutrality
boundary. Nothing in the SPI changed; that is the point of it.

A deployment package still gets a typed contract with zero installation by bringing its own
XSD (`schemas/<codec>/`, referenced as `urn:<path>`), which is what both remaining examples
(money-transfer, approval-hold) do. A distribution that needs a message standard adds a Cargo
dependency and one `use <crate> as _;` line to its own composition root.

Consequences for this workspace:

- `make test-generated` is **removed**, and every `--exclude` flag for the generated binding
  crate is gone: `make test` is `cargo test --workspace` and `make lint` is
  `cargo clippy --workspace --all-targets -- -D warnings`. No crate is carved out of the
  routine tiers any more.
- `sutra-schema-gen` (shipped as `sutra schemagen generate|check`) stays — it is a neutral
  tool over arbitrary corpus and output paths, and its golden gate now compares against a
  vendored emission under `crates/sutra-schema-gen/tests/data/`.
- `sutra-xsd` stays and is test-self-contained: nine schema-corpus fixtures are vendored
  under `crates/sutra-xsd/tests/data/schemas/` (with provenance), and the full-corpus compile
  sweep moved to the repository that owns the corpus.
- Tier-3 is `k8s_money_transfer` (deploy smoke) + `k8s_observability` (OTLP signals), both
  driving the money-transfer package.

## [0.2.0-rc.1] - 2026-07-13

First release candidate of the Rust-native engine. The workspace is a from-scratch
rewrite that reproduces the reference baseline's behaviour, proven against the same example
integration suites (money-transfer, approval-hold, and two now-retired message-standard
examples) on tier-2 (Testcontainers) and tier-3 (k8s) at each phase gate.

### Added

- **Kernel crates** — `sutra-feel` (FEEL subset lexer/parser/evaluator, DECIMAL64
  arithmetic mirrored from the reference baseline, determinism guard + denylist), `sutra-dmn`
  (decision tables, COLLECT hit policy, per-rule codes), `sutra-bpmn` (token executor:
  start/service/call-activity/exclusive+parallel+inclusive gateways/error+compensation/
  multi-instance), `sutra-templates` (Handlebars, byte-parity with the reference
  baseline's rendered output, strict `helperMissing`), `sutra-executor` (the step engine).
- **Persistence** — `sutra-persistence`: `sqlx` PostgreSQL stores (7 store families),
  snapshot v2 golden-locked against the reference bytes, the strict transactional step primitive with
  crash-injection proofs, and RLS via the `sutra.deployment_id` GUC. Dialect stores for
  MySQL/MariaDB/MSSQL (SKIP LOCKED / READPAST, unique-live strategies, per-dialect
  strict-step crash proofs). Vendored shipped migrations sharing `sutra_schema_history`
  (ledger-interoperable with the reference baseline's `sutra-migrate`).
- **Channels & codecs** — `sutra-channels` + `sutra-codecs`: axum HTTP intake, `q:reply`
  outbound, `X-Api-Key` intake auth; RabbitMQ (`lapin`, AMQP 0.9.1) and Kafka (`rdkafka`,
  PLAINTEXT) sources/sinks with leader-gated supervisors and ack→settle mapping; codecs
  for the message-standard formats (protocol-specific parsers/validators, later split to a
  separate repository), plus builtin csv / fixed-width / raw / xml / json / yaml
  (XXE-hardened).
- **Loader & packaging** — `sutra-loader`: deterministic `.sutra` archive writer +
  verifying (sealed) reader, manifest-hash `deploymentId` (`dep-<24hex>`), fail-closed
  lint with 16 `SUTRA.DEPLOY.*` codes, archive-mode activation with a two-phase flip and a
  deployments-dir watcher (DRAINING→retire), authoring-input package directories.
- **Datastore** — `sutra-datastore`: env-ref connection resolution (`env:` / `secret:`),
  revision compare-and-set.
- **Engine** — `sutra-engine`: canonical `SUTRA_*` configuration, `/sutra/health/ready`, structured
  JSON logs, OTLP telemetry (traces/metrics/logs over gRPC, fail-open), the outbox
  dispatcher with exact backoff arithmetic and poison-arming, per-broker CloudEvents
  binding prefixes, graceful SIGTERM drain.
- **CLI** — `sutra`: `migrate` / `status` / `verify` (checksummed migration ledger),
  `deploy` / `undeploy` on kube-rs (Secret-FIRST ordering, `--gc-secrets`, 1MiB ConfigMap
  ceiling), `deployments list [--label]`, `create app` / `deployment` / `bpmn` (fully
  declarative scaffold — no application code), `coverage init` / `check`, `describe`,
  `dispatch-graph`, `compat-baseline`,
  `explain`, `audit-replay`, `simulate --dry-run`.
- **Schema generator** — `sutra-schema-gen`: document-order XSD→Rust generator (116
  schemas byte-identical, zero binding-file config), producing the generated
  binding crate; a `check` CLI gate proves drift cheaply (no `rustc`).
- **XSD validator** — `sutra-xsd`: Tier-1 subset validator + shape emission (0 divergences
  over 206 differential cases against an independent reference validator).
- **Catalog generator** — `sutra-catalog-gen`: `syn`-parsed `rust/**`
  catalog pages (bidirectional Relationships, deterministic `--check`).
- **Test harness** — `sutra-testkit`: Testcontainers engine + CLI drivers, container
  reaper.
- **Deployment** — k8s shared-scenario OpenTofu (one engine + estate `Secret` at mode
  `0400` + CLI-owned ConfigMap + one Ingress), with a live hot-deploy replace-in-place
  path.

### Changed

- **Namespace root** is `sutra` — every carried-forward `trade.startr.` name removed; the
  Rust tree has zero remaining occurrences (test-enforced ban).
- **Wire vocabulary** — CloudEvents `sutra.channel.reply`; carriers `sutra-outbox-key`
  / `sutra-reply-to`; datasource `type: sql` with `sql.*` properties; `q:audit`
  `sink="sql"`; `auditRetentionDays`; templates are Handlebars (`.hbs`).
- **Configuration** — the engine, testkit, and deploy tooling read canonical `SUTRA_*`
  configuration only; no other environment prefix is consulted.
- **Identity** — `deploymentId` rekeyed to `dep-<24hex>` derived at the authoring boundary;
  snapshot v2 is `sutra.*`-native; RLS moved to the `sutra.deployment_id` GUC.

### Security

- **Secret handling** — the `secret:` env-ref scheme resolves through tmpfs `Secret` mounts
  with flip-abort parity; a vocabulary-agnostic `SUTRA.DEPLOY.CREDENTIALS.LITERAL` lint
  rejects inline credentials; `sutra deploy` writes the estate `Secret` FIRST (mocked-API
  ordering test) at mode `0400`, honours the 1MiB ConfigMap ceiling, and supports
  `--gc-secrets`.
- **Fail-closed posture** — the XSLT-subset transform engine and the sealed archive reader
  both fail closed; boot refuses an RLS-bypassing database role.
- A full STRIDE pass over the Rust surface backs this posture; the supply-chain gate
  (`cargo-audit` + `cargo-deny`) is `make audit` with `rust/deny.toml`.

### Notes

- The generated binding crate (707k lines) is excluded from routine `make test` /
  `make lint`; its own gates run via `make test-generated` only after a regeneration.

[Unreleased]: https://github.com/startr-trade/sutra/compare/v0.4.0...HEAD
[0.4.0]: https://github.com/startr-trade/sutra/releases/tag/v0.4.0
[0.3.0]: https://github.com/startr-trade/sutra/releases/tag/v0.3.0
[0.2.0-rc.4]: https://github.com/startr-trade/sutra/releases/tag/v0.2.0-rc.4
[0.2.0-rc.3]: https://github.com/startr-trade/sutra/releases/tag/v0.2.0-rc.3
[0.2.0-rc.2]: https://github.com/startr-trade/sutra/releases/tag/v0.2.0-rc.2
[0.2.0-rc.1]: https://github.com/startr-trade/sutra/releases/tag/v0.2.0-rc.1
