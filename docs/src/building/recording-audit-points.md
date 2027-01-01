# Recording audit points

This walkthrough declares audit in a process, checks it with the linter, runs one instance, and
reads what was recorded from the JSONL files. Audit goes to the file store, so it needs no database
beyond the engine's own.

## Before you start

You need the `approval-hold` example deployed on an engine with a database, as in its README.
Its `approval-hold` process already carries `<q:audit/>`. Start the engine with two more
settings: the directory the audit files go to, and a spool on a directory the engine can write:

```bash
SUTRA_AUDIT_JSONL_DIR=/var/lib/sutra/audit
SUTRA_AUDIT_SPOOL_DIR=/var/lib/sutra/audit-spool
```

The spool takes the records that do not travel with a step's own database transaction (see
[How records reach a store](#how-records-reach-a-store)). Put both directories on persistent storage
in anything but a trial.

## 1. Declare audit

In the process's `extensionElements`:

```xml
<bpmn:process id="approval-hold" isExecutable="true">
  <bpmn:extensionElements>
    <q:audit/>
  </bpmn:extensionElements>
```

The tag is the only switch: a process without it is not audited, whatever the engine is
configured with. A bare tag is `events="points" capture="metadata"`. Write `events="all"` to
record every element.

## 2. Lint

```bash
sutra lint examples/approval-hold/deployments-src/default--approval--1.0.0 --audit
```

For each process the report shows that audit is declared, the effective `events` and `capture`,
and for every element whether it is audited and the rule that decided it. Remove the tag and run it
again: the process is reported as `SUTRA.LINT.AUDIT.NOT_DECLARED`. Then
`sutra lint <dir> --fix audit --dry-run` prints the diff that would add it back, and without
`--dry-run` applies it.

## 3. Run an instance

Start one instance and resume it with a decision, as in the example's README:

```bash
curl -sS -X POST localhost:8080/channels/approval-request \
  -H 'Content-Type: application/json' -H 'X-Api-Key: approval-demo-key' \
  -d '{"ApprovalRequest":{"E2EId":"E2E-1","Amount":"1500.00"}}'
curl -sS -X POST localhost:8080/channels/approval-decision \
  -H 'Content-Type: application/json' -H 'X-Api-Key: approval-demo-key' \
  -d '{"ApprovalDecision":{"E2EId":"E2E-1","Decision":"APPROVE"}}'
```

Both answer `200`. Take the instance id from the first line of the audit files (next step).

## 4. Read the audit files

The files are private to the engine's user (mode `0600`): read them as that user, or copy them
out through a container that runs as it (the image's user is `10001`).

```bash
ls /var/lib/sutra/audit
# audit-<spoolId>-<time>.jsonl
jq -c 'select(.instanceId=="<INSTANCE_ID>") | [.at,.eventType,.nodeId]' /var/lib/sutra/audit/*.jsonl
```

Each line is one event. Retrace the instance in order, from the same files:

```bash
sutra audit-replay <INSTANCE_ID> --from-jsonl /var/lib/sutra/audit
```

Only steps that committed reach the files. A step whose commit failed, or whose engine stopped
before committing, is dropped, and its re-run is recorded instead. Each line carries the pass that
wrote it (`attemptId`, `attemptBase`, `attemptAt`).

In rare cases the engine cannot learn whether a step committed, for example after its database was
restored. Such a record is kept and marked `undecided` with the reason. Where the reason rules out
a changed database (`query-failed`, `status-gone`, `no-database`), a later pass from the same point
replaces it. Two decided passes from one point, as after a restore, are both kept: the attempt tells
them apart. `audit-replay` applies the rule; with `jq`:

```bash
jq -s --arg id <INSTANCE_ID> '
  map(select(.instanceId == $id))
  | group_by([.deploymentId, .attemptBase])
  | map((max_by([.attemptAt, .attemptId]).attemptId) as $last
      | map(select(.attemptId == $last
          or (.undecided | IN("query-failed", "status-gone", "no-database") | not))))
  | flatten | sort_by(.at)' /var/lib/sutra/audit/*.jsonl
```

The SQL audit store applies the same rule as it loads the rows. `audit-replay` and the SQL store also
drop an undecided cancel that a later decided pass has overtaken.

## 5. See what the spool does

While the engine runs, `sutra.audit.spool.healthy` is 1 and `sutra.audit.spool.unshipped_bytes`
falls back to 0 after each batch.

Now stop the engine and start it again with the spool on a directory it cannot write:

```bash
mkdir -p /tmp/ro-spool && chmod 555 /tmp/ro-spool
SUTRA_AUDIT_SPOOL_DIR=/tmp/ro-spool  # with the settings above
```

The engine refuses to start and names the spool directory: with an audit store configured it
never runs unaudited. Point the spool back at its own directory and it starts again. A spool that
stops syncing while the engine runs (a full or failing disk), or that holds more than
`sutra.audit.spool.max-bytes` unshipped, takes readiness DOWN. Passes that need the spool do not
start until it recovers: HTTP answers `503` `SUTRA.AUDIT.SPOOL.SYNC_FAILED`, brokers get the
delivery back and timers wait, so audit is never lost and work resumes by itself.

A damaged line in a spool file costs that one record. It is counted in `sutra.audit.spool.corrupt` and
logged once as `SUTRA.AUDIT.SPOOL.CORRUPT` (ERROR), with the file and the line; the records before and
after it reach every store, and the engine starts. The file stays in the spool until every store has
passed it. `quarantine/` in the spool directory holds a copy, for you to look at; nothing deletes the
copy. A line met in the file that is still being written is logged, and not copied.

To move audit to a database instead, set `SUTRA_AUDIT_SQL_URL` to a database of its own and run
`sutra migrate --audit-url <URL>`; see [Upgrading to 0.9](../operating/upgrading-0-9.md#4-audit-never-lives-in-the-engines-database).

## How records reach a store

From 0.9.4 a step of an engine with a database writes its audit records into that database, in the
table `audit_hand_over`, with its own transaction. A shipper for each store reads the rows in order,
gives them to the store and deletes them. This is the **hand-over**. Instance state and audit become
durable with one sync, so a step no longer waits for the spool's disk.

What it guarantees:

- **A record is there exactly if its step committed.** Nothing has to be decided after a crash.
- **No step waits for a store.** While a store is away its records wait.
- **The records of an engine that is gone are shipped** by another replica, or by the next engine
  that starts on the database.
- A record can be given to a store twice after a crash. The SQL and file stores drop the repeat. The
  OpenTelemetry store has it twice, under one `sutra.audit.spool_ref`.
- No record is kept in the engine's database: a row normally lives for one shipping round. The
  audit history is read from the store, as before.

**The spool is still used**, as in 0.9.3, for:

| Record | Why |
|---|---|
| Transport events, erasures, migrations, engine events | They belong to no step |
| A pass that writes nothing to the database | It has no transaction |
| Every pass of a synchronous call chain begun by a start | The chain's record of an interruption is settled there |
| A pass with a record made while [redaction is off](#turning-redaction-off-for-a-while) | Clear values never enter the engine's database |
| A pass with more than 4 MiB of records | Large texts stay out of the operational database |
| Every pass while the hand-over is closed | See below |

So keep the spool's volume.

**When the hand-over closes.** For each store it is closed at the start, when the waiting records
reach `sutra.audit.hand-over.max-bytes` (1 GiB by default), and when a step's insert is refused. New
passes then take the spool, and steps go on. It opens by itself when the older rows have been
shipped and the spool has nearly drained. An engine without a datasource uses the spool only.

| Log code | Meaning |
|---|---|
| `SUTRA.AUDIT.HAND_OVER.UNAVAILABLE` (WARN) | Passes take the spool, with the reason: a missing grant by name, or the refused insert |
| `SUTRA.AUDIT.HAND_OVER.FULL` (WARN) | The waiting records reached the bound: a store is away or slow |
| `SUTRA.AUDIT.HAND_OVER.RESUMED` (INFO) | Passes hand over again |
| `SUTRA.AUDIT.HAND_OVER.NO_STORE` (WARN) | Rows wait for a store this engine does not have. They are shipped when it is configured again |
| `SUTRA.AUDIT.HAND_OVER.UNREADABLE` (ERROR) | A waiting row cannot be read and is left where it is |

Watch, by `sink`: `sutra.audit.hand_over.rows`, `sutra.audit.hand_over.bytes`,
`sutra.audit.hand_over.oldest_seconds`, and `sutra.audit.hand_over.open`, which is 1 while passes
hand over.

**Rights.** The role that owns the engine's tables needs nothing more. Another role needs
`SELECT, INSERT, DELETE` on `audit_hand_over` and `SELECT, INSERT, UPDATE` on
`audit_hand_over_state`. It does not need `BYPASSRLS`: the migration `V1602` adds the policy that lets
the shipper read the rows of every deployment. Without these rights, or without `V1602`, the engine
works over the spool. Rights given later count within a minute, without a restart.

**Engines that share an engine database need the same audit stores**, as replicas do. A waiting row
names its store and no engine, so whichever engine has that store ships it.

**Where the records are meanwhile.** The engine's database, its write-ahead log and its backups hold
the masked records of its last steps. With several replicas and the file store, a step's lines can
be in the files of another replica than the one that ran it: read the files of all together.

To turn it off, set `sutra.audit.hand-over.enabled=false`. Rows that wait are still shipped.

## Named audit points

A node can declare a **point**: a name, a key and a few fields (see
[`q:audit`](q-namespace.md#named-audit-points)). The records are made for an **observer** that stands
outside the engine: a test runner, a dashboard, an auditor. A flow never reads the audit trail, and
the engine offers no call that would let it. The observer follows the store that is configured.

[`examples/audit-points`](https://github.com/startr-trade/sutra/tree/main/examples/audit-points) runs one process with five points
against each store in turn.

### What a record promises

| Property | In every store |
|---|---|
| Form | The same record: a line of the file store, the body of the exported log record, the columns of the SQL view `audit_point`. |
| `spoolRef` | The record's reference. One record has one, whatever the store, and the same reference twice is the same record: drop it. It is opaque: compare it as a whole and read nothing out of it. Records that were handed over and records of the spool have references of a different make. |
| `key` | Names the fact. A delivery that is processed again records its point again, with a new `spoolRef`: the later record of a key replaces the earlier. |
| Order | The records of one source arrive in the order they were shipped, except that the records of a step whose outcome was in doubt come after its decision. The sources are each replica's spool and the engine database's hand-over. Between sources there is no order but `at`, and `seq` within an instance. |
| Late arrival | Any time after the step's commit: a moment normally, hours after an outage. Absence proves nothing until the position says so. |
| `undecided` | The engine could not learn whether the step committed. An observer shows the record with that mark. |
| Steps that did not commit | Are in no store. |

### The three stores

| | Files | SQL | Observability environment |
|---|---|---|---|
| How records reach an observer | It reads the files of `sutra.audit.jsonl.dir`, read-only, whole lines only, and keeps an offset for each file. | It reads the view `audit_point` by `id`, with the bound below. | The collector sends a second copy to the observer (OTLP over HTTP), or a person queries the environment. |
| Order | Of the file; files of a spool by name. | By `id`, for each source. | Of arrival, with one sender and a queue that keeps order. |
| Repeats | None from the store; the observer's own after its crash. | None: `spool_ref` is unique for each record. | Possible, because an export cannot be idempotent. Drop them by `spoolRef`. |
| After a settled position | Read the ends of the files once more. | Read the view once more. | Wait until every record that `lastRefs` names has arrived. |
| The engine crashes | What was handed over is shipped by another replica or after the restart, what is in its spool after the restart. | Same. | Same; the last batch can come twice. |
| The observer crashes | It goes on at its offsets. | It goes on at its `id`. | The collector's queue on disk holds what it has not confirmed. |
| Can be lost | A file that retention removed before it was read. | A row that retention removed before it was read. | What a collector accepted and then lost with its disk. The engine cannot see that; the collector's counters can. |

**Reading the view by `id`.** Ids are given out before the rows that carry them commit, so a reader
that only remembers the highest `id` it saw can pass over a row that commits later. Read in this
way:

1. Take `h`, the highest `id`, and `x = pg_snapshot_xmax(pg_current_snapshot())` in one statement.
2. Read the rows up to `h`, and move the cursor to `h`, only when a later statement finds
   `pg_snapshot_xmin(pg_current_snapshot()) >= x`: every transaction that could hold a lower id has
   then ended.

A long write transaction elsewhere on that database server delays the reader and makes it miss
nothing.

### The position

`GET /admin/audit/position`, behind the admin gate, says how far the audit records have come into each store:

```json
{"spoolId":"8cbf74f3-…","durable":48211,"settled":true,
 "stores":[{"store":"otel","shipped":48211,"last":48209,
            "lastRefs":["8cbf74f3-…:48209","5d0e…:7"]}],
 "handOver":[{"store":"otel","source":"c41f…","waiting":0,"last":"5d0e…:7"}]}
```

| Member | Meaning |
|---|---|
| `durable` | The highest number the spool has synced. With `settle` the spool is asked for a sync first, so every record appended before the request is at or below it. |
| `shipped` | Every record up to it whose outcome is known is stored, or was not for this store. What is left out is the interruption record of a call chain whose calls are out. |
| `last` | The number of the record this store accepted last, in the order of shipping; `null` when it has accepted none. |
| `lastRefs` | The references of the records this store accepted last, one for each source it gets records from; empty when it has accepted none. **An observer that is sent the records waits for every one of them after a settled answer.** The sources are the spool and the hand-over, so there are at most two; an observer need not know how many. |
| `settled` | Only with `settle=<ISO 8601 duration up to PT30S>`. `true`: the spool synced, and every store then reached `durable` and took the rows that waited in the engine's database, all within that time. |
| `handOver` | For each store, over all replicas: `waiting`, the rows that wait in the engine's database; `source`, the id of that stream of records; `last`, the reference of the record the store took last from it, which is also in `lastRefs`. Absent where nothing is handed over. |

**`settled: true` promises** that everything done before the request can be read in the store: a step
that had committed, a pass that wrote nothing to the database and had answered, a transport event, and
the records of a step still running up to `durable`. Of a call chain begun by a start with its calls
still out, the finished turns are covered; its interruption record is not waited for, and if the
chain breaks later that record arrives then, with the earlier time it was made at. `settled: false`
says that the time ran out or the spool could not sync.

A malformed duration is `400`; an engine without an audit store answers `409`
`SUTRA.ADMIN.AUDIT.NO_STORE`; an engine that cannot read the rows that wait answers `503`. With
several replicas the spool's numbers speak for the one that gave the answer: ask each. An observer without access to the engine has no position: it sees
what has arrived.

`durable`, `shipped` and `last` are numbers of the spool and can stand still, or be 0 and `null`, while
records are handed over. Equal numbers do not say that a store has everything; only `settled` does.

### Looking a point up by hand

| Store | One point by its key | Everything of one unit of work |
|---|---|---|
| Files | `jq 'select(.point and .key=="D-1\|sized")' audit-*.jsonl` | `jq 'select(.correlation.docId=="D-1")'`, or `sutra audit-replay` |
| SQL | `SELECT * FROM audit_point WHERE key = 'D-1\|sized'` | `SELECT * FROM audit_point WHERE correlation @> '{"docId":"D-1"}'` |
| Observability (LogQL) | `{service_name="sutra-audit"} \| sutra_audit_key="D-1\|sized"` | `{service_name="sutra-audit"} \| correlation_docId="D-1"` |

The instance history (`GET /admin/instances/{id}/history`, SQL store) shows the point's members too.

A reader of the SQL store gets a login of its own, made by an administrator:

```sql
CREATE ROLE point_reader LOGIN PASSWORD '…';
GRANT USAGE ON SCHEMA public TO point_reader;
GRANT SELECT ON audit_point TO point_reader;
ALTER ROLE point_reader SET sutra.audit_across = 'on';
```

It can read no other audit row and can change none. The last line is needed where the role that ran
the audit scripts is not a superuser; where it cannot be set on the role, the connection sets it
(`options=-c sutra.audit_across=on`). Such a reader sees the points of every engine that shares the
audit database and filters by `engine`.

### An observability environment as the only store

The environment may be the only audit store, so the exported record is complete: its body is the
audit line. The attributes `sutra.audit.point`, `sutra.audit.key` and `sutra.audit.field.<name>`
serve queries; a `null` field, a value over 512 bytes and the field `message` are in the body only.

- **A record is bounded** at `sutra.audit.otel.max-record-bytes` (2 MiB by default and at most). A
  longer message text is cut in this store only: `messageBytes` keeps the full size, `messageCut` is
  `true` and the record carries `sutra.audit.truncated`. The file and SQL stores keep it whole.
- **The collector must pass on the log store's own answer.** A log pipeline with a batch processor or
  a queue in memory answers "accepted" before the store has the record, and what the store then
  refuses is lost without a word. Give the log pipeline no batch processor, no sending queue and no
  retry, and let it take messages of up to 16 MiB. [`deploy/observability`](https://github.com/startr-trade/sutra/tree/main/deploy/observability)
  has such settings.
- **The log store's limits** must take a large record with many attributes, and records that arrive
  late; the same directory has Loki settings for that.
- **Only the environment's own retention removes a record there.** The engine cannot change what it
  has exported: erasing a subject empties the key, fields and correlation of the points in the SQL
  store, but not in this environment and not in the audit files.

**A stack to try it with.** `deploy/observability` is one
container with a collector, a log store, a trace store, a metric store and Grafana, for development
and tests:

```bash
docker compose -f deploy/observability/compose.yaml up -d
SUTRA_AUDIT_OTEL_ENDPOINT=http://127.0.0.1:4317        # the audit records
SUTRA_TELEMETRY_OTLP_ENDPOINT=http://127.0.0.1:4317    # the engine's own traces, metrics and logs
```

The two endpoints are independent: set one, both on one stack, or each on a stack of its own. Grafana
is on `http://127.0.0.1:3000`. Exported audit records carry the resource attribute
`service.instance.id`, one value for each source of records, so that each source is a log stream of
its own.

## Turning redaction off for a while

For troubleshooting, an operator can have the engine record clear values until a set instant:

```bash
SUTRA_AUDIT_REDACTION=off
SUTRA_AUDIT_REDACTION_OFF_UNTIL=2027-01-05T18:00:00+00:00   # at most 7 days ahead
SUTRA_AUDIT_REDACTION_OFF_REASON="orders rejected without a reason"   # recorded with the window
SUTRA_AUDIT_REDACTION_DEPLOYMENTS=acme/orders/1.0.0          # optional; all without it
```

Restart the engine. It refuses to start without the instant or the reason
(`SUTRA.CONFIG.AUDIT.REDACTION_UNTIL_REQUIRED`, `SUTRA.CONFIG.AUDIT.REDACTION_REASON_REQUIRED`), with
an instant too far ahead (`SUTRA.CONFIG.AUDIT.REDACTION_UNTIL_TOO_FAR`) and with a malformed value
(`SUTRA.CONFIG.AUDIT.REDACTION_INVALID`).

- **In the window** audit records in every store, and the engine's logs, hold the values a redactor or
  `sensitive` would mask. Each such record has `redactionOff: true` and still lists what would have
  been masked. Answers of the API stay masked, and stored values are encrypted as before.
- **It announces itself**: the audit events `AUDIT_REDACTION_OFF` and `AUDIT_REDACTION_RESTORED`, the
  warning `SUTRA.AUDIT.REDACTION_OFF` at start and every hour, and the gauge
  `sutra.audit.redaction.off`.
- **It ends by itself** at the instant, without a restart. Remove the keys afterwards.
- **A window that has ended stays ended.** A restart with the same instant, or an earlier one, does not
  open it again, also when the machine's clock was set back; the engine logs
  `SUTRA.AUDIT.REDACTION_OFF` and says that the window has ended before. The same holds for a window
  whose keys you removed while it was open. To turn redaction off again, configure a later instant.
- **What the engine cannot know:** it remembers ended windows in the spool directory. An engine without
  an audit store, or a replica with a new spool directory, remembers none. And an instant that passed
  while the engine was down was seen by nobody: with the clock set back before that start, it has not
  passed.

Then remove the values. Wait until the window has ended on every replica, and call each replica,
because files and spool are local:

```console
$ curl -s $admin -H 'Content-Type: application/json' $A/admin/audit/clear-records/erase -d '{"dryRun":true}'
$ curl -s $admin -H 'Content-Type: application/json' $A/admin/audit/clear-records/erase -d '{}'
```

`$A` is the engine's address and `admin` holds the admin credential
(`admin='-H X-API-Key:<admin key>'`). `from`, `to` and `deploymentId` narrow the call. It empties the
values in the audit database, the audit files and the spool; the records stay. While a window is open
it answers `409` `SUTRA.ADMIN.AUDIT.REDACTION_STILL_OFF`. It does not reach logs, traces, an
observability environment, archives, replicas or backups, nor old row versions in the audit database:
run `VACUUM audit_event` there. Nor does it reach files in the spool's `quarantine/`: the answer lists
them in `spoolQuarantined`, and you delete them yourself.
