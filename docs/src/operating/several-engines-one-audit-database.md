# Several engines on one audit database

Engines can share one SQL audit database (`sutra.audit.sql.url`). Each record belongs to the engine
that wrote it, named after that engine's own database, and the database's row-level security keeps
the engines apart. The same package deployed to two engines has one deployment id on both, so the
deployment alone would separate nothing.

This walkthrough runs two engines on one audit database, then takes over the records an engine
before 0.9.4 left, follows an engine database that moved, removes the records of an engine that is
gone, and backs the audit database up.

## What is isolated and what is not

| | |
|---|---|
| **An engine reads, amends and deletes only its own records** | The history, the age retention (`sutra.audit.retention`), the removal of recordings by the instance retention, subject erasure and the removal of clear records. An erasure and the removal of clear records say when other engines hold records of the same thing |
| **Also its own** | Records written under a former name of its database, once it has adopted them. An erasure reaches them, and records without an engine, before that |
| **Not isolated** | Every engine sees the names of the others and how many records each has (`GET /admin/audit/engines`). A database role that is a superuser or has `BYPASSRLS` passes the row-level security. The JSONL file store and the telemetry store are not affected |
| **One engine, not two** | Replicas of one engine share its database, so they are one engine. So is a copy of an engine database made at file level (a base backup, a storage snapshot, a promoted replica): give such a copy an audit database of its own |

## Rights

The audit database can be migrated and used by the role that owns its tables. A role that does not
own them needs:

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON audit_event TO <audit role>;
GRANT USAGE ON SEQUENCE audit_event_id_seq TO <audit role>;
GRANT SELECT, DELETE ON audit_deployment TO <audit role>;
```

An engine database role that does not own the tables needs `SELECT, INSERT, UPDATE` on
`engine_identity`, where the engine keeps the name of its database. One audit role for each engine
is good practice; the isolation does not rest on it.

## Before you start

One PostgreSQL server with a database for each engine (`engine_a`, `engine_b`) and one for audit
(`audit`), each with a role that is neither a superuser nor `BYPASSRLS`. Both engines run with:

```sh
SUTRA_DATASOURCE_URL=postgres://<server>:5432/engine_a     # engine_b on the second engine
SUTRA_DATASOURCE_USERNAME=app_a                            # and SUTRA_DATASOURCE_PASSWORD
SUTRA_AUDIT_SQL_URL=postgres://<server>:5432/audit
SUTRA_AUDIT_SQL_USERNAME=audit                             # and SUTRA_AUDIT_SQL_PASSWORD
SUTRA_AUDIT_RETENTION=P30D
SUTRA_ADMIN_AUTH_SCHEME=apikey
SUTRA_ADMIN_AUTH_KEY_REF=env:ADMIN_KEY
SUTRA_DEPLOYMENTS_DIR=<a directory holding orders.sutra>
ORDERS_KEY=<the key of the orders channel>
```

The package `orders` has one audited process that starts on `POST /orders`, keeps the order's key as
its correlation alias and parks until a message with the same key arrives; it is the package of
[A reply answers the instance waiting for it](../building/waits-first.md#the-package) with `<q:audit/>`
on the process. Build it with `sutra package orders --out <directory>`.

In the commands below `$A` and `$B` are the addresses of the two engines, and
`admin='-H X-API-Key:<admin key>'`.

## 1. Two engines, one package

Start both engines and park one order on each:

```console
$ curl -X POST $A/orders -H 'X-API-Key: <orders key>' -H 'Content-Type: application/json' -d '{"key":"A-1"}'
$ curl -X POST $B/orders -H 'X-API-Key: <orders key>' -H 'Content-Type: application/json' -d '{"key":"B-1"}'
$ curl -s $admin "$A/sutra/instances?alias=orderKey:A-1"
{"instances":[{"deploymentId":"dep-<id>","instanceId":"<a>","status":"SUSPENDED"}]}
```

Engine A has the history of its instance:

```console
$ curl -s $admin $A/admin/instances/<a>/history
```

Engine B does not, although it serves the same deployment id. It says that another engine holds
records of that instance:

```console
$ curl -s $admin $B/admin/instances/<a>/history
{"instanceId":"<a>","found":false,"recordsElsewhere":{"withoutEngine":0,"otherEngines":<n>}}
```

Both engines list what the audit database holds; `self` marks the one that answers:

```console
$ curl -s $admin $A/admin/audit/engines
```

## 2. Records from before 0.9.4

An engine before 0.9.4 writes records that name no engine. Upgrade such an engine (here: engine A,
which ran an older version before) without any new key. It is ready, and warns once:

```text
WARN ... code="SUTRA.AUDIT.ROWS_WITHOUT_ENGINE" records=<n> deployments=1 oldest=<time> ... Set sutra.audit.sql.adopt-unowned: true (SUTRA_AUDIT_SQL_ADOPT_UNOWNED=true) and this engine adopts them
```

The engine takes over the records of the instances it still knows. The history of an instance it
purged before the upgrade leaves the others out and counts them in `recordsElsewhere.withoutEngine`.

Set the key and restart:

```sh
SUTRA_AUDIT_SQL_ADOPT_UNOWNED=true
```

The engine adopts the records in the background, on the replica that holds the retention sweeper's
lease. It waits first: **two hours after the last engine before 0.9.4 wrote**, and until every other
engine on the database has made its first retention sweep. Until then it warns and names the reason:

```text
WARN ... code="SUTRA.AUDIT.ADOPTION_REFUSED" audit records without an engine are not adopted yet: Rows without an engine were in the audit database when it was upgraded at <time>. Upgrade or stop every engine on this database. The rows are adopted after <time> without a restart.
```

Nothing has to be called or restarted: it asks again every ten minutes. When it is done, the audit
database holds the event `SUTRA.AUDIT.ROWS_ADOPTED` with the count, the deployments, the oldest and
newest record, and `pastRetention`: the records your retention now deletes.

```console
$ curl -s $admin $A/admin/audit/engines
{"engines":[...],"adoption":{"setting":true,"doneAt":"<time>","refusals":[]}}
```

Take the key out. An engine that still has it warns at each start with
`SUTRA.AUDIT.ADOPTION_SETTING_UNUSED`. With several engines on the database, set it on one of them.

## 3. A moved engine database

Loading an engine database from a dump (a new major version of PostgreSQL, another server) gives it
a new name in the audit database. Its records stay under the former name:

```console
$ pg_dump <engine_a> | psql <engine_a2>
$ # start engine A with SUTRA_DATASOURCE_URL pointing at engine_a2
```

The engine warns with `SUTRA.AUDIT.ENGINE_MOVED`, naming the former name. Adopt its records; a dry
run counts them first:

```console
$ curl -s $admin -H 'Content-Type: application/json' $A/admin/audit/engines/adopt \
    -d '{"from":"<former name>","dryRun":true}'
{"dryRun":true,"records":<n>,"deployments":<d>,"pastRetention":0,"complete":false}
$ curl -s $admin -H 'Content-Type: application/json' $A/admin/audit/engines/adopt \
    -d '{"from":"<former name>","dryRun":false}'
{"dryRun":false,"records":<n>,"deployments":<d>,"pastRetention":0,"complete":true}
```

The second call answers `409` `SUTRA.ADMIN.AUDIT.ENGINE_IN_USE` while the former name was seen
within the last hour: make sure no engine runs on the old database and wait. `complete: false` means the
call ran for 20 seconds and is to be repeated. `GET /admin/audit/engines` gives the names.

## 4. An engine that is gone

Stop engine B. Its records stay, and no other engine's retention touches them. After **30 days**
without it they can be removed:

```console
$ curl -s $admin -H 'Content-Type: application/json' $A/admin/audit/engines/remove \
    -d '{"from":"<name of B>","dryRun":true}'
{"dryRun":true,"records":<n>,"deployments":1,"mediaKept":0,"complete":false}
$ curl -s $admin -H 'Content-Type: application/json' $A/admin/audit/engines/remove \
    -d '{"from":"<name of B>","dryRun":false}'
{"dryRun":false,"records":<n>,"deployments":1,"mediaKept":0,"complete":true}
```

Earlier than that the call answers `409`. `"from": null` removes the records without an engine,
once no engine before 0.9.4 has written for 30 days; `deploymentId` and `before` narrow a removal.
A media event whose recording is not deleted yet stays (`mediaKept`): adopt those, and the sweep
deletes the recordings.

## 5. Backup and restore

The role that owns `audit_event` is bound by its row-level security too. A dump by that role says
that it reads over all engines and that row security is on; without both, `pg_dump` stops with an
error:

```console
$ PGOPTIONS='-c sutra.audit_across=on' pg_dump --enable-row-security -U <audit owner> audit > audit.sql
$ psql -U <audit owner> <new audit database> < audit.sql
```

A role with `BYPASSRLS` dumps without either. The engines keep their names, which come from their
own databases, so a restored audit database needs no further step.
