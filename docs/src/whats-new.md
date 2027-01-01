# What's new in 0.9

Engine 0.9.0 makes audit something a flow declares, and keeps it apart from the engine's database.
It changes the `q:` namespace (the `sink` and `target` attributes of `q:audit` are removed) and adds a
migration family of its own for audit. What changes on upgrade is listed in
[Upgrading to 0.9](operating/upgrading-0-9.md).

| Feature | What it gives you | Try it |
|---|---|---|
| **No tag, no audit** | A process is audited only when its BPMN carries `<q:audit>`. A bare tag is `events="points" capture="metadata"`; `events="all"` keeps the 0.8 trail. | [Declaring audit](building/q-namespace.md#declaring-audit-qaudit) |
| **Audit points** | `events="points"` records the nodes where something observable happens (events, waits, message exchanges, calls) and skips routing gateways and local computation. | [Recording audit points](building/recording-audit-points.md) |
| **Audit in a store of its own** | A database of its own (`sutra.audit.sql.url`) or JSONL files (`sutra.audit.jsonl.dir`); never the engine's database. `sutra migrate --audit-url` prepares it. | [Audit sinks](operating/configuration.md#audit-sinks) |
| **A durable spool** | Every event is fsynced to a local spool before its step commits, and shipped to the stores after. If the spool cannot be written, readiness goes DOWN rather than lose audit. From 0.9.4 most steps hand their records over in the engine's database instead. | [Upgrading to 0.9](operating/upgrading-0-9.md#5-the-spool-mount-it-on-persistent-storage) |
| **Only committed steps are audited** | A step that did not commit never reaches a store; its re-run is recorded instead. Each event carries the pass that wrote it. | [Recording audit points](building/recording-audit-points.md#4-read-the-audit-files) |
| **Linter and codemod** | `sutra lint --audit` shows what is audited and why; `sutra lint --fix audit` adds the tag and moves `sink` / `target` into the manifest. | [`sutra lint`](reference/cli.md#sutra-lint) |
| **A schema bundle names its codec** (0.9.2) | A bundle's `codec-manifest.yaml` may declare a `urn` and `aliases`, so channels refer to a name that stays when the folder moves. The package check judges a bundle by what it declares. | [Naming a package codec](building/naming-a-package-codec.md) |
| **Fired boundary events are recorded** | An error, escalation, cancel or timer boundary that fires now records `NODE_LEFT`. | [Upgrading to 0.9](operating/upgrading-0-9.md#6-a-fired-boundary-event-now-records-node_left) |
| **Sensitive values are always encrypted at rest** (0.9.3) | With at-rest encryption configured, every park encrypts and indexes sensitive values, including those received after the first park. Waits inside a sub-process or a called process, and loop markers the engine cannot run, are now refused at deploy. | [Upgrading to 0.9](operating/upgrading-0-9.md#8-moving-to-093) |
| **Named audit points** (0.9.4) | A node can declare a name, a lookup key and a few fields for its audit record, for a test runner, a dashboard or an auditor to read in place of a log table of your own. `GET /admin/audit/position` says how far the records have come into each store. | [Named audit points](building/recording-audit-points.md#named-audit-points) |
| **Steps no longer wait for the audit disk** (0.9.4) | A step writes its audit records with its own database transaction, and a shipper moves them to each store and deletes them there. The spool stays for what belongs to no step. | [How records reach a store](building/recording-audit-points.md#how-records-reach-a-store) |
| **Engines share an audit database, or a process** (0.9.4) | Each audit record belongs to the engine that wrote it. A program that links the engine can run several, each with its own pools, caches, connections and metrics. | [One audit database](operating/several-engines-one-audit-database.md), [one process](operating/several-engines-one-process.md) |
| **Flows run as BPMN describes them** (0.9.4) | Joins, end events with a definition, boundary events on sub-processes, compensation, ad-hoc sub-processes and looped tasks follow the standard where the engine used to pass over an element or run too much. Look through your flows before you upgrade. | [Upgrading to 0.9](operating/upgrading-0-9.md#13-moving-to-094-flows) |
| **Redaction can be turned off until a set instant** (0.9.4) | For troubleshooting, at most 7 days ahead. Every such record is marked, and one call on each replica removes the clear values afterwards. | [Turning redaction off for a while](building/recording-audit-points.md#turning-redaction-off-for-a-while) |

This page covers the current release line only. Each patch release, and every earlier release, is
described in full in the [release notes](https://github.com/startr-trade/sutra/releases). To move an
engine from an earlier version, see [Upgrading](operating/upgrading.md).
