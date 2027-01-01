# Several engines in one process

A program that links the engine can run more than one at a time, for example one for each tenant or
two in a test. From 0.9.4 each engine keeps its own state. A deployment that runs the engine image
has one engine in each process and needs nothing from this page.

## Start them

```rust
let a = sutra_engine::serve(config_a).await?;
let b = sutra_engine::serve(config_b).await?;
// …
a.drain().await;   // stops A; B goes on
```

Give each engine:

| Setting | Why |
|---|---|
| A port of its own, or `sutra.http.port=0` | Each serves its own HTTP |
| `sutra.audit.spool.dir` of its own, when it has an audit store | A second engine on one directory fails with `SUTRA.AUDIT.SPOOL.LOCKED` |
| The same audit stores as every engine on the same engine database | A record handed over in that database is shipped by any engine that has its store |

`EngineConfig::boot` takes the migration folders and the timer's tick, which are otherwise read from
variables that the whole process shares (`SUTRA_DB_MIGRATIONS`, `SUTRA_AUDIT_DB_MIGRATIONS`,
`SUTRA_TIMER_TICK_MS`).

## What belongs to each engine

- Its capacity pools, the read caches of its data stores, its limit for HTTP bodies, its object
  stores, its `llm` channels with their callbacks and jobs, its audit stores and its journal of
  transport events.
- **Its replica id** (`<host>-<process id>-<8 characters>`). Claims of instances, leader leases and
  the marks of calls in flight are held under it, so two engines on one database behave as two
  replicas: one of them leads, and neither takes the other's work.
- Its connections: stopping one engine closes no other engine's.

An engine started again in the same process is a new replica. It waits for the claims of the one
before it, until `sutra.instance.claim-timeout` has passed, as after a restart of the process.

## Metrics

The metrics of the first engine are those of a process with one engine. Every further engine adds the
attribute `engine.number` (1, 2, …) to its own. Its start logs the number with the replica id. A
stopped engine reports nothing more, and its number is free again. Group a dashboard over such a
program by `engine.number`.

The program installs telemetry and logging, once for the process.

## Extensions that keep state

A transport, a sink or an inline caller that keeps something for an engine takes it from the engine's
scope instead of a static:

| Extension | What to do |
|---|---|
| An inline caller with state | Override `InlineCaller::for_engine(scope)` and answer a caller whose state is `scope.part::<T>()`. Without it one caller, and its state, serves every engine of the process |
| A transport with state | `EngineHandle::scope().part::<T>()` |
| A transport that elects a leader itself | Pass `InboundIntake::lease_identity()` as the identity |
| A transport that records audit events | `InboundIntake::transport_audit()`. The function `transport_audit()` answers for the engine that started or activated last |
| A sink that pools connections | Override `MessageSink::drain`. A sink that wraps another forwards the call |
| A caller of `llm_channels()` | `scope().part::<LlmChannelRegistry>()`. The function answers the channels of one engine only |

Every one of these methods has a default, so an extension that does not override them compiles and
works as before in a process with one engine.
