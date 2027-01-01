# Testing the Sutra Rust workspace

The suite is split into **three tiers** by cost and infrastructure. The default
`cargo test` is tier-1 and needs nothing but a Rust toolchain; docker and Kubernetes
are opt-in. Root `Makefile` targets wrap the canonical commands (`make help` lists them).

## Tiers

| Tier | What | How to run | Needs |
|------|------|-----------|-------|
| **1** | Unit tests (`src/`) + no-docker integration tests | `make test` → `cargo test --workspace` | Rust toolchain only |
| **2** | Container (testcontainers) integration tests — PostgreSQL, MySQL/MariaDB, SQL Server, RabbitMQ | `make test-docker` → `cargo test --workspace -- --ignored` | Docker daemon |
| **3** | Kubernetes ITs (kind cluster, tofu-provisioned) | `make test-k8s` → `cargo test -p sutra-conformance -- --ignored --test-threads=1 k8s_` | kind cluster up (`make -C deploy/k8s-it init`) |

Every container-spawning test is annotated `#[ignore = "docker"]`, so a bare
`cargo test` (tier-1) **skips them** — it runs fast and needs no docker. The ignored
tests are the tier-2 set; `--ignored` runs *only* them, `--include-ignored` runs both.

```bash
make test                      # tier-1: no docker, the default gate while iterating
make test-docker               # tier-2: every docker suite in the workspace
make test-docker P=sutra-persistence   # tier-2, one crate only
make test-perf                 # tier-2 load tests, alone, one at a time (test-docker skips them)
make perf-ab                   # load figures vs the previous release, on this machine
make test-all                  # tier-1 + tier-2 (cargo test --workspace -- --include-ignored)
make test-k8s                  # tier-3: the k8s conformance suites (cluster must be up)
make docker-clean              # reap leaked fixtures (see "Reaper" below)
```

Raw cargo equivalents:

```bash
cargo test --workspace                       # tier-1
cargo test --workspace -- --ignored          # tier-2 (all docker suites)
cargo test -p sutra-persistence -- --ignored # tier-2, one crate
cargo test --workspace -- --include-ignored  # tier-1 + tier-2
```

### N-lane reruns

The engine's shard router (`sutra.engine.shards`, execution scale-out §8) defaults to one
actor lane, and the acceptance bar for turning it up is the EXISTING suites passing verbatim
at N > 1 — same tests, same expectations, more lanes underneath. Two knobs re-run a tier
that way; both are read at boot only, so nothing per-test changes, and both are inert when
unset (no env is injected at all — the default runs are byte-identical):

```bash
# in-process serve() boots — the engine's own ITs
SUTRA_ENGINE_SHARDS=4 cargo test -p sutra-engine --test all -- --ignored --skip k8s_

# black-box: the sutra-rust-engine:dev CONTAINER the conformance suites boot
SUTRA_CONFORMANCE_SHARDS=4 cargo test -p sutra-conformance -- --ignored --skip k8s_
SUTRA_CONFORMANCE_SHARDS=4 make test-docker P=sutra-conformance
```

`SUTRA_CONFORMANCE_SHARDS` is the container-side seam
(`sutra_testkit::conformance::engine`): it sets every engine container's
`SUTRA_ENGINE_SHARDS`, and a suite that needs a specific count regardless pins its own with
`EngineBuilder::shards(n)`. A container's LIVE lane count is readable black-box at
`/sutra/health/ready` → `checks[0].data.shards` (read off the running router, not echoed from
config); `tc_shard_lanes` asserts it. Rebuild the image first (`make image`) — the tag is
mutable, and an N-lane run against yesterday's binary proves nothing.

### Load tests

A load test measures the machine as much as the code, so none of them asserts an absolute
time: the same code passes on a quiet workstation and fails on a loaded CI runner. Four classes,
by what they assert:

| Class | Asserts | Runs |
|---|---|---|
| Work count | Counted work per unit of load, from the engine's own counters (`RunningEngine::work_counters()` → `EngineWorkSnapshot { outbox, timer }`; subtract two snapshots for a run's work). Exact, or with a fixed bound derived from the batch size and tick. | With the load tests |
| Keeps up | `load_support::keeps_up`: delivered rate ≥ 0.9 × offered, and the last third's p90 lag ≤ 2 × the first third's + 500 ms. `outbox_burst` asserts isolation instead: fast p99 ≤ max(D/2, 4 × fast-only p50), both measured in the same test. | `make test-perf`, nightly |
| A/B | `scripts/perf-ab.sh`: the candidate's median of every `PERF` metric is no more than `PERF_AB_TOLERANCE` (0.2) worse than the base release's, both built and run on the same machine in one job. One re-run before it fails. | `make perf-ab`, nightly |
| Benchmark | Absolute numbers, printed only: `amqp_intake_bench` (`SUTRA_AMQP_INTAKE_BENCH=1`), `TIMER_LAG_P99_BAR_MS` on `timer_fire_lag`, and `tools/sutra-load-test/relay-bench.sh`. | On demand, on known hardware |

`PERF_TESTS` in the root `Makefile` lists the load tests' filters: `make test-docker` passes a
`--skip` for each, and `make test-perf` runs only them with `--test-threads=1`. A new load test
adds its filter there, takes its measurements through `tests/all/load_support.rs`, and prints
its headline figure with `perf_line(test, metric, value)` (a metric ending `_ms` is
lower-is-better, any other higher-is-better) so the A/B script picks it up.

```bash
make test-perf
make perf-ab                       # BASE=<rev> (default: the previous tag), RUNS=<n> (default 3)
PERF_AB_SELFTEST=1 scripts/perf-ab.sh   # the comparison itself, on fixed inputs; builds nothing
```

A base release that prints no `PERF` lines (any release before the load tests did) is reported
as "no baseline" and passes. When a keeps-up check fails on CI, reproduce it with
`make test-perf`; if it passes locally, `make perf-ab` on the same machine decides whether the
code regressed.

## Test layout & filters

Each crate's many top-level integration files are consolidated into **one**
`tests/all.rs` per crate that declares the original files as modules under `tests/all/`
(one linked test binary instead of one-per-file — a large link-time saving, since every
integration file is otherwise its own crate that re-links the whole dependency graph).
**Module names preserve the original file stems**, so filters are unchanged:

```bash
cargo test -p sutra-xsd shape_tables::                     # one module (was shape_tables.rs)
cargo test -p sutra-xsd compile_subset::                   # another module (was compile_subset.rs)
cargo test -p sutra-executor gateways_test::               # module filter
```

Unit tests live in `src/` (`#[cfg(test)] mod tests`) and are **not** part of the
consolidation — they always compile into their crate's lib-test binary.

Two crates keep a per-dialect binary layout instead of a single `tests/all.rs`:
`sutra-datastore` and `sutra-persistence` use explicit `[[test]]` targets with
`required-features` (`mysql` / `mssql`) so a `--no-default-features` build can drop a
dialect cleanly — folding them into one binary would defeat that gating. Their suites are
entirely docker, hence entirely `#[ignore = "docker"]`.

## The observability stack (`tc_observability`)

The suite proves the engine's two export endpoints, audit (`SUTRA_AUDIT_OTEL_ENDPOINT`) and
telemetry (`SUTRA_TELEMETRY_OTLP_ENDPOINT`), against one single-image stack (`grafana/otel-lgtm`,
pinned by tag and digest in `sutra_testkit::conformance::observability`) with the configuration
files of `deploy/observability`. Every assertion asks the stack's query APIs, never a container's
log. It is opt-in: a stack starts only from the first test that asks for one, so a run filtered to
other tests starts none, and only the isolation test starts a second. The image is 3.7 GB on disk,
pulled once for a machine; a stack takes about 500 MB of memory.

```bash
cargo test -p sutra-conformance tc_observability:: -- --ignored
```

## Reaper — why fixtures don't leak (and when they can)

`testcontainers-rs` has **no ryuk sidecar** (unlike other Testcontainers implementations): container
cleanup relies on the `Drop` impl of the container handle. But the shared-fixture pattern
parks the handle in a `static OnceLock<(Container, port)>` so the whole test binary reuses
one container — and **Rust never drops `static`s at process exit**, so that `Drop` never
runs and the container would leak.

`sutra_testkit::reap_on_exit(container.id())` closes the gap: each fixture registers its
container id, and the first call installs a single `libc::atexit` hook per process. When
the test binary exits normally, the hook force-removes every registered container in one
`docker rm -f`. Because a consolidated `tests/all.rs` is **one process**, all its module
fixtures register into the one registry and the one atexit hook reaps them together —
consolidation does not weaken the reaper (it is exercised by any tier-2 run; a `docker ps`
after a docker suite shows zero leaked fixtures).

A conformance suite's docker network does not wait for that. Each test in a `tc_*` module starts
with `let _suite = sutra_testkit::hold_suite!("<suite>");`, and when the module's last test ends,
by returning or by panicking, the suite's containers and network go. Docker's address pools hold
about 30 networks shared with the whole machine, and one binary holds a network per suite, so
without this a full run can fail partway through with "all predefined address pools have been fully
subnetted". A tier-1 test (`suite_guard_coverage`) fails on a test without the line.

Caveat: `atexit` handlers — like every Rust destructor — do **not** run on `SIGKILL` or a
hard crash. If a docker run is killed (e.g. `kill -9`, OOM, CI cancel), fixtures can
survive. `make docker-clean` (`scripts/dev-docker-cleanup.sh`) reaps them, together with the
anonymous volumes they held, and prunes dangling images. It removes a container only when both
guards pass: the image is one of the fixture images these suites start, and no
`com.docker.compose.project` label claims it — so a local database, a cluster node, a registry or
a docs server is never a candidate, running or stopped. A *running* fixture is spared until it is
older than the cutoff (default 30 min, `CUTOFF=<min>`), so an in-flight suite keeps its own; a
stopped one goes at any age. Host-wide prunes — every stopped container, every unused volume, the
idle build cache — are behind `--deep`, which suits an ephemeral CI runner and is destructive on a
dev machine.

## Conventions

- Add a new integration test as a module of the crate's `tests/all.rs` (a new file under
  `tests/all/` + one `mod <name>;` line), not as a new top-level `tests/*.rs` (which would
  reintroduce a separate link unit).
- A test that spawns a container gets `#[ignore = "docker"]` (per-test, or on the whole
  module if it is entirely docker) and must call `sutra_testkit::reap_on_exit` on its
  container id.
- Keep tier-1 green while iterating; run the touched crate's tier-2 (`make test-docker
  P=<crate>`) before handing off. The full workspace tier-2 + tier-3 sweep is batched at
  milestones, not on every change.
- Never share one HTTP client (`reqwest::Client`, a hyper client) between `#[tokio::test]`s, for
  example through a `static OnceLock<reqwest::Client>`. Each test has its own runtime, and a
  pooled connection's task lives on the runtime that opened it. When that test ends, a request
  another test is sending over the same connection fails with `runtime dropped the dispatch
  task`, but only when the tests overlap, so it shows up as a rare flake under parallel runs.
  Build the client inside the test (or once per fixture, used only from the fixture's own
  runtime).

## Generated code

No crate is carved out of the routine tiers: `make test`, `make test-docker`, `make test-all`
and `make lint` cover the whole workspace. This workspace holds no generated binding crate — a
schema corpus large enough to need one belongs to the extension crate that owns that message
standard, along with whatever slow gate it needs.

What stays here is the GENERATOR, `sutra-schema-gen` (shipped as `sutra generate schema-handler`), fast to
build and fully covered by tier-1 — including a byte-equality golden gate that regenerates an
authored fixture schema under `crates/sutra-schema-gen/tests/data/` and compares it to the
committed emission beside it. If you regenerate a downstream tree, the drift gate is
`sutra generate schema-handler <schemas-dir> <tree-dir> --check`: text-level, no rustc, and both paths are
arbitrary.

Still worth avoiding: ad-hoc `--all-features` invocations. Feature-set churn busts the build
cache for everyone on a shared target dir; keep feature sets stable and let the close-out
checkpoints own the wide sweeps.
