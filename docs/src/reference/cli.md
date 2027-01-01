# `sutra` CLI reference

The single `sutra` binary (crate `rust/crates/sutra-cli`) carries the whole authoring-to-operations
toolchain: scaffolding, validation, packaging, deployment, and analysis. Build it from source:

```bash
cd rust && cargo build --release -p sutra-cli    # -> rust/target/release/sutra
cargo run -p sutra-cli -- <args>                  # or run ad hoc
```

Or install a published build — no Rust toolchain needed. The CLI runs on **linux x86_64/arm64**,
**macOS x86_64/arm64** and **windows x86_64**; see
[installation](../getting-started/installation.md#published-targets). The engine image it deploys
to is Linux only, so on macOS and Windows the CLI is native and the engine is a container.

Commands are grouped below by workflow: author → validate → package → deploy → operate → analyze,
with the generators last.

## Global conventions

| Convention | Behavior |
|---|---|
| `--format <FORMAT>` | `text` (default) or `json` for report commands; `dot` or `mermaid` for `dispatch-graph` |
| `-v` / `-vv` / `-vvv` | Log verbosity (info / debug / trace); logs always go to **stderr**, reports to stdout |
| Exit `0` | Clean run, no findings |
| Exit `1` | Findings — the *input* has a diagnosable problem (breaking compat change, routing miss, coverage below threshold) |
| Exit `2` | Usage or infrastructure — bad flags, missing files, unparseable input, unreachable database |

Database-touching commands (`migrate`, `coverage check/reset`, `crypto`) share one set of
connection options, each with an env fallback: `--url` (`SUTRA_DB_URL`), `--user`
(`SUTRA_DB_USERNAME`), `--password` (`SUTRA_DB_PASSWORD`), and — for `migrate` — `--schema`
(`SUTRA_DB_SCHEMA`). These are the CLI's own database-connection names, distinct from the engine's
`SUTRA_DATASOURCE_*` — see [Configuration reference](../operating/configuration.md).

---

## Author

### `sutra create app`

```
sutra create app <NAME> [--dir <DIR>]
```

Scaffolds an application workspace: a sample standalone deployment package under
`packages/<name>-main/` plus deploy assets (a compose file, a deployments drop-directory, a k8s
manifest, a health-gated smoke script). Idempotent-safe — existing files are never overwritten.
See [Quickstart](../getting-started/quickstart.md) and [Anatomy of an app](../getting-started/first-app.md).

### `sutra create deployment`

```
sutra create deployment <NAME> [--dir <DIR>] [--from <PACKAGE_DIR>]
```

Scaffolds a fresh standalone deployment-package skeleton, or copies an existing package with
`--from` — the explicit variant model: packages never inherit, a variant is a copy. See
[Deployment packages](../building/deployment-packages.md).

### `sutra create bpmn`

```
sutra create bpmn <PROCESS> [--package <PACKAGE_DIR>] [--validation fatal|soft] [flags]
```

Generates a process with the validation-gateway wiring (plus accepted/rejected reply templates)
into a package, verified through the engine's own BPMN loader before being written.

| Flag | Meaning |
|---|---|
| `--validation <MODE>` | `fatal` (default): only FATAL outcomes take the rejected branch; `soft`: FATAL and SOFT_ERRORS both reject |
| `--channel <NAME>` | Inbound channel the start event subscribes to (default `<process>-in`) |
| `--message-type <TYPE>` | Inbound message type (default `<Process>Request`) |
| `--force` | Overwrite an existing user-edited file (never implicit) |

### `sutra create ci`

```
sutra create ci --provider github|bitbucket [--dir <DIR>]
```

Writes the pipeline for an existing workspace — `.github/workflows/sutra.yml` or
`bitbucket-pipelines.yml` — as four steps in the order that fails cheapest first:

1. `sutra package` over every directory under `packages/` — fail-closed validation, so a package
   the engine would refuse to load never reaches a deployments directory;
2. `sutra generate docs … --check` — the committed catalog still matches what it documents;
3. `deploy/smoke.sh` against the real engine and the archive just sealed;
4. publish — the catalog book to GitHub Pages, or printed to a PDF release artifact on a `v*`
   tag under Bitbucket.

The provider is explicit rather than detected: a scaffolded pipeline lands in a repository that
usually already has one, with its own runners and conventions, and guessing would be guessing
wrong in the file most likely to be deleted on sight.

**The pipeline checks documentation and never writes it.** Regenerating in CI would author bot
commits and race step 2 against its own output. When step 2 fails the fix is local — run
`sutra generate docs` and commit the refreshed pages alongside the change that caused them, which
is what keeps the diff reviewable.

The release it installs is read from the same distribution seam `self-update` uses, pinned to the
version of the CLI that wrote the file. A distribution's CLI, its engine image and its release
channel are one matched set: a pipeline that fetched some other distribution's binary would
resolve a different codec registry than the archive it had just sealed.

---

## Validate

### `sutra lint`

```
sutra lint <PACKAGE_DIR | MANIFEST.yaml> [--overlay <DIR>]... [--active-set <PATH>]... [--engine-url <URL>]
sutra lint <PACKAGE_DIR> --audit [--format json]
sutra lint <PACKAGE_DIR> --fix audit [--events all|points] [--dry-run]
```

Runs the full package-time validation suite (the same fail-closed checks `sutra package` runs)
and emits nothing on success. The fast pre-flight before every `package`.

`--overlay` composes base layers underneath `<PACKAGE_DIR>` before validating — the same
composition `package` performs, so you lint exactly what would be sealed. See
[Composing a package from layers](../building/deployment-packages.md#composing-a-package-from-layers).

Given a target, `lint` also runs the check a deploy runs. `--active-set` names sealed archives, or
directories of them, standing in for what the target runs. `--engine-url` asks a running engine
(`POST /admin/deployments/check`; `--api-key` / `--api-key-header` as for `deploy`), which links every
transport it can serve and resolves connection references in its own environment. `--active-set` judges only
the transports the CLI links (HTTP) and reports a channel on any other as
`SUTRA.DEPLOY.ENDPOINT.UNCHECKED`. An exclusive endpoint another deployment holds is the error
`SUTRA.DEPLOY.ENDPOINT.COLLISION`; a data store that would share rows is the warning
`SUTRA.DEPLOY.DATASTORE.SHARED_CONNECTION`. See [One endpoint, one
deployment](../building/endpoint-claims.md).

A [schema bundle](../building/naming-a-package-codec.md) is checked with its own codec: its message
types, attributes and shapes, under every reference its manifest declares. The CLI can do that only
for the bundle kinds it serves. For any other kind it reports the channel
`SUTRA.INBOUND.CODEC_NOT_FOUND` and says that this build does not serve the kind, so lint such a
package with the CLI of the distribution that has the codec.

**Audit, `--audit` and `--fix audit` (0.9).** `--audit` prints, per process, whether it declares
`<q:audit>`, the effective `events` and `capture`, and for every element whether it is audited and
which rule decided it. A process with no tag is reported `SUTRA.LINT.AUDIT.NOT_DECLARED`: no tag, no
audit. Plain `sutra lint` also warns of a version-only pin that now audits
(`SUTRA.LINT.AUDIT.VERSION_PIN_AUDITS`) and of payload capture into a file store
(`SUTRA.LINT.AUDIT.PAYLOAD_IN_FILE_STORE`). `--fix audit` is a byte-preserving codemod that prints a
unified diff of what it changed: it gives every process an explicit `<q:audit events=… capture=…>`,
moves a `sink` / `target` from the BPMN into the manifest's `audit.sink` / `audit.sinks`, and drops
the manifest's ignored `audit.capture`. `--events` is the scope written where a process has none
(`all` reproduces 0.8's trail, `points` is the new default). `--dry-run` prints the diff and writes
nothing. Running it twice changes nothing. See [Upgrading to 0.9](../operating/upgrading-0-9.md).

Given a deployment manifest (a `.yaml` file) instead of a directory, `lint` first prints the
resolved stack — each layer in order, each overridden file with the layer that won and the one it
overrode, and each `.ignore` removal — then the findings; `--format json` carries the same under a
`stack` key. See
[Deployment manifests](../building/deployment-packages.md#deployment-manifests-customers-editions-environments).

### `sutra redactors`

```
sutra redactors [--filter TEXT] [--package DIR] [--format json]
```

*(0.9.4)* Lists the content redactors of this binary and the classes of content each declares: the
reason code, what it means and the paths it looks at. With `--package` it also lists the redactor
templates of that package and what each of its processes masks. A redactor that declares no class
masks as before; `sutra lint` warns about it (`SUTRA.LINT.REDACTOR.NOT_DECLARED`).

### `sutra describe`

```
sutra describe <BPMN_FILE> [--format json]
```

Prints a structural summary of a BPMN file: processes, events, tasks, gateways, channels. See
[Troubleshooting BPMN solutions](../operating/troubleshooting.md).

### `sutra dispatch-graph`

```
sutra dispatch-graph <BPMN_FILE> --format dot|mermaid
```

Emits a graphviz or mermaid diagram of a BPMN file's dispatch tree.

### `sutra simulate`

```
sutra simulate <BPMN_FILE> --channel <CHANNEL> --dry-run
```

Reports which process an inbound channel message would route to. `--dry-run` is required —
routing report only, no execution.

### `sutra explain`

```
sutra explain [EXPRESSION] [--context <FILE>]
```

Evaluates a FEEL expression — one-shot, or a REPL on stdin when the expression is omitted. See
[Rules: DMN, FEEL, and .srl](../building/rules.md).

### `sutra compat-baseline`

```
sutra compat-baseline --baseline <PATH_OR_REF> [--current <PATH>] [flags]
```

Compares current BPMN signatures against a baseline directory or git ref and reports breaking
changes — a CI gate on process-contract compatibility between releases.

---

## Package

### `sutra package`

```
sutra package <INPUT | MANIFEST.yaml> [--overlay <DIR>]... [-o|--out <DIR>]
```

Seals a deployment-package directory into one immutable `.sutra` archive, running the full
validation suite fail-closed first. The archive manifest (per-file digests, the content-addressed
deployment id) is derived, never authored. See [Deployment packages](../building/deployment-packages.md).

`--overlay` composes one or more base layers underneath `<INPUT>` — each applied in the order
given, with `<INPUT>` applied last and winning any conflict — so a shared folder plus a small
per-variant folder seal into one archive without being copied together by hand. An overlay may not
contain `package.yaml`, overridden paths are reported, and nothing is ever deleted. The resulting
deployment id is identical to sealing a hand-merged directory of the same content. See
[Composing a package from layers](../building/deployment-packages.md#composing-a-package-from-layers).

`<INPUT>` may instead be a **deployment manifest** — a `.yaml` / `.yml` file naming the package
labels and an ordered stack of layer folders, each optionally mounted with `at:` and able to drop
lower-layer files with a `.ignore`. It seals to `<manifest-file-name>.sutra`, byte-identical to
sealing the same merged tree by hand; `--overlay` flags stack above its last layer:

```bash
sutra package deploy/customer-a.2026r1.prod.yaml -o dist/   # → dist/customer-a.2026r1.prod.sutra
```

See [Deployment manifests](../building/deployment-packages.md#deployment-manifests-customers-editions-environments)
for the format and a worked customer / edition / environment example.

### `sutra deployments list`

```
sutra deployments list <DIR> [--label KEY=VALUE]...
```

Inspects a directory of sealed `.sutra` archives — lists each archive's deployment id and labels.

### `sutra openapi`

```
sutra openapi <ARCHIVE>
```

Emits a sealed archive's generated OpenAPI 3.1 surface (channels → BPMNs, message types, endpoint
nature, data stores) — the same document the engine serves live per deployment id.

---

## Deploy

### `sutra migrate`

```
sutra migrate [status|verify] [--url <URL>] [--audit-url <URL>] [--dry-run] [flags]
```

Applies engine schema migrations to the engine-internal database, or inspects them (`status` —
applied vs. pending; `verify` — ledger integrity, expected head, checksum drift).

`--audit-url <URL>` (0.9) also applies the audit migrations (the V2xx family) to the **audit
database**; the engine's own database never gets them. With only `--audit-url`, just the audit
database is migrated. `status` and `verify` check the engine family and ignore audit rows left in a
pre-0.9 ledger.

### `sutra crypto provision-dek`

```
sutra crypto provision-dek --key-id <KEY_ID> --kek <REF> [--url <URL>] [flags]
```

Provisions a KEK-wrapped per-tenant data-encryption key for envelope encryption of sensitive
instance variables at rest.

### `sutra deploy`

```
sutra deploy [ARCHIVE] [flags]
```

Hot-deploys a sealed `.sutra` archive onto a running engine. See
[Deploy, hot-deploy, and rollback](../operating/deploy-rollback.md) and
[Deployment model](../architecture/deployment-model.md) for the full mechanics.

`[ARCHIVE]` may also be a deployment manifest (`.yaml`): it is packaged first, exactly as
`sutra package` would, and its `target:` block supplies any of the flags below that the command
line leaves out — the command line wins. See
[Deployment manifests](../building/deployment-packages.md#deployment-manifests-customers-editions-environments).

| Flag | Meaning |
|---|---|
| `--api` | Deploy via the engine's synchronous admin API instead of a ConfigMap patch; requires `--engine-url` |
| `--async` | With `--api`: submit async, then poll until Active |
| `--watch <PKG_DIR>` | Watch a package source directory and re-deploy on change (validate-then-deploy loop); implies `--api` |
| `--wait` / `--wait-timeout <SECS>` | ConfigMap path: poll until Active |
| `--engine-url <URL>` | Engine base URL for `--wait` / `--api` |
| `--api-key <KEY>` / `--api-key-header <HEADER>` | Admin auth for `--api` (default header `X-API-Key`) |
| `--secret <KEY=VALUE>` / `--secret-from <FILE>` | Estate-secret keys ensured/merged **before** the ConfigMap patch |

A deployment claiming an exclusive endpoint another active deployment holds is refused with
`SUTRA.DEPLOY.ENDPOINT.COLLISION` and the old state serving (exit 1). On the ConfigMap path `deploy` runs the
check first, asking the engine when `--engine-url` is given. A new version of one tenant and module may take an
endpoint from an older one; the older drains whole (`SUTRA.DEPLOY.ENDPOINT.SUPERSEDED` warns).
`--engine-url` times out after 30 seconds and says why it got no verdict. See [One endpoint, one
deployment](../building/endpoint-claims.md).

### `sutra undeploy`

```
sutra undeploy <DEPLOYMENT> [flags]
```

Removes a deployment — the engine drains it (no new intake) and retires it at zero instances and
zero pending outbox.

---

## Operate and analyze

### `sutra coverage` {#sutra-coverage}

```
sutra coverage init  <FILE> [PROCESS_ID]... [flags]   # seed declarations / scaffold admin set
sutra coverage check [BPMN_FILE] [flags]              # drift lint, or the store-backed check
sutra coverage reset --archive <FILE> [flags]         # re-seed the store covered=false
```

Path-coverage tooling for `q:coverage` route declarations (intra-process) and `coverage/*.yaml`
files (cross-process) — see
[Coverage: declared routes as the compliance signal](../building/coverage.md) for the full
walkthrough of both shapes and every flag above, and
[Troubleshooting BPMN solutions](../operating/troubleshooting.md#sutra-coverage-check--is-my-compliance-path-actually-being-exercised)
for reading a report that doesn't match what you expected.

### `sutra test simulate` {#sutra-test-simulate}

```
sutra test simulate --deployments <DIR> --datasource <URL>
                    (--advance <DURATION> | --until-quiescent) [flags]
```

Boots a real engine on a dynamic port against a directory of sealed deployment archives with a
**virtual clock** installed, fast-forwards it, reports, and shuts down — so a `PT24H` timer or an
`R3/PT12H` schedule settles in wall-clock seconds. Unrelated to `sutra simulate` above, which is a
dry-run routing report over one BPMN file and boots nothing.

| Flag | Meaning |
|---|---|
| `--deployments <DIR>` | Directory of sealed `.sutra` archives to serve (required) |
| `--datasource <URL>` / `--datasource-username` / `--datasource-password` | Engine datasource — the engine's own `SUTRA_DATASOURCE_*` env names, not the CLI's `SUTRA_DB_*` set (required) |
| `--advance <DURATION>` | Fast-forward the virtual clock by this ISO-8601 duration, firing everything due along the way, then stop |
| `--until-quiescent` | Fast-forward until nothing is armed and nothing is live, or `--timeout` elapses |
| `--timeout <DURATION>` | **Real** wall-clock budget for the engine boot plus the fast-forward loop, either mode — since 0.6.5 a boot that has not finished within it ends the run (exit `2`) instead of waiting (default `PT30S`) |
| `--start <RFC3339>` | Virtual start instant (default: the real current instant) |
| `--allow-existing-data` | Proceed even though the datasource already holds instances |

Exactly one of `--advance` / `--until-quiescent` is required. **Safety:** the target database must
hold no instances or the run refuses with exit `2` — pointing this at a database with real
in-flight instances would durably fire their real timers early; `--allow-existing-data` is the
explicit acknowledgement.

*Fixed in 0.6.5:* at a log level that logs while the engine boots (`-v`, or `RUST_LOG`), a
package in `--deployments` made 0.6.4 hang after "schema up to date" and ignore `--timeout`. The
CLI held the terminal's stderr lock for the whole command, and the engine's runtime threads
block on that lock to write their first log line. The CLI now writes to stderr without holding
it, and `--timeout` covers the boot.

Progress is text on **stderr**; the final summary is one JSON object on **stdout** and nothing
else touches stdout, so `sutra test simulate … | jq .` is always safe. See
[Testing time](../building/testing-time.md) for the summary's fields and the embedded seam behind
this command.

### `sutra audit-replay`

```
sutra audit-replay <INSTANCE_ID> --from-jsonl <PATH> [--tenant <TENANT>] [--until <EVENT_TYPE>]
```

Walks a process instance's audit events from a JSONL stream — reconstructing what a specific
instance did, offline. See [Logging and audit](../operating/logging.md).

`--from-jsonl` takes the file or a directory of files the JSONL store writes
(`sutra.audit.jsonl.dir`) as they are: a line's extra keys are ignored, and an event that appears
twice (a step re-run after a crash re-emits its events) is shown once, deduplicated on
`(deploymentId, instanceId, seq)`. A line without a positive `seq` (a transport event) is never
deduplicated. See [Recording audit points](../building/recording-audit-points.md).

### `sutra version`

```
sutra version            # sutra 0.9.4 (1a2b3c4, built 2026-11-15)
sutra --version          # identical text
sutra version --format json
```

Prints the tool version and the build it came from. The parenthesis names the commit the binary
was built from (`-dirty` appended when tracked files had uncommitted changes) and that commit's
date in UTC. It is never the wall clock, so two builds of one commit print the same line. An
unknown part is left out rather than guessed: `sutra 0.9.4 (1a2b3c4)` without a date, plain
`sutra 0.9.4` when git is unavailable and no build variable was set. A release build takes both
from `SUTRA_BUILD_COMMIT` and `SOURCE_DATE_EPOCH`; a local build reads them from git. The engine
image's `sutra-engine --version` prints the same, and its `sutra-engine starting` log line carries
`version`, `commit` and `built` fields.

The program name is **derived from the running binary**, not
hardcoded: a distribution that embeds this CLI as a library (`sutra_cli::run`) under its own
binary name prints that name, and one that versions itself independently of the engine
(`sutra_cli::run_with_version`) prints its own version with the embedded engine's underneath:

```
<tool> 2.0.0
sutra  0.9.4 (engine)
```

The tool's own version is its first line read up to the first ` (`, so a distribution may print
its build on the same line: `<tool> 2.0.0 (1a2b3c4, built 2026-11-16)` still reports `2.0.0`, which
is also the version `self-update` compares against and the tag of the runtime image `create app`
scaffolds (0.6.25).

`--format json` is the structured form and always separates the two — `version` is the
reporting tool's own, `engine` the embedded engine's (equal for this binary). `commit` and
`built` are present when known:

```json
{"name":"sutra","version":"0.9.4","engine":"0.9.4","commit":"1a2b3c4","built":"2026-11-15"}
```

---

## Generate

The generators all recompute output that is **derived, not authored**, and all share one
`--check` drift gate that regenerates without writing — which is the shape a CI or pre-commit
gate wants. That shared contract is why they sit under one verb. It is also what separates them
from [`sutra create`](#sutra-create-app), which scaffolds files that become *yours*: a scaffold is
headed "edit freely — this file is yours" and needs `--force` to overwrite your edits, while a
generated page is headed "Do not edit above the MANUAL NOTES sentinel" and `--check` fails the
build if you edited it. Two verbs, opposite guarantees — never one.

### `sutra generate docs`

```
sutra generate docs --input <FOLDER> [--output <DIR>] [--check]
```

Recurses a folder of authored deployment artifacts — BPMN processes, DMN/`.srl` rules,
Handlebars/XSLT templates and their manifests, `channels.yaml`, `package.yaml`, coverage files —
and emits a deterministic markdown catalog, one page per artifact. It parses through the engine's
*own* loaders, so each page describes exactly what the engine loads rather than a second parser's
opinion of it. `--check` generates into a temporary directory and reports drift instead of writing
anything. `sutra generate catalog` is its sibling for Rust source — same `--output` / `--check`
contract, one page per source file, rooted at `--repo-root`. A deployment package wants `docs`;
`catalog` documents the engine's own source tree.

Each BPMN page opens with a diagram in BPMN notation, auto-laid-out from the process graph —
authored BPMN carries no `<bpmndi:BPMNDiagram>`, so no coordinates are needed in the source. The
SVG is embedded in the page, scaled to the column, and linked to a full-size copy written beside
it (`<name>.svg`) that opens in a new tab.

### `sutra generate schema-handler`

```
sutra generate schema-handler <SCHEMAS_DIR> <OUT_DIR> [--full] [--check]
```

Compiles a directory of XSD schemas into Rust sources: the decode tables, the canonical map
projection, and the shape metadata a schema-bound codec is built on. The schema files are the only
input, and emission is byte-identical run to run after `rustfmt` — which is what makes `--check`
(regenerate in memory, diff against the tree at `<OUT_DIR>`, exit `1` on any difference) a usable
drift gate. The default emission is the slim, data-driven form; `--full` additionally emits the
typed model. A write run touches only the files the generator itself produces and never the
hand-maintained ones alongside them — `support.rs` and `Cargo.toml` are yours.

Both paths are arguments, not conventions: it is a neutral tool over whatever corpus you point it
at, and the crate it emits lives wherever the caller wants it — including in a repository that
composes this one.
