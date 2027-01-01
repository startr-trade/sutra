//! Engine configuration — canonical `sutra.*` keys ONLY (no framework prefixes in
//! contracts, and no env-alias compatibility layer — harnesses set the canonical
//! names), loadable from a properties-style file and the environment:
//!
//! | key (file)                        | canonical env                     |
//! |-----------------------------------|-----------------------------------|
//! | `sutra.deployments.dir`           | `SUTRA_DEPLOYMENTS_DIR`           |
//! | `sutra.deployments.poll-interval` | `SUTRA_DEPLOYMENTS_POLL_INTERVAL` |
//! | `sutra.http.port`                 | `SUTRA_HTTP_PORT`                 |
//! | `sutra.datasource.url`            | `SUTRA_DATASOURCE_URL`            |
//! | `sutra.datasource.username`       | `SUTRA_DATASOURCE_USERNAME`       |
//! | `sutra.datasource.password`       | `SUTRA_DATASOURCE_PASSWORD`       |
//! | `sutra.datasource.max-connections` | `SUTRA_DATASOURCE_MAX_CONNECTIONS` |
//! | `sutra.datasource.dispatch-max-connections` | `SUTRA_DATASOURCE_DISPATCH_MAX_CONNECTIONS` |
//! | `sutra.outbox.tick-interval`      | `SUTRA_OUTBOX_TICK_INTERVAL`      |
//! | `sutra.outbox.workers`            | `SUTRA_OUTBOX_WORKERS`            |
//! | `sutra.outbox.destination-concurrency` | `SUTRA_OUTBOX_DESTINATION_CONCURRENCY` |
//! | `sutra.outbox.max-buffered`       | `SUTRA_OUTBOX_MAX_BUFFERED`       |
//! | `sutra.outbox.lag-warn`           | `SUTRA_OUTBOX_LAG_WARN`           |
//! | `sutra.outbox.batch-size`         | `SUTRA_OUTBOX_BATCH_SIZE`         |
//! | `sutra.outbox.retry.base-delay`   | `SUTRA_OUTBOX_RETRY_BASE_DELAY`   |
//! | `sutra.outbox.retry.max-delay`    | `SUTRA_OUTBOX_RETRY_MAX_DELAY`    |
//! | `sutra.outbox.retry.jitter`       | `SUTRA_OUTBOX_RETRY_JITTER`       |
//! | `sutra.outbox.retry.max-attempts` | `SUTRA_OUTBOX_RETRY_MAX_ATTEMPTS` |
//! | `sutra.ack.deferred.capacity`     | `SUTRA_ACK_DEFERRED_CAPACITY`     |
//! | `sutra.ack.deferred.timeout`      | `SUTRA_ACK_DEFERRED_TIMEOUT`      |
//! | `sutra.ack.deferred.sweep-interval` | `SUTRA_ACK_DEFERRED_SWEEP_INTERVAL` |
//! | `sutra.instance.sweep-interval`    | `SUTRA_INSTANCE_SWEEP_INTERVAL`   |
//! | `sutra.instance.claim-timeout`     | `SUTRA_INSTANCE_CLAIM_TIMEOUT`    |
//! | `sutra.instance.max-pass-duration` | `SUTRA_INSTANCE_MAX_PASS_DURATION` |
//! | `sutra.instance.retention`         | `SUTRA_INSTANCE_RETENTION`        |
//! | `sutra.instance.retention-sweep-interval` | `SUTRA_INSTANCE_RETENTION_SWEEP_INTERVAL` |
//! | `sutra.engine.shards`             | `SUTRA_ENGINE_SHARDS`             |
//! | `sutra.engine.shard-queue-capacity` | `SUTRA_ENGINE_SHARD_QUEUE_CAPACITY` |
//! | `sutra.external-task.default-lock-duration` | `SUTRA_EXTERNAL_TASK_DEFAULT_LOCK_DURATION` |
//! | `sutra.external-task.max-lock-duration` | `SUTRA_EXTERNAL_TASK_MAX_LOCK_DURATION` |
//! | `sutra.external-task.max-async-response-timeout` | `SUTRA_EXTERNAL_TASK_MAX_ASYNC_RESPONSE_TIMEOUT` |
//! | `sutra.external-task.max-tasks`   | `SUTRA_EXTERNAL_TASK_MAX_TASKS`   |
//! | `sutra.external-task.retries`     | `SUTRA_EXTERNAL_TASK_RETRIES`     |
//! | `sutra.external-task.retry-timeout` | `SUTRA_EXTERNAL_TASK_RETRY_TIMEOUT` |
//! | `sutra.codec.max-payload-bytes`   | `SUTRA_CODEC_MAX_PAYLOAD_BYTES`   |
//! | `sutra.http.max-body-bytes`       | `SUTRA_HTTP_MAX_BODY_BYTES`       |
//! | `sutra.audit.jsonl.path`          | `SUTRA_AUDIT_JSONL`               |
//! | `sutra.audit.otel.endpoint`       | `SUTRA_AUDIT_OTEL_ENDPOINT`       |
//! | `sutra.audit.otel.service-name`   | `SUTRA_AUDIT_OTEL_SERVICE_NAME`   |
//! | `sutra.audit.otel.max-record-bytes` | `SUTRA_AUDIT_OTEL_MAX_RECORD_BYTES` |
//! | `sutra.audit.message-text`        | `SUTRA_AUDIT_MESSAGE_TEXT`        |
//! | `sutra.audit.message-text-max-bytes` | `SUTRA_AUDIT_MESSAGE_TEXT_MAX_BYTES` |
//! | `sutra.audit.sql` (deprecated)    | `SUTRA_AUDIT_SQL`                 |
//! | `sutra.audit.sql.url`             | `SUTRA_AUDIT_SQL_URL`             |
//! | `sutra.audit.sql.username`        | `SUTRA_AUDIT_SQL_USERNAME`        |
//! | `sutra.audit.sql.password`        | `SUTRA_AUDIT_SQL_PASSWORD`        |
//! | `sutra.audit.sql.max-connections` | `SUTRA_AUDIT_SQL_MAX_CONNECTIONS` |
//! | `sutra.audit.sql.adopt-unowned`   | `SUTRA_AUDIT_SQL_ADOPT_UNOWNED`   |
//! | `sutra.audit.retention`           | `SUTRA_AUDIT_RETENTION`           |
//! | `sutra.audit.retention-sweep-interval` | `SUTRA_AUDIT_RETENTION_SWEEP_INTERVAL` |
//! | `sutra.audit.retention-batch`     | `SUTRA_AUDIT_RETENTION_BATCH`     |
//! | `sutra.audit.redaction`           | `SUTRA_AUDIT_REDACTION`           |
//! | `sutra.audit.redaction.off-until` | `SUTRA_AUDIT_REDACTION_OFF_UNTIL` |
//! | `sutra.audit.redaction.off-reason` | `SUTRA_AUDIT_REDACTION_OFF_REASON` |
//! | `sutra.audit.redaction.deployments` | `SUTRA_AUDIT_REDACTION_DEPLOYMENTS` |
//! | `sutra.audit.spool.dir`           | `SUTRA_AUDIT_SPOOL_DIR`           |
//! | `sutra.audit.spool.segment-bytes` | `SUTRA_AUDIT_SPOOL_SEGMENT_BYTES` |
//! | `sutra.audit.spool.sync-linger-ms` | `SUTRA_AUDIT_SPOOL_SYNC_LINGER_MS` |
//! | `sutra.audit.spool.idle-sync-ms`  | `SUTRA_AUDIT_SPOOL_IDLE_SYNC_MS`  |
//! | `sutra.audit.hand-over.enabled`   | `SUTRA_AUDIT_HAND_OVER_ENABLED`   |
//! | `sutra.audit.hand-over.max-bytes` | `SUTRA_AUDIT_HAND_OVER_MAX_BYTES` |
//! | `sutra.audit.spool.max-bytes`     | `SUTRA_AUDIT_SPOOL_MAX_BYTES`     |
//! | `sutra.audit.spool.sync-timeout`  | `SUTRA_AUDIT_SPOOL_SYNC_TIMEOUT`  |
//! | `sutra.audit.spool.retain`        | `SUTRA_AUDIT_SPOOL_RETAIN`        |
//! | `sutra.audit.batch-linger-ms`     | `SUTRA_AUDIT_BATCH_LINGER_MS`     |
//! | `sutra.audit.batch-max`           | `SUTRA_AUDIT_BATCH_MAX`           |
//! | `sutra.audit.jsonl.dir`           | `SUTRA_AUDIT_JSONL_DIR`           |
//! | `sutra.audit.jsonl.rotate-bytes`  | `SUTRA_AUDIT_JSONL_ROTATE_BYTES`  |
//! | `sutra.audit.jsonl.rotate-interval` | `SUTRA_AUDIT_JSONL_ROTATE_INTERVAL` |
//! | `sutra.audit.jsonl.dedup-window`  | `SUTRA_AUDIT_JSONL_DEDUP_WINDOW`  |
//! | `sutra.audit.jsonl.retention`     | `SUTRA_AUDIT_JSONL_RETENTION`     |
//! | `sutra.audit.default-sink`        | `SUTRA_AUDIT_DEFAULT_SINK`        |
//! | `sutra.audit.shutdown-timeout`    | `SUTRA_AUDIT_SHUTDOWN_TIMEOUT`    |
//! | `sutra.admin.oidc.issuer`         | `SUTRA_ADMIN_OIDC_ISSUER`         |
//! | `sutra.admin.oidc.audience`       | `SUTRA_ADMIN_OIDC_AUDIENCE`       |
//! | `sutra.admin.oidc.jwks`           | `SUTRA_ADMIN_OIDC_JWKS`           |
//! | `sutra.admin.oidc.role-claim`     | `SUTRA_ADMIN_OIDC_ROLE_CLAIM`     |
//! | `sutra.admin.oidc.required-role`  | `SUTRA_ADMIN_OIDC_REQUIRED_ROLE`  |
//! | `sutra.admin.oidc.dev-disabled`   | `SUTRA_ADMIN_OIDC_DEV_DISABLED`   |
//! | `sutra.admin.auth.scheme`         | `SUTRA_ADMIN_AUTH_SCHEME`         |
//! | `sutra.admin.auth.key-ref`        | `SUTRA_ADMIN_AUTH_KEY_REF`        |
//! | `sutra.admin.auth.header`         | `SUTRA_ADMIN_AUTH_HEADER`         |
//! | `sutra.capacity-pools`            | `SUTRA_CAPACITY_POOLS`            |
//! | `sutra.capacity-pools.<name>.slots` | `SUTRA_CAPACITY_POOLS_<NAME>_SLOTS` |
//! | `sutra.capacity-pools.<name>.reserve.inbound` | `SUTRA_CAPACITY_POOLS_<NAME>_RESERVE_INBOUND` |
//! | `sutra.capacity-pools.<name>.reserve.outbound` | `SUTRA_CAPACITY_POOLS_<NAME>_RESERVE_OUTBOUND` |
//! | `sutra.capacity-pools.<name>.tenants` | `SUTRA_CAPACITY_POOLS_<NAME>_TENANTS` |
//! | `sutra.object-stores`             | `SUTRA_OBJECT_STORES`             |
//! | `sutra.object-stores.<name>.uri`  | `SUTRA_OBJECT_STORES_<NAME>_URI`  |
//! | `sutra.object-stores.<name>.endpoint` | `SUTRA_OBJECT_STORES_<NAME>_ENDPOINT` |
//! | `sutra.object-stores.<name>.region` | `SUTRA_OBJECT_STORES_<NAME>_REGION` |
//! | `sutra.object-stores.<name>.access-key` | `SUTRA_OBJECT_STORES_<NAME>_ACCESS_KEY` |
//! | `sutra.object-stores.<name>.secret-key` | `SUTRA_OBJECT_STORES_<NAME>_SECRET_KEY` |
//! | `sutra.object-stores.<name>.encryption` | `SUTRA_OBJECT_STORES_<NAME>_ENCRYPTION` |
//! | `sutra.object-stores.<name>.kek`  | `SUTRA_OBJECT_STORES_<NAME>_KEK`  |
//! | `sutra.object-stores.<name>.key-id` | `SUTRA_OBJECT_STORES_<NAME>_KEY_ID` |
//!
//! Capacity pools: a pool is declared by any `sutra.capacity-pools.<name>.*` key in the file, or
//! by naming it in the comma-separated `sutra.capacity-pools` list (the env-only route — the
//! environment cannot be enumerated, so a pool set purely by env vars is listed there).
//! `<NAME>` in an env var is the pool name upper-cased with `-` as `_`. `slots` is required;
//! the reserves default to 0 and `tenants` (comma-separated) to every tenant.
//!
//! Object stores: a store is declared like a capacity pool — any `sutra.object-stores.<name>.*`
//! file key, or the name in the comma-separated `sutra.object-stores` list. `uri` is
//! `s3://<bucket>[/<prefix>]` (or `memory://…` for tests) and is required; `endpoint` addresses
//! a self-hosted store path-style; `region` defaults to `us-east-1`; `access-key` /
//! `secret-key` (required for `s3://`) and `kek` are secret references (`env:`, `secret:`, …)
//! resolved at boot. `encryption` is `envelope` (the default: objects are sealed, `kek` required)
//! or `none`; `key-id` (default `recordings`) is the key id sealed objects name. An `llm` channel
//! reads media references from the store its `llm.media-store` names; erasure and terminal
//! retention delete the recordings `q:audit` media events reference from whichever declared
//! store holds them.
//!
//! Admin auth: the `/admin/*` surface is gated, and so are the `GET /sutra/instances` reads once a
//! model below is configured. Two models, fail-closed:
//! * **Auth key + secret** (`sutra.admin.auth.*`) — the SAME static-secret model the channels use
//!   (`inbound-auth`): `scheme = apikey|bearer`, an expected key/secret resolved from `key-ref`
//!   (`secret:`/`env:`/`${…}`), checked in `header` (default `X-API-Key` / `authorization`). This is
//!   the platform-wide convention and takes precedence when set. (A dedicated multi-tenant IdP
//!   integration layer is a planned future feature — the OIDC gate below is its seed.)
//! * **OIDC bearer-JWT** — issuer + audience + JWKS signature + a required admin scope/claim.
//!   `sutra.admin.oidc.jwks` is a JWKS **URL** (fetched + cached) or an **inline JWKS document**
//!   (via `secret:`/`${secret:…}`, a mounted Secret volume — no network).
//!
//! Gating is disabled ONLY via the explicit dev flag `sutra.admin.oidc.dev-disabled=true`; otherwise
//! a missing/invalid credential → 401, a valid OIDC token without the required role → 403, and a
//! fully-unconfigured surface → 503 (never open).
//!
//! Deployment source: `sutra.deployments.dir` names a directory of sealed
//! `.sutra` archives — the sole deployment source, watched for add/remove/change. It is
//! REQUIRED: the engine has nothing to load without it and refuses to boot.
//!
//! The datasource URL is the native `postgres://` / `postgresql://` form. Telemetry
//! keys (`sutra.telemetry.*`, with the vendor-neutral `OTEL_*` env names
//! accepted) resolve through the same sources — table in
//! [`crate::otel::TelemetryConfig`].
//!
//! Precedence: canonical env > config file > default. The config file path comes from
//! `SUTRA_CONFIG` (default `sutra.properties` in the working directory, loaded only
//! when present). File values may use `${ENV}` / `env:NAME` indirection.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

use crate::envref;

/// Where the engine sources its deployment archives (`sutra.deployment.source`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DeploymentSourceKind {
    /// The dir/ConfigMap folder-watch source (the legacy default).
    #[default]
    Dir,
    /// The DB-backed `deployment_archive` store — deploy is API-only. Requires a configured
    /// datasource.
    Db,
}

/// Resolved engine configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    /// Which deployment source the engine boots from (`sutra.deployment.source` =
    /// `dir` | `db`, default `dir`). `db` boots its active set from the `deployment_archive`
    /// store and takes deploys only via the API; `dir` watches the archives directory.
    pub deployment_source: DeploymentSourceKind,
    /// Directory of sealed `.sutra` deployment archives (`sutra.deployments.dir`) — the
    /// deployments source (a directory only, in v1), verified fail-closed per
    /// archive and watched for add/remove/change. REQUIRED when `deployment_source = dir`
    /// (`EngineConfig::load` refuses to boot without it); `Option` so `db` mode and
    /// [`EngineConfig::default`] can leave it unset.
    pub deployments_dir: Option<PathBuf>,
    /// Deployments-dir poll cadence (`sutra.deployments.poll-interval`, ISO-8601 or bare
    /// seconds). Default `PT2S`.
    pub deployments_poll_interval: std::time::Duration,
    /// HTTP listen port (`sutra.http.port`); `0` binds a dynamic port. Default `8080`
    /// (container-internal — tests always pass `0`).
    pub http_port: u16,
    /// The inbound HTTP request-body ceiling every HTTP channel serves with unless it sets its
    /// own `max-body-bytes` (`sutra.http.max-body-bytes`). Default 2 MiB; clamped to
    /// 1 KiB..=1 GiB with a WARN. A larger body answers 413 `SUTRA.INBOUND.BODY_TOO_LARGE`.
    pub http_max_body_bytes: usize,
    /// The ENGINE-INTERNAL datasource (the engine tables: instance, outbox, lease, and the audit
    /// records that wait to be shipped to their store). Never a module's business store — those
    /// own their connections in `datastores.yaml`.
    pub datasource_url: Option<String>,
    pub datasource_username: Option<String>,
    pub datasource_password: Option<String>,
    /// Encryption at rest — the master secret (`sutra.crypto.master-key`) from which per-tenant
    /// DEKs are HKDF-derived. Kept UNRESOLVED here: it is a reference (`env:`/`secret:`/`vault:`/
    /// `${…}`) resolved whole-value at boot; a literal value is still accepted as the raw secret,
    /// with a warning. `None` ⇒ encryption disabled:
    /// sensitive instance variables persist as plaintext v2 (backward-compatible). Set it to turn on
    /// at-rest encryption for `@sensitive` + redactor-controlled variables.
    pub crypto_master_key: Option<String>,
    /// KEK-wrap envelope key source (`sutra.crypto.envelope.*`) — the
    /// production alternative to `crypto_master_key`. When enabled, per-tenant DEKs are read
    /// (sealed) from the `data_key` store and unwrapped under a KEK resolved from the envref/KMS
    /// registry, instead of HKDF-derived from a master secret. Mutually exclusive with
    /// `crypto_master_key` (fail-closed if both set); disabled keeps the master-key/plaintext path.
    pub crypto_envelope: CryptoEnvelopeConfig,
    /// When true AND a datasource pool is configured, non-idempotent inbound
    /// failures are durably recorded to the `dead_letter` table (`sutra.incident.sql`), beneath the
    /// always-on `tracing::error!` floor. Default false — opt-in like `sutra.audit.sql`.
    pub incident_sql: bool,
    /// Outbox dispatcher cadence (`sutra.outbox.tick-interval`, ISO-8601 duration or
    /// bare seconds). Default `PT5S` — the tick-interval default.
    pub outbox_tick_interval: std::time::Duration,
    /// The concurrent outbox dispatcher's sizing (`sutra.outbox.workers`,
    /// `sutra.outbox.batch-size`).
    pub outbox_tuning: OutboxTuning,
    /// The engine datasource pools (`sutra.datasource.max-connections` /
    /// `sutra.datasource.dispatch-max-connections`).
    pub datasource_pools: DatasourcePools,
    /// Outbox delivery retry curve (`sutra.outbox.retry.*`) — the FIRST instance of the
    /// generalized `sutra.<service>.retry.*` shape. Defaults reproduce the
    /// shipped hard-coded curve (base `PT1S`, max `PT5M`, jitter on), so an unconfigured
    /// engine's retry behaviour is byte-identical. Any future `sutra.<service>.retry.*` block
    /// reuses [`parse_retry`] verbatim.
    pub outbox_retry: RetryConfig,
    /// The deferred-ack registry knobs (`sutra.ack.deferred.*`) for broker
    /// `ack-mode: on-complete` channels: bounded capacity (default 10 000), per-entry
    /// timeout (default `PT1H`), and the `sweep_timeouts()` cadence (default `PT1M`).
    pub deferred_ack: DeferredAckConfig,
    /// The worker-facing pull surface's bounds (`sutra.external-task.*`) — lock durations,
    /// long-poll ceiling, batch ceiling, and the retry budget a parked task starts with. Every
    /// one is a CEILING: a worker asks for less or is rejected, never silently clamped.
    pub external_task: sutra_channels::ExternalTaskLimits,
    /// The stuck-instance scanner knobs (`sutra.instance.*`): the sweep cadence
    /// (`sweep-interval`, default `PT1M`) and how long a per-instance ownership claim
    /// survives an owner's silence before the sweep clears it (`claim-timeout`, default
    /// `PT5M`). A running pass keeps its claim fresh for at most `max-pass-duration` (default
    /// `PT1H`, `PT0S` for no limit). See [`crate::sweeper::StuckInstanceScanner`] and
    /// [`crate::claim_keeper`].
    pub instance_sweep: crate::sweeper::StuckInstanceScannerConfig,
    /// The execution shard-router knobs (`sutra.engine.shards` /
    /// `sutra.engine.shard-queue-capacity`): the actor-lane count (default 1 —
    /// byte-identical to the single-lane engine) and the opt-in per-lane mailbox bound.
    /// See [`EngineShardConfig`] for the N>1 semantics.
    pub engine_shards: EngineShardConfig,
    /// Terminal-instance retention (`sutra.instance.retention`, default `P7D`) and the purge
    /// cadence that enforces it (`sutra.instance.retention-sweep-interval`, default `PT1H`).
    /// A finished instance's row is RETAINED (snapshot re-stamped COMPLETED/TERMINATED) so
    /// `GET /sutra/instances/{id}` keeps answering, and purged once the window elapses. The
    /// explicit value `PT0S` restores the pre-P1-2 behaviour — deleted in the terminal
    /// transaction, no history. See [`crate::sweeper::TerminalRetentionSweeper`].
    pub instance_retention: crate::sweeper::TerminalRetentionConfig,
    /// The global inbound payload byte-cap (`sutra.codec.max-payload-bytes`) seeded
    /// into the dispatcher's [`sutra_channels::PayloadCapPolicy`] as the default ceiling;
    /// each channel's `payload-cap-bytes` overrides it per channel. Default 10 MiB;
    /// `0` disables the global cap.
    pub payload_cap_bytes: u64,
    /// Whether the boot RLS-bypass posture check REFUSES startup when the engine's
    /// PostgreSQL role can bypass RLS (superuser / BYPASSRLS)
    /// (`sutra.persistence.rls-bypass-check.enabled`). Default `true` (fail-closed). Setting
    /// it `false` acknowledges the risk and downgrades the refusal to a WARNING (dev only).
    pub rls_bypass_check_enabled: bool,
    /// The engine's audit stores (SQL, JSONL files, OTel-log) and the durable spool every audit
    /// event passes through. The `AuditListener` is wired only when at least one store is
    /// configured; a step commit then waits for the spool's sync.
    pub audit: AuditConfig,
    /// OTLP telemetry keys (endpoint / service-name / temporality / label
    /// allowlist — table in [`crate::otel::TelemetryConfig`]). Resolved from the SAME
    /// sources, but fail-OPEN: bad telemetry values degrade to defaults with warnings,
    /// they never refuse boot.
    pub telemetry: crate::otel::TelemetryConfig,
    /// The `/admin/*` OIDC gating keys (`sutra.admin.oidc.*`). Fail-CLOSED — the admin
    /// surface is never open by default; see [`AdminAuthConfig`].
    pub admin_auth: AdminAuthConfig,
    /// The declared capacity pools (`sutra.capacity-pools.<name>.*`), sorted by name. Channels
    /// reference them by name (`pool:`); a deployment naming an undeclared pool, or one whose
    /// `tenants` allow-list excludes the channel's tenant, fails to load. Empty by default.
    pub capacity_pools: Vec<sutra_channels::CapacityPool>,
    /// The declared object stores (`sutra.object-stores.<name>.*`), sorted by name; built at
    /// boot into the engine's own [`sutra_objectstore::ObjectStores`] and installed into
    /// [`sutra_objectstore::registry`].
    pub object_stores: Vec<ObjectStoreConfig>,
    /// TEST-ONLY seam (P1-7 time-skipping test runtime): installs a [`sutra_executor::TestClock`]
    /// as the "now" every temporal read in this boot uses — the executor's `now_supplier` (park
    /// due-ats, `<q:retry>` backoff), the timer poller's per-tick claim instant, and the
    /// timer-`<startEvent>` schedule arming instant. `None` (the only value [`EngineConfig::load`]
    /// / [`EngineConfig::default`] ever produce — there is no `sutra.*` key or `SUTRA_*` env var
    /// for this field) reads the real wall clock exactly as before this field existed: every
    /// existing boot path is byte-identical. Set it only by constructing an `EngineConfig` from
    /// Rust code that holds a `TestClock` — see `sutra_engine::fast_forward_until` for the paired
    /// test helper.
    pub now_override: Option<sutra_executor::TestClock>,
    /// The channel broker connectivity events are delivered on
    /// (`sutra.engine.connectivity-events.channel`, env `SUTRA_CONNECTIVITY_EVENTS_CHANNEL`).
    /// When set, each outage start and end a transport reports for one of a deployment's
    /// channels is delivered to that deployment as an inbound JSON message on this channel, if
    /// the deployment declares it (normally as `transport: local`). Unset (the default): no
    /// events are collected.
    pub connectivity_events_channel: Option<String>,
    /// For a program that starts an engine itself; see [`BootSettings`].
    pub boot: BootSettings,
}

impl Default for EngineConfig {
    /// The documented per-key defaults with NO deployments source — callers (tests) fill
    /// in `deployments_dir`; `EngineConfig::load` enforces that it is set.
    fn default() -> EngineConfig {
        EngineConfig {
            deployment_source: DeploymentSourceKind::Dir,
            deployments_dir: None,
            deployments_poll_interval: std::time::Duration::from_secs(2),
            http_port: 8080,
            http_max_body_bytes: sutra_channels::DEFAULT_HTTP_MAX_BODY_BYTES,
            datasource_url: None,
            crypto_master_key: None,
            crypto_envelope: CryptoEnvelopeConfig::default(),
            incident_sql: false,
            datasource_username: None,
            datasource_password: None,
            outbox_tick_interval: std::time::Duration::from_secs(5),
            outbox_tuning: OutboxTuning::default(),
            datasource_pools: DatasourcePools::default(),
            outbox_retry: RetryConfig::default(),
            deferred_ack: DeferredAckConfig::default(),
            external_task: sutra_channels::ExternalTaskLimits::default(),
            instance_sweep: crate::sweeper::StuckInstanceScannerConfig::default(),
            engine_shards: EngineShardConfig::default(),
            instance_retention: crate::sweeper::TerminalRetentionConfig::default(),
            payload_cap_bytes: sutra_channels::PayloadCapPolicy::DEFAULT_MAX_PAYLOAD_BYTES,
            rls_bypass_check_enabled: true,
            audit: AuditConfig::default(),
            telemetry: crate::otel::TelemetryConfig::default(),
            admin_auth: AdminAuthConfig::default(),
            capacity_pools: Vec::new(),
            object_stores: Vec::new(),
            now_override: None,
            connectivity_events_channel: None,
            boot: BootSettings::default(),
        }
    }
}

/// What a program that starts an engine itself sets in place of variables of the process, which
/// every engine of the process reads. No key and no variable of its own: `None` reads the
/// variable as before.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BootSettings {
    /// The migration roots, in place of `SUTRA_DB_MIGRATIONS` and `SUTRA_AUDIT_DB_MIGRATIONS`.
    pub migration_roots: Option<Vec<PathBuf>>,
    /// The timer poller's tick, in place of `SUTRA_TIMER_TICK_MS`.
    pub timer_tick: Option<std::time::Duration>,
}

/// The `/admin/*` OIDC gating config (`sutra.admin.oidc.*`). The engine validates a
/// bearer JWT on every admin request: signature (against the JWKS), `iss`, `aud`, expiry, and a
/// required admin scope/claim. Fail-CLOSED:
///
/// * `dev_disabled == true` → the `/admin/*` surface is served WITHOUT auth (dev/compose only; a
///   loud startup warning records the posture). This is the ONLY way to disable gating.
/// * `dev_disabled == false` (default) AND `issuer`/`audience`/`jwks` all set → real JWT gating.
/// * `dev_disabled == false` AND the OIDC params are absent/incomplete → the surface is
///   **unconfigured** and every admin request fails closed with `503` (never open by default).
///
/// The values resolve through the envref SPI (`env:`/`secret:`/`${…}`) like every other engine
/// key; `jwks` additionally accepts a whole-value `secret:`/`env:` ref carrying an inline JWKS
/// document, so a mounted Secret volume feeds the keys with no network fetch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminAuthConfig {
    /// `sutra.admin.oidc.issuer` — the expected token `iss` (exact match). Required for gating.
    pub issuer: Option<String>,
    /// `sutra.admin.oidc.audience` — the expected token `aud` (membership). Required for gating.
    pub audience: Option<String>,
    /// `sutra.admin.oidc.jwks` — a JWKS **URL** (`https://…`, fetched + cached) or an inline JWKS
    /// JSON document (delivered via `secret:`/`${secret:…}`). Required for gating.
    pub jwks: Option<String>,
    /// `sutra.admin.oidc.role-claim` — the JWT claim carrying the caller's roles/scopes. A
    /// space-delimited string (OAuth2 `scope`) or a JSON array are both accepted. Default `roles`.
    pub role_claim: String,
    /// `sutra.admin.oidc.required-role` — the scope/role a caller must hold to reach `/admin/*`.
    /// A validated token that lacks it is authenticated-but-unauthorized → `403`. Default
    /// `sutra-admin`.
    pub required_role: String,
    /// `sutra.admin.oidc.dev-disabled` — the ONE explicit escape hatch: `true` serves `/admin/*`
    /// with NO auth (dev only). Default `false` (gating required). Never disabled implicitly.
    pub dev_disabled: bool,
    /// `sutra.admin.auth.scheme` — the static-secret admin gate (`apikey` | `bearer`), the SAME
    /// message-auth model the channels use (`inbound-auth.*`). When set (with `auth_key_ref`) it
    /// gates `/admin/*` in place of OIDC — the platform-wide auth-key+secret convention: possession
    /// of the expected key/secret in the configured header authorizes the request (no per-caller
    /// identity or scopes; that is the OIDC gate's role). Takes precedence over OIDC when both are
    /// set. Fail-closed on a missing/unresolvable key.
    pub auth_scheme: Option<String>,
    /// `sutra.admin.auth.key-ref` — the resolver ref (`secret:`/`env:`/`${…}`) whose resolved value
    /// is the expected key/secret. Required when `auth_scheme` is set.
    pub auth_key_ref: Option<String>,
    /// `sutra.admin.auth.header` — the header carrying the presented credential (default: `X-API-Key`
    /// for apikey, `authorization` for bearer).
    pub auth_header: Option<String>,
}

impl Default for AdminAuthConfig {
    /// Fail-closed defaults: no OIDC params, `roles`/`sutra-admin` claim wiring, gating NOT
    /// dev-disabled. With no issuer/audience/jwks set this yields an UNCONFIGURED surface that
    /// answers `503` on every admin request — closed until an operator either configures OIDC or
    /// sets the explicit dev flag.
    fn default() -> AdminAuthConfig {
        AdminAuthConfig {
            issuer: None,
            audience: None,
            jwks: None,
            role_claim: "roles".to_string(),
            required_role: "sutra-admin".to_string(),
            dev_disabled: false,
            auth_scheme: None,
            auth_key_ref: None,
            auth_header: None,
        }
    }
}

/// Retry-curve config (`sutra.<service>.retry.*`) — the generalized shape. Carries
/// plain values because the runtime [`sutra_channels::RetryPolicy`] holds a non-`Eq` jitter
/// sampler; it is converted to a policy at the wiring point. Defaults reproduce
/// `RetryPolicy::default()` (base `PT1S`, max `PT5M`, jitter on).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryConfig {
    pub base_delay: std::time::Duration,
    pub max_delay: std::time::Duration,
    pub jitter: bool,
    /// `sutra.<service>.retry.max-attempts` — the total attempts before an entry is abandoned.
    ///
    /// **`None` is the default and it means RETRY FOREVER**, which is deliberate and documented
    /// rather than an oversight: the outbox's whole contract is at-least-once delivery, and a
    /// default ceiling would silently convert "your broker was down for an hour" into "your
    /// message was dropped". Operators who prefer a bounded queue opt in; when they do, an
    /// exhausted entry is flagged terminal (V604 `poisoned`) rather than deleted, and raises one
    /// durable incident (`SUTRA.OUTBOUND.DELIVERY_ATTEMPTS_EXHAUSTED`).
    ///
    /// Values below 1 are rejected at load — "give up before attempting anything" is never what
    /// was meant.
    pub max_attempts: Option<i32>,
}

impl Default for RetryConfig {
    fn default() -> RetryConfig {
        RetryConfig {
            base_delay: std::time::Duration::from_secs(1),
            max_delay: std::time::Duration::from_secs(300),
            jitter: true,
            max_attempts: None,
        }
    }
}

/// The engine's audit-store config. Each store field enables one built-in
/// [`sutra_channels::AuditSink`]; the assembly opens the spool when at least one is enabled and
/// starts one shipper per store. `Default` = every store off (no spool, no audit emission).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditConfig {
    /// `sutra.audit.jsonl.path` — when set, the JSONL sink appends per-instance/per-node events to
    /// this file (the shape `sutra audit-replay --from-jsonl` reads).
    pub jsonl_path: Option<PathBuf>,
    /// `sutra.audit.otel.endpoint` — the OTLP endpoint of a DEDICATED audit observability stack. When
    /// set, the OTel-log sink exports each audit event as an OTLP log record (on the `sutra.audit`
    /// instrumentation scope) through its OWN logs pipeline pointed here — NEVER the engine's
    /// telemetry stream (audit stays a distinct, precisely-cullable sidecar). `None` = the OTel sink
    /// is unavailable.
    pub otel_endpoint: Option<String>,
    /// `sutra.audit.otel.service-name` — the `service.name` of the audit pipeline's resource.
    /// `None` = `sutra-audit`. The engine's own service name (`OTEL_SERVICE_NAME`) never renames
    /// the audit stream: it is a separate stream on purpose.
    pub otel_service_name: Option<String>,
    /// The engine's resource attributes (`sutra.telemetry.resource-attributes`), carried onto the
    /// audit pipeline's resource too, over `OTEL_RESOURCE_ATTRIBUTES` — so audit records name the
    /// same deployment or run as the engine telemetry.
    pub otel_resource_attributes: Vec<(String, String)>,
    /// `sutra.audit.otel.max-record-bytes` — the largest record the OTel-log store exports; a
    /// longer message text is cut to what fits.
    pub otel_max_record_bytes: usize,
    /// `sutra.audit.message-text` and `sutra.audit.message-text-max-bytes` — whether an audit
    /// point's `message` field is kept, and up to how many bytes. Off by default: message text is
    /// the most sensitive thing an audit record can hold.
    pub message_text: sutra_executor::MessageTextPolicy,
    /// `sutra.audit.sql.*` — the SQL audit store, on a database of its own: the store never shares
    /// the engine's operational database. With the hand-over (`hand_over`), records pass through
    /// that database on their way to a store.
    pub sql: AuditSqlConfig,
    /// `sutra.audit.sql.adopt-unowned` — whether the engine takes over the records that name no
    /// engine (written before 0.9.4). Without a SQL audit store it has no effect.
    pub sql_adopt_unowned: bool,
    /// `sutra.audit.retention*` — how long audit is kept.
    pub retention: AuditRetentionConfig,
    /// `sutra.audit.redaction*` — the redaction-off window.
    pub redaction: AuditRedactionConfig,
    /// The durable spool every audit event passes through, its shippers, the JSONL file store,
    /// the engine's default store and the shutdown budget.
    pub spool: AuditSpoolSettings,
    /// `sutra.audit.hand-over.*`: the records a step writes into the engine database with its own
    /// transaction. They stay there until each store's task has shipped them, and are in that
    /// database's write-ahead log and backups. Records made while redaction is off are not handed
    /// over; they take the spool.
    pub hand_over: HandOverConfig,
}

/// `sutra.audit.hand-over.*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandOverConfig {
    /// `sutra.audit.hand-over.enabled`: whether passes hand their records over. Off, every pass
    /// takes the spool; what waits in the table is still shipped.
    pub enabled: bool,
    /// `sutra.audit.hand-over.max-bytes`: the records that may wait for one store before new
    /// passes take the spool.
    pub max_bytes: u64,
}

/// The least `sutra.audit.hand-over.max-bytes`.
const HAND_OVER_MIN_BYTES: u64 = 16 * 1024 * 1024;

/// The most `sutra.audit.spool.idle-sync-ms`.
const IDLE_SYNC_MAX_MS: u64 = 1_000;

impl Default for HandOverConfig {
    fn default() -> HandOverConfig {
        HandOverConfig {
            enabled: true,
            max_bytes: 1024 * 1024 * 1024,
        }
    }
}

/// The bounds of `sutra.audit.otel.max-record-bytes`; the upper one is the default.
const OTEL_RECORD_BYTES: std::ops::RangeInclusive<usize> = 65_536..=2_097_152;

/// The bounds of `sutra.audit.message-text-max-bytes`.
const MESSAGE_TEXT_BYTES: std::ops::RangeInclusive<usize> = 1_024..=4_194_304;

impl Default for AuditConfig {
    fn default() -> AuditConfig {
        AuditConfig {
            jsonl_path: None,
            otel_endpoint: None,
            otel_service_name: None,
            otel_resource_attributes: Vec::new(),
            otel_max_record_bytes: *OTEL_RECORD_BYTES.end(),
            message_text: Default::default(),
            sql: Default::default(),
            sql_adopt_unowned: Default::default(),
            retention: Default::default(),
            redaction: Default::default(),
            spool: Default::default(),
            hand_over: Default::default(),
        }
    }
}

/// The audit spool and what ships it (`sutra.audit.spool.*`, `sutra.audit.jsonl.*`,
/// `sutra.audit.batch-*`, `sutra.audit.default-sink`, `sutra.audit.shutdown-timeout`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditSpoolSettings {
    /// The spool. Its `sinks` are filled in by the assembly from the stores it builds.
    pub spool: sutra_channels::AuditSpoolConfig,
    /// `sutra.audit.batch-max` and `sutra.audit.batch-linger-ms`.
    pub shipper: sutra_channels::ShipperConfig,
    /// The JSONL file store, when `sutra.audit.jsonl.dir` is set.
    pub files: Option<sutra_channels::AuditFilesConfig>,
    /// `sutra.audit.default-sink`: the store a process audits into when neither its package
    /// manifest names one nor exactly one store is configured.
    pub default_sink: Option<String>,
    /// `sutra.audit.shutdown-timeout`: how long shutdown waits for each store to ship what the
    /// spool holds. What is left ships at the next start.
    pub shutdown_timeout: std::time::Duration,
}

impl Default for AuditSpoolSettings {
    fn default() -> AuditSpoolSettings {
        AuditSpoolSettings {
            spool: sutra_channels::AuditSpoolConfig::default(),
            shipper: sutra_channels::ShipperConfig::default(),
            files: None,
            default_sink: None,
            shutdown_timeout: std::time::Duration::from_secs(10),
        }
    }
}

/// The redaction-off window as configured (`sutra.audit.redaction*`). `Default` = redaction on.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuditRedactionConfig {
    /// The window to open; `None` = redaction is on.
    pub off: Option<AuditRedactionOff>,
    /// `off` was configured with an end that has passed: the engine starts with redaction on.
    pub passed_until: Option<String>,
    /// Keys of the window that are set without `off`, and so do nothing.
    pub ignored_keys: Vec<&'static str>,
}

/// A configured window that has not ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditRedactionOff {
    /// `sutra.audit.redaction.off-until`: the instant redaction comes back on.
    pub until: time::OffsetDateTime,
    /// `sutra.audit.redaction.off-reason`, recorded with the window.
    pub reason: String,
    /// `sutra.audit.redaction.deployments`: deployment ids or module keys; empty = all.
    pub deployments: std::collections::BTreeSet<String>,
}

/// `SUTRA.CONFIG.AUDIT.REDACTION_INVALID`: another value than `on` or `off`, a malformed
/// instant, a reason that is too long.
pub const AUDIT_REDACTION_INVALID: &str = "SUTRA.CONFIG.AUDIT.REDACTION_INVALID";
/// `SUTRA.CONFIG.AUDIT.REDACTION_UNTIL_REQUIRED`: `off` without `off-until`.
pub const AUDIT_REDACTION_UNTIL_REQUIRED: &str = "SUTRA.CONFIG.AUDIT.REDACTION_UNTIL_REQUIRED";
/// `SUTRA.CONFIG.AUDIT.REDACTION_REASON_REQUIRED`: `off` without `off-reason`.
pub const AUDIT_REDACTION_REASON_REQUIRED: &str = "SUTRA.CONFIG.AUDIT.REDACTION_REASON_REQUIRED";
/// `SUTRA.CONFIG.AUDIT.REDACTION_UNTIL_TOO_FAR`: `off-until` more than 7 days ahead.
pub const AUDIT_REDACTION_UNTIL_TOO_FAR: &str = "SUTRA.CONFIG.AUDIT.REDACTION_UNTIL_TOO_FAR";

/// The most characters `off-reason` may have.
const AUDIT_REDACTION_REASON_MAX: usize = 500;

/// Log what the window's keys ask for that has no effect: an end that has passed, and keys set
/// without `off`.
pub fn warn_audit_redaction_keys(redaction: &AuditRedactionConfig) {
    if let Some(until) = &redaction.passed_until {
        tracing::warn!(
            until = %until,
            "sutra.audit.redaction.off-until has passed: redaction is on; the \
             sutra.audit.redaction keys can be removed"
        );
    }
    if !redaction.ignored_keys.is_empty() {
        tracing::warn!(
            keys = %redaction.ignored_keys.join(", "),
            "keys ignored: they have an effect only with sutra.audit.redaction=off"
        );
    }
}

/// `SUTRA.CONFIG.AUDIT.NO_RETENTION`: a WARN at start for each audit store that keeps every
/// record. The engine sets no period of its own: deleting audit is the operator's decision.
pub const AUDIT_NO_RETENTION: &str = "SUTRA.CONFIG.AUDIT.NO_RETENTION";

/// Log one WARN [`AUDIT_NO_RETENTION`] for each configured audit store without a retention,
/// naming the store, the key to set and what happens when its disk fills.
pub fn warn_unbounded_audit_stores(audit: &AuditConfig) {
    let warn = |store: &str, key: &str, message: &str| {
        tracing::warn!(code = AUDIT_NO_RETENTION, store, key, "{message}");
    };
    if audit.sql.url.is_some() && audit.retention.retention.is_none() {
        warn(
            "sql",
            "sutra.audit.retention",
            "the SQL audit store keeps every record: set sutra.audit.retention. When the audit \
             database's disk is full nothing more can be stored, the audit spool fills up and the \
             engine stops taking work",
        );
    }
    if audit
        .spool
        .files
        .as_ref()
        .is_some_and(|files| files.retention.is_none())
    {
        warn(
            "jsonl",
            "sutra.audit.jsonl.retention",
            "the audit file store keeps every file: set sutra.audit.jsonl.retention. When its \
             disk is full nothing more can be stored, the audit spool fills up and the engine \
             stops taking work",
        );
    }
    if audit.jsonl_path.is_some() {
        warn(
            "jsonl",
            "sutra.audit.jsonl.dir",
            "the single audit file has no retention and grows without end: use \
             sutra.audit.jsonl.dir with sutra.audit.jsonl.retention instead. When its disk is \
             full nothing more can be stored, the audit spool fills up and the engine stops \
             taking work",
        );
    }
}

/// `SUTRA.CONFIG.AUDIT.SQL_URL_REQUIRED`: the deprecated `sutra.audit.sql=true` with no
/// `sutra.audit.sql.url`. Refuses startup: SQL audit now needs a database of its own.
pub const AUDIT_SQL_URL_REQUIRED: &str = "SUTRA.CONFIG.AUDIT.SQL_URL_REQUIRED";
/// `SUTRA.CONFIG.AUDIT.SQL_CONFLICT`: `sutra.audit.sql=false` together with a
/// `sutra.audit.sql.url`. Refuses startup: the two settings contradict each other.
pub const AUDIT_SQL_CONFLICT: &str = "SUTRA.CONFIG.AUDIT.SQL_CONFLICT";
/// `SUTRA.CONFIG.AUDIT.SHARES_ENGINE_DB`: the audit URL names the engine datasource's host, port
/// and database. Refuses startup.
pub const AUDIT_SHARES_ENGINE_DB: &str = "SUTRA.CONFIG.AUDIT.SHARES_ENGINE_DB";
/// `SUTRA.CONFIG.AUDIT.SAME_SERVER`: the audit database is on the engine datasource's server
/// (same host and port, another database). A warning: production needs a separate instance.
pub const AUDIT_SAME_SERVER: &str = "SUTRA.CONFIG.AUDIT.SAME_SERVER";

/// The SQL audit store's database (`sutra.audit.sql.*`). The store is on when `url` is set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditSqlConfig {
    /// `sutra.audit.sql.url` — a `postgres://` URL of the audit database. `None` = no SQL store.
    pub url: Option<String>,
    /// `sutra.audit.sql.username` — overrides the URL's user. A secret reference (`env:`,
    /// `secret:`, …), resolved when the pool is opened.
    pub username: Option<String>,
    /// `sutra.audit.sql.password` — overrides the URL's password. A secret reference, resolved
    /// when the pool is opened.
    pub password: Option<String>,
    /// `sutra.audit.sql.max-connections` — the audit pool's size. Default 4.
    pub max_connections: u32,
    /// The deprecated `sutra.audit.sql` boolean, when it was set. `Some(true)` with a URL is
    /// accepted with a deprecation warning; the other combinations are refused at load.
    pub legacy_flag: Option<bool>,
}

impl Default for AuditSqlConfig {
    fn default() -> Self {
        AuditSqlConfig {
            url: None,
            username: None,
            password: None,
            max_connections: 4,
            legacy_flag: None,
        }
    }
}

impl AuditSqlConfig {
    /// Whether the SQL audit store is configured.
    pub fn enabled(&self) -> bool {
        self.url.is_some()
    }
}

/// Where the audit database sits relative to the engine's own datasource.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditDbPlacement {
    /// Another server (host or port differs), or the engine has no datasource.
    Separate,
    /// The engine datasource's server, another database: allowed, with
    /// [`AUDIT_SAME_SERVER`] logged.
    SameServer,
}

/// Compare the audit URL with the engine datasource URL by host, port and database (the
/// database defaulting to the user name, as PostgreSQL does). The same database is
/// [`AUDIT_SHARES_ENGINE_DB`], an error. Host aliases (`localhost` against `127.0.0.1`) are not
/// resolved, which is why the same server is only a warning, never a refusal.
pub fn audit_db_placement(
    engine_url: Option<&str>,
    engine_username: Option<&str>,
    audit_url: &str,
    audit_username: Option<&str>,
) -> Result<AuditDbPlacement, ConfigError> {
    use std::str::FromStr as _;
    let parse = |key: &str, url: &str, user: Option<&str>| {
        sqlx::postgres::PgConnectOptions::from_str(url)
            .map(|o| match user {
                Some(user) => o.username(user),
                None => o,
            })
            .map_err(|e| ConfigError(format!("{key}: '{url}' is not a PostgreSQL URL: {e}")))
    };
    let audit = parse("sutra.audit.sql.url", audit_url, audit_username)?;
    let Some(engine_url) = engine_url else {
        return Ok(AuditDbPlacement::Separate);
    };
    let engine = parse("sutra.datasource.url", engine_url, engine_username)?;
    let server =
        |o: &sqlx::postgres::PgConnectOptions| (o.get_host().to_ascii_lowercase(), o.get_port());
    let database = |o: &sqlx::postgres::PgConnectOptions| {
        o.get_database()
            .unwrap_or_else(|| o.get_username())
            .to_string()
    };
    if server(&audit) != server(&engine) {
        return Ok(AuditDbPlacement::Separate);
    }
    if database(&audit) == database(&engine) {
        return Err(ConfigError(format!(
            "{AUDIT_SHARES_ENGINE_DB}: sutra.audit.sql.url names the engine's own database \
             ({}:{}/{}) — the audit store never shares the engine's operational database, which \
             holds a step's records only until they are shipped to the store; point it at a \
             database of its own",
            audit.get_host(),
            audit.get_port(),
            database(&audit)
        )));
    }
    Ok(AuditDbPlacement::SameServer)
}

/// Audit retention (`sutra.audit.retention*`). The audit database's sweeper deletes rows older
/// than `retention`, batch by batch; the JSONL file store's timer runs on `sweep_interval` too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditRetentionConfig {
    /// `sutra.audit.retention` — how long an audit row is kept in the audit database. `None`
    /// (the default) keeps it forever.
    pub retention: Option<std::time::Duration>,
    /// `sutra.audit.retention-sweep-interval` — how often retention runs. Default PT10M.
    pub sweep_interval: std::time::Duration,
    /// `sutra.audit.retention-batch` — rows deleted per statement. Default 10000.
    pub batch: u32,
}

impl Default for AuditRetentionConfig {
    fn default() -> Self {
        AuditRetentionConfig {
            retention: None,
            sweep_interval: std::time::Duration::from_secs(600),
            batch: 10_000,
        }
    }
}

/// KEK-wrap envelope key source (`sutra.crypto.envelope.*`). When
/// `enabled`, the assembly builds a `sutra_crypto::EnvelopeKeyProvider`: it loads the sealed
/// `key_id → WrappedDataKey` map from the `data_key` store and unwraps DEKs under a KEK resolved
/// (whole-value `secret:`/`env:`/`vault:`/`aws-secrets:`) from `kek_ref`. `Default` = disabled.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CryptoEnvelopeConfig {
    /// `sutra.crypto.envelope.enabled` — selects the envelope KeyProvider over `crypto_master_key`
    /// (mutually exclusive; the two are validated fail-closed at load).
    pub enabled: bool,
    /// `sutra.crypto.envelope.kek` — the key-encryption-key reference, resolved whole-value at
    /// build time (NOT trimmed / not scheme-resolved here). Required when `enabled`.
    pub kek_ref: Option<String>,
}

/// The deferred-ack registry knobs (`sutra.ack.deferred.*`). The registry backs
/// broker `ack-mode: on-complete` channels: a parked instance's broker settle is held
/// here until its terminal event; `capacity` bounds the in-memory registry (overflow
/// nacks the OLDEST entry — `SUTRA.ACK.DEFERRED_OVERFLOW`), `timeout` is the per-entry
/// max age the periodic sweep enforces (`SUTRA.ACK.DEFERRED_TIMEOUT`), and
/// `sweep_interval` is the sweep task's cadence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredAckConfig {
    /// `sutra.ack.deferred.capacity` (env `SUTRA_ACK_DEFERRED_CAPACITY`) — bounded
    /// registry size. Default 10 000.
    pub capacity: usize,
    /// `sutra.ack.deferred.timeout` (env `SUTRA_ACK_DEFERRED_TIMEOUT`, ISO-8601 or bare
    /// seconds) — per-entry max age before the sweep nacks it. Default `PT1H`.
    pub timeout: std::time::Duration,
    /// `sutra.ack.deferred.sweep-interval` (env `SUTRA_ACK_DEFERRED_SWEEP_INTERVAL`,
    /// ISO-8601 or bare seconds) — the `sweep_timeouts()` cadence. Default `PT1M`.
    pub sweep_interval: std::time::Duration,
}

impl Default for DeferredAckConfig {
    fn default() -> DeferredAckConfig {
        DeferredAckConfig {
            capacity: 10_000,
            timeout: std::time::Duration::from_secs(3600),
            sweep_interval: std::time::Duration::from_secs(60),
        }
    }
}

/// The engine datasource's connection pools.
///
/// Two pools over the one database, so the work that admits new instances and the work that
/// finishes them never queue for the same connections: the MAIN pool serves the actor lanes
/// (intake, steps, resumes), the DISPATCH pool serves the outbox dispatcher, the timer poller and
/// the background sweepers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatasourcePools {
    /// `sutra.datasource.max-connections` (env `SUTRA_DATASOURCE_MAX_CONNECTIONS`) — the main
    /// pool, integer >= 1, default `8` (the size hardcoded before 0.6.5). Size it at least to
    /// `sutra.engine.shards`: each lane holds one connection while it commits a step.
    pub max_connections: u32,
    /// `sutra.datasource.dispatch-max-connections` (env
    /// `SUTRA_DATASOURCE_DISPATCH_MAX_CONNECTIONS`) — the dispatch pool, integer >= 1, default
    /// `4`: the claimer and the delete batcher each hold at most one connection at a time, which
    /// leaves two for the defers, requeues and poisons of failed sends in a burst.
    pub dispatch_max_connections: u32,
}

impl Default for DatasourcePools {
    fn default() -> DatasourcePools {
        DatasourcePools {
            max_connections: sutra_datastore::DEFAULT_MAX_CONNECTIONS,
            dispatch_max_connections: 4,
        }
    }
}

/// The concurrent outbox dispatcher's sizing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboxTuning {
    /// `sutra.outbox.workers` (env `SUTRA_OUTBOX_WORKERS`) — the most sends in flight at once,
    /// across every destination; integer >= 1 (capped at 1024), default
    /// [`DEFAULT_OUTBOX_WORKERS`]. One instance's rows are always delivered one after another, in
    /// order; rows of different instances are delivered in parallel. `1` delivers one row at a
    /// time, as every release before 0.6.5 did.
    pub workers: usize,
    /// `sutra.outbox.destination-concurrency` (env `SUTRA_OUTBOX_DESTINATION_CONCURRENCY`) — the
    /// most sends in flight to one destination authority (scheme + host + port); integer >= 1,
    /// default [`DEFAULT_OUTBOX_DESTINATION_CONCURRENCY`], clamped to `workers` with a WARN.
    pub destination_concurrency: usize,
    /// `sutra.outbox.max-buffered` (env `SUTRA_OUTBOX_MAX_BUFFERED`) — the most rows held in
    /// memory, in flight or queued; past it the claimer waits. Integer in `workers..=100000`
    /// (clamped with a WARN), default [`DEFAULT_OUTBOX_MAX_BUFFERED`].
    pub max_buffered: usize,
    /// `sutra.outbox.lag-warn` (env `SUTRA_OUTBOX_LAG_WARN`) — a delivered row whose
    /// enqueue-to-delivery lag exceeds this logs a WARN, at most once a minute. ISO-8601 duration
    /// or bare seconds, default `PT10S`; `PT0S` turns it off.
    pub lag_warn: std::time::Duration,
    /// `sutra.outbox.batch-size` (env `SUTRA_OUTBOX_BATCH_SIZE`) — rows claimed per deployment
    /// per claim, integer >= 1 (capped at 10 000), default `50` (the value hardcoded before 0.6.5).
    pub batch_size: i64,
}

/// The default `sutra.outbox.workers`, chosen by benchmark (see the throughput tuning page).
pub const DEFAULT_OUTBOX_WORKERS: usize = 32;

/// The default `sutra.outbox.destination-concurrency`, chosen by benchmark (see the throughput
/// tuning page).
pub const DEFAULT_OUTBOX_DESTINATION_CONCURRENCY: usize = 32;

/// The default `sutra.outbox.max-buffered`.
pub const DEFAULT_OUTBOX_MAX_BUFFERED: usize = 4096;

/// The upper bound of `sutra.outbox.max-buffered`.
const MAX_OUTBOX_BUFFERED: usize = 100_000;

impl Default for OutboxTuning {
    fn default() -> OutboxTuning {
        OutboxTuning {
            workers: DEFAULT_OUTBOX_WORKERS,
            destination_concurrency: DEFAULT_OUTBOX_DESTINATION_CONCURRENCY,
            max_buffered: DEFAULT_OUTBOX_MAX_BUFFERED,
            lag_warn: std::time::Duration::from_secs(10),
            batch_size: 50,
        }
    }
}

/// The execution shard-router knobs (`sutra.engine.*`) — the engine-actor lane count and
/// the per-lane mailbox bound consumed by `sutra_channels::spawn_engine_sharded`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineShardConfig {
    /// `sutra.engine.shards` (env `SUTRA_ENGINE_SHARDS`) — integer ≥ 1, default `1`
    /// (one actor lane, byte-identical to the pre-router engine). At N > 1 the router
    /// spawns N identical actor lanes and routes every piece of instance-addressed work
    /// by the stable instance-id hash; per-INSTANCE serialization is preserved at every
    /// N, while the incidental cross-INSTANCE serialization the single lane provided as
    /// a side effect disappears (execution scale-out §6.1) — which is why the default
    /// stays 1 and turning it up is an explicit operator action.
    pub shards: u32,
    /// `sutra.engine.shard-queue-capacity` (env `SUTRA_ENGINE_SHARD_QUEUE_CAPACITY`) —
    /// per-shard mailbox bound, integer ≥ 1. `None` (the default, and the unset value) is
    /// UNBOUNDED — parity with the engine queue as it has always been. When bounded, a
    /// full mailbox makes the enqueue await on the caller's async task, so backpressure
    /// propagates to the transport rather than growing the queue.
    pub queue_capacity: Option<usize>,
}

impl Default for EngineShardConfig {
    fn default() -> EngineShardConfig {
        EngineShardConfig {
            shards: 1,
            queue_capacity: None,
        }
    }
}

/// A configuration error — missing required key or unresolvable value (fail-closed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

impl EngineConfig {
    /// Load from the process environment + the optional config file (see module docs).
    pub fn load() -> Result<EngineConfig, ConfigError> {
        let file = std::env::var("SUTRA_CONFIG").unwrap_or_else(|_| "sutra.properties".into());
        let file_values = read_properties(&PathBuf::from(file))?;
        EngineConfig::from_sources(&file_values, &|name| std::env::var(name).ok())
    }

    /// Pure resolution over explicit sources (unit-testable without process-global env).
    pub(crate) fn from_sources(
        file: &BTreeMap<String, String>,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<EngineConfig, ConfigError> {
        let value = |file_key: &str, canonical: &str| -> Result<Option<String>, ConfigError> {
            let raw = env(canonical).or_else(|| file.get(file_key).cloned());
            match raw {
                None => Ok(None),
                Some(raw) => envref::resolve_placeholders(&raw)
                    .map(Some)
                    .map_err(|e| ConfigError(format!("config key '{file_key}': {e}"))),
            }
        };

        let deployment_source = match value("sutra.deployment.source", "SUTRA_DEPLOYMENT_SOURCE")? {
            None => DeploymentSourceKind::Dir,
            Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
                "dir" => DeploymentSourceKind::Dir,
                "db" => DeploymentSourceKind::Db,
                other => {
                    return Err(ConfigError(format!(
                        "sutra.deployment.source: '{other}' is not 'dir' or 'db'"
                    )))
                }
            },
        };

        let deployments_dir = value("sutra.deployments.dir", "SUTRA_DEPLOYMENTS_DIR")?;
        if deployment_source == DeploymentSourceKind::Dir && deployments_dir.is_none() {
            return Err(ConfigError(
                "sutra.deployments.dir (env SUTRA_DEPLOYMENTS_DIR — a directory of .sutra \
                 archives) is required for the 'dir' deployment source; the engine has nothing \
                 to load without one (use sutra.deployment.source=db for the DB-backed store)"
                    .to_string(),
            ));
        }

        let deployments_poll_interval = match value(
            "sutra.deployments.poll-interval",
            "SUTRA_DEPLOYMENTS_POLL_INTERVAL",
        )? {
            None => std::time::Duration::from_secs(2),
            Some(raw) => parse_duration(&raw).map_err(|e| {
                ConfigError(format!("sutra.deployments.poll-interval: '{raw}' — {e}"))
            })?,
        };

        let http_port = match value("sutra.http.port", "SUTRA_HTTP_PORT")? {
            None => 8080,
            Some(p) => p
                .trim()
                .parse::<u16>()
                .map_err(|_| ConfigError(format!("sutra.http.port: '{p}' is not a valid port")))?,
        };

        let http_max_body_bytes =
            match value("sutra.http.max-body-bytes", "SUTRA_HTTP_MAX_BODY_BYTES")? {
                None => sutra_channels::DEFAULT_HTTP_MAX_BODY_BYTES,
                Some(raw) => parse_http_max_body_bytes(&raw)?,
            };

        let outbox_tick_interval =
            match value("sutra.outbox.tick-interval", "SUTRA_OUTBOX_TICK_INTERVAL")? {
                None => std::time::Duration::from_secs(5),
                Some(raw) => parse_duration(&raw).map_err(|e| {
                    ConfigError(format!("sutra.outbox.tick-interval: '{raw}' — {e}"))
                })?,
            };

        let outbox_retry = parse_retry(&value, "outbox", "OUTBOX", RetryConfig::default())?;

        // The concurrent outbox dispatcher's sizing (`sutra.outbox.workers` / `.batch-size`).
        let outbox_defaults = OutboxTuning::default();
        let positive = |key: &str, raw: &str| -> Result<u64, ConfigError> {
            raw.trim()
                .parse::<u64>()
                .ok()
                .filter(|n| *n >= 1)
                .ok_or_else(|| ConfigError(format!("{key}: '{raw}' is not an integer >= 1")))
        };
        let pool_defaults = DatasourcePools::default();
        let datasource_pools = DatasourcePools {
            max_connections: match value(
                "sutra.datasource.max-connections",
                "SUTRA_DATASOURCE_MAX_CONNECTIONS",
            )? {
                None => pool_defaults.max_connections,
                Some(raw) => positive("sutra.datasource.max-connections", &raw)?.min(10_000) as u32,
            },
            dispatch_max_connections: match value(
                "sutra.datasource.dispatch-max-connections",
                "SUTRA_DATASOURCE_DISPATCH_MAX_CONNECTIONS",
            )? {
                None => pool_defaults.dispatch_max_connections,
                Some(raw) => {
                    positive("sutra.datasource.dispatch-max-connections", &raw)?.min(10_000) as u32
                }
            },
        };
        let workers = match value("sutra.outbox.workers", "SUTRA_OUTBOX_WORKERS")? {
            None => outbox_defaults.workers,
            Some(raw) => positive("sutra.outbox.workers", &raw)?.min(1024) as usize,
        };
        let destination_concurrency = match value(
            "sutra.outbox.destination-concurrency",
            "SUTRA_OUTBOX_DESTINATION_CONCURRENCY",
        )? {
            None => outbox_defaults.destination_concurrency,
            Some(raw) => positive("sutra.outbox.destination-concurrency", &raw)?.min(1024) as usize,
        };
        let max_buffered = match value("sutra.outbox.max-buffered", "SUTRA_OUTBOX_MAX_BUFFERED")? {
            None => outbox_defaults.max_buffered,
            Some(raw) => {
                positive("sutra.outbox.max-buffered", &raw)?.min(u64::from(u32::MAX)) as usize
            }
        };
        let outbox_tuning = OutboxTuning {
            workers,
            destination_concurrency: clamp_outbox_bound(
                "sutra.outbox.destination-concurrency",
                destination_concurrency,
                1,
                workers,
            ),
            max_buffered: clamp_outbox_bound(
                "sutra.outbox.max-buffered",
                max_buffered,
                workers,
                MAX_OUTBOX_BUFFERED,
            ),
            lag_warn: match value("sutra.outbox.lag-warn", "SUTRA_OUTBOX_LAG_WARN")? {
                None => outbox_defaults.lag_warn,
                Some(raw) => parse_duration(&raw)
                    .map_err(|e| ConfigError(format!("sutra.outbox.lag-warn: '{raw}' — {e}")))?,
            },
            batch_size: match value("sutra.outbox.batch-size", "SUTRA_OUTBOX_BATCH_SIZE")? {
                None => outbox_defaults.batch_size,
                Some(raw) => positive("sutra.outbox.batch-size", &raw)?.min(10_000) as i64,
            },
        };

        // The deferred-ack registry knobs (`sutra.ack.deferred.*`).
        let deferred_ack_defaults = DeferredAckConfig::default();
        let deferred_ack = DeferredAckConfig {
            capacity: match value("sutra.ack.deferred.capacity", "SUTRA_ACK_DEFERRED_CAPACITY")? {
                None => deferred_ack_defaults.capacity,
                Some(raw) => raw
                    .trim()
                    .parse::<usize>()
                    .ok()
                    .filter(|c| *c > 0)
                    .ok_or_else(|| {
                        ConfigError(format!(
                            "sutra.ack.deferred.capacity: '{raw}' is not a positive entry count"
                        ))
                    })?,
            },
            timeout: match value("sutra.ack.deferred.timeout", "SUTRA_ACK_DEFERRED_TIMEOUT")? {
                None => deferred_ack_defaults.timeout,
                Some(raw) => parse_duration(&raw).map_err(|e| {
                    ConfigError(format!("sutra.ack.deferred.timeout: '{raw}' — {e}"))
                })?,
            },
            sweep_interval: match value(
                "sutra.ack.deferred.sweep-interval",
                "SUTRA_ACK_DEFERRED_SWEEP_INTERVAL",
            )? {
                None => deferred_ack_defaults.sweep_interval,
                Some(raw) => parse_duration(&raw).map_err(|e| {
                    ConfigError(format!("sutra.ack.deferred.sweep-interval: '{raw}' — {e}"))
                })?,
            },
        };
        if deferred_ack.sweep_interval.is_zero() {
            return Err(ConfigError(
                "sutra.ack.deferred.sweep-interval must be positive (a zero interval would \
                 hot-loop the sweep task)"
                    .to_string(),
            ));
        }

        // The external-task (pull) surface's bounds (`sutra.external-task.*`).
        let external_task_defaults = sutra_channels::ExternalTaskLimits::default();
        let external_task = sutra_channels::ExternalTaskLimits {
            default_lock_duration: duration_key(
                &value,
                "sutra.external-task.default-lock-duration",
                "SUTRA_EXTERNAL_TASK_DEFAULT_LOCK_DURATION",
                external_task_defaults.default_lock_duration,
            )?,
            max_lock_duration: duration_key(
                &value,
                "sutra.external-task.max-lock-duration",
                "SUTRA_EXTERNAL_TASK_MAX_LOCK_DURATION",
                external_task_defaults.max_lock_duration,
            )?,
            max_async_response_timeout: duration_key(
                &value,
                "sutra.external-task.max-async-response-timeout",
                "SUTRA_EXTERNAL_TASK_MAX_ASYNC_RESPONSE_TIMEOUT",
                external_task_defaults.max_async_response_timeout,
            )?,
            max_tasks: match value(
                "sutra.external-task.max-tasks",
                "SUTRA_EXTERNAL_TASK_MAX_TASKS",
            )? {
                None => external_task_defaults.max_tasks,
                Some(raw) => raw
                    .trim()
                    .parse::<u32>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| {
                        ConfigError(format!(
                            "sutra.external-task.max-tasks: '{raw}' is not a positive task count"
                        ))
                    })?,
            },
            retries: match value("sutra.external-task.retries", "SUTRA_EXTERNAL_TASK_RETRIES")? {
                None => external_task_defaults.retries,
                Some(raw) => raw
                    .trim()
                    .parse::<i32>()
                    .ok()
                    .filter(|n| *n >= 0)
                    .ok_or_else(|| {
                        ConfigError(format!(
                            "sutra.external-task.retries: '{raw}' is not a non-negative retry \
                             budget"
                        ))
                    })?,
            },
            retry_timeout: duration_key(
                &value,
                "sutra.external-task.retry-timeout",
                "SUTRA_EXTERNAL_TASK_RETRY_TIMEOUT",
                external_task_defaults.retry_timeout,
            )?,
        };
        if external_task.default_lock_duration > external_task.max_lock_duration {
            return Err(ConfigError(
                "sutra.external-task.default-lock-duration must not exceed \
                 sutra.external-task.max-lock-duration (the default would be rejected by its \
                 own ceiling on every request)"
                    .to_string(),
            ));
        }
        if external_task.default_lock_duration.is_zero() {
            return Err(ConfigError(
                "sutra.external-task.default-lock-duration must be positive (a zero lock is \
                 expired the instant it is handed out)"
                    .to_string(),
            ));
        }

        // The stuck-instance scanner knobs (`sutra.instance.*`).
        let instance_sweep_defaults = crate::sweeper::StuckInstanceScannerConfig::default();
        let instance_sweep = crate::sweeper::StuckInstanceScannerConfig {
            interval: match value(
                "sutra.instance.sweep-interval",
                "SUTRA_INSTANCE_SWEEP_INTERVAL",
            )? {
                None => instance_sweep_defaults.interval,
                Some(raw) => parse_duration(&raw).map_err(|e| {
                    ConfigError(format!("sutra.instance.sweep-interval: '{raw}' — {e}"))
                })?,
            },
            claim_timeout: match value(
                "sutra.instance.claim-timeout",
                "SUTRA_INSTANCE_CLAIM_TIMEOUT",
            )? {
                None => instance_sweep_defaults.claim_timeout,
                Some(raw) => parse_duration(&raw).map_err(|e| {
                    ConfigError(format!("sutra.instance.claim-timeout: '{raw}' — {e}"))
                })?,
            },
            max_pass_duration: match value(
                "sutra.instance.max-pass-duration",
                "SUTRA_INSTANCE_MAX_PASS_DURATION",
            )? {
                None => instance_sweep_defaults.max_pass_duration,
                Some(raw) => {
                    let limit = parse_duration(&raw).map_err(|e| {
                        ConfigError(format!("sutra.instance.max-pass-duration: '{raw}' — {e}"))
                    })?;
                    (!limit.is_zero()).then_some(limit)
                }
            },
            inflight_chain_max_age: match value(
                "sutra.instance.inflight-chain-max-age",
                "SUTRA_INSTANCE_INFLIGHT_CHAIN_MAX_AGE",
            )? {
                None => instance_sweep_defaults.inflight_chain_max_age,
                Some(raw) => parse_duration(&raw).map_err(|e| {
                    ConfigError(format!(
                        "sutra.instance.inflight-chain-max-age: '{raw}' — {e}"
                    ))
                })?,
            },
        };
        if instance_sweep.inflight_chain_max_age.is_zero() {
            return Err(ConfigError(
                "sutra.instance.inflight-chain-max-age must be positive (a zero age would \
                 release the dedup rows of every chain while it is still in flight)"
                    .to_string(),
            ));
        }
        if instance_sweep.interval.is_zero() {
            return Err(ConfigError(
                "sutra.instance.sweep-interval must be positive (a zero interval would \
                 hot-loop the stuck-instance scanner)"
                    .to_string(),
            ));
        }
        if instance_sweep.claim_timeout.is_zero() {
            return Err(ConfigError(
                "sutra.instance.claim-timeout must be positive (a zero timeout would reclaim \
                 every instance the instant a replica claims it, re-opening the \
                 double-resume window the claim exists to close)"
                    .to_string(),
            ));
        }
        if instance_sweep.claim_timeout <= instance_sweep.interval {
            return Err(ConfigError(format!(
                "sutra.instance.claim-timeout ({:?}) must be strictly greater than \
                 sutra.instance.sweep-interval ({:?}) — a claim that expires within one sweep \
                 tick can be cleared while its owner is still mid-step",
                instance_sweep.claim_timeout, instance_sweep.interval
            )));
        }
        if let Some(limit) = instance_sweep.max_pass_duration {
            if limit < instance_sweep.claim_timeout {
                return Err(ConfigError(format!(
                    "sutra.instance.max-pass-duration ({limit:?}) must not be below \
                     sutra.instance.claim-timeout ({:?}); PT0S sets no limit",
                    instance_sweep.claim_timeout
                )));
            }
        }

        // The execution shard-router knobs (`sutra.engine.*`).
        let engine_shard_defaults = EngineShardConfig::default();
        let engine_shards = EngineShardConfig {
            shards: match value("sutra.engine.shards", "SUTRA_ENGINE_SHARDS")? {
                None => engine_shard_defaults.shards,
                Some(raw) => raw
                    .trim()
                    .parse::<u32>()
                    .ok()
                    .filter(|n| *n >= 1)
                    .ok_or_else(|| {
                        ConfigError(format!(
                            "sutra.engine.shards: '{raw}' is not an integer >= 1 (1 = the \
                             single-lane default)"
                        ))
                    })?,
            },
            queue_capacity: match value(
                "sutra.engine.shard-queue-capacity",
                "SUTRA_ENGINE_SHARD_QUEUE_CAPACITY",
            )? {
                None => engine_shard_defaults.queue_capacity,
                Some(raw) => Some(
                    raw.trim()
                        .parse::<usize>()
                        .ok()
                        .filter(|n| *n >= 1)
                        .ok_or_else(|| {
                            ConfigError(format!(
                                "sutra.engine.shard-queue-capacity: '{raw}' is not an integer \
                                 >= 1 (leave the key unset for an unbounded queue)"
                            ))
                        })?,
                ),
            },
        };
        // N > 1 is LIVE (execution scale-out Phase 2): the router spawns one actor lane
        // per shard. The 0-refusal above (the `>= 1` filter) is the only validation left.

        // Terminal-instance retention (`sutra.instance.retention*`). Note the ASYMMETRY with the
        // knobs above: a zero RETENTION is legal and meaningful (it restores delete-at-terminal),
        // while a zero purge INTERVAL is not (it would hot-loop the sweep task) — so only the
        // latter is rejected.
        let retention_defaults = crate::sweeper::TerminalRetentionConfig::default();
        let instance_retention = crate::sweeper::TerminalRetentionConfig {
            retention: match value("sutra.instance.retention", "SUTRA_INSTANCE_RETENTION")? {
                None => retention_defaults.retention,
                Some(raw) => parse_duration(&raw)
                    .map_err(|e| ConfigError(format!("sutra.instance.retention: '{raw}' — {e}")))?,
            },
            interval: match value(
                "sutra.instance.retention-sweep-interval",
                "SUTRA_INSTANCE_RETENTION_SWEEP_INTERVAL",
            )? {
                None => retention_defaults.interval,
                Some(raw) => parse_duration(&raw).map_err(|e| {
                    ConfigError(format!(
                        "sutra.instance.retention-sweep-interval: '{raw}' — {e}"
                    ))
                })?,
            },
        };
        if instance_retention.interval.is_zero() {
            return Err(ConfigError(
                "sutra.instance.retention-sweep-interval must be positive (a zero interval \
                 would hot-loop the terminal-retention purge). To keep NO history at all, set \
                 sutra.instance.retention=PT0S instead — that deletes at the terminal step and \
                 leaves the sweep with nothing to do"
                    .to_string(),
            ));
        }

        let payload_cap_bytes = match value(
            "sutra.codec.max-payload-bytes",
            "SUTRA_CODEC_MAX_PAYLOAD_BYTES",
        )? {
            None => sutra_channels::PayloadCapPolicy::DEFAULT_MAX_PAYLOAD_BYTES,
            Some(raw) => raw.trim().parse::<u64>().map_err(|_| {
                ConfigError(format!(
                    "sutra.codec.max-payload-bytes: '{raw}' is not a non-negative byte \
                         count (use 0 to disable the global cap)"
                ))
            })?,
        };

        let rls_bypass_check_enabled = match value(
            "sutra.persistence.rls-bypass-check.enabled",
            "SUTRA_PERSISTENCE_RLS_BYPASS_CHECK_ENABLED",
        )? {
            None => true,
            Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" | "on" => true,
                "false" | "0" | "no" | "off" => false,
                other => {
                    return Err(ConfigError(format!(
                        "sutra.persistence.rls-bypass-check.enabled: '{other}' is not a boolean \
                         (true/false)"
                    )))
                }
            },
        };

        // Crypto key source: the master key (HKDF DEKs) and the envelope KEK (unwraps DEKs from the
        // data_key store) are mutually exclusive — computed before the struct so the XOR can fail closed.
        let crypto_master_key = value("sutra.crypto.master-key", "SUTRA_CRYPTO_MASTER_KEY")?;
        let crypto_envelope = CryptoEnvelopeConfig {
            enabled: match value(
                "sutra.crypto.envelope.enabled",
                "SUTRA_CRYPTO_ENVELOPE_ENABLED",
            )? {
                None => false,
                Some(raw) => parse_bool(&raw, "sutra.crypto.envelope.enabled")?,
            },
            // NOT trimmed — resolved whole-value (`secret:`/`env:`/`vault:`/…) at build time.
            kek_ref: value("sutra.crypto.envelope.kek", "SUTRA_CRYPTO_ENVELOPE_KEK")?
                .filter(|s| !s.trim().is_empty()),
        };
        if crypto_envelope.enabled {
            if crypto_master_key.is_some() {
                return Err(ConfigError(
                    "sutra.crypto.envelope.enabled=true is mutually exclusive with \
                     sutra.crypto.master-key — set exactly one key source (the envelope KEK unwraps \
                     DEKs from the data_key store; the master key HKDF-derives them). Refusing to boot."
                        .to_string(),
                ));
            }
            if crypto_envelope.kek_ref.is_none() {
                return Err(ConfigError(
                    "sutra.crypto.envelope.enabled=true requires sutra.crypto.envelope.kek (a \
                     secret:/env:/vault:/aws-secrets: reference to the key-encryption key). \
                     Refusing to boot."
                        .to_string(),
                ));
            }
        }
        let datasource_url = value("sutra.datasource.url", "SUTRA_DATASOURCE_URL")?;
        let datasource_username = value("sutra.datasource.username", "SUTRA_DATASOURCE_USERNAME")?;
        let audit_sql = parse_audit_sql(
            &value,
            datasource_url.as_deref(),
            datasource_username.as_deref(),
        )?;
        let audit_retention = parse_audit_retention(&value)?;
        let audit_redaction = parse_audit_redaction(&value, time::OffsetDateTime::now_utc())?;
        let adopt_unowned = match value(
            "sutra.audit.sql.adopt-unowned",
            "SUTRA_AUDIT_SQL_ADOPT_UNOWNED",
        )? {
            None => false,
            Some(raw) => parse_bool(&raw, "sutra.audit.sql.adopt-unowned")?,
        };
        let incident_sql = match value("sutra.incident.sql", "SUTRA_INCIDENT_SQL")? {
            None => false,
            Some(raw) => parse_bool(&raw, "sutra.incident.sql")?,
        };
        let capacity_pools = parse_capacity_pools(file, &value)?;
        let object_stores = parse_object_stores(file, &value)?;
        let connectivity_events_channel = value(
            "sutra.engine.connectivity-events.channel",
            "SUTRA_CONNECTIVITY_EVENTS_CHANNEL",
        )?
        .map(|raw| raw.trim().to_string())
        .filter(|name| !name.is_empty());

        Ok(EngineConfig {
            deployment_source,
            deployments_dir: deployments_dir.map(PathBuf::from),
            deployments_poll_interval,
            http_port,
            http_max_body_bytes,
            datasource_url,
            datasource_username,
            datasource_password: value("sutra.datasource.password", "SUTRA_DATASOURCE_PASSWORD")?,
            crypto_master_key,
            crypto_envelope,
            incident_sql,
            outbox_tick_interval,
            outbox_tuning,
            datasource_pools,
            outbox_retry,
            deferred_ack,
            external_task,
            instance_sweep,
            engine_shards,
            instance_retention,
            payload_cap_bytes,
            rls_bypass_check_enabled,
            audit: AuditConfig {
                jsonl_path: value("sutra.audit.jsonl.path", "SUTRA_AUDIT_JSONL")?
                    .map(PathBuf::from),
                otel_endpoint: value("sutra.audit.otel.endpoint", "SUTRA_AUDIT_OTEL_ENDPOINT")?
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                otel_service_name: value(
                    "sutra.audit.otel.service-name",
                    "SUTRA_AUDIT_OTEL_SERVICE_NAME",
                )?
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
                otel_resource_attributes: crate::otel::TelemetryConfig::from_sources(file, env)
                    .resource_attributes,
                otel_max_record_bytes: bounded_bytes(
                    &value,
                    "sutra.audit.otel.max-record-bytes",
                    "SUTRA_AUDIT_OTEL_MAX_RECORD_BYTES",
                    OTEL_RECORD_BYTES,
                    *OTEL_RECORD_BYTES.end(),
                )?,
                message_text: parse_message_text(&value)?,
                sql: audit_sql,
                sql_adopt_unowned: adopt_unowned,
                spool: parse_audit_spool(&value, &audit_retention)?,
                retention: audit_retention,
                redaction: audit_redaction,
                hand_over: parse_hand_over(&value)?,
            },
            telemetry: crate::otel::TelemetryConfig::from_sources(file, env),
            admin_auth: AdminAuthConfig {
                issuer: value("sutra.admin.oidc.issuer", "SUTRA_ADMIN_OIDC_ISSUER")?
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                audience: value("sutra.admin.oidc.audience", "SUTRA_ADMIN_OIDC_AUDIENCE")?
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                // NB: NOT trimmed — an inline JWKS document has surrounding braces, not padding;
                // resolved further (whole-value `secret:`/`env:`) at auth-runtime build time.
                jwks: value("sutra.admin.oidc.jwks", "SUTRA_ADMIN_OIDC_JWKS")?
                    .filter(|s| !s.trim().is_empty()),
                role_claim: value("sutra.admin.oidc.role-claim", "SUTRA_ADMIN_OIDC_ROLE_CLAIM")?
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "roles".to_string()),
                required_role: value(
                    "sutra.admin.oidc.required-role",
                    "SUTRA_ADMIN_OIDC_REQUIRED_ROLE",
                )?
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "sutra-admin".to_string()),
                dev_disabled: match value(
                    "sutra.admin.oidc.dev-disabled",
                    "SUTRA_ADMIN_OIDC_DEV_DISABLED",
                )? {
                    None => false,
                    Some(raw) => parse_bool(&raw, "sutra.admin.oidc.dev-disabled")?,
                },
                auth_scheme: value("sutra.admin.auth.scheme", "SUTRA_ADMIN_AUTH_SCHEME")?
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                // NOT trimmed here — resolved (whole-value `secret:`/`env:`/`${…}`) at gate-build time.
                auth_key_ref: value("sutra.admin.auth.key-ref", "SUTRA_ADMIN_AUTH_KEY_REF")?
                    .filter(|s| !s.trim().is_empty()),
                auth_header: value("sutra.admin.auth.header", "SUTRA_ADMIN_AUTH_HEADER")?
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
            },
            capacity_pools,
            object_stores,
            // Deliberately not read from `file`/`env` — see the field doc: the ONLY way to set
            // this is constructing an `EngineConfig` from Rust code, never config-driven.
            now_override: None,
            connectivity_events_channel,
            boot: BootSettings::default(),
        })
    }
}

/// The `sutra.capacity-pools.*` declarations (see the module docs): every pool named by a file
/// key or by the `sutra.capacity-pools` list, each field overridable by its canonical env var.
/// A config-key lookup: `(file key, canonical env var) → resolved value`.
type ConfigLookup<'a> = &'a dyn Fn(&str, &str) -> Result<Option<String>, ConfigError>;

fn parse_capacity_pools(
    file: &BTreeMap<String, String>,
    value: ConfigLookup<'_>,
) -> Result<Vec<sutra_channels::CapacityPool>, ConfigError> {
    const PREFIX: &str = "sutra.capacity-pools.";
    let mut names: std::collections::BTreeSet<String> = file
        .keys()
        .filter_map(|key| key.strip_prefix(PREFIX))
        .filter_map(|rest| rest.split('.').next())
        .map(str::to_string)
        .collect();
    if let Some(list) = value("sutra.capacity-pools", "SUTRA_CAPACITY_POOLS")? {
        names.extend(
            list.split(',')
                .map(|n| n.trim().to_string())
                .filter(|n| !n.is_empty()),
        );
    }
    let count = |raw: &str, key: &str| -> Result<u32, ConfigError> {
        raw.trim()
            .parse::<u32>()
            .map_err(|_| ConfigError(format!("{key}: '{raw}' is not a non-negative slot count")))
    };
    let mut pools = Vec::new();
    for name in names {
        let env_name = name.to_ascii_uppercase().replace('-', "_");
        let key = |field: &str| format!("{PREFIX}{name}.{field}");
        let env = |field: &str| {
            format!(
                "SUTRA_CAPACITY_POOLS_{env_name}_{}",
                field.to_ascii_uppercase().replace(['.', '-'], "_")
            )
        };
        let slots_key = key("slots");
        let slots = match value(&slots_key, &env("slots"))? {
            Some(raw) => count(&raw, &slots_key)?,
            None => {
                return Err(ConfigError(format!(
                    "capacity pool '{name}' is declared but {slots_key} is not set"
                )))
            }
        };
        let mut reserves = [0u32; 2];
        for (i, field) in ["reserve.inbound", "reserve.outbound"].iter().enumerate() {
            let k = key(field);
            if let Some(raw) = value(&k, &env(field))? {
                reserves[i] = count(&raw, &k)?;
            }
        }
        let mut pool =
            sutra_channels::CapacityPool::new(&name, slots).with_reserves(reserves[0], reserves[1]);
        if let Some(raw) = value(&key("tenants"), &env("tenants"))? {
            let tenants: Vec<String> = raw
                .split(',')
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
                .collect();
            if tenants.is_empty() {
                return Err(ConfigError(format!(
                    "{}: an empty allow-list would admit no tenant (leave the key unset to \
                     allow every tenant)",
                    key("tenants")
                )));
            }
            pool = pool.with_tenants(tenants);
        }
        pool.validate().map_err(ConfigError)?;
        pools.push(pool);
    }
    Ok(pools)
}

/// One declared object store (`sutra.object-stores.<name>.*`). The credential and key fields
/// hold secret REFERENCES, resolved at boot ([`crate::media::install_object_stores`]).
#[derive(Clone, PartialEq, Eq)]
pub struct ObjectStoreConfig {
    pub name: String,
    /// `s3://<bucket>[/<prefix>]` or `memory://<bucket>[/<prefix>]`.
    pub uri: String,
    pub endpoint: Option<String>,
    pub region: String,
    pub access_key_ref: Option<String>,
    pub secret_key_ref: Option<String>,
    /// `encryption: envelope` — objects are sealed under `kek_ref`.
    pub sealed: bool,
    pub kek_ref: Option<String>,
    pub key_id: String,
}

impl fmt::Debug for ObjectStoreConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStoreConfig")
            .field("name", &self.name)
            .field("uri", &self.uri)
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field(
                "credentials",
                &self.access_key_ref.as_ref().map(|_| "<set>"),
            )
            .field("sealed", &self.sealed)
            .field("key_id", &self.key_id)
            .finish()
    }
}

/// The `sutra.object-stores.*` declarations (see the module docs), each field overridable by its
/// canonical env var.
fn parse_object_stores(
    file: &BTreeMap<String, String>,
    value: ConfigLookup<'_>,
) -> Result<Vec<ObjectStoreConfig>, ConfigError> {
    const PREFIX: &str = "sutra.object-stores.";
    let mut names: std::collections::BTreeSet<String> = file
        .keys()
        .filter_map(|key| key.strip_prefix(PREFIX))
        .filter_map(|rest| rest.split('.').next())
        .map(str::to_string)
        .collect();
    if let Some(list) = value("sutra.object-stores", "SUTRA_OBJECT_STORES")? {
        names.extend(
            list.split(',')
                .map(|n| n.trim().to_string())
                .filter(|n| !n.is_empty()),
        );
    }
    let mut stores = Vec::new();
    for name in names {
        let env_name = name.to_ascii_uppercase().replace('-', "_");
        let key = |field: &str| format!("{PREFIX}{name}.{field}");
        let get = |field: &str| -> Result<Option<String>, ConfigError> {
            let env = format!(
                "SUTRA_OBJECT_STORES_{env_name}_{}",
                field.to_ascii_uppercase().replace('-', "_")
            );
            Ok(value(&key(field), &env)?
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty()))
        };
        let uri = get("uri")?.ok_or_else(|| {
            ConfigError(format!(
                "object store '{name}' is declared but {} is not set",
                key("uri")
            ))
        })?;
        let location = sutra_objectstore::StoreLocation::parse(&uri)
            .map_err(|e| ConfigError(format!("{}: {e}", key("uri"))))?;
        let sealed = match get("encryption")?
            .map(|e| e.to_ascii_lowercase())
            .as_deref()
        {
            None | Some("envelope") => true,
            Some("none") => false,
            Some(other) => {
                return Err(ConfigError(format!(
                    "{}: '{other}' is not envelope or none",
                    key("encryption")
                )))
            }
        };
        let kek_ref = get("kek")?;
        if sealed && kek_ref.is_none() {
            return Err(ConfigError(format!(
                "object store '{name}' seals its objects (encryption: envelope) and needs {}                  (or set {}=none when the store encrypts at rest)",
                key("kek"),
                key("encryption")
            )));
        }
        let access_key_ref = get("access-key")?;
        let secret_key_ref = get("secret-key")?;
        if location.scheme == "s3" && (access_key_ref.is_none() || secret_key_ref.is_none()) {
            return Err(ConfigError(format!(
                "object store '{name}' is an s3:// store and needs {} and {}",
                key("access-key"),
                key("secret-key")
            )));
        }
        stores.push(ObjectStoreConfig {
            name: name.clone(),
            uri,
            endpoint: get("endpoint")?,
            region: get("region")?.unwrap_or_else(|| "us-east-1".to_string()),
            access_key_ref,
            secret_key_ref,
            sealed,
            kek_ref: if sealed { kek_ref } else { None },
            key_id: get("key-id")?.unwrap_or_else(|| "recordings".to_string()),
        });
    }
    Ok(stores)
}

/// Parse a duration value: the ISO-8601 `P…DT…H…M…S` subset the configs use
/// (`PT5S`, `PT0.2S`, `PT1M30S`, `PT1H`, `P7D`, `P1DT12H`; case-insensitive, fractional values
/// allowed) or a bare non-negative integer meaning seconds.
///
/// The DAY component was added for `sutra.instance.retention`, whose default (`P7D`) is a window an
/// operator naturally states in days; every existing `PT…` value parses exactly as before. Days are
/// treated as 24 h — these are engine cadences and retention windows, not calendar arithmetic, so
/// there is no zone or DST to honour. Weeks/months/years are deliberately NOT accepted: a month is
/// not a duration.
/// Parse `sutra.http.max-body-bytes`: a plain byte count, clamped into
/// `1 KiB..=1 GiB` with a WARN when it falls outside.
fn parse_http_max_body_bytes(raw: &str) -> Result<usize, ConfigError> {
    let requested = raw.trim().parse::<u64>().map_err(|_| {
        ConfigError(format!(
            "sutra.http.max-body-bytes: '{raw}' is not a byte count"
        ))
    })?;
    let (bytes, clamped) = sutra_channels::clamp_http_max_body_bytes(requested);
    if clamped {
        tracing::warn!(
            requested,
            used = bytes,
            "sutra.http.max-body-bytes is outside {}..={} bytes; clamped",
            sutra_channels::MIN_HTTP_MAX_BODY_BYTES,
            sutra_channels::MAX_HTTP_MAX_BODY_BYTES
        );
    }
    Ok(bytes)
}

pub(crate) fn parse_duration(raw: &str) -> Result<std::time::Duration, String> {
    let value = raw.trim();
    if value.is_empty() {
        return Err("empty duration".to_string());
    }
    if let Ok(seconds) = value.parse::<u64>() {
        return Ok(std::time::Duration::from_secs(seconds));
    }
    let upper = value.to_ascii_uppercase();
    let Some(body) = upper.strip_prefix('P') else {
        return Err("expected an ISO-8601 duration (P…/PT…) or bare seconds".to_string());
    };
    // Split the date part (days) from the time part; either half may be absent, but at least one
    // component must be present overall.
    let (date_part, time_part) = match body.split_once('T') {
        Some((date, time)) => (date, Some(time)),
        None => (body, None),
    };
    if date_part.is_empty() && time_part.map(str::is_empty).unwrap_or(true) {
        return Err("ISO-8601 duration has no components".to_string());
    }
    let mut total_ms: u64 = 0;
    // `accumulate` folds one half of the duration; `units` is the set of unit letters legal there,
    // so an `S` in the date half (or a `D` in the time half) is rejected rather than silently
    // accepted in the wrong position.
    let mut accumulate = |components: &str, units: &[(char, f64)]| -> Result<(), String> {
        let mut number = String::new();
        for c in components.chars() {
            if c.is_ascii_digit() || c == '.' {
                number.push(c);
                continue;
            }
            let Some((_, unit_ms)) = units.iter().find(|(unit, _)| *unit == c) else {
                return Err(format!("unexpected character '{c}'"));
            };
            let parsed = number
                .parse::<f64>()
                .map_err(|_| format!("invalid number '{number}'"))?;
            if !parsed.is_finite() || parsed < 0.0 {
                return Err(format!("invalid number '{number}'"));
            }
            total_ms += (parsed * unit_ms).round() as u64;
            number.clear();
        }
        if !number.is_empty() {
            return Err(format!("dangling number '{number}' (missing unit)"));
        }
        Ok(())
    };
    accumulate(date_part, &[('D', 86_400_000.0)])?;
    if let Some(time_part) = time_part {
        if time_part.is_empty() {
            return Err("ISO-8601 duration has a 'T' with no time components".to_string());
        }
        accumulate(
            time_part,
            &[('H', 3_600_000.0), ('M', 60_000.0), ('S', 1_000.0)],
        )?;
    }
    Ok(std::time::Duration::from_millis(total_ms))
}

/// A config lookup: file key and canonical env name to the resolved value.
type ConfigValue<'a> = dyn Fn(&str, &str) -> Result<Option<String>, ConfigError> + 'a;

/// The SQL audit store's keys (`sutra.audit.sql.*` and the deprecated `sutra.audit.sql` flag),
/// with the refusals that keep audit out of the engine's own database.
fn parse_audit_sql(
    value: &ConfigValue,
    engine_url: Option<&str>,
    engine_username: Option<&str>,
) -> Result<AuditSqlConfig, ConfigError> {
    let defaults = AuditSqlConfig::default();
    let non_blank =
        |raw: Option<String>| raw.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    let url = non_blank(value("sutra.audit.sql.url", "SUTRA_AUDIT_SQL_URL")?);
    let legacy_flag = match value("sutra.audit.sql", "SUTRA_AUDIT_SQL")? {
        None => None,
        Some(raw) => Some(parse_bool(&raw, "sutra.audit.sql")?),
    };
    match (legacy_flag, url.is_some()) {
        (Some(true), false) => {
            return Err(ConfigError(format!(
                "{AUDIT_SQL_URL_REQUIRED}: sutra.audit.sql=true needs sutra.audit.sql.url \
                 (SUTRA_AUDIT_SQL_URL): SQL audit is kept in a database of its own. The engine's \
                 datasource holds records only until they are shipped there. Set the URL of the audit database, or remove \
                 sutra.audit.sql"
            )))
        }
        (Some(false), true) => {
            return Err(ConfigError(format!(
                "{AUDIT_SQL_CONFLICT}: sutra.audit.sql=false contradicts sutra.audit.sql.url; \
                 the URL alone turns the SQL audit store on. Remove one of them"
            )))
        }
        _ => {}
    }
    let max_connections = match value(
        "sutra.audit.sql.max-connections",
        "SUTRA_AUDIT_SQL_MAX_CONNECTIONS",
    )? {
        None => defaults.max_connections,
        Some(raw) => raw
            .trim()
            .parse::<u32>()
            .ok()
            .filter(|n| *n >= 1)
            .ok_or_else(|| {
                ConfigError(format!(
                    "sutra.audit.sql.max-connections: '{raw}' is not a positive integer"
                ))
            })?,
    };
    let username = value("sutra.audit.sql.username", "SUTRA_AUDIT_SQL_USERNAME")?
        .filter(|s| !s.trim().is_empty());
    if let Some(url) = url.as_deref() {
        // The username can be a secret reference; only a plain one takes part in the comparison
        // (a reference resolves later, when the pool opens, and the URL's user stands in).
        let plain_user = username
            .as_deref()
            .filter(|u| !u.contains(':') && !u.contains("${"));
        audit_db_placement(engine_url, engine_username, url, plain_user)?;
    }
    Ok(AuditSqlConfig {
        url,
        username,
        // NOT trimmed — resolved whole-value (`secret:`/`env:`/…) when the pool opens.
        password: value("sutra.audit.sql.password", "SUTRA_AUDIT_SQL_PASSWORD")?
            .filter(|s| !s.is_empty()),
        max_connections,
        legacy_flag,
    })
}

/// The audit retention keys (`sutra.audit.retention*`).
fn parse_audit_retention(value: &ConfigValue) -> Result<AuditRetentionConfig, ConfigError> {
    let defaults = AuditRetentionConfig::default();
    let duration = |key: &str, raw: &str| {
        parse_duration(raw).map_err(|e| ConfigError(format!("{key}: '{raw}' — {e}")))
    };
    let retention = match value("sutra.audit.retention", "SUTRA_AUDIT_RETENTION")? {
        None => None,
        Some(raw) if raw.trim().is_empty() => None,
        Some(raw) => Some(duration("sutra.audit.retention", &raw)?),
    };
    let sweep_interval = match value(
        "sutra.audit.retention-sweep-interval",
        "SUTRA_AUDIT_RETENTION_SWEEP_INTERVAL",
    )? {
        None => defaults.sweep_interval,
        Some(raw) => duration("sutra.audit.retention-sweep-interval", &raw)?,
    };
    if sweep_interval.is_zero() {
        return Err(ConfigError(
            "sutra.audit.retention-sweep-interval must be positive (a zero interval would \
             hot-loop the audit retention sweep)"
                .to_string(),
        ));
    }
    let batch = match value("sutra.audit.retention-batch", "SUTRA_AUDIT_RETENTION_BATCH")? {
        None => defaults.batch,
        Some(raw) => raw
            .trim()
            .parse::<u32>()
            .ok()
            .filter(|n| *n >= 1)
            .ok_or_else(|| {
                ConfigError(format!(
                    "sutra.audit.retention-batch: '{raw}' is not a positive integer"
                ))
            })?,
    };
    Ok(AuditRetentionConfig {
        retention,
        sweep_interval,
        batch,
    })
}

/// The redaction-off window (`sutra.audit.redaction*`), judged at `now`. The end is an instant
/// and not a duration: a duration would begin again at every restart.
fn parse_audit_redaction(
    value: &ConfigValue,
    now: time::OffsetDateTime,
) -> Result<AuditRedactionConfig, ConfigError> {
    let set = |key: &str, canonical: &str| -> Result<Option<String>, ConfigError> {
        Ok(value(key, canonical)?
            .map(|raw| raw.trim().to_string())
            .filter(|raw| !raw.is_empty()))
    };
    let invalid = |detail: String| ConfigError(format!("{AUDIT_REDACTION_INVALID}: {detail}"));
    let mode = set("sutra.audit.redaction", "SUTRA_AUDIT_REDACTION")?;
    let until = set(
        "sutra.audit.redaction.off-until",
        "SUTRA_AUDIT_REDACTION_OFF_UNTIL",
    )?;
    let reason = set(
        "sutra.audit.redaction.off-reason",
        "SUTRA_AUDIT_REDACTION_OFF_REASON",
    )?;
    let deployments = set(
        "sutra.audit.redaction.deployments",
        "SUTRA_AUDIT_REDACTION_DEPLOYMENTS",
    )?;
    let off = match mode.as_deref().map(str::to_ascii_lowercase).as_deref() {
        None | Some("on") => false,
        Some("off") => true,
        Some(other) => {
            return Err(invalid(format!(
                "sutra.audit.redaction: '{other}' is not 'on' or 'off'"
            )))
        }
    };
    if !off {
        let ignored_keys = [
            ("sutra.audit.redaction.off-until", until.is_some()),
            ("sutra.audit.redaction.off-reason", reason.is_some()),
            ("sutra.audit.redaction.deployments", deployments.is_some()),
        ]
        .into_iter()
        .filter_map(|(key, is_set)| is_set.then_some(key))
        .collect();
        return Ok(AuditRedactionConfig {
            ignored_keys,
            ..Default::default()
        });
    }
    let Some(until_text) = until else {
        return Err(ConfigError(format!(
            "{AUDIT_REDACTION_UNTIL_REQUIRED}: sutra.audit.redaction=off requires \
             sutra.audit.redaction.off-until"
        )));
    };
    let until =
        time::OffsetDateTime::parse(&until_text, &time::format_description::well_known::Rfc3339)
            .map_err(|e| {
                invalid(format!(
            "sutra.audit.redaction.off-until: '{until_text}' is not an RFC 3339 instant with an \
             offset: {e}"
        ))
            })?;
    let Some(reason) = reason else {
        return Err(ConfigError(format!(
            "{AUDIT_REDACTION_REASON_REQUIRED}: sutra.audit.redaction=off requires \
             sutra.audit.redaction.off-reason"
        )));
    };
    if reason.chars().count() > AUDIT_REDACTION_REASON_MAX {
        return Err(invalid(format!(
            "sutra.audit.redaction.off-reason is longer than {AUDIT_REDACTION_REASON_MAX} \
             characters"
        )));
    }
    if until <= now {
        return Ok(AuditRedactionConfig {
            passed_until: Some(until_text),
            ..Default::default()
        });
    }
    if until - now > sutra_channels::REDACTION_WINDOW_MAX {
        return Err(ConfigError(format!(
            "{AUDIT_REDACTION_UNTIL_TOO_FAR}: sutra.audit.redaction.off-until '{until_text}' is \
             more than 7 days ahead"
        )));
    }
    let deployments = deployments
        .iter()
        .flat_map(|list| list.split(','))
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(str::to_string)
        .collect();
    Ok(AuditRedactionConfig {
        off: Some(AuditRedactionOff {
            until,
            reason,
            deployments,
        }),
        ..Default::default()
    })
}

/// Parse a lenient boolean (`true`/`false`/`1`/`0`/`yes`/`no`/`on`/`off`, case-insensitive).
fn parse_bool(raw: &str, key: &str) -> Result<bool, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        other => Err(ConfigError(format!(
            "{key}: '{other}' is not a boolean (true/false)"
        ))),
    }
}

/// Resolve one duration-valued key (ISO-8601 or bare seconds), falling back to `default` when
/// unset and failing CLOSED on a malformed value. The shape [`parse_retry`] uses, lifted for
/// the flat key blocks that have no `sutra.<service>.<block>.*` prefix in common.
#[allow(clippy::type_complexity)]
fn duration_key(
    value: &dyn Fn(&str, &str) -> Result<Option<String>, ConfigError>,
    file_key: &str,
    canonical: &str,
    default: std::time::Duration,
) -> Result<std::time::Duration, ConfigError> {
    match value(file_key, canonical)? {
        None => Ok(default),
        Some(raw) => {
            parse_duration(&raw).map_err(|e| ConfigError(format!("{file_key}: '{raw}' — {e}")))
        }
    }
}

/// A byte count within `bounds`, `default` when unset; anything else is a startup error naming
/// its key.
#[allow(clippy::type_complexity)]
fn bounded_bytes(
    value: &dyn Fn(&str, &str) -> Result<Option<String>, ConfigError>,
    file_key: &str,
    canonical: &str,
    bounds: std::ops::RangeInclusive<usize>,
    default: usize,
) -> Result<usize, ConfigError> {
    let Some(raw) = value(file_key, canonical)? else {
        return Ok(default);
    };
    raw.trim()
        .parse::<usize>()
        .ok()
        .filter(|n| bounds.contains(n))
        .ok_or_else(|| {
            ConfigError(format!(
                "{file_key}: '{raw}' is not a byte count from {} to {}",
                bounds.start(),
                bounds.end()
            ))
        })
}

/// Parse `sutra.audit.message-text` (`on` | `off`) and `sutra.audit.message-text-max-bytes`.
#[allow(clippy::type_complexity)]
fn parse_message_text(
    value: &dyn Fn(&str, &str) -> Result<Option<String>, ConfigError>,
) -> Result<sutra_executor::MessageTextPolicy, ConfigError> {
    let default = sutra_executor::MessageTextPolicy::default();
    let keep = match value("sutra.audit.message-text", "SUTRA_AUDIT_MESSAGE_TEXT")? {
        None => default.keep,
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "" => default.keep,
            "on" => true,
            "off" => false,
            _ => {
                return Err(ConfigError(format!(
                    "sutra.audit.message-text: '{raw}' is not 'on' or 'off'"
                )))
            }
        },
    };
    let max_bytes = bounded_bytes(
        value,
        "sutra.audit.message-text-max-bytes",
        "SUTRA_AUDIT_MESSAGE_TEXT_MAX_BYTES",
        MESSAGE_TEXT_BYTES,
        default.max_bytes,
    )?;
    Ok(sutra_executor::MessageTextPolicy { keep, max_bytes })
}

/// Parse `sutra.audit.spool.idle-sync-ms`: 0 to 1,000.
#[allow(clippy::type_complexity)]
fn parse_idle_sync(
    value: &dyn Fn(&str, &str) -> Result<Option<String>, ConfigError>,
    default: std::time::Duration,
) -> Result<std::time::Duration, ConfigError> {
    let key = "sutra.audit.spool.idle-sync-ms";
    let Some(raw) = value(key, "SUTRA_AUDIT_SPOOL_IDLE_SYNC_MS")? else {
        return Ok(default);
    };
    raw.trim()
        .parse::<u64>()
        .ok()
        .filter(|ms| *ms <= IDLE_SYNC_MAX_MS)
        .map(std::time::Duration::from_millis)
        .ok_or_else(|| {
            ConfigError(format!(
                "{key}: '{raw}' is not a number of milliseconds from 0 to {IDLE_SYNC_MAX_MS}"
            ))
        })
}

/// Parse `sutra.audit.hand-over.enabled` and `sutra.audit.hand-over.max-bytes`.
#[allow(clippy::type_complexity)]
fn parse_hand_over(
    value: &dyn Fn(&str, &str) -> Result<Option<String>, ConfigError>,
) -> Result<HandOverConfig, ConfigError> {
    let default = HandOverConfig::default();
    let key = "sutra.audit.hand-over.enabled";
    let enabled = match value(key, "SUTRA_AUDIT_HAND_OVER_ENABLED")? {
        None => default.enabled,
        Some(raw) => parse_bool(&raw, key)?,
    };
    let key = "sutra.audit.hand-over.max-bytes";
    let max_bytes = match value(key, "SUTRA_AUDIT_HAND_OVER_MAX_BYTES")? {
        None => default.max_bytes,
        Some(raw) => raw
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|n| *n >= HAND_OVER_MIN_BYTES)
            .ok_or_else(|| {
                ConfigError(format!(
                    "{key}: '{raw}' is not a byte count of at least {HAND_OVER_MIN_BYTES}"
                ))
            })?,
    };
    Ok(HandOverConfig { enabled, max_bytes })
}

/// Parse the audit spool, shipper and JSONL file-store keys. A malformed value is a startup error
/// naming its key; so is setting both the deprecated `sutra.audit.jsonl.path` and
/// `sutra.audit.jsonl.dir`.
#[allow(clippy::type_complexity)]
fn parse_audit_spool(
    value: &dyn Fn(&str, &str) -> Result<Option<String>, ConfigError>,
    retention: &AuditRetentionConfig,
) -> Result<AuditSpoolSettings, ConfigError> {
    let defaults = AuditSpoolSettings::default();
    let number = |file_key: &str, canonical: &str, default: u64| -> Result<u64, ConfigError> {
        match value(file_key, canonical)? {
            None => Ok(default),
            Some(raw) => raw
                .trim()
                .parse::<u64>()
                .map_err(|_| ConfigError(format!("{file_key}: '{raw}' is not a whole number"))),
        }
    };
    let positive = |file_key: &str, canonical: &str, default: u64| -> Result<u64, ConfigError> {
        let n = number(file_key, canonical, default)?;
        if n == 0 {
            return Err(ConfigError(format!("{file_key} must be positive")));
        }
        Ok(n)
    };
    let text = |file_key: &str, canonical: &str| -> Result<Option<String>, ConfigError> {
        Ok(value(file_key, canonical)?
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()))
    };
    let spool_defaults = &defaults.spool;
    let spool = sutra_channels::AuditSpoolConfig {
        dir: text("sutra.audit.spool.dir", "SUTRA_AUDIT_SPOOL_DIR")?
            .map(PathBuf::from)
            .unwrap_or_else(|| spool_defaults.dir.clone()),
        segment_bytes: positive(
            "sutra.audit.spool.segment-bytes",
            "SUTRA_AUDIT_SPOOL_SEGMENT_BYTES",
            spool_defaults.segment_bytes,
        )?,
        sync_linger: std::time::Duration::from_millis(number(
            "sutra.audit.spool.sync-linger-ms",
            "SUTRA_AUDIT_SPOOL_SYNC_LINGER_MS",
            spool_defaults.sync_linger.as_millis() as u64,
        )?),
        idle_sync: parse_idle_sync(value, spool_defaults.idle_sync)?,
        max_bytes: positive(
            "sutra.audit.spool.max-bytes",
            "SUTRA_AUDIT_SPOOL_MAX_BYTES",
            spool_defaults.max_bytes,
        )?,
        retain: duration_key(
            value,
            "sutra.audit.spool.retain",
            "SUTRA_AUDIT_SPOOL_RETAIN",
            spool_defaults.retain,
        )?,
        sync_timeout: duration_key(
            value,
            "sutra.audit.spool.sync-timeout",
            "SUTRA_AUDIT_SPOOL_SYNC_TIMEOUT",
            spool_defaults.sync_timeout,
        )?,
        sinks: Default::default(),
    };
    let shipper = sutra_channels::ShipperConfig {
        batch_max: positive(
            "sutra.audit.batch-max",
            "SUTRA_AUDIT_BATCH_MAX",
            defaults.shipper.batch_max as u64,
        )? as usize,
        batch_linger: std::time::Duration::from_millis(number(
            "sutra.audit.batch-linger-ms",
            "SUTRA_AUDIT_BATCH_LINGER_MS",
            defaults.shipper.batch_linger.as_millis() as u64,
        )?),
        backoff_max: defaults.shipper.backoff_max,
    };
    let files = match text("sutra.audit.jsonl.dir", "SUTRA_AUDIT_JSONL_DIR")? {
        None => None,
        Some(dir) => {
            if text("sutra.audit.jsonl.path", "SUTRA_AUDIT_JSONL")?.is_some() {
                return Err(ConfigError(
                    "sutra.audit.jsonl.path (deprecated) and sutra.audit.jsonl.dir are both set; \
                     set only sutra.audit.jsonl.dir"
                        .to_string(),
                ));
            }
            let file_defaults = sutra_channels::AuditFilesConfig::new(&dir);
            Some(sutra_channels::AuditFilesConfig {
                rotate_bytes: positive(
                    "sutra.audit.jsonl.rotate-bytes",
                    "SUTRA_AUDIT_JSONL_ROTATE_BYTES",
                    file_defaults.rotate_bytes,
                )?,
                rotate_interval: duration_key(
                    value,
                    "sutra.audit.jsonl.rotate-interval",
                    "SUTRA_AUDIT_JSONL_ROTATE_INTERVAL",
                    file_defaults.rotate_interval,
                )?,
                retention: match value(
                    "sutra.audit.jsonl.retention",
                    "SUTRA_AUDIT_JSONL_RETENTION",
                )? {
                    None => None,
                    Some(raw) => Some(parse_duration(&raw).map_err(|e| {
                        ConfigError(format!("sutra.audit.jsonl.retention: '{raw}' — {e}"))
                    })?),
                },
                dedup_window: duration_key(
                    value,
                    "sutra.audit.jsonl.dedup-window",
                    "SUTRA_AUDIT_JSONL_DEDUP_WINDOW",
                    file_defaults.dedup_window,
                )?,
                // One retention-sweep key for every audit store: the database sweeper and
                // this file timer both read `sutra.audit.retention-sweep-interval`, parsed (and
                // checked positive) once into `AuditRetentionConfig`.
                retention_sweep_interval: retention.sweep_interval,
                ..file_defaults
            })
        }
    };
    Ok(AuditSpoolSettings {
        spool,
        shipper,
        files,
        default_sink: text("sutra.audit.default-sink", "SUTRA_AUDIT_DEFAULT_SINK")?,
        shutdown_timeout: duration_key(
            value,
            "sutra.audit.shutdown-timeout",
            "SUTRA_AUDIT_SHUTDOWN_TIMEOUT",
            defaults.shutdown_timeout,
        )?,
    })
}

/// Parse a `sutra.<service>.retry.*` block into a [`RetryConfig`] (the generalized retry
/// shape). `outbox` is the first consumer (`parse_retry(value, "outbox", "OUTBOX", …)`); any
/// later service reuses this verbatim by passing its own `service`/`env_service` pair. Missing
/// keys fall back to `default`. Fails closed on a non-positive base, a max below the base, or a
/// malformed duration/boolean — so an invalid curve refuses boot rather than panicking at
/// `RetryPolicy::new`.
#[allow(clippy::type_complexity)]
fn parse_retry(
    value: &dyn Fn(&str, &str) -> Result<Option<String>, ConfigError>,
    service: &str,
    env_service: &str,
    default: RetryConfig,
) -> Result<RetryConfig, ConfigError> {
    let base_key = format!("sutra.{service}.retry.base-delay");
    let base_delay = match value(&base_key, &format!("SUTRA_{env_service}_RETRY_BASE_DELAY"))? {
        None => default.base_delay,
        Some(raw) => {
            parse_duration(&raw).map_err(|e| ConfigError(format!("{base_key}: '{raw}' — {e}")))?
        }
    };
    let max_key = format!("sutra.{service}.retry.max-delay");
    let max_delay = match value(&max_key, &format!("SUTRA_{env_service}_RETRY_MAX_DELAY"))? {
        None => default.max_delay,
        Some(raw) => {
            parse_duration(&raw).map_err(|e| ConfigError(format!("{max_key}: '{raw}' — {e}")))?
        }
    };
    let jitter_key = format!("sutra.{service}.retry.jitter");
    let jitter = match value(&jitter_key, &format!("SUTRA_{env_service}_RETRY_JITTER"))? {
        None => default.jitter,
        Some(raw) => parse_bool(&raw, &jitter_key)?,
    };
    let attempts_key = format!("sutra.{service}.retry.max-attempts");
    let max_attempts = match value(
        &attempts_key,
        &format!("SUTRA_{env_service}_RETRY_MAX_ATTEMPTS"),
    )? {
        None => default.max_attempts,
        Some(raw) => match raw.trim().parse::<i32>() {
            Ok(n) if n >= 1 => Some(n),
            _ => {
                return Err(ConfigError(format!(
                    "{attempts_key}: '{raw}' must be an integer >= 1 (omit the key entirely for \
                     the default: retry forever)"
                )));
            }
        },
    };
    if base_delay.is_zero() {
        return Err(ConfigError(format!(
            "{base_key}: base-delay must be greater than zero"
        )));
    }
    if max_delay < base_delay {
        return Err(ConfigError(format!(
            "{max_key}: max-delay ({max_delay:?}) must be >= base-delay ({base_delay:?})"
        )));
    }
    Ok(RetryConfig {
        base_delay,
        max_delay,
        jitter,
        max_attempts,
    })
}

/// Read a properties-style config file (`key=value` lines, `#`/`!` comments). A missing
/// file yields empty values — the file is optional; a present-but-unreadable one fails.
fn read_properties(path: &PathBuf) -> Result<BTreeMap<String, String>, ConfigError> {
    let mut out = BTreeMap::new();
    if !path.is_file() {
        return Ok(out);
    }
    let text = std::fs::read_to_string(path).map_err(|e| {
        ConfigError(format!(
            "failed to read config file {}: {e}",
            path.display()
        ))
    })?;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            out.insert(k.trim().to_string(), v.trim().to_string());
        }
    }
    Ok(out)
}

/// Clamp an outbox bound into `low..=high`, with a WARN naming the key when it had to move.
fn clamp_outbox_bound(key: &str, value: usize, low: usize, high: usize) -> usize {
    let clamped = value.clamp(low, high.max(low));
    if clamped != value {
        tracing::warn!(
            key,
            configured = value,
            effective = clamped,
            "outbox bound out of range — clamped (it must lie between {low} and {high})"
        );
    }
    clamped
}

#[cfg(test)]
mod tests;
