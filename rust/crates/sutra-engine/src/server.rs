//! Boot sequence + health endpoints — the assembled engine. `serve` is the whole
//! boot: load config → open the deployments dir (sealed `.sutra` archives) →
//! engine-internal persistence (pool + the same shipped migration SQL) → per-deployment
//! assembly (datastores, executor registries, structural codecs, channels) → axum router
//! (health + channel routes).
//!
//! The OIDC-gated Admin REST surface (`/admin/*`) is mounted here too — its handlers +
//! the bearer-JWT `AdminGate` layer live in [`crate::admin`]; telemetry exports separately.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::extract::{Extension, Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Json};
use axum::routing::{get, post};
use axum::Router;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions, PgPool};
use sutra_channels::{LeaderGate, LiveDeploymentSet};
use sutra_persistence::placement::{
    cancel_instance_gated_in, find_alias_in, find_instance_in, find_subject_instances_in,
};
use sutra_persistence::scope::AuditOwner;
use sutra_persistence::snapshot::{InstanceSnapshot, STATUS_COMPLETED, STATUS_TERMINATED};
use sutra_persistence::step::InstanceCancelOutcome;
use sutra_persistence::stores::{
    AuditEventRecord, EmptiedRows, InstanceFilter, InstanceState, InstanceStore, InstanceSummary,
    OtherEngineRows, PgAuditAcrossStore, PgAuditEventStore, PgDeadLetterStore, PgInstanceStore,
    PgWaitStateStore, AUDIT_HISTORY_PAGE_DEFAULT, AUDIT_HISTORY_PAGE_MAX, DEAD_LETTER_PAGE_DEFAULT,
    DEAD_LETTER_PAGE_MAX,
};
use sutra_persistence::stores::{OpenWorkPage, OpenWorkState, PgOpenWorkStore};
use sutra_persistence::DeploymentId as PersistDeploymentId;
use tokio::net::TcpListener;
use tracing::{info, warn};
use uuid::Uuid;

use crate::admin::AdminActor;
use crate::admin_audit::{record_admin_event, CancelAudit};
use crate::audit_owner::AuditIdentity;
use crate::config::EngineConfig;

/// The SQL audit store as one request uses it: this engine's rows, and the acts over engines.
pub(crate) struct OwnAudit {
    pool: PgPool,
    owner: AuditOwner,
    /// The names the engine database had before.
    former: Vec<String>,
    pub(crate) store: PgAuditEventStore,
    pub(crate) across: PgAuditAcrossStore,
}

/// `None` without a SQL audit store; an error when the engine is not known.
pub(crate) async fn own_audit(
    state: &AppState,
) -> Result<Option<OwnAudit>, sutra_channels::Diagnostic> {
    let (Some(pool), Some(identity)) = (&state.audit_pool, &state.audit_identity) else {
        return Ok(None);
    };
    let owner = identity.owner().await?;
    let former = identity.former().await;
    let keys = former.iter().map(|name| AuditOwner::of(name)).collect();
    Ok(Some(OwnAudit {
        former,
        store: PgAuditEventStore::new(pool.clone(), owner),
        across: PgAuditAcrossStore::new(pool.clone(), owner, keys),
        pool: pool.clone(),
        owner,
    }))
}

/// Shared server state: the readiness gate (set once the assembly completes) and the
/// live deployment-id set (readiness payload — tracks activation flips). `pub(crate)` so the
/// `/admin/*` handlers (in [`crate::admin`]) share it and delegate to the same read/control
/// helpers below — the admin surface is the OIDC-gated twin of the `/sutra/*` operate routes.
#[derive(Clone)]
pub(crate) struct AppState {
    ready: Arc<AtomicBool>,
    deployments: LiveDeploymentSet,
    /// Deploy-readiness — the watcher-published deployment-status snapshot.
    deploy_status: crate::deploy::SharedDeploymentStatus,
    /// The watcher-published per-deployment OpenAPI specs, read by
    /// `GET /sutra/deployments/{id}/openapi`.
    api_specs: crate::deploy::SharedApiSpecs,
    /// The watcher-published per-deployment node indexes (active AND draining), read by
    /// `POST /admin/instances/{id}/migrate` to validate a node mapping against both graphs
    /// without re-planning either sealed archive on the request path.
    node_indexes: crate::migrate::SharedNodeIndex,
    /// Operate surface — the engine-internal pool backing the instance list / inspect /
    /// cancel endpoints. `None` on a persistence-less engine (those endpoints report empty).
    pool: Option<PgPool>,
    /// The sync deploy controller — the `POST`/`DELETE /admin/deployments` handlers call it.
    /// `Some` only for the `db` deployment source (the `dir` source takes deploys via the folder
    /// watch, so this is `None` there).
    deploy: Option<Arc<crate::deploy::DeployController>>,
    /// The tenant-DEK/blind-index provider (from `sutra.crypto.master-key`), used by the GDPR
    /// erasure/disclosure admin surface to recompute a subject's blind index. `None` ⇒ encryption/
    /// blind-indexing is off, so those endpoints report no matches.
    key_provider: Option<Arc<dyn sutra_crypto::KeyProvider + Send + Sync>>,
    /// The channel-engine dispatch handle — the ONE control-plane path that pushes work INTO the
    /// engine: `POST /admin/dead-letters/{id}/replay` redrives a captured payload through it, so a
    /// replay is an ordinary delivery rather than a privileged back door. `None` in the in-crate
    /// test state (no actor is running there).
    engine: Option<sutra_channels::EngineHandle>,
    /// Terminal-instance retention (`sutra.instance.retention`). The cancel handler reads it to
    /// decide whether a cancelled instance is RETAINED as `TERMINATED` (queryable history) or
    /// deleted outright — the same decision the persistence bridge makes for `commit_complete`,
    /// so the two terminal paths never disagree about whether history exists.
    instance_retention: std::time::Duration,
    /// The SQL audit store's pool — a database of its own (`sutra.audit.sql.url`), never the
    /// engine's. The features that read or amend audit (instance history, erasure redaction, the
    /// journal carry on migration) use it; `None` means there is no SQL audit store and they
    /// report themselves unavailable.
    audit_pool: Option<PgPool>,
    /// Which engine the rows of the SQL audit store are read and written for; `None` without one.
    audit_identity: Option<AuditIdentity>,
    /// The engine's object stores, in which an erasure deletes recordings.
    object_stores: sutra_objectstore::ObjectStores,
    /// The durable audit spool, when an audit store is configured. Readiness is DOWN while it
    /// cannot sync (a step commit would fail): no new work is routed here until it recovers.
    audit_spool: Option<sutra_channels::AuditSpoolSender>,
    /// The SQL audit store's shipper progress (`None` = no SQL audit store). The journal carry on
    /// migration waits for it to reach the spool's durable point first.
    audit_sql_shipped: Option<sutra_channels::ShipperProgress>,
    /// Decides the audit attempt of a cancel whose commit outcome is unknown.
    audit_resolver: Option<crate::audit_recovery::ResolverTx>,
    /// The hand-over of audit records through the engine database: a cancel's event takes it.
    hand_over: Option<crate::audit_hand_over::HandOverLink>,
    /// The engine database as the audit path sees it: a cancel's event is marked with where its
    /// transaction ran.
    step_database: Option<Arc<crate::step_database::StepDatabase>>,
    /// Which audit store the events of administrative acts go to.
    audit_routes: crate::admin_audit::AuditRoutes,
    /// The redaction-off window and what removes the records written while it was open.
    clear_records: crate::audit_clear::ClearRecords,
    /// What the `/admin/audit/engines` routes answer with of the configuration.
    audit_rows: crate::audit_engines::AuditRowSettings,
}

impl AppState {
    /// The replica id of the engine behind this state; the default scope's where the state has
    /// no engine.
    fn replica_id(&self) -> String {
        match &self.engine {
            Some(engine) => engine.scope().replica_id().to_string(),
            None => sutra_channels::EngineScope::default()
                .replica_id()
                .to_string(),
        }
    }
}

/// A running engine: the bound address (port `0` resolves here), the serve task, and —
/// when persistence is configured — the background loops: the outbox dispatcher's
/// drain-aware handle, the timer poller (DB-lease leader-gated), and the broker
/// consumers with their channel-lease election.
pub struct RunningEngine {
    pub local_addr: SocketAddr,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
    /// The lanes, stopped after the outbox.
    engine: sutra_channels::EngineHandle,
    /// The `db` source's listener for other replicas' deploys.
    deploy_listen: Option<tokio::task::JoinHandle<()>>,
    /// The audit database's migration, while the database has not answered.
    audit_migration: Option<tokio::task::JoinHandle<()>>,
    /// The pools of the served data stores and coverage stores.
    store_pools: Arc<crate::stores::ServedStorePools>,
    /// The engine's own pools, each with the name a failed close is reported under.
    pools: Vec<(&'static str, PgPool)>,
    outbox: Option<sutra_channels::OutboxDispatcherHandle>,
    /// The deployments-dir watcher (two-phase activation) — aborted on shutdown.
    deployments_watch: Option<tokio::task::JoinHandle<()>>,
    /// The `db` source's retire-when-quiescent sweep (the dir watcher runs its own inside the
    /// watch loop) — aborted on shutdown.
    deploy_sweep: Option<tokio::task::JoinHandle<()>>,
    timer_poller: Option<tokio::task::JoinHandle<()>>,
    /// The timer poller's work counts; `None` without persistence (no poller).
    timer_work: Option<Arc<crate::timer::TimerWorkCounters>>,
    /// The [`crate::sweeper::StuckInstanceScanner`] loop (`sutra.instance.sweep-interval`),
    /// leader-gated under [`crate::sweeper::INSTANCE_SWEEPER_ROLE`] — aborted on shutdown.
    instance_sweeper: Option<tokio::task::JoinHandle<()>>,
    /// The claim keeper ([`crate::claim_keeper`]) — aborted on shutdown. `None` with no
    /// database.
    claim_keeper: Option<tokio::task::JoinHandle<()>>,
    /// The [`crate::sweeper::TerminalRetentionSweeper`] loop
    /// (`sutra.instance.retention-sweep-interval`), leader-gated under
    /// [`crate::sweeper::RETENTION_SWEEPER_ROLE`] — aborted on shutdown.
    retention_sweeper: Option<tokio::task::JoinHandle<()>>,
    /// The [`crate::sweeper::AuditRetentionSweeper`] loop (`sutra.audit.retention`), leader-gated
    /// under [`crate::sweeper::AUDIT_RETENTION_ROLE`] — aborted on shutdown. `None` without a SQL
    /// audit store or a retention.
    audit_retention_sweeper: Option<tokio::task::JoinHandle<()>>,
    /// The engine's running lease, taken again until the engine is dropped. `None` without a
    /// datasource.
    _running_lease: Option<Arc<crate::running_lease::RunningLease>>,
    /// [`AuditIdentity::spawn_heartbeat`] — aborted on shutdown. `None` without a SQL audit
    /// store.
    audit_heartbeat: Option<tokio::task::JoinHandle<()>>,
    /// The deferred-ack `sweep_timeouts()` interval task
    /// (`sutra.ack.deferred.sweep-interval`) — aborted on shutdown.
    ack_sweep: tokio::task::JoinHandle<()>,
    /// The timer poller's DB-lease election — released on shutdown so the NEXT engine
    /// on the same database can lead without waiting out the lease TTL.
    timer_election: Option<Arc<crate::leadership::DbLeaderElection>>,
    /// Every wired vendor transport (+ its singleton-channel lease election), held behind
    /// the neutral [`sutra_transport_spi::TransportChannels`] trait (domain-neutrality
    /// refactor): each is stopped / lease-released on shutdown by iterating, so a successor
    /// replica takes the queues over immediately and the engine names no broker.
    transports: Vec<std::sync::Arc<dyn sutra_transport_spi::TransportChannels>>,
    /// The durable audit spool and its shippers: drained, synced and shipped on shutdown.
    audit: Option<crate::assembly::AuditRuntime>,
    /// Announces an open redaction-off window and records its end — aborted on shutdown.
    redaction_recorder: Option<tokio::task::JoinHandle<()>>,
    runtime: tokio::runtime::Handle,
    /// This engine's instruments; `None` when metrics are not wired. The last field, so that the
    /// flush of [`Self::drain`] and [`Self::shutdown`] still carries its figures.
    _meters: Option<crate::otel::EngineMeters>,
}

impl RunningEngine {
    /// Await the HTTP serve loop (runs until the process is stopped).
    pub async fn join(self) -> std::io::Result<()> {
        self.task.await.map_err(std::io::Error::other)?
    }

    /// [`Self::join`] with termination-signal handling — the container entrypoint path.
    /// The engine runs as PID 1 (exec-form entrypoint), and PID 1 gets NO default
    /// signal dispositions: without an explicit handler a termination signal is IGNORED
    /// and the process lives until the platform's hard kill — during which its broker
    /// consumers keep competing for queue deliveries against the replacement replica
    /// (observed as a stale-rules window in a rolling-update conformance run).
    /// On SIGTERM / SIGINT this drains via [`Self::drain`]: consumers stopped and
    /// leases released BEFORE the process exits, so the successor takes over
    /// immediately. (Windows has no SIGTERM — there the console interrupt, Ctrl-C,
    /// is the only termination signal and takes the same drain path.)
    pub async fn join_graceful(mut self) -> std::io::Result<()> {
        #[cfg(unix)]
        let served = {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
            let mut int =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
            tokio::select! {
                result = &mut self.task => Some(result),
                _ = term.recv() => None,
                _ = int.recv() => None,
            }
        };
        #[cfg(not(unix))]
        let served = tokio::select! {
            result = &mut self.task => Some(result),
            interrupt = tokio::signal::ctrl_c() => {
                interrupt?;
                None
            }
        };
        match served {
            Some(result) => result.map_err(std::io::Error::other)?,
            None => {
                info!("termination signal received — draining (consumers, leases, outbox)");
                self.drain().await;
                Ok(())
            }
        }
    }

    /// Async drain for process shutdown — the same steps as [`Self::shutdown`], waiting for
    /// the message consumers as long as they take.
    pub async fn drain(self) {
        self.stop(None).await;
    }

    /// Stop the engine (the restart-conformance hook: a durable timer must survive this and
    /// fire on the NEXT engine). The steps it has begun finish, their audit records are
    /// shipped, every lease is released and every database connection is closed. The message
    /// consumers are waited for, for at most five seconds; [`Self::drain`] waits for them as
    /// long as they take.
    pub async fn shutdown(self) {
        self.stop(Some(SHUTDOWN_TRANSPORTS)).await;
    }

    /// The one order of stopping: nothing new comes in, what was taken in finishes while what
    /// it needs still runs, and the pools close last. Every step but the message consumers of
    /// [`Self::drain`] is bounded.
    async fn stop(self, transports: Option<std::time::Duration>) {
        // What would change the served deployments.
        end(self.deployments_watch).await;
        end(self.deploy_listen).await;
        end(self.deploy_sweep).await;

        // The message consumers, all at once, each releasing its leases.
        let draining: Vec<_> = self
            .transports
            .iter()
            .map(|transport| {
                let transport = Arc::clone(transport);
                self.runtime.spawn(async move { transport.drain().await })
            })
            .collect();
        let drained = async {
            for transport in draining {
                if let Err(e) = transport.await {
                    warn!(error = %e, "a message consumer's stop failed");
                }
            }
        };
        match transports {
            None => drained.await,
            Some(bound) => {
                if tokio::time::timeout(bound, drained).await.is_err() {
                    warn!(
                        bound_ms = bound.as_millis() as u64,
                        "message consumers have not stopped in time; their stop goes on"
                    );
                }
            }
        }

        // The background loops.
        end(self.timer_poller).await;
        end(self.instance_sweeper).await;
        end(self.retention_sweeper).await;
        end(self.audit_retention_sweeper).await;
        end(self.audit_heartbeat).await;
        end(Some(self.ack_sweep)).await;
        end(self.audit_migration).await;
        if let Some(election) = &self.timer_election {
            election.release_all().await;
        }

        // The outbox, while the lanes still run: a `local://` send is answered by one.
        if let Some(mut outbox) = self.outbox {
            if !outbox.stop(SHUTDOWN_OUTBOX).await {
                warn!("the outbox has not stopped in time; a send still out is delivered again");
            }
        }

        // No new connection; the open ones go on and are refused new work by the lanes.
        end(Some(self.task)).await;
        let lanes_left = self.engine.stop_lanes(SHUTDOWN_LANES).await;
        if lanes_left > 0 {
            warn!(
                lanes = lanes_left,
                "engine lanes are still running a step; the next start settles it"
            );
        }

        // The claims and the running lease, only now: until here a step may hold a claim.
        end(self.claim_keeper).await;
        drop(self._running_lease);

        end(self.redaction_recorder).await;
        if let Some(audit) = self.audit {
            audit.shutdown().await;
        }

        close_pools(self.pools, self.store_pools).await;
        crate::otel::flush_active();
    }

    /// The engine's work counts so far: outbox claims, sends and deliveries, and timer claims
    /// and fires. They are kept on every run, whether or not anything reads them, so a test can
    /// assert the work a load took instead of how long it took.
    ///
    /// ```no_run
    /// # async fn run(engine: sutra_engine::RunningEngine) {
    /// let before = engine.work_counters();
    /// // ... drive a load through the engine ...
    /// let work = engine.work_counters() - before;
    /// assert_eq!(work.outbox.sends, work.outbox.delivered, "no retries");
    /// assert!(work.outbox.claim_rows + work.outbox.handed_off >= work.outbox.delivered);
    /// # }
    /// ```
    pub fn work_counters(&self) -> crate::EngineWorkSnapshot {
        crate::EngineWorkSnapshot {
            outbox: self
                .outbox
                .as_ref()
                .map(|o| o.work_counters().snapshot())
                .unwrap_or_default(),
            timer: self
                .timer_work
                .as_ref()
                .map(|t| t.snapshot())
                .unwrap_or_default(),
        }
    }

    /// Drain hook: refuse further outbox ticks (the in-flight batch completes). No-op
    /// without persistence. Idempotent.
    pub fn drain_outbox(&self) {
        if let Some(outbox) = &self.outbox {
            outbox.drain();
        }
    }
}

/// How long [`RunningEngine::shutdown`] waits for the message consumers.
const SHUTDOWN_TRANSPORTS: std::time::Duration = std::time::Duration::from_secs(5);
/// How long the stop waits for the outbox dispatcher's loop.
const SHUTDOWN_OUTBOX: std::time::Duration = std::time::Duration::from_secs(3);
/// How long the stop waits for the work taken in and the lanes.
const SHUTDOWN_LANES: std::time::Duration = std::time::Duration::from_secs(7);
/// How long the stop waits for the connections that are still out.
const SHUTDOWN_POOLS: std::time::Duration = std::time::Duration::from_secs(5);

/// Abort a background task and wait until it is gone, so that nothing it held is left.
async fn end<T>(task: Option<tokio::task::JoinHandle<T>>) {
    if let Some(task) = task {
        task.abort();
        // Aborted, or ended before: either way it holds nothing now.
        let _ = task.await;
    }
}

/// Close every pool of the engine and of its served stores, all at once. A pool gives no
/// connection from the moment it is told to close, and one that is out is closed when it comes
/// back, so at the bound nothing stays open longer than its user.
async fn close_pools(
    pools: Vec<(&'static str, PgPool)>,
    stores: Arc<crate::stores::ServedStorePools>,
) {
    let mut closing = tokio::task::JoinSet::new();
    for (_, pool) in &pools {
        let pool = pool.clone();
        closing.spawn(async move { pool.close().await });
    }
    closing.spawn(async move { stores.close().await });
    let closed = async { while closing.join_next().await.is_some() {} };
    if tokio::time::timeout(SHUTDOWN_POOLS, closed).await.is_err() {
        let open: Vec<&str> = pools
            .iter()
            .filter(|(_, pool)| pool.size() > 0)
            .map(|(name, _)| *name)
            .collect();
        warn!(
            open = %open.join(","),
            "database connections are still out; each closes when its user gives it back"
        );
    }
}

/// Boot the engine: deployment source → persistence → assembly → serve. Fail-closed:
/// any assembly error refuses startup (the readiness probe never reports UP on a
/// half-wired engine). Per-archive failures are NOT fatal: a bad `.sutra` is rejected
/// with its `SUTRA.DEPLOY.*` diagnostic and the rest of the source serves.
pub async fn serve(config: EngineConfig) -> Result<RunningEngine, Box<dyn std::error::Error>> {
    crate::install_tls_provider();
    let ready = Arc::new(AtomicBool::new(false));

    // ---- capacity pools: engine configuration every deployment's `pool:` is checked against ----
    let capacity_pools = Arc::new(crate::capacity::declared_pools(&config.capacity_pools));
    // ---- the inbound HTTP request-body ceiling every HTTP channel without its own
    // `max-body-bytes` serves with (`sutra.http.max-body-bytes`) --------------------------------
    sutra_channels::install_http_max_body_bytes(config.http_max_body_bytes);
    if !config.capacity_pools.is_empty() {
        info!(
            pools = ?config
                .capacity_pools
                .iter()
                .map(|p| format!("{}={}", p.name, p.slots))
                .collect::<Vec<_>>(),
            "capacity pools declared"
        );
    }

    // ---- which engine of the process this is ---------------------------------------------------
    let scope = sutra_channels::EngineScope::start();
    if scope.number() > 0 {
        info!(
            "engine {} of this process, replica {}",
            scope.number(),
            scope.replica_id()
        );
    }

    // ---- object stores: read by `llm` media references, deleted from by erasure and
    // retention (installed before the first archive is planned) ------------------------------
    let object_stores = crate::media::install_object_stores(&config.object_stores)?;
    scope.set_part(object_stores.clone());
    if !config.object_stores.is_empty() {
        info!(
            stores = ?config
                .object_stores
                .iter()
                .map(|s| format!("{}={}", s.name, s.uri))
                .collect::<Vec<_>>(),
            "object stores declared"
        );
    }

    // ---- persistence: the ENGINE-INTERNAL datasource (the engine tables) ----------
    // Opened FIRST (before the deployment source) because the `db` source boots its active set
    // from the deployment_archive store. Configured ⇒ open the pool and run THE SAME shipped
    // migration SQL (vendored into the image; `sutra_schema_history` interoperates with
    // sutra-migrate). Not configured ⇒ run persistence-less: wait-state inbound fails closed.
    let pools = match &config.datasource_url {
        Some(url) => Some(init_engine_db(url, &config).await?),
        None => {
            warn!(
                "no engine datasource configured — running persistence-less (wait-state \
                 processes will reject with SUTRA.INBOUND.PERSISTENCE_REQUIRED)"
            );
            None
        }
    };
    // The MAIN pool (actor lanes) and the DISPATCH pool (outbox dispatcher, timer poller,
    // sweepers) — see `DatasourcePools`.
    let (pool, dispatch_pool, step_database) = match pools {
        Some((main, dispatch, database)) => (Some(main), Some(dispatch), Some(database)),
        None => (None, None, None),
    };

    // The engine's running lease, before any lane or transport can leave a marker: the sweeps
    // of another engine of this host, in this process or another, spare a holder that has one.
    // Markers and slots name the engine's replica id, so the lease is held under it.
    let running_lease = match &dispatch_pool {
        Some(pool) => Some(Arc::new(
            crate::running_lease::RunningLease::take(
                sutra_persistence::stores::PgLeaseStore::new(pool.clone()),
                scope.replica_id(),
                &tokio::runtime::Handle::current(),
            )
            .await
            .map_err(|e| format!("the engine's running lease could not be taken: {e}"))?,
        )),
        None => None,
    };

    // ---- the SQL audit store: a database of its own, never the engine's ----------------------
    // Configured (`sutra.audit.sql.url`) ⇒ open its pool and apply the audit migration family
    // there. Not configured ⇒ no SQL audit store: history, erasure redaction and the journal carry
    // report themselves unavailable.
    let (audit_pool, audit_reachable, audit_migration) = match config.audit.sql.url.as_deref() {
        Some(url) => {
            let (pool, reachable, migration) = connect_audit_pool(url, &config).await?;
            (Some(pool), reachable, migration)
        }
        None => (None, false, None),
    };
    // Which engine the audit rows are of. With a SQL audit store an engine database that cannot
    // be named refuses the start; so does having no engine database.
    let audit_identity = match (&audit_pool, &pool) {
        (None, _) => None,
        (Some(audit), Some(engine)) => {
            let identity = AuditIdentity::new(engine.clone(), audit.clone());
            identity
                .name_known()
                .await
                .map_err(|d| format!("{}: {}", d.code, d.message))?;
            Some(identity)
        }
        (Some(_), None) => {
            return Err(format!(
                "{}: the SQL audit store needs the engine's datasource \
                 (SUTRA_DATASOURCE_URL), whose database names the engine on its audit rows",
                crate::audit_owner::AUDIT_ENGINE_UNKNOWN
            )
            .into())
        }
    };
    crate::config::warn_unbounded_audit_stores(&config.audit);
    crate::config::warn_audit_redaction_keys(&config.audit.redaction);

    // ---- RLS-bypass posture check (the two-layer isolation model) -------
    // If the engine's DB role can bypass RLS (superuser / BYPASSRLS), the explicit
    // deployment-bind + RLS defence silently degrades to one layer. Refuse boot loudly
    // (the opt-out downgrades to a warning). A non-PG store / absent role soft-skips.
    if let Some(pool) = &pool {
        crate::rls_check::enforce_rls_bypass_posture(pool, config.rls_bypass_check_enabled).await?;
    }
    // The same posture on the audit database's role, when it answered at startup (an
    // unreachable one is checked on the next start).
    if let (Some(audit), true) = (&audit_pool, audit_reachable) {
        crate::rls_check::enforce_audit_rls_bypass_posture(audit, config.rls_bypass_check_enabled)
            .await?;
    }

    // ---- deployment source: `dir` folder-watch OR the DB-backed store -----
    // `dir` opens the archives directory with its first verify-and-prepare scan (blocking: fs +
    // zip + BPMN parse) and is watched for add/remove/change. `db` boots its ACTIVE set from the
    // deployment_archive store (deploy is API-only, no folder watch). Both yield the boot
    // plan set + the
    // per-deployment OpenAPI specs; `directory` is `Some` only for `dir` (it owns the watcher).
    let (directory, boot_plans, boot_draining_plans, boot_api_specs, db_boot) = match config
        .deployment_source
    {
        crate::config::DeploymentSourceKind::Db => {
            let Some(pool) = pool.clone() else {
                return Err(
                    "sutra.deployment.source=db requires a configured datasource \
                            (SUTRA_DATASOURCE_URL)"
                        .into(),
                );
            };
            let store = sutra_persistence::stores::PgDeploymentArchiveStore::new(pool);
            // The SERVED set, not just the active one: a pod that restarts (or joins) after a
            // hot-deploy must re-plan the DRAINING tail from the archive's stored bytes, or the
            // instances pinned to those revisions have no definition to resume against and both
            // resume paths fail closed. The tail carries no channel bindings — it exists to be
            // resumed into, never to accept new intake — and leaves on the quiescence sweep.
            let crate::deploy::SettledStoreSet {
                active: plans,
                draining: draining_plans,
                id_slots,
                refused,
            } = crate::deploy::settled_store_set(
                &store,
                &crate::deploy::AuditStores::of_config(&config.audit),
                &capacity_pools,
            )
            .await?;
            let specs = plans
                .iter()
                .chain(draining_plans.iter())
                .map(|p| (p.dep.value().to_string(), p.openapi_spec.clone()))
                .collect();
            info!(
                source = "db",
                deployments = plans.len(),
                draining = draining_plans.len(),
                "booted active set + draining tail from the deployment_archive store"
            );
            (
                None,
                plans,
                draining_plans,
                specs,
                Some((store, id_slots, refused)),
            )
        }
        crate::config::DeploymentSourceKind::Dir => {
            let deployments_dir = config.deployments_dir.clone().expect(
                "sutra.deployments.dir is required for the dir source (enforced by EngineConfig::load)",
            );
            // With a database the holder of each endpoint is recorded there, so a restart and every
            // replica read one answer. An engine pointed at a migration root without that table
            // has what any engine without a database has: its own memory.
            let holders = match &pool {
                Some(pool) => {
                    let store = sutra_persistence::stores::PgEndpointHolderStore::new(pool.clone());
                    if store.available().await.map_err(|e| e.to_string())? {
                        Some((store, tokio::runtime::Handle::current()))
                    } else {
                        tracing::error!(
                            "the deployment_endpoint_holder table is missing from the datasource: \
                             endpoint holders are not recorded across restarts"
                        );
                        None
                    }
                }
                None => None,
            };
            let persistence = pool.is_some();
            let audit_stores = crate::deploy::AuditStores::of_config(&config.audit);
            let directory_pools = Arc::clone(&capacity_pools);
            let directory = tokio::task::spawn_blocking(
                move || -> Result<crate::deploy::DeploymentDirectory, String> {
                    crate::deploy::DeploymentDirectory::open(
                        deployments_dir,
                        holders,
                        persistence,
                        audit_stores,
                        directory_pools,
                    )
                    .map_err(|e| e.to_string())
                },
            )
            .await??;
            let plans = directory.active_plans();
            let draining = directory.draining_plans();
            let specs = directory.api_specs();
            (Some(directory), plans, draining, specs, None)
        }
    };

    // The boot node index — the migrate validator's view of both graphs. Projected here, before
    // the plans are moved into assembly, and covering the DRAINING half too: a migration's SOURCE
    // is by definition a deployment that has been flipped away from.
    let boot_node_indexes: std::collections::HashMap<
        String,
        Arc<crate::migrate::DeploymentNodeIndex>,
    > = boot_plans
        .iter()
        .chain(boot_draining_plans.iter())
        .map(|p| (p.dep.value().to_string(), Arc::new(p.node_index())))
        .collect();

    // ---- assembly: datastores + executor + channels on the actor thread ----
    // (plus the outbox dispatcher task when persistence is configured, plus the
    // metrics listener when telemetry is active — the exporter stack itself
    // is process-global, installed once by `otel::init` in main())
    let handle = tokio::runtime::Handle::current();
    let metrics_labels = config.telemetry.metrics_wiring();
    // Boot-active ids (captured before boot_plans is moved into the assembly) — used to seed the
    // db source's deploy-status snapshot below.
    let boot_ids: std::collections::HashSet<String> = boot_plans
        .iter()
        .map(|p| p.dep.value().to_string())
        .collect();
    let boot_facts: Vec<crate::deployment_facts::DeploymentFacts> =
        boot_plans.iter().map(|p| p.facts.clone()).collect();
    let boot_draining_facts: Vec<crate::deployment_facts::DeploymentFacts> = boot_draining_plans
        .iter()
        .map(|p| p.facts.clone())
        .collect();
    let boot_draining_ids: Vec<String> = boot_draining_plans
        .iter()
        .map(|p| p.dep.value().to_string())
        .collect();
    let boot_holds = crate::deploy::draining_holds(
        &boot_plans
            .iter()
            .map(crate::deploy::ServedChannels::of)
            .collect::<Vec<_>>(),
        &boot_draining_plans
            .iter()
            .map(crate::deploy::ServedChannels::of)
            .collect::<Vec<_>>(),
        &Default::default(),
    );
    // Crypto key provider — HkdfKeyProvider from the master key, or the envelope
    // EnvelopeKeyProvider loading sealed DEKs from the `data_key` store (async, so built here in
    // serve() before the runtime-less actor thread). The one provider is shared by the persistence
    // bridge (encryption at rest) and the GDPR erasure surface (blind-index recompute).
    let key_provider = crate::assembly::build_key_provider(pool.as_ref(), &config)
        .await
        .map_err(Box::<dyn std::error::Error>::from)?;
    // ONE deferred-ack registry per engine process (`sutra.ack.deferred.*`):
    // broker `ack-mode: on-complete` channels park their per-delivery settle here until
    // the instance's terminal event. Engine-process-scoped (NOT per activation) so
    // pending acks survive an activation flip; the sweep task below nacks timed-out entries on
    // the configured cadence (the outbox tick-loop convention).
    let deferred_acks = Arc::new(sutra_channels::DeferredAckRegistry::new(
        config.deferred_ack.capacity,
        config.deferred_ack.timeout,
    ));
    let ack_sweep = {
        let registry = Arc::clone(&deferred_acks);
        let sweep_interval = config.deferred_ack.sweep_interval;
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(sweep_interval);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                // Per-entry SUTRA.ACK.DEFERRED_TIMEOUT events are emitted inside the
                // registry (channel + instance fields); nothing to add here.
                registry.sweep_timeouts();
            }
        })
    };

    // The claims this process is working on: every lane's bridge records them, and the claim
    // keeper (below, with a database) keeps them fresh.
    let held_claims = Arc::new(sutra_channels::HeldClaims::default());

    // The boot ACTIVE set's timer-start schedules, captured BEFORE the plans move into the
    // actor. Armed just below, once the pool is known to be live — boot does not run the
    // activation flip, so this is the only thing that arms a statically-deployed schedule.
    // TEST-ONLY (P1-7): `config.now_override` is `None` on every production boot, in which case
    // this is exactly `OffsetDateTime::now_utc()` as before.
    let boot_schedule_now = config
        .now_override
        .as_ref()
        .map(sutra_executor::TestClock::now)
        .unwrap_or_else(time::OffsetDateTime::now_utc);
    let boot_schedules: Vec<(
        sutra_executor::DeploymentId,
        Vec<sutra_persistence::stores::TimerScheduleArming>,
    )> = boot_plans
        .iter()
        .map(|plan| (plan.dep.clone(), plan.timer_schedules(boot_schedule_now)))
        .collect();

    // Coverage seed-at-deploy — once per activation at the assembly level, BEFORE the
    // engine actor spawns (hoisted out of the per-shard build; see `seed_declared_coverage`).
    // Its return value is the activation-initial covered-set snapshot the per-lane builds
    // apply — the read is hoisted here with the seed (Phase 3: no `block_on` in the build).
    // Each served deployment's owner, before any lane can check an inbox key.
    crate::deploy::record_deployment_owners(
        pool.as_ref(),
        boot_plans.iter().chain(boot_draining_plans.iter()),
    )
    .await?;
    let initial_coverage =
        crate::assembly::seed_declared_coverage(&boot_plans, &boot_draining_plans).await;

    let outbox_signal = sutra_channels::OutboxSignal::new();
    let runtime = crate::assembly::build_engine_runtime(
        boot_plans,
        boot_draining_plans,
        pool.clone(),
        handle.clone(),
        config.outbox_tick_interval,
        config.outbox_retry.clone(),
        metrics_labels.clone(),
        config.payload_cap_bytes,
        config.audit.clone(),
        key_provider.clone(),
        config.incident_sql,
        config.instance_retention.retention,
        Arc::clone(&deferred_acks),
        Arc::clone(&held_claims),
        config.external_task.clone(),
        config.now_override.clone(),
        config.engine_shards.clone(),
        initial_coverage,
        config.outbox_tuning,
        outbox_signal.clone(),
        dispatch_pool.clone(),
        config.connectivity_events_channel.clone(),
        audit_identity.clone(),
        step_database,
        capacity_pools,
        config.http_max_body_bytes,
        scope.clone(),
    )?;
    let crate::assembly::EngineRuntime {
        router: channel_routes,
        engine: engine_handle,
        deployments: live_deployments,
        external_tasks,
        outbox,
        transports,
        audit,
        redaction_window,
        redaction_recorder,
        owned,
        outbox_lease_pool,
    } = runtime;
    let store_pools = Arc::clone(&owned.store_pools);
    let pools: Vec<(&'static str, PgPool)> = [
        ("main", pool.clone()),
        ("dispatch", dispatch_pool.clone()),
        ("outbox-lease", outbox_lease_pool),
        ("audit", audit_pool.clone()),
    ]
    .into_iter()
    .filter_map(|(name, pool)| pool.map(|pool| (name, pool)))
    .collect();
    let audit_link = audit.as_ref().map(crate::assembly::AuditRuntime::link);
    // This engine's instruments, when metrics are wired. The running engine keeps them: once
    // dropped they report nothing.
    let meters = metrics_labels
        .is_some()
        .then(|| crate::otel::EngineMeters::new(&owned.scope));
    if let (Some(meters), Some(audit)) = (&meters, &audit) {
        let link = audit.link();
        crate::otel::register_audit_spool_meters(meters, audit.metrics(), link.spool);
        if let Some(hand_over) = link.hand_over {
            crate::otel::register_audit_hand_over_meters(meters, hand_over);
        }
    }

    // The shard router's per-lane meters (`sutra.engine.shard.*`, execution scale-out
    // §6.1) — registered ONCE per boot (the counter registry is router-owned and
    // survives activation flips), and only when telemetry metrics are wired, in parity
    // with the execution-listener wiring above.
    if let Some(meters) = &meters {
        crate::otel::register_shard_router_meters(meters, engine_handle.shard_metrics());
        crate::otel::register_redaction_meter(meters, Arc::clone(&redaction_window));
        crate::otel::register_transport_audit_meters(meters, engine_handle.transport_audit());
        let claims = Arc::clone(&held_claims);
        let age = config.instance_sweep.claim_timeout;
        crate::otel::register_claim_meters(meters, move || {
            claims.held_longer_than(std::time::Instant::now(), age)
        });
        if let Some(outbox) = &outbox {
            crate::otel::register_outbox_meters(meters, outbox.gauge_reader());
        }
    }

    // Arm the boot ACTIVE set's timer-start schedules (no-op without persistence, and without
    // any timer start). The poller spawned below claims them from here on.
    crate::deploy::arm_boot_schedules(&pool, &boot_schedules).await;

    // Deploy-readiness status — published by the watcher after every tick, read by
    // the /sutra/deployments endpoints. Created unconditionally so the endpoints exist even
    // with no archive source (they report an empty set then).
    let deploy_status: crate::deploy::SharedDeploymentStatus =
        Arc::new(std::sync::RwLock::new(Default::default()));

    // Per-deployment OpenAPI specs — seeded from the boot-activated plans so
    // /sutra/deployments/{id}/openapi answers before the first watch tick.
    let api_specs: crate::deploy::SharedApiSpecs = Arc::new(std::sync::RwLock::new(boot_api_specs));

    // Per-deployment node indexes, seeded the same way — `POST /admin/instances/{id}/migrate`
    // validates against these, and must answer before the first watch tick too.
    let node_indexes: crate::migrate::SharedNodeIndex =
        Arc::new(std::sync::RwLock::new(boot_node_indexes));

    // ---- activation wiring — the dir watcher OR the db sync-deploy controller ----
    // The ActivationHooks (the flip capability) are built once and moved into exactly one of: the
    // `dir` folder-watcher (poll → scan → flip), or the `db` DeployController (the sync deploy
    // API's validate → store → flip). The sources are mutually exclusive.
    let hooks = crate::deploy::ActivationHooks {
        engine: engine_handle.clone(),
        deployments: live_deployments.clone(),
        pool: pool.clone(),
        metrics_labels,
        payload_cap_bytes: config.payload_cap_bytes,
        transports: transports.clone(),
        status: deploy_status.clone(),
        specs: api_specs.clone(),
        node_indexes: node_indexes.clone(),
        audit: audit_link.clone(),
        redaction_window: Arc::clone(&redaction_window),
        audit_stores: crate::deploy::AuditStores::of_config(&config.audit),
        key_provider: key_provider.clone(),
        incident_sql: config.incident_sql,
        instance_retention: config.instance_retention.retention,
        outbox_signal,
        deferred_acks,
        held_claims: Arc::clone(&held_claims),
        now_override: config.now_override.clone(),
        owned,
    };
    let (deployments_watch, deploy_controller) = match (directory, db_boot) {
        (Some(directory), _) => {
            let watch = crate::deploy::spawn_deployments_watch(
                directory,
                hooks,
                config.deployments_poll_interval,
            );
            (Some(watch), None)
        }
        (None, Some((store, id_slots, refused))) => {
            // Seed the boot deploy-status so /sutra/health/ready reports the active count
            // immediately (the db source runs no watcher to publish it).
            if let Ok(mut s) = deploy_status.write() {
                s.active = id_slots
                    .into_iter()
                    .filter(|(id, _)| boot_ids.contains(id))
                    .collect();
                s.facts = boot_facts;
                s.failed = refused;
                s.draining = boot_draining_ids;
                s.holds = boot_holds;
                s.draining_facts = boot_draining_facts;
            }
            let controller = Arc::new(crate::deploy::DeployController::new(store, hooks));
            (None, Some(controller))
        }
        (None, None) => (None, None),
    };

    // db source: the multi-replica convergence listener (pg LISTEN/NOTIFY) — re-activate when any
    // replica commits a deploy/undeploy. A no-op for a single replica (it receives its own notify,
    // and the re-activate is idempotent).
    let deploy_listen = match (&deploy_controller, &pool) {
        (Some(controller), Some(pool)) => Some(handle.spawn(crate::deploy::spawn_deploy_listen(
            pool.clone(),
            controller.clone(),
        ))),
        _ => None,
    };

    // db source: the retire-when-quiescent sweep. The dir watcher runs this inside its poll
    // loop; the db source has no watcher, so the sweep gets its own task — without it the
    // DRAINING tail (which now genuinely serves pinned resumes) would never retire.
    let deploy_sweep = deploy_controller.as_ref().map(|controller| {
        crate::deploy::spawn_deploy_quiescence_sweep(
            controller.clone(),
            config.deployments_poll_interval,
        )
    });

    // Operate surface: keep a pool handle for the instance list / inspect / cancel
    // endpoints before the timer match consumes `pool`.
    let instances_pool = pool.clone();

    // ---- timer poller + the two instance sweepers — persistence-backed engines only ------
    // All three are singleton roles gated on the SAME DB-lease election (roles register
    // dynamically): [`crate::timer::TIMER_LEADER_ROLE`],
    // [`crate::sweeper::INSTANCE_SWEEPER_ROLE`] and [`crate::sweeper::RETENTION_SWEEPER_ROLE`].
    // The `AlwaysLeading` default stays for injected/pool-less use, which never reaches here.
    // One immediate poll per role at boot so a single replica leads without waiting a full poll
    // interval.
    let (
        timer_poller,
        timer_work,
        timer_election,
        instance_sweeper,
        claim_keeper,
        retention_sweeper,
        audit_retention_sweeper,
    ) = match pool {
        Some(pool) => {
            let poller_config = crate::timer::TimerPollerConfig {
                tick: timer_tick(&config),
                // TEST-ONLY (P1-7): `None` on every production boot (no `SUTRA_*` env sets it —
                // see `EngineConfig::now_override`'s doc), in which case the poller reads the
                // real wall clock exactly as before this field existed.
                now_override: config.now_override.clone(),
                holder: scope.replica_id().to_owned(),
                ..Default::default()
            };
            let timer_work = Arc::clone(&poller_config.work);
            let election = Arc::new(crate::leadership::DbLeaderElection::with_defaults(
                Arc::new(crate::leadership::PgLeaseHandle(
                    sutra_persistence::stores::PgLeaseStore::new(pool.clone()),
                )),
                Some(scope.replica_id().to_owned()),
                handle.clone(),
            ));
            let gate = election.gate(crate::timer::TIMER_LEADER_ROLE);
            election.poll_now(crate::timer::TIMER_LEADER_ROLE).await;
            info!(
                tick_ms = poller_config.tick.as_millis() as u64,
                role = crate::timer::TIMER_LEADER_ROLE,
                leading = gate.is_leading(),
                "timer poller starting (DB-lease leader-gated)"
            );

            // The stuck-instance scanner: clears per-instance ownership claims whose owner
            // died mid-step (it never resumes anything — the next relay/timer re-drives).
            let sweep_gate = election.gate(crate::sweeper::INSTANCE_SWEEPER_ROLE);
            election
                .poll_now(crate::sweeper::INSTANCE_SWEEPER_ROLE)
                .await;
            info!(
                interval_s = config.instance_sweep.interval.as_secs(),
                claim_timeout_s = config.instance_sweep.claim_timeout.as_secs(),
                role = crate::sweeper::INSTANCE_SWEEPER_ROLE,
                leading = sweep_gate.is_leading(),
                owner = scope.replica_id(),
                "stuck-instance scanner starting (DB-lease leader-gated)"
            );
            let sweeper = crate::sweeper::StuckInstanceScanner::new(
                pool.clone(),
                live_deployments.clone(),
                sweep_gate,
                config.instance_sweep.clone(),
            )
            .with_holder(scope.replica_id())
            // Capacity pools declared ⇒ the same tick also returns stranded pool slots.
            .with_capacity_sweep(!config.capacity_pools.is_empty());
            let sweeper = match &running_lease {
                Some(lease) => sweeper.with_running_lease(Arc::clone(lease)),
                None => sweeper,
            }
            .spawn();

            // The claim keeper: a pass that runs longer than the claim timeout keeps its
            // instance. Every replica runs its own, for its own claims; no lease.
            let claim_keeper = crate::claim_keeper::spawn_claim_keeper(
                Arc::clone(&held_claims),
                pool.clone(),
                config.instance_sweep.claim_timeout,
                config.instance_sweep.max_pass_duration,
            );

            // The terminal-retention purge: drops finished instances past
            // `sutra.instance.retention`. Its own lease role — a days-scale destructive sweep
            // must be observable (and placeable) independently of the minutes-scale claim GC.
            let retention_gate = election.gate(crate::sweeper::RETENTION_SWEEPER_ROLE);
            election
                .poll_now(crate::sweeper::RETENTION_SWEEPER_ROLE)
                .await;
            info!(
                interval_s = config.instance_retention.interval.as_secs(),
                retention_s = config.instance_retention.retention.as_secs(),
                role = crate::sweeper::RETENTION_SWEEPER_ROLE,
                leading = retention_gate.is_leading(),
                retain_at_terminal = !config.instance_retention.retention.is_zero(),
                "terminal-retention sweeper starting (DB-lease leader-gated); a zero retention \
                 means finished instances are deleted in the terminal step and this sweep only \
                 cleans up rows written before that was configured"
            );
            let retention = crate::sweeper::TerminalRetentionSweeper::new(
                pool.clone(),
                audit_identity.clone(),
                live_deployments.clone(),
                retention_gate,
                config.instance_retention.clone(),
            )
            .with_object_stores(object_stores.clone());
            let retention = match (&audit_link, &audit) {
                (Some(link), Some(runtime)) => retention.with_unowned_adoption(
                    link.spool.clone(),
                    runtime.sinks(),
                    config.audit.sql_adopt_unowned,
                    config.audit.retention.retention,
                ),
                _ => retention,
            }
            .spawn();

            // The audit retention sweep (`sutra.audit.retention`): deletes old rows from the SQL
            // audit store's database. Its own lease role; the lease is in the engine database.
            let audit_retention = match &audit_identity {
                Some(identity) if config.audit.retention.retention.is_some() => {
                    let gate = election.gate(crate::sweeper::AUDIT_RETENTION_ROLE);
                    election
                        .poll_now(crate::sweeper::AUDIT_RETENTION_ROLE)
                        .await;
                    info!(
                        interval_s = config.audit.retention.sweep_interval.as_secs(),
                        retention_s = config
                            .audit
                            .retention
                            .retention
                            .map(|r| r.as_secs())
                            .unwrap_or_default(),
                        role = crate::sweeper::AUDIT_RETENTION_ROLE,
                        leading = gate.is_leading(),
                        "audit retention sweeper starting (DB-lease leader-gated)"
                    );
                    crate::sweeper::AuditRetentionSweeper::new(
                        identity.clone(),
                        live_deployments.clone(),
                        gate,
                        config.audit.retention.clone(),
                    )
                    .map(crate::sweeper::AuditRetentionSweeper::spawn)
                }
                _ => None,
            };

            let poller = crate::timer::spawn_timer_poller(
                dispatch_pool.clone().unwrap_or(pool),
                live_deployments.clone(),
                engine_handle.clone(),
                gate,
                poller_config,
            );
            (
                Some(poller),
                Some(timer_work),
                Some(election),
                Some(sweeper),
                Some(claim_keeper),
                Some(retention),
                audit_retention,
            )
        }
        None => (None, None, None, None, None, None, None),
    };
    if let Some(meters) = &meters {
        crate::otel::register_work_meters(
            meters,
            outbox.as_ref().map(|o| o.work_counters()),
            timer_work.clone(),
        );
    }

    let audit_heartbeat = audit_identity.clone().map(AuditIdentity::spawn_heartbeat);

    let audit_routes = crate::admin_audit::AuditRoutes::new(
        node_indexes.clone(),
        audit_link
            .as_ref()
            .and_then(|link| link.default_store.clone()),
    );

    // The GDPR erasure surface recomputes subject blind indexes with the SAME key provider the
    // persist path used (built once above; None ⇒ blind-indexing off). Move it into the AppState.
    let state = AppState {
        ready: Arc::clone(&ready),
        deployments: live_deployments,
        deploy_status,
        api_specs,
        node_indexes,
        pool: instances_pool,
        deploy: deploy_controller,
        key_provider,
        engine: Some(engine_handle.clone()),
        instance_retention: config.instance_retention.retention,
        audit_pool: audit_pool.clone(),
        audit_identity: audit_identity.clone(),
        object_stores,
        audit_spool: audit_link.as_ref().map(|link| link.spool.clone()),
        audit_sql_shipped: audit_link
            .as_ref()
            .and_then(|link| link.sql_shipped.clone()),
        audit_resolver: audit_link.as_ref().and_then(|link| link.resolver.clone()),
        hand_over: audit_link.as_ref().and_then(|link| link.hand_over.clone()),
        step_database: audit_link.as_ref().and_then(|link| link.database.clone()),
        audit_routes,
        audit_rows: crate::audit_engines::AuditRowSettings {
            adopt_unowned: config.audit.sql_adopt_unowned,
            retention: config.audit.retention.retention,
        },
        clear_records: match &audit {
            Some(audit) => {
                audit.clear_records(Arc::clone(&redaction_window), config.audit.retention.batch)
            }
            None => crate::audit_clear::ClearRecords {
                window: Arc::clone(&redaction_window),
                ..Default::default()
            },
        },
    };

    // The `/admin/*` OIDC gate, resolved from config (fail-closed). A bad JWKS / OIDC
    // param refuses boot here; `DevOpen` (explicit dev flag) and `Unconfigured` (closed, 503) both
    // boot and log their posture. The gate layers ONLY over the admin sub-router below.
    let admin_gate = crate::admin::AdminGate::from_config(&config.admin_auth)
        .map_err(|e| format!("admin OIDC config invalid (sutra.admin.oidc.*): {e}"))?;
    admin_gate.log_posture();

    // NB: this route set is the canonical [`PLATFORM_ROUTES`] table — keep the two in sync (the
    // openapi/platform.yaml drift gate enforces the spec side).
    let instance_routes = gated_instance_routes(&admin_gate);
    let router = Router::new()
        .route("/sutra/health/live", get(live))
        .route("/sutra/health/ready", get(readiness))
        .route("/sutra/deployments", get(deployments_list))
        .route("/sutra/deployments/{id}", get(deployment_by_id))
        // The per-deployment OpenAPI 3.1 surface, generated from the archive manifest and
        // served live (YAML by default; Accept: application/json / ?format=json for JSON).
        .route("/sutra/deployments/{id}/openapi", get(deployment_openapi))
        // Operate-time surface of one instance: the reads and the cancel answer to the admin
        // gate once admin auth is on, because an instance's variables and aliases are business
        // data and a cancel ends it.
        .merge(instance_routes)
        // Structured JSON logs to stdout are the baseline observability surface.
        .with_state(state.clone())
        // The worker-facing PULL surface (fetch-and-lock / complete / failure). Same operate
        // posture as the routes above — workers are engine-adjacent processes, and the gated
        // twins of the operate surface live under `/admin/*`. Its own sub-router because it
        // carries the external-task service as state rather than [`AppState`].
        .merge(crate::external_task::external_task_routes(external_tasks))
        // The OIDC-gated administrative surface (deployments + instances read/control),
        // its own sub-router carrying the bearer-JWT layer so it never loosens the platform routes.
        .merge(crate::admin::admin_router(state, admin_gate))
        .merge(channel_routes);

    let listener = TcpListener::bind(("0.0.0.0", config.http_port)).await?;
    let local_addr = listener.local_addr()?;

    // Loader + assembly completed and the socket is bound — the engine is ready.
    ready.store(true, Ordering::Release);
    info!(
        port = local_addr.port(),
        "sutra-engine (rust) up — health at /sutra/health/*, channels mounted"
    );

    let task = tokio::spawn(async move { axum::serve(listener, router).await });
    Ok(RunningEngine {
        local_addr,
        task,
        engine: engine_handle,
        deploy_listen,
        audit_migration,
        store_pools,
        pools,
        outbox,
        deployments_watch,
        deploy_sweep,
        timer_poller,
        timer_work,
        instance_sweeper,
        claim_keeper,
        retention_sweeper,
        audit_retention_sweeper,
        _running_lease: running_lease,
        audit_heartbeat,
        ack_sweep,
        timer_election,
        transports,
        audit,
        redaction_recorder,
        runtime: handle,
        _meters: meters,
    })
}

/// The platform's instance routes (`GET /sutra/instances`, with its `?alias=` search,
/// `GET /sutra/instances/{id}` and `POST /sutra/instances/{id}/cancel`), behind the admin gate.
/// See [`crate::admin::gate_instance_routes`] for which postures that closes.
fn gated_instance_routes(gate: &crate::admin::AdminGate) -> Router<AppState> {
    crate::admin::gate_instance_routes(
        Router::new()
            .route("/sutra/instances", get(instances_list))
            .route("/sutra/instances/{id}", get(instance_by_id))
            .route("/sutra/instances/{id}/cancel", post(instance_cancel))
            .route("/sutra/deployments/{id}/open-work", get(open_work)),
        gate,
    )
}

/// The gated instance routes alone, as [`serve`] mounts them, for the gate's unit tests.
#[cfg(test)]
pub(crate) fn instance_read_router_for_test(gate: &crate::admin::AdminGate) -> Router {
    gated_instance_routes(gate).with_state(app_state_for_test())
}

/// Open the engine-internal pool (`postgres://` / `postgresql://` URL — the canonical
/// native form is the only accepted shape) and apply the vendored engine
/// migrations (root from `SUTRA_DB_MIGRATIONS`, default `/opt/sutra/db/migration` — the
/// image bakes the SQL there). A missing root is only a warning: the tables may have
/// been provisioned externally (`sutra-migrate`; the shared `sutra_schema_history`
/// ledger makes the runners interoperable).
async fn init_engine_db(
    url: &str,
    config: &EngineConfig,
) -> Result<(PgPool, PgPool, Arc<crate::step_database::StepDatabase>), Box<dyn std::error::Error>> {
    let mut options = PgConnectOptions::from_str(url)
        .map_err(|e| format!("engine datasource URL '{url}' is invalid: {e}"))?;
    if let Some(user) = &config.datasource_username {
        options = options.username(user);
    }
    if let Some(password) = &config.datasource_password {
        options = options.password(password);
    }

    // `SUTRA_DB_MIGRATIONS` accepts a ':'-separated ROOT LIST: the image bakes one flattened
    // dir, but an in-repo run points at the shipped sibling families (core:audit:deploy) —
    // `collect_migrations` interleaves multiple roots into one global V-number order. The engine
    // database takes every family except audit (V2xx), which only the audit database takes.
    let migration_roots = migration_roots(config, "SUTRA_DB_MIGRATIONS");
    let (present, missing): (Vec<PathBuf>, Vec<PathBuf>) =
        migration_roots.into_iter().partition(|r| r.is_dir());
    for root in &missing {
        warn!(
            root = %root.display(),
            "engine migration root missing — assuming that family was provisioned \
             externally (sutra-migrate)"
        );
    }
    if !present.is_empty() {
        // Dedicated connection on a blocking thread (raw_sql futures are not provably
        // Send under the current rustc — the same posture as the datastore migrations).
        let opts = options.clone();
        let roots = present.clone();
        let applied = tokio::task::spawn_blocking(move || {
            run_engine_migrations(
                opts,
                &roots,
                sutra_persistence::migrate::MigrationFamily::Engine,
            )
        })
        .await
        .map_err(|e| format!("engine migration task failed: {e}"))??;
        info!(
            roots = %present
                .iter()
                .map(|r| r.display().to_string())
                .collect::<Vec<_>>()
                .join(":"),
            applied,
            "engine-internal migrations applied (sutra_schema_history ledger)"
        );
    }

    // The engine-internal datasource pools over the one database: MAIN for the actor lanes
    // (every system store a step touches), DISPATCH for the outbox dispatcher, the timer
    // poller and the sweepers — so neither side can take the other's connections. Sizes are
    // `sutra.datasource.max-connections` (default 8, the pre-0.6.5 size) and
    // `sutra.datasource.dispatch-max-connections` (default 4).
    // Every connection a step may commit through says where the server stands when it opens:
    // that is how a server that lost its last transactions is noticed.
    let database = crate::step_database::StepDatabase::observed();
    let pool = database
        .observe(engine_pool_options(config.datasource_pools.max_connections))
        .connect_lazy_with(options.clone());
    let dispatch = database
        .observe(engine_pool_options(
            config.datasource_pools.dispatch_max_connections,
        ))
        .connect_lazy_with(options);
    database.bind(pool.clone());
    Ok((pool, dispatch, database))
}

/// A pooled connection idle at least this long is pinged before it is handed out.
const POOL_IDLE_PING_AFTER: std::time::Duration = std::time::Duration::from_secs(1);

/// Pool options for the engine's own datasource pools. The pool already pings every connection
/// when it is RETURNED (sqlx does so unconditionally, and closes one that fails), so a connection
/// handed out moments after its return is known good; pinging it again on acquire — sqlx's
/// default — costs a round trip on every transaction (a dozen per settle in a relay) and buys
/// nothing. Only a connection that sat idle for [`POOL_IDLE_PING_AFTER`] or more, long enough for
/// the server or a proxy to have dropped it, is pinged before use, and replaced if the ping fails.
/// A transaction on a connection that failed in between still fails and rolls back, exactly as
/// one whose connection breaks mid-statement always has.
fn engine_pool_options(max_connections: u32) -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(max_connections)
        .test_before_acquire(false)
        .before_acquire(|conn, meta| {
            Box::pin(async move {
                if meta.idle_for < POOL_IDLE_PING_AFTER {
                    return Ok(true);
                }
                Ok(sqlx::Connection::ping(conn).await.is_ok())
            })
        })
}

/// The migration roots named by a `:`-separated list in `var`, defaulting to the image's
/// flattened directory.
fn migration_roots_from_env(var: &str) -> Vec<PathBuf> {
    std::env::var(var)
        .map(|v| v.split(':').map(PathBuf::from).collect())
        .unwrap_or_else(|_| vec![PathBuf::from("/opt/sutra/db/migration")])
}

/// The migration roots the configuration gives, else those `var` names.
fn migration_roots(config: &EngineConfig, var: &str) -> Vec<PathBuf> {
    config
        .boot
        .migration_roots
        .clone()
        .unwrap_or_else(|| migration_roots_from_env(var))
}

/// The timer poller's tick: the configuration's, else `SUTRA_TIMER_TICK_MS`, else 500 ms.
fn timer_tick(config: &EngineConfig) -> std::time::Duration {
    config.boot.timer_tick.unwrap_or_else(|| {
        std::time::Duration::from_millis(
            std::env::var("SUTRA_TIMER_TICK_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(500),
        )
    })
}

/// Blocking-thread body: dedicated connection + the ordered `V<number>__*.sql` runner, over the
/// scripts of one family.
fn run_engine_migrations(
    options: PgConnectOptions,
    roots: &[PathBuf],
    family: sutra_persistence::migrate::MigrationFamily,
) -> Result<u32, String> {
    run_family_migrations(options, roots, family).map_err(|e| e.to_string())
}

/// Why a family's migrations did not apply: the database could not be reached, or a script
/// (or the discovery) failed.
#[derive(Debug)]
enum FamilyMigrationError {
    Connect(String),
    Failed(String),
}

impl std::fmt::Display for FamilyMigrationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FamilyMigrationError::Connect(e) | FamilyMigrationError::Failed(e) => f.write_str(e),
        }
    }
}

fn run_family_migrations(
    options: PgConnectOptions,
    roots: &[PathBuf],
    family: sutra_persistence::migrate::MigrationFamily,
) -> Result<u32, FamilyMigrationError> {
    let root_refs: Vec<&std::path::Path> = roots.iter().map(PathBuf::as_path).collect();
    let scripts = sutra_persistence::migrate::collect_family(&root_refs, family).map_err(|e| {
        FamilyMigrationError::Failed(format!("{family:?} migration discovery failed: {e}"))
    })?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| FamilyMigrationError::Failed(format!("migration runtime failed: {e}")))?;
    runtime.block_on(async move {
        let mut conn = options.connect().await.map_err(|e| {
            FamilyMigrationError::Connect(format!("{family:?} database connect failed: {e}"))
        })?;
        let applied = sutra_persistence::migrate::apply_migrations(&mut conn, &scripts)
            .await
            .map_err(|e| {
                FamilyMigrationError::Failed(format!("{family:?} migrations failed: {e}"))
            })?;
        Ok(applied)
    })
}

/// How long the audit database migration retry waits between attempts while the database is
/// unreachable.
const AUDIT_MIGRATION_RETRY: std::time::Duration = std::time::Duration::from_secs(5);

/// Open the SQL audit store's pool on its own database (`sutra.audit.sql.url`) and apply the
/// audit migration family (V2xx) there, from `SUTRA_AUDIT_DB_MIGRATIONS` (default: the value of
/// `SUTRA_DB_MIGRATIONS`, then the image directory). The audit database keeps its own
/// `sutra_schema_history`.
///
/// An unreachable audit database is not fatal: the pool is lazy, the shipper retries and the
/// spool absorbs the backlog, and the migrations are applied by a background task as soon as the
/// database answers. A failed migration at startup is fatal, like the engine database's. Returns
/// the pool, whether the database answered at startup and, when it did not, the task that
/// migrates it once it does.
async fn connect_audit_pool(
    url: &str,
    config: &EngineConfig,
) -> Result<(PgPool, bool, Option<tokio::task::JoinHandle<()>>), Box<dyn std::error::Error>> {
    let sql = &config.audit.sql;
    let mut options = PgConnectOptions::from_str(url)
        .map_err(|e| format!("sutra.audit.sql.url '{url}' is invalid: {e}"))?;
    if let Some(user) = &sql.username {
        let user = crate::envref::resolve_value(user)
            .map_err(|e| format!("sutra.audit.sql.username: {e}"))?;
        options = options.username(&user);
    }
    if let Some(password) = &sql.password {
        let password = crate::envref::resolve_value(password)
            .map_err(|e| format!("sutra.audit.sql.password: {e}"))?;
        options = options.password(&password);
    }
    if sql.legacy_flag == Some(true) {
        warn!(
            "sutra.audit.sql is deprecated: the SQL audit store is on because \
             sutra.audit.sql.url is set; remove sutra.audit.sql"
        );
    }
    let placement = crate::config::audit_db_placement(
        config.datasource_url.as_deref(),
        config.datasource_username.as_deref(),
        url,
        Some(options.get_username()),
    )?;
    if placement == crate::config::AuditDbPlacement::SameServer {
        warn!(
            code = crate::config::AUDIT_SAME_SERVER,
            host = options.get_host(),
            port = options.get_port(),
            "the audit database is on the engine datasource's server (another database): \
             production needs a separate instance"
        );
    }

    let roots = match std::env::var("SUTRA_AUDIT_DB_MIGRATIONS") {
        Ok(_) => migration_roots(config, "SUTRA_AUDIT_DB_MIGRATIONS"),
        Err(_) => migration_roots(config, "SUTRA_DB_MIGRATIONS"),
    };
    let (present, missing): (Vec<PathBuf>, Vec<PathBuf>) =
        roots.into_iter().partition(|r| r.is_dir());
    for root in &missing {
        warn!(
            root = %root.display(),
            "audit migration root missing — assuming the audit database was provisioned \
             externally (sutra migrate --audit-url)"
        );
    }
    let mut reachable = true;
    let mut migration = None;
    if !present.is_empty() {
        let family = sutra_persistence::migrate::MigrationFamily::Audit;
        let (opts, roots) = (options.clone(), present.clone());
        let first =
            tokio::task::spawn_blocking(move || run_family_migrations(opts, &roots, family))
                .await
                .map_err(|e| format!("audit migration task failed: {e}"))?;
        match first {
            Ok(applied) => info!(applied, "audit database migrations applied"),
            Err(FamilyMigrationError::Failed(e)) => return Err(e.into()),
            Err(FamilyMigrationError::Connect(e)) => {
                reachable = false;
                warn!(
                    error = %e,
                    "the audit database is unreachable at startup — audit is held in the spool \
                     until it answers; its migrations are retried in the background"
                );
                let options = options.clone();
                migration = Some(tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(AUDIT_MIGRATION_RETRY).await;
                        let (opts, roots) = (options.clone(), present.clone());
                        let attempt = tokio::task::spawn_blocking(move || {
                            run_family_migrations(opts, &roots, family)
                        })
                        .await;
                        match attempt {
                            Ok(Ok(applied)) => {
                                info!(applied, "audit database migrations applied");
                                break;
                            }
                            Ok(Err(FamilyMigrationError::Connect(_))) => continue,
                            Ok(Err(FamilyMigrationError::Failed(e))) => {
                                tracing::error!(
                                    error = %e,
                                    "audit database migrations failed; the SQL audit store \
                                     cannot write until this is fixed and the engine restarts"
                                );
                                break;
                            }
                            Err(e) => {
                                tracing::error!(error = %e, "audit migration task failed");
                                break;
                            }
                        }
                    }
                }));
            }
        }
    }
    Ok((
        engine_pool_options(sql.max_connections).connect_lazy_with(options),
        reachable,
        migration,
    ))
}

/// Liveness — the process is up AND every actor lane is alive (SmallRye-compatible JSON
/// shape). A lane dies only outside the per-dispatch panic containment (a rebuild/boot
/// failure on the lane's own task); after that, work hashed to it answers
/// `SUTRA.RUNTIME.UNEXPECTED — engine actor is not running` forever while the process
/// otherwise looks healthy — the zombie a k8s IT ran against for 14 minutes. A dead lane
/// therefore fails LIVENESS (restart the replica; the lane's key space has no other home
/// in this process), not just readiness.
async fn live(State(state): State<AppState>) -> impl IntoResponse {
    if let Some(engine) = &state.engine {
        let dead = engine.dead_lanes();
        if !dead.is_empty() {
            let body = serde_json::json!({
                "status": "DOWN",
                "checks": [{
                    "name": "sutra-engine",
                    "status": "DOWN",
                    "data": { "deadLanes": dead }
                }]
            });
            return (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response();
        }
    }
    Json(health_body("UP", "sutra-engine", "UP")).into_response()
}

/// Readiness — UP once the loader + assembly completed (deployments resolvable, channels
/// mounted). The count tracks activation flips (active + DRAINING).
///
/// `data.shards` reports the shard router's LIVE lane count — read from the running
/// [`sutra_channels::EngineHandle`] (one entry per spawned actor lane), never echoed from
/// config, so it states what this process actually runs rather than what it was asked to
/// run. It is the only black-box evidence of the lane count: the `sutra.engine.shard.*`
/// meters need an OTLP collector, and thread names are not observable over HTTP. Absent
/// only when no actor is wired (the in-crate test state; every real boot wires one).
async fn readiness(State(state): State<AppState>) -> impl IntoResponse {
    // A dead lane fails readiness too (see `live`): stop routing new work at a replica
    // that cannot serve part of its key space, without waiting for the liveness restart.
    if state
        .engine
        .as_ref()
        .is_some_and(|engine| !engine.dead_lanes().is_empty())
    {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(health_body("DOWN", "sutra-engine", "DOWN")),
        )
            .into_response();
    }
    // An audit spool that cannot sync, or holds more than `max-bytes` unshipped, fails every step
    // commit: report DOWN until it recovers, which it does by itself once the disk is writable
    // again or the stores catch up (`sutra.audit.spool.healthy`, `…unshipped_bytes`).
    if state
        .audit_spool
        .as_ref()
        .is_some_and(|spool| !spool.accepting())
    {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(health_body("DOWN", "sutra-audit-spool", "DOWN")),
        )
            .into_response();
    }
    if state.ready.load(Ordering::Acquire) {
        let mut data = serde_json::json!({ "deployments": state.deployments.snapshot().len() });
        if let Some(engine) = &state.engine {
            data["shards"] = serde_json::json!(engine.shard_count());
        }
        let body = serde_json::json!({
            "status": "UP",
            "checks": [{
                "name": "sutra-loader",
                "status": "UP",
                "data": data
            }]
        });
        (StatusCode::OK, Json(body)).into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(health_body("DOWN", "sutra-loader", "DOWN")),
        )
            .into_response()
    }
}

/// The full deployment-status snapshot (active with slot, draining, failed).
async fn deployments_list(State(state): State<AppState>) -> impl IntoResponse {
    Json(deployments_snapshot_json(&state))
}

/// The full deployment-status snapshot as JSON — shared by `/sutra/deployments` and the
/// OIDC-gated `/admin/deployments`. A poisoned lock degrades to an empty snapshot.
pub(crate) fn deployments_snapshot_json(state: &AppState) -> serde_json::Value {
    let snapshot = state
        .deploy_status
        .read()
        .map(|s| s.clone())
        .unwrap_or_default();
    snapshot.to_json()
}

/// One deployment's status by its (content-hash) deploymentId. 404 with phase
/// "Unknown" when the engine has not activated it — the caller (`sutra deploy --wait`) keeps
/// polling (e.g. kubelet has not yet synced the ConfigMap into the pod volume).
async fn deployment_by_id(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    deployment_status_response(&state, &id)
}

/// One deployment's status by id — shared by `/sutra/deployments/{id}` and the OIDC-gated
/// `/admin/deployments/{id}`. 404 with phase `Unknown` when never activated.
pub(crate) fn deployment_status_response(
    state: &AppState,
    id: &str,
) -> (StatusCode, Json<serde_json::Value>) {
    let snapshot = state
        .deploy_status
        .read()
        .map(|s| s.clone())
        .unwrap_or_default();
    match snapshot.lookup(id) {
        Some(body) => (StatusCode::OK, Json(body)),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "deploymentId": id, "phase": "Unknown", "ready": false })),
        ),
    }
}

/// `POST /admin/deployments` body — the sync deploy (db source): validate + store + activate via
/// the [`crate::deploy::DeployController`], returning the finite `Active` outcome. `503` when the
/// engine is not on the `db` source (no controller); `400` on a rejected archive.
pub(crate) async fn deploy_response(
    state: &AppState,
    body: axum::body::Bytes,
) -> axum::response::Response {
    let Some(controller) = &state.deploy else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "error": "deploy API unavailable — the engine is not on the db deployment source \
                          (sutra.deployment.source=db)"
            })),
        )
            .into_response();
    };
    match controller.deploy(body.to_vec()).await {
        Ok(out) => {
            let mut response = serde_json::json!({
                "deploymentId": out.deployment_id,
                "slot": out.slot,
                "revision": out.revision,
                "phase": "Active",
            });
            attach_deploy_warnings(&mut response, &out.warnings);
            attach_deploy_diagnostics(&mut response, &out.diagnostics);
            (StatusCode::OK, Json(response)).into_response()
        }
        Err(e) => deploy_refusal_response(e),
    }
}

/// A clean deploy's body is unchanged: `warnings` appears only when there is one to report.
fn attach_deploy_warnings(
    response: &mut serde_json::Value,
    warnings: &[crate::deployment_facts::DeployWarning],
) {
    if !warnings.is_empty() {
        response["warnings"] = warnings
            .iter()
            .map(crate::deployment_facts::DeployWarning::to_json)
            .collect();
    }
}

/// The deploy's non-refusing findings (audit destinations), as `diagnostics`, only when there is
/// one to report.
fn attach_deploy_diagnostics(
    response: &mut serde_json::Value,
    diagnostics: &[crate::deploy::DeployDiagnostic],
) {
    if !diagnostics.is_empty() {
        response["diagnostics"] = diagnostics
            .iter()
            .map(crate::deploy::DeployDiagnostic::to_json)
            .collect();
    }
}

/// A refused deploy: `409` when another deployment holds the endpoint (the archive is fine, the
/// target's state is the obstacle), `400` for everything wrong with the archive itself. A `500`
/// is not a refusal: the row is stored, and only this replica's flip failed.
fn deploy_refusal_response(error: String) -> axum::response::Response {
    let collision = format!("[{}]", sutra_channels::codes::DEPLOY_ENDPOINT_COLLISION);
    let flip_failed = format!("[{}]", sutra_channels::codes::DEPLOY_ACTIVATE_FLIP_FAILED);
    if error.starts_with(&flip_failed) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "code": sutra_channels::codes::DEPLOY_ACTIVATE_FLIP_FAILED,
                "error": error,
            })),
        )
            .into_response();
    }
    if error.starts_with(&collision) {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "code": sutra_channels::codes::DEPLOY_ENDPOINT_COLLISION,
                "error": error,
            })),
        )
            .into_response();
    }
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "error": error })),
    )
        .into_response()
}

/// `POST /admin/deployments/check` body — judge an archive against the ACTIVE set, changing
/// nothing. A verdict is always `200`; only an archive that does not verify is a `400`.
pub(crate) async fn deployment_check_response(
    state: &AppState,
    slot: Option<&str>,
    body: &[u8],
) -> axum::response::Response {
    let judged = sutra_loader::read_archive(body)
        .map_err(|e| format!("{e}"))
        .and_then(|archive| {
            crate::deploy::refuse_unrecognised_dedup_keys(&archive.deployment)?;
            crate::deploy::refuse_send_faults(&archive.deployment)?;
            crate::deployment_facts::DeploymentFacts::of_loaded(
                &archive.deployment,
                crate::deployment_facts::ConnectionView::Resolved,
            )
        });
    let candidate = match judged {
        Ok(facts) => match slot.filter(|s| !s.is_empty()) {
            Some(slot) => facts.in_slot(slot),
            None => facts,
        },
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            )
                .into_response();
        }
    };
    // Judging against nothing would answer `ok: true` for a set this engine cannot read. The guard
    // stays inside this block: nothing below may hold it across an await.
    let read = {
        let guard = state.deploy_status.read();
        guard.ok().map(|status| {
            let others: Vec<crate::deployment_facts::DeploymentFacts> = status
                .facts
                .iter()
                .filter(|f| f.slot != candidate.slot)
                .cloned()
                .collect();
            // What draining versions keep, with the instance counts the last sweep read.
            let holds: Vec<crate::deployment_facts::DrainingHold> = status
                .holds
                .iter()
                .cloned()
                .map(|mut hold| {
                    hold.instances = status
                        .draining_instances
                        .get(&hold.facts.deployment_id)
                        .copied();
                    hold
                })
                .collect();
            // The older versions of its owner, active and draining: what an upgrade warns about.
            let older_facts: Vec<crate::deployment_facts::DeploymentFacts> = others
                .iter()
                .chain(status.draining_facts.iter())
                .filter(|f| f.owner == candidate.owner)
                .cloned()
                .collect();
            (others, holds, older_facts)
        })
    };
    let Some((others, holds, older_facts)) = read else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({ "error": "deployment status is unavailable" })),
        )
            .into_response();
    };
    let mut verdict =
        crate::deployment_facts::evaluate_candidate_with_holds(&candidate, &others, &holds);
    let older: Vec<&crate::deployment_facts::DeploymentFacts> = older_facts.iter().collect();
    for finding in crate::deploy::UpgradeFinding::of(&candidate, &older) {
        verdict
            .warnings
            .push(finding.counted(state.pool.as_ref()).await);
    }
    // With no deploy controller this engine serves a folder.
    if state.deploy.is_none() {
        verdict.warn_for_folder_target(&candidate);
    }
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "deploymentId": candidate.deployment_id,
            "slot": candidate.slot,
            "ok": verdict.is_ok(),
            "collisions": verdict.collisions.iter().map(|c| serde_json::json!({
                "code": sutra_channels::codes::DEPLOY_ENDPOINT_COLLISION,
                "transport": c.transport,
                "endpoint": c.identity,
                "holder": c.holder_label,
                "holderChannel": c.holder_channel,
                "claimant": c.claimant_label,
                "claimantChannel": c.claimant_channel,
                "message": c.describe(),
            })).chain(verdict.retained_collisions.iter().map(|c| serde_json::json!({
                "code": sutra_channels::codes::DEPLOY_ENDPOINT_COLLISION,
                "transport": c.transport,
                "endpoint": c.identity,
                "holder": c.holder_label,
                "holderDraining": true,
                "holderInstances": c.instances,
                "claimant": candidate.label,
                "message": c.describe(),
            }))).collect::<Vec<_>>(),
            "warnings": verdict.warnings.iter()
                .map(crate::deployment_facts::DeployWarning::to_json)
                .collect::<Vec<_>>(),
        })),
    )
        .into_response()
}

/// `POST /admin/deployments?mode=async` body (db source) — the async long-running deploy: validate +
/// store ACTIVE synchronously (fail-closed), then defer the activation flip and return `202 Accepted`
/// with `{deploymentId, Pending}`. The caller reaches `Active` by polling `GET /sutra/deployments/{id}`
/// or by awaiting the completion CloudEvent. Suits large archives whose flip can outlast a k8s
/// ingress read-timeout; validation failures still fail the POST synchronously (`400`).
pub(crate) async fn deploy_async_response(
    state: &AppState,
    sinks: Vec<String>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    let Some(controller) = &state.deploy else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "error": "deploy API unavailable — the engine is not on the db deployment source \
                          (sutra.deployment.source=db)"
            })),
        )
            .into_response();
    };
    match controller.deploy_async(body.to_vec(), sinks).await {
        Ok(acc) => {
            let mut response = serde_json::json!({
                "deploymentId": acc.deployment_id,
                "slot": acc.slot,
                "revision": acc.revision,
                "phase": "Pending",
                "statusUrl": format!("/sutra/deployments/{}", acc.deployment_id),
            });
            attach_deploy_warnings(&mut response, &acc.warnings);
            attach_deploy_diagnostics(&mut response, &acc.diagnostics);
            (StatusCode::ACCEPTED, Json(response)).into_response()
        }
        Err(e) => deploy_refusal_response(e),
    }
}

/// `DELETE /admin/deployments/{slot}` body — retire the slot's active archive + re-flip (db source).
pub(crate) async fn undeploy_response(state: &AppState, slot: &str) -> axum::response::Response {
    let Some(controller) = &state.deploy else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "error": "deploy API unavailable — the engine is not on the db deployment source"
            })),
        )
            .into_response();
    };
    match controller.undeploy(slot).await {
        Ok(true) => (
            StatusCode::OK,
            Json(serde_json::json!({ "slot": slot, "phase": "Draining" })),
        )
            .into_response(),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("no active deployment for slot '{slot}'") })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e })),
        )
            .into_response(),
    }
}

/// The per-deployment OpenAPI 3.1 surface, generated from the archive manifest and
/// served live. YAML by default (the OpenAPI convention); `Accept: application/json` or
/// `?format=json` returns JSON. 404 when `id` is not a live (active or draining) deployment.
/// Because the spec is projected from the SAME parsed plan that drives routing, it never drifts
/// from the live surface — there is no committed file to gate, only the generator's golden test.
async fn deployment_openapi(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> axum::response::Response {
    let spec = state
        .api_specs
        .read()
        .ok()
        .and_then(|m| m.get(&id).cloned());
    let Some(spec) = spec else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "error": format!("no live deployment '{id}'"),
                "deploymentId": id,
            })),
        )
            .into_response();
    };
    let want_json = match params.get("format").map(String::as_str) {
        Some("json") => true,
        Some("yaml") => false,
        _ => headers
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .map(|a| a.contains("application/json") && !a.contains("yaml"))
            .unwrap_or(false),
    };
    if want_json {
        (
            [(header::CONTENT_TYPE, "application/json")],
            sutra_openapi::render_json(&spec),
        )
            .into_response()
    } else {
        (
            [(header::CONTENT_TYPE, "application/yaml")],
            sutra_openapi::render_yaml(&spec),
        )
            .into_response()
    }
}

/// The canonical **platform / system API** route table — `(METHOD, path)`. The router in
/// [`serve`] is built to mirror this, and the committed OpenAPI spec (`openapi/platform.yaml`) is
/// drift-gated against it by `tests::openapi_platform_spec_matches_the_route_table`:
/// adding or removing a platform route means updating THIS table + the router + the spec, or the
/// build fails. (The per-deployment channel routes are generated per archive, not listed here.)
pub const PLATFORM_ROUTES: &[(&str, &str)] = &[
    ("GET", "/sutra/health/live"),
    ("GET", "/sutra/health/ready"),
    ("GET", "/sutra/deployments"),
    ("GET", "/sutra/deployments/{id}"),
    ("GET", "/sutra/deployments/{id}/openapi"),
    // Admin-gated once admin auth is on (`crate::admin::gate_instance_routes`).
    ("GET", "/sutra/instances"),
    ("GET", "/sutra/instances/{id}"),
    ("POST", "/sutra/instances/{id}/cancel"),
    // The worker-facing external-task PULL surface: long-poll fetch-and-lock, then complete or
    // fail the locked task. Operate-posture (not admin) — these are the routes polyglot workers
    // drive, and a completion re-enters the engine through the ordinary inbound path, so it is
    // an ordinary delivery rather than a privileged back door. Handlers in
    // [`crate::external_task`].
    ("POST", "/sutra/external-tasks/fetch-and-lock"),
    ("POST", "/sutra/external-tasks/{id}/complete"),
    ("POST", "/sutra/external-tasks/{id}/failure"),
    // The OIDC-gated administrative surface (bearer-JWT: issuer + audience + JWKS + admin
    // scope). The read/control operations are the gated twins of the `/sutra/*` operate routes; the
    // handlers + the `AdminGate` layer live in [`crate::admin`].
    ("GET", "/admin/deployments"),
    ("POST", "/admin/deployments"),
    ("POST", "/admin/deployments/check"),
    ("GET", "/admin/deployments/{id}"),
    // What a deployment still has to do, and its gated twin of the platform's instance routes.
    ("GET", "/admin/deployments/{id}/open-work"),
    ("GET", "/sutra/deployments/{id}/open-work"),
    ("DELETE", "/admin/deployments/{id}"),
    ("GET", "/admin/instances"),
    ("GET", "/admin/instances/{id}"),
    ("GET", "/admin/instances/by-alias/{key}/{value}"),
    // The execution HISTORY of one instance: its `audit_event` journal, seq-ordered and
    // cursor-paged. Admin-only — an audit row carries the captured business payload, the same
    // posture a dead letter's bytes get. It is read from the SQL audit store's own database
    // (`sutra.audit.sql.url`); without one the route answers 409.
    ("GET", "/admin/instances/{id}/history"),
    ("POST", "/admin/instances/{id}/cancel"),
    // Instance MIGRATION: re-pin one live instance onto another ACTIVE deployment, rewriting every
    // node id its durable state names. Admin-only and validated fail-closed — the endpoint returns
    // the full machine-readable report whether it migrated, dry-ran or refused.
    ("POST", "/admin/instances/{id}/migrate"),
    // The BATCH form (F2): the same operation over a filtered population, one claim and one
    // transaction PER INSTANCE, with a per-instance outcome in the report. A static segment beside
    // `/admin/instances/{id}`, which the router resolves to this route because static wins over
    // dynamic — and `migrate` is not a UUID, so the parameterised route could never have served it.
    ("POST", "/admin/instances/migrate"),
    // The GDPR erasure/disclosure surface: resolve a data subject's instances via the blind
    // index, then hard-delete their state + null captured audit payloads (`dryRun` = disclose only).
    ("POST", "/admin/subjects/erase"),
    // Remove the values of the records written while redaction was off ([`crate::audit_clear`]).
    ("POST", "/admin/audit/clear-records/erase"),
    // How far the audit spool has been shipped to each store.
    ("GET", "/admin/audit/position"),
    // The engines on the audit database, and the acts on their rows ([`crate::audit_engines`]).
    ("GET", "/admin/audit/engines"),
    ("POST", "/admin/audit/engines/adopt"),
    ("POST", "/admin/audit/engines/remove"),
    // The dead-letter (DLQ) surface: read what was consumed-and-dropped, and redrive it through
    // the normal intake path. Admin-only by construction — a dead letter holds the raw payload.
    ("GET", "/admin/dead-letters"),
    ("GET", "/admin/dead-letters/{id}"),
    ("POST", "/admin/dead-letters/{id}/replay"),
];

/// The redaction placeholder substituted for every `@sensitive` variable value in the
/// inspect projection (the value persists for resume but must never leave the box
/// through the operate surface). Sourced from the shared [`sutra_bpmn::REDACTED_PLACEHOLDER`]
/// so the inspect projection and the audit payload capture mask identically.
const REDACTED_PLACEHOLDER: &str = sutra_bpmn::REDACTED_PLACEHOLDER;

/// List parked/running instances as lightweight summaries. Optional `?deployment=`
/// (one `dep-<hex>`) and `?status=` (e.g. `SUSPENDED`) narrow the scan; without
/// `?deployment=` every live deployment is walked (the outbox/timer-poller pattern). A
/// persistence-less engine reports an empty set.
///
/// FINISHED instances — the rows terminal retention now keeps — are excluded by default and
/// included with `?includeTerminal=true`. The default is exclusion because this list has no
/// paging: a busy deployment holds a whole retention window of completed instances, and "what is
/// still in flight" is the question the unqualified list has always answered. Asking for a
/// terminal `?status=` (`COMPLETED` / `TERMINATED`) implies the flag, so the obvious query does
/// the obvious thing instead of silently returning nothing.
async fn instances_list(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    instances_list_response(&state, &params).await
}

/// List parked/running instance summaries — shared by `/sutra/instances` and the OIDC-gated
/// `/admin/instances`. See [`instances_list`] for the filter semantics.
pub(crate) async fn instances_list_response(
    state: &AppState,
    params: &HashMap<String, String>,
) -> axum::response::Response {
    let Some(pool) = state.pool.clone() else {
        return Json(serde_json::json!({ "instances": [] })).into_response();
    };
    let store = PgInstanceStore::new(pool);
    let status = params.get("status").filter(|s| !s.is_empty()).cloned();
    let asked_for_terminal_status = status
        .as_deref()
        .is_some_and(|s| s == STATUS_COMPLETED || s == STATUS_TERMINATED);
    // `?alias=<name>:<value>`: split at the FIRST colon, since a value may hold more of them.
    let alias = match params.get("alias") {
        None => None,
        Some(raw) => match raw.split_once(':') {
            Some((name, value)) if !name.is_empty() && !value.is_empty() => {
                Some((name.to_string(), value.to_string()))
            }
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": "alias must have the form <name>:<value>"
                    })),
                )
                    .into_response();
            }
        },
    };
    let filter = InstanceFilter {
        include_terminal: asked_for_terminal_status
            || params
                .get("includeTerminal")
                .is_some_and(|v| matches!(v.trim(), "true" | "1" | "yes")),
        status,
        alias,
    };
    // An explicit ?deployment= wins; otherwise scan the live deployment set.
    let deployments: Vec<PersistDeploymentId> = match params.get("deployment") {
        Some(dep) => match PersistDeploymentId::new(dep.clone()) {
            Ok(d) => vec![d],
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
                    .into_response();
            }
        },
        None => state
            .deployments
            .snapshot()
            .iter()
            .filter_map(|d| PersistDeploymentId::new(d.value()).ok())
            .collect(),
    };
    let mut instances = Vec::new();
    for dep in &deployments {
        match store.list(dep, &filter).await {
            Ok(rows) => instances.extend(rows.iter().map(summary_json)),
            Err(e) => {
                warn!(error = %e, "instance list failed");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
                    .into_response();
            }
        }
    }
    Json(serde_json::json!({ "instances": instances })).into_response()
}

/// Inspect one instance by id: completed / waiting nodes, `deploymentId`, and its
/// variables with `@sensitive` values redacted (see [`inspect_projection`]). The id alone is
/// the row's UUID; the owning deployment is found by walking the live set (instances are
/// keyed by `(deployment_id, instance_id)`). 404 when no live deployment owns the id.
async fn open_work(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    open_work_response(&state, &id, &params).await
}

/// The instances listed when `limit` is not given, and the most one answer lists.
const OPEN_WORK_PAGE: u32 = 100;
const OPEN_WORK_PAGE_MAX: u32 = 1000;

/// The page an open-work call asks for.
fn open_work_page(params: &HashMap<String, String>) -> Result<OpenWorkPage, String> {
    let limit = match params.get("limit") {
        None => OPEN_WORK_PAGE,
        Some(raw) => raw
            .parse::<u32>()
            .ok()
            .filter(|limit| *limit >= 1)
            .ok_or_else(|| format!("'limit' is a number from 1, not '{raw}'"))?
            .min(OPEN_WORK_PAGE_MAX),
    };
    let after = match params.get("after") {
        None => None,
        Some(raw) => {
            Some(Uuid::parse_str(raw).map_err(|_| format!("'after' is an instance id: '{raw}'"))?)
        }
    };
    Ok(OpenWorkPage { limit, after })
}

/// What a deployment still has to do, shared by `/sutra/deployments/{id}/open-work` and its
/// `/admin` twin. Every figure is of the one deployment; `messagesInProgress` is what this replica
/// has taken in on the channels the deployment declares.
pub(crate) async fn open_work_response(
    state: &AppState,
    id: &str,
    params: &HashMap<String, String>,
) -> (StatusCode, Json<serde_json::Value>) {
    let refused = |status, error: String| (status, Json(serde_json::json!({ "error": error })));
    let channels = state
        .node_indexes
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(id)
        .map(|index| index.intake().to_vec());
    let (Some(channels), Ok(deployment)) = (channels, PersistDeploymentId::new(id)) else {
        return refused(
            StatusCode::NOT_FOUND,
            format!("no deployment '{id}' is served"),
        );
    };
    let Some(pool) = state.pool.clone() else {
        return refused(
            StatusCode::SERVICE_UNAVAILABLE,
            "this engine has no database".to_string(),
        );
    };
    let page = match open_work_page(params) {
        Ok(page) => page,
        Err(message) => return refused(StatusCode::BAD_REQUEST, message),
    };
    // The lanes first and the database second: work goes from a lane into the database, so the
    // other order could miss a message that commits in between.
    let in_progress = state
        .engine
        .as_ref()
        .map_or(0, |engine| engine.intake().on_channels(&channels));
    let work = match PgOpenWorkStore::new(pool)
        .read(&deployment, Some(page))
        .await
    {
        Ok(work) => work,
        Err(e) => {
            warn!(deployment = id, error = %e, "open work could not be read");
            return refused(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the open work could not be read".to_string(),
            );
        }
    };
    let instant = |at: Option<time::OffsetDateTime>| {
        at.and_then(|at| {
            at.format(&time::format_description::well_known::Rfc3339)
                .ok()
        })
    };
    let items: Vec<serde_json::Value> = work
        .items
        .iter()
        .map(|item| {
            serde_json::json!({
                "instanceId": item.instance_id.to_string(),
                "processId": item.process_id,
                "state": match item.state {
                    OpenWorkState::Working => "working",
                    OpenWorkState::Waiting => "waiting",
                    OpenWorkState::Failed => "failed",
                },
                "waits": item.waits,
                "nextTimerAt": instant(item.next_timer_at),
                "coverageCycle": item.coverage_cycle,
            })
        })
        .collect();
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "deploymentId": id,
            "replica": state.replica_id(),
            "instances": {
                "open": work.open,
                "working": work.working,
                "waiting": work.waiting,
                "failed": work.failed,
                "nextTimerAt": instant(work.next_timer_at),
            },
            "deliveries": { "pending": work.pending, "poisoned": work.poisoned },
            "externalTasks": work.external_tasks,
            "callChains": work.call_chains,
            "messagesInProgress": in_progress,
            "items": items,
            "next": work.next.map(|id| id.to_string()),
        })),
    )
}

async fn instance_by_id(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    instance_inspect_response(&state, &id).await
}

/// How often a search by instance id is made while the live set changes under it, before the
/// answer is "not found".
const LIVE_SET_READS: u32 = 3;

/// The live deployment set, as persistence names it.
fn live_pins(state: &AppState) -> Vec<PersistDeploymentId> {
    state
        .deployments
        .snapshot()
        .iter()
        .filter_map(|d| PersistDeploymentId::new(d.value()).ok())
        .collect()
}

/// Makes `search` over the live deployment set. An instance can be moved into a deployment that
/// joins the set after it was read, so a search that finds nothing is made again while the set has
/// changed since.
async fn search_live_set<T, F, Fut>(
    state: &AppState,
    search: F,
) -> sutra_persistence::Result<Option<T>>
where
    F: Fn(Vec<PersistDeploymentId>) -> Fut,
    Fut: std::future::Future<Output = sutra_persistence::Result<Option<T>>>,
{
    let mut asked = live_pins(state);
    let mut reads = 1;
    loop {
        if let Some(found) = search(asked.clone()).await? {
            return Ok(Some(found));
        }
        let now = live_pins(state);
        if reads == LIVE_SET_READS || now == asked {
            return Ok(None);
        }
        asked = now;
        reads += 1;
    }
}

/// A finished instance in a deployment that is no longer live: its row is kept for the retention
/// after the deployment retired. The store says in one statement which deployment holds it. No
/// placement lock is needed to ask: a finished instance is never moved.
async fn find_retired_instance(
    pool: &PgPool,
    instance_id: Uuid,
) -> sutra_persistence::Result<Option<(PersistDeploymentId, InstanceState)>> {
    let holder = PgInstanceStore::new(pool.clone())
        .finished_deployment_of(instance_id)
        .await?;
    match holder {
        Some(deployment) => find_instance_in(pool, &[deployment], instance_id).await,
        None => Ok(None),
    }
}

/// Inspect one instance by id — shared by `/sutra/instances/{id}` and the OIDC-gated
/// `/admin/instances/{id}`. Searches the live deployment set for the owner, also while the
/// instance is being moved between two of them, and then asks for a finished instance of a
/// retired deployment; `@sensitive` values are redacted by
/// [`inspect_projection`].
pub(crate) async fn instance_inspect_response(
    state: &AppState,
    id: &str,
) -> axum::response::Response {
    let Some(instance_id) = parse_uuid(id) else {
        return bad_uuid(id).into_response();
    };
    let Some(pool) = state.pool.clone() else {
        return instance_not_found(id).into_response();
    };
    let pool = &pool;
    let mut found = search_live_set(state, |deployments| async move {
        find_instance_in(pool, &deployments, instance_id).await
    })
    .await;
    if matches!(found, Ok(None)) {
        found = find_retired_instance(pool, instance_id).await;
    }
    let row = match found {
        Ok(Some((_, row))) => row,
        Ok(None) => return instance_not_found(id).into_response(),
        Err(e) => {
            warn!(instance_id = %id, error = %e, "instance load failed");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "instanceId": id, "error": e.to_string() })),
            )
                .into_response();
        }
    };
    // Decrypt with the engine's key provider (an instance with an encrypted `sensitive` variable
    // carries a keyId); the projection then redacts the sensitive values exactly as for a
    // plaintext row.
    match crate::bridge::decode_persisted_snapshot(
        state.key_provider.as_deref(),
        &row.serialised,
        &instance_id.to_string(),
    ) {
        Ok(snapshot) => (
            StatusCode::OK,
            Json(inspect_projection(instance_id, &snapshot)),
        )
            .into_response(),
        Err(e) => {
            warn!(instance_id = %id, error = %e.message, "instance snapshot decode failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "instanceId": id, "error": "snapshot decode failed"
                })),
            )
                .into_response()
        }
    }
}

/// Terminate a parked instance. Finds the owning deployment and ends the instance there in one
/// transaction: its wait points are resolved (so no timer / relay tries to resume a cancelled
/// instance), its live aliases retired (so the unique-live index is freed), its place under a
/// channel's concurrency cap freed, and the row RETAINED re-stamped `TERMINATED` — the terminal
/// cleanup a wait→end step performs, minus outbox emissions. 404 when no live deployment owns the
/// id; 409 when it has already finished.
async fn instance_cancel(
    State(state): State<AppState>,
    Extension(actor): Extension<AdminActor>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    instance_cancel_response(&state, &id, &actor, "platform").await
}

/// Cancel/terminate one instance — shared by `/sutra/instances/{id}/cancel` and the OIDC-gated
/// `/admin/instances/{id}/cancel`. The writes are [`cancel_instance_gated_in`]'s: one transaction, all
/// of it or nothing, so a failed call leaves the instance as it was and can be repeated, and a
/// step that commits at the same moment is never overwritten. The cancel follows an instance that
/// is being moved between deployments. 404 when no live deployment owns it.
///
/// * **The row is retained**, on the same `sutra.instance.retention` window a completed instance
///   gets — an operator who cancels an instance is exactly the operator who later needs to see
///   that it was cancelled. `PT0S` deletes it, so the two terminal paths (this and
///   `commit_complete`) never disagree about whether history exists.
/// * **An already-finished instance is a `409`, not a re-cancel.** Re-stamping it would overwrite a
///   COMPLETED verdict with TERMINATED — rewriting history through an endpoint whose job is to end
///   things, not to relabel them. A FAILED instance is deliberately still cancellable: cancel is its
///   documented release valve.
/// * **The cancel of an audited instance is recorded** ([`CancelAudit`]): who asked (`by`, on the
///   route `route`), what the instance was and whether it is kept. The event is durable before the
///   cancel commits, so while the audit spool cannot write, the answer is `503` with the spool's
///   code and nothing is cancelled.
pub(crate) async fn instance_cancel_response(
    state: &AppState,
    id: &str,
    by: &AdminActor,
    route: &'static str,
) -> axum::response::Response {
    let Some(instance_id) = parse_uuid(id) else {
        return bad_uuid(id).into_response();
    };
    let Some(pool) = state.pool.clone() else {
        return instance_not_found(id).into_response();
    };
    let retain = !state.instance_retention.is_zero();
    let pool = &pool;
    let audit = CancelAudit::new(
        state.audit_spool.as_ref(),
        state.audit_resolver.as_ref(),
        state.hand_over.as_ref(),
        &state.audit_routes,
        state.step_database.as_deref(),
        Some(by.0.clone()),
        route,
    );
    let gate = &audit;
    let cancelled = search_live_set(state, |deployments| async move {
        let (owner, outcome) =
            cancel_instance_gated_in(pool, &deployments, instance_id, retain, gate).await?;
        Ok(owner.map(|deployment| (deployment, outcome)))
    })
    .await;
    let refused = audit.settle(
        cancelled
            .as_ref()
            .map(|found| matches!(found, Some((_, InstanceCancelOutcome::Cancelled { .. })))),
    );
    // The gate's refusal comes first: a sick spool is not reported as anything else.
    if let Some(refusal) = refused {
        warn!(instance_id = %id, code = %refusal.code, "instance cancel refused: {}", refusal.message);
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "instanceId": id, "code": refusal.code, "error": refusal.message
            })),
        )
            .into_response();
    }
    match cancelled {
        Ok(Some((pdep, InstanceCancelOutcome::AlreadyFinished { status }))) => (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "instanceId": id,
                "deploymentId": pdep.as_str(),
                "status": status,
                "error": format!(
                    "instance {id} already reached {status}; it is retained as history \
                     until its retention window expires, and there is nothing left to cancel"
                ),
            })),
        )
            .into_response(),
        Ok(Some((pdep, InstanceCancelOutcome::Cancelled { retained }))) => {
            info!(
                instance_id = %id,
                deployment = pdep.as_str(),
                retained,
                "instance cancelled (waits resolved, aliases retired, row retained as \
                 TERMINATED or deleted)"
            );
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "instanceId": id,
                    "deploymentId": pdep.as_str(),
                    // The reported outcome is unchanged (`CANCELLED` is what every caller keys
                    // on); the PERSISTED status is `TERMINATED`, which is what a later inspect
                    // reports, so both are named rather than leaving a caller to guess how the
                    // two relate.
                    "status": "CANCELLED",
                    "persistedStatus": if retained {
                        serde_json::Value::String(STATUS_TERMINATED.to_owned())
                    } else {
                        serde_json::Value::Null
                    },
                    "retained": retained,
                })),
            )
                .into_response()
        }
        Ok(Some((_, InstanceCancelOutcome::NotFound)) | None) => {
            instance_not_found(id).into_response()
        }
        Err(sutra_persistence::PersistenceError::InvalidArgument(e)) => {
            warn!(instance_id = %id, error = %e, "instance snapshot decode failed during cancel");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "instanceId": id, "error": "snapshot decode failed"
                })),
            )
                .into_response()
        }
        Err(e) => cancel_error(id, "instance cancel", &e).into_response(),
    }
}

/// Resolve one live instance by an alias/business key — the `/admin/instances/by-alias/{key}/{value}`
/// backing. Searches the live deployment set with [`find_alias_in`], then
/// returns the same inspect projection as [`instance_inspect_response`]. A persistence-less engine or
/// an unmatched key → 404.
pub(crate) async fn instance_by_alias_response(
    state: &AppState,
    alias_name: &str,
    alias_value: &str,
) -> axum::response::Response {
    let Some(pool) = state.pool.clone() else {
        return alias_not_found(alias_name, alias_value).into_response();
    };
    match find_alias_in(&pool, &live_pins(state), alias_name, alias_value).await {
        Ok(Some((_, instance_id))) => {
            instance_inspect_response(state, &instance_id.to_string()).await
        }
        Ok(None) => alias_not_found(alias_name, alias_value).into_response(),
        Err(e) => {
            warn!(alias = %alias_name, error = %e, "alias findLive failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

// ---- instance migration (P1-8 single instance; F2 batch / cross-process / resume) -----------
//
// The validation logic + the compatibility matrix live in [`crate::migrate`] as pure functions
// over data; everything below is the HTTP + persistence shell around them. That split is what
// makes the matrix unit-testable without a database, which is the only way a rule set this
// specific stays honest.
//
// v2 added three capabilities and moved NO logic into the shell. A request body parses ONCE into a
// [`crate::migrate::MigrationPlan`]; [`migrate_one`] applies that plan to exactly one instance and
// returns a verdict rather than a response; and both endpoints are thin wrappers over it. "Every
// instance validates, claims and commits INDEPENDENTLY" is therefore structural rather than
// promised: the batch is a loop over the single-instance operation, with the target resolved once.

/// The migrate operation's ownership identity — the engine's replica id with a `::migrate` suffix.
///
/// The suffix is load-bearing, not decoration. The instance claim CAS is deliberately RE-ENTRANT
/// for the same owner (one process advances instances on a single actor thread, so re-claiming
/// what you already hold is a heartbeat refresh, not contention). If migration claimed under the
/// bare replica id it would therefore SUCCEED against a resume that this very replica has in
/// flight — the one race the claim exists to prevent. Under a distinct owner the CAS fails, the
/// migration refuses with `SUTRA.ADMIN.MIGRATE.CLAIM_HELD`, and a resume that starts afterwards
/// bounces off the migration's claim in turn.
fn migrate_claim_owner(replica_id: &str) -> String {
    format!("{replica_id}::migrate")
}

/// Stamp one structured refusal into a report body: the code, and `valid`/`migrated` set false.
fn migrate_refusal_body(
    code: &'static str,
    detail: String,
    body: serde_json::Value,
) -> serde_json::Value {
    let mut body = body;
    if let Some(map) = body.as_object_mut() {
        map.insert("valid".to_owned(), serde_json::Value::Bool(false));
        map.insert("migrated".to_owned(), serde_json::Value::Bool(false));
        map.insert(
            "violations".to_owned(),
            serde_json::json!([{ "code": code, "sourceNodeId": null, "targetNodeId": null, "detail": detail }]),
        );
    }
    body
}

/// One structured migrate refusal: the code, the HTTP status, and the report so far.
fn migrate_refusal(
    status: StatusCode,
    code: &'static str,
    detail: String,
    body: serde_json::Value,
) -> axum::response::Response {
    (status, Json(migrate_refusal_body(code, detail, body))).into_response()
}

/// Wrap one instance's verdict as an [`InstanceAttempt`]. `resumed` is read back out of the report
/// so the flag has exactly one source of truth (the body the caller is handed).
fn migrate_attempt(
    instance_id: Uuid,
    outcome: crate::migrate::MigrationOutcome,
    report: serde_json::Value,
) -> crate::migrate::InstanceAttempt {
    crate::migrate::InstanceAttempt {
        instance_id: instance_id.to_string(),
        outcome,
        resumed: report
            .get("resumed")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
        report,
    }
}

/// Parse the half of a migrate body that is identical on both endpoints into a
/// [`crate::migrate::MigrationPlan`]. `Err` carries the operator-facing 400 message.
fn parse_migration_plan(body: &serde_json::Value) -> Result<crate::migrate::MigrationPlan, String> {
    let mut plan = crate::migrate::MigrationPlan {
        dry_run: body
            .get("dryRun")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
        resume: body
            .get("resume")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
        ..Default::default()
    };
    if let Some(raw) = body.get("nodeMapping").filter(|v| !v.is_null()) {
        let Some(map) = raw.as_object() else {
            return Err(
                "'nodeMapping' must be an object of {sourceNodeId: targetNodeId}".to_owned(),
            );
        };
        for (from, to) in map {
            let Some(to) = to.as_str() else {
                return Err(format!("nodeMapping['{from}'] must be a string node id"));
            };
            plan.mapping.insert(from.clone(), to.to_owned());
        }
    }
    if let Some(raw) = body.get("targetProcessId").filter(|v| !v.is_null()) {
        let Some(process_id) = raw.as_str().filter(|p| !p.trim().is_empty()) else {
            return Err("'targetProcessId' must be a non-empty string process id".to_owned());
        };
        plan.target_process_id = Some(process_id.trim().to_owned());
    }
    Ok(plan)
}

/// How long the journal carry waits for the SQL audit store to hold everything spooled.
const AUDIT_CARRY_SHIP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Append an audit event the engine writes outside any step commit (the migration's and the
/// erasure's own events) through the spool, like every other audit event, and wait for its sync:
/// nothing writes an audit store directly. The SQL store ships it from there.
pub(crate) async fn spool_engine_audit_event(
    spool: &sutra_channels::AuditSpoolSender,
    sink: &str,
    row: &sutra_persistence::stores::AuditEventRow,
) -> Result<(), String> {
    spool.append(sutra_channels::AuditEvent {
        sink: sink.to_owned(),
        deployment_id: row.deployment.as_str().to_owned(),
        tenant: String::new(),
        instance_id: row.instance_id.map(|id| id.to_string()).unwrap_or_default(),
        seq: u32::try_from(row.seq).unwrap_or(0),
        at: row
            .at
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_default(),
        event_type: row.event_type.clone(),
        node_id: row.node_id.clone(),
        diagnostic_code: row.diagnostic_code.clone(),
        diagnostic_json: row.diagnostic_json.clone(),
        payload_json: row.payload_json.clone(),
        correlation: Default::default(),
        attempt: None,
        ..Default::default()
    });
    spool
        .barrier()
        .await
        .map_err(|e| format!("the audit spool did not sync the event: {e}"))
}

/// Move a migrated instance's journal in the SQL audit store from `from` to `to`. Runs after the
/// instance move has committed, and only once no record of this instance waits for the SQL store
/// in the engine database (`hand_over`) and the store's shipper has shipped what the spool holds
/// of it, so no row of it is still on its way under `from`. A running step of another instance is
/// not waited for. `Ok(rows carried)`;
/// `Ok(0)` with no SQL audit store (there is no journal to carry). An `Err` leaves the instance
/// migrated and its journal where it was: the caller reports it, and the instance itself is not
/// touched again.
pub(crate) async fn carry_migrated_journal(
    audit: Option<(&PgPool, AuditOwner)>,
    spool: Option<&sutra_channels::AuditSpoolSender>,
    sql_shipped: Option<&sutra_channels::ShipperProgress>,
    hand_over: Option<&crate::audit_hand_over::HandOverLink>,
    from: &PersistDeploymentId,
    to: &PersistDeploymentId,
    instance: Uuid,
) -> Result<u64, String> {
    let Some((audit, owner)) = audit else {
        return Ok(0);
    };
    if let Some(hand_over) = hand_over {
        hand_over
            .settle_instances(&[instance], &["sql"], AUDIT_CARRY_SHIP_TIMEOUT)
            .await
            .map_err(|d| {
                format!(
                    "the instance migrated but its journal did not move: {}",
                    d.message
                )
            })?;
    }
    if let (Some(spool), Some(shipped)) = (spool, sql_shipped) {
        spool
            .barrier()
            .await
            .map_err(|e| format!("the audit spool did not sync before the journal carry: {e}"))?;
        shipped
            .settle_instances(
                &[instance.to_string()],
                spool.durable_through(),
                AUDIT_CARRY_SHIP_TIMEOUT,
            )
            .await
            .map_err(|d| {
                format!(
                    "the instance migrated but its journal did not move: {}",
                    d.message
                )
            })?;
    }
    let carried = sutra_persistence::step::carry_instance_journal(audit, owner, from, to, instance)
        .await
        .map_err(|e| format!("the instance migrated but its journal did not move: {e}"))?;
    if carried > 0 {
        info!(
            instance_id = %instance,
            from = from.as_str(),
            to = to.as_str(),
            rows = carried,
            "instance journal carried in the audit database"
        );
    }
    Ok(carried)
}

/// The answer's `auditEvent` when this engine has no audit store to record an act in.
const NO_AUDIT_STORE: &str = "no audit store";

/// Everything one migrate call resolves ONCE, then applies to each instance it touches.
struct MigrateContext<'a> {
    state: &'a AppState,
    pool: PgPool,
    /// The ACTIVE deployment being migrated onto (already checked).
    target: PersistDeploymentId,
    /// The target deployment's published node index.
    target_index: Arc<crate::migrate::DeploymentNodeIndex>,
    plan: &'a crate::migrate::MigrationPlan,
    /// Who asked, for the migration's audit event.
    by: &'a AdminActor,
}

/// Migrate exactly ONE instance and report what happened to it — the whole operation, for both
/// endpoints. Never returns an HTTP response and never propagates an error: the verdict IS the
/// return value, which is what lets a batch keep going past a refusal, a bounce or a fault.
///
/// ## Ordering, and why it is this order
///
/// 1. **Locate the instance's pin.** `source_hint` short-circuits the walk when the caller already
///    knows it (a batch names one source deployment by definition).
/// 2. **Claim it** (real runs only — a dry run mutates nothing, and a claim is a mutation).
///    Contention is retry-safe and reported as such: nothing is read, rewritten or committed.
/// 3. **Validate every locus**, collecting EVERY violation. An invalid migration releases the claim
///    and reports the whole report — fixing a mapping should take one round trip, not one per node.
/// 4. **Commit the move** in the single two-scope transaction
///    ([`sutra_persistence::step::commit_instance_migration`]), which re-asserts the claim under the
///    row lock before it writes anything. With `resume`, the failure-state clear and the park re-arm
///    ride THAT transaction, so migrate-then-resume is one commit and a crash cannot leave a
///    half-revived instance.
async fn migrate_one(
    ctx: &MigrateContext<'_>,
    instance_id: Uuid,
    source_hint: Option<PersistDeploymentId>,
) -> crate::migrate::InstanceAttempt {
    use crate::migrate::MigrationOutcome;
    use sutra_persistence::stores::{AuditEventRow, InstanceStore, PgOutboxStore};

    let id = instance_id.to_string();
    let plan = ctx.plan;
    let dry_run = plan.dry_run;
    let pool = ctx.pool.clone();
    let store = PgInstanceStore::new(pool.clone());
    let not_found = || {
        migrate_attempt(
            instance_id,
            MigrationOutcome::NotFound,
            serde_json::json!({ "instanceId": id, "found": false }),
        )
    };
    let fault = |detail: String| {
        migrate_attempt(
            instance_id,
            MigrationOutcome::Error,
            serde_json::json!({ "instanceId": id, "migrated": false, "error": detail }),
        )
    };

    // 1. The instance's own pin. A batch already knows it; the single endpoint walks the live set,
    //    the same way cancel and history do.
    let scopes: Vec<PersistDeploymentId> = match source_hint {
        Some(dep) => vec![dep],
        None => ctx
            .state
            .deployments
            .snapshot()
            .iter()
            .filter_map(|d| PersistDeploymentId::new(d.value()).ok())
            .collect(),
    };
    let mut owner = None;
    for dep in scopes {
        match store.load(&dep, instance_id).await {
            Ok(Some(row)) => {
                owner = Some((dep, row.serialised));
                break;
            }
            Ok(None) => continue,
            Err(e) => {
                warn!(instance_id = %id, error = %e, "instance load failed during migrate");
                return fault(e.to_string());
            }
        }
    }
    let Some((source, serialised)) = owner else {
        return not_found();
    };
    let skeleton = serde_json::json!({
        "instanceId": id,
        "fromDeploymentId": source.as_str(),
        "toDeploymentId": ctx.target.as_str(),
        "dryRun": dry_run,
    });
    if source == ctx.target {
        return migrate_attempt(
            instance_id,
            MigrationOutcome::Refused,
            migrate_refusal_body(
                crate::migrate::MIGRATE_TARGET_SAME_AS_SOURCE,
                format!(
                    "instance {id} is already pinned to {} — a migration must name a different \
                     target",
                    ctx.target.as_str()
                ),
                skeleton,
            ),
        );
    }
    // The SOURCE graph is needed to classify a continue-reply park (a TIMER row whose node carries
    // `<q:reply continue>`); without it the validator would apply the timer rule to a locus that
    // resumes through the relay path. Fail closed rather than validate the wrong rule.
    let source_index = ctx
        .state
        .node_indexes
        .read()
        .ok()
        .and_then(|m| m.get(source.as_str()).cloned());
    let Some(source_index) = source_index else {
        return migrate_attempt(
            instance_id,
            MigrationOutcome::Refused,
            migrate_refusal_body(
                crate::migrate::MIGRATE_SOURCE_UNRESOLVABLE,
                format!(
                    "the instance is pinned to '{}', whose graph is not registered on this engine \
                     — the migration cannot be validated against a source model it cannot see",
                    source.as_str()
                ),
                skeleton,
            ),
        );
    };

    // 2. Claim — real runs only. A dry run mutates NOTHING, and a claim is a mutation of the row.
    let claim_owner = migrate_claim_owner(&ctx.state.replica_id());
    if !dry_run {
        match store.claim(&source, instance_id, &claim_owner).await {
            Ok(true) => {}
            Ok(false) => {
                // The CAS cannot tell "held by another" from "no row"; re-read to say which.
                match store.load(&source, instance_id).await {
                    Ok(None) => return not_found(),
                    _ => {
                        return migrate_attempt(
                            instance_id,
                            MigrationOutcome::Bounced,
                            migrate_refusal_body(
                                crate::migrate::MIGRATE_CLAIM_HELD,
                                format!(
                                    "instance {id} is claimed by another owner (a resume in flight \
                                     on this or another replica) — nothing was read, rewritten or \
                                     committed; retry once the claim clears \
                                     (sutra.instance.claim-timeout bounds it)"
                                ),
                                skeleton,
                            ),
                        );
                    }
                }
            }
            Err(e) => {
                warn!(instance_id = %id, error = %e, "instance claim failed during migrate");
                return fault(e.to_string());
            }
        }
    }
    // From here on every early return on a real run must hand the claim back.
    let release = |pool: PgPool, source: PersistDeploymentId, owner: String| async move {
        if let Err(e) = PgInstanceStore::new(pool)
            .release(&source, instance_id, &owner)
            .await
        {
            warn!(error = %e, "migrate claim release failed (the sweeper will clear it)");
        }
    };

    // 3. Assemble the durable facts. `peek_loci` reads the node ids WITHOUT decrypting a single
    //    variable — a structural operation has no business needing the tenant key.
    let loci_keys = match sutra_persistence::snapshot::InstanceSnapshot::peek_loci(&serialised) {
        Ok(keys) => keys,
        Err(e) => {
            if !dry_run {
                release(pool.clone(), source.clone(), claim_owner.clone()).await;
            }
            warn!(instance_id = %id, error = %e, "snapshot loci peek failed during migrate");
            return fault("snapshot decode failed".to_owned());
        }
    };
    let waits = PgWaitStateStore::new(pool.clone());
    let wait_rows = match waits.list_for_instance(&source, instance_id).await {
        Ok(rows) => rows,
        Err(e) => {
            if !dry_run {
                release(pool.clone(), source.clone(), claim_owner.clone()).await;
            }
            warn!(instance_id = %id, error = %e, "wait-row read failed during migrate");
            return fault(e.to_string());
        }
    };
    let pending_outbox = PgOutboxStore::new(pool.clone())
        .count_pending_for_instance(&source, instance_id)
        .await
        .unwrap_or(0)
        .max(0) as u64;

    let facts = crate::migrate::InstanceFacts {
        process_id: loci_keys.process_id.clone(),
        status: loci_keys.status.clone(),
        waiting_nodes: loci_keys.waiting_nodes.clone(),
        completed_nodes: loci_keys.completed_nodes.clone(),
        start_node: loci_keys.start_node.clone(),
        retry_nodes: loci_keys.retry_nodes.clone(),
        // Not simply "the WAITING rows": a FAILED instance has none (its failure commit resolved
        // them all), and classifying its parks from the frontier alone would apply the message-wait
        // rule to a timer park. See [`crate::migrate::live_park_rows`].
        wait_rows: crate::migrate::live_park_rows(
            &loci_keys.status,
            &loci_keys.waiting_nodes,
            &wait_rows,
        ),
        pending_outbox,
    };
    // Cross-process migration validates against the TARGET process's graph — same matrix, different
    // index. A target that does not declare it at all is one decisive PROCESS_ABSENT refusal.
    let target_process_id = plan.target_process_for(&facts.process_id).to_owned();
    let report = crate::migrate::validate(
        &facts,
        source_index.process(&facts.process_id),
        ctx.target_index.process(&target_process_id),
        &ctx.target_index.process_ids(),
        plan,
    );

    let cross_process = plan.is_cross_process(&facts.process_id);
    let mut response = serde_json::json!({
        "instanceId": id,
        "fromDeploymentId": source.as_str(),
        "toDeploymentId": ctx.target.as_str(),
        "processId": facts.process_id,
        "fromProcessId": facts.process_id,
        "toProcessId": target_process_id,
        "crossProcess": cross_process,
        "status": facts.status,
        "dryRun": dry_run,
        "resumeRequested": plan.resume,
        "valid": report.valid(),
        "migrated": false,
        "resumed": false,
        "mappingSource": plan.mapping_source(),
        "mapping": report.effective_mapping.clone(),
        "loci": report.loci_json(),
        "violations": report.violations.iter().map(crate::migrate::Finding::to_json).collect::<Vec<_>>(),
        "warnings": report.warnings.iter().map(crate::migrate::Finding::to_json).collect::<Vec<_>>(),
    });

    if !report.valid() {
        if !dry_run {
            release(pool.clone(), source.clone(), claim_owner.clone()).await;
        }
        return migrate_attempt(instance_id, MigrationOutcome::Refused, response);
    }
    if dry_run {
        if let Some(map) = response.as_object_mut() {
            map.insert(
                "note".to_owned(),
                serde_json::Value::String(
                    "dry run — nothing was claimed, rewritten or committed. The instance was not \
                     locked while this report was produced, so it is advisory: a concurrent resume \
                     can move the frontier out from under it."
                        .to_owned(),
                ),
            );
        }
        return migrate_attempt(instance_id, MigrationOutcome::DryRunValid, response);
    }

    // 4. Commit. The migration's own audit row takes the next per-instance seq, and the snapshot's
    //    `sutra.auditSeq` is bumped past it so the instance's next event cannot collide with it.
    let migrate_seq = loci_keys.audit_seq.saturating_add(1);
    let repinned = sutra_persistence::snapshot::InstanceSnapshot::migrate_pinned(
        &serialised,
        ctx.target.as_str(),
        cross_process.then_some(target_process_id.as_str()),
        &report.effective_mapping,
        Some(migrate_seq),
    );
    let migrated_snapshot = match repinned {
        Ok(bytes) => bytes,
        Err(e) => {
            release(pool.clone(), source.clone(), claim_owner.clone()).await;
            return migrate_attempt(
                instance_id,
                MigrationOutcome::Refused,
                migrate_refusal_body(crate::migrate::MIGRATE_INSTANCE_TERMINAL, e, response),
            );
        }
    };
    // `resume` (validated above as FAILED-only) clears the failure state in the SAME bytes the move
    // writes, and hands the commit the mapped frontier so the parks the failure tore down are
    // re-armed in the same transaction. The instance therefore reappears as an ordinary parked
    // instance — resumed by the timer poller or by the next correlated inbound, through the
    // ordinary claim-guarded paths. There is no new resume entry point.
    let migrated_snapshot = if plan.resume {
        match sutra_persistence::snapshot::InstanceSnapshot::resume_from_failed(&migrated_snapshot)
        {
            Ok(bytes) => bytes,
            Err(e) => {
                release(pool.clone(), source.clone(), claim_owner.clone()).await;
                return migrate_attempt(
                    instance_id,
                    MigrationOutcome::Refused,
                    migrate_refusal_body(crate::migrate::MIGRATE_RESUME_NOT_FAILED, e, response),
                );
            }
        }
    } else {
        migrated_snapshot
    };
    let rearm_parks = plan.resume.then(|| {
        facts
            .waiting_nodes
            .iter()
            .map(|node| {
                report
                    .effective_mapping
                    .get(node)
                    .cloned()
                    .unwrap_or_else(|| node.clone())
            })
            .collect::<std::collections::BTreeSet<String>>()
    });
    let audit = AuditEventRow {
        deployment: ctx.target.clone(),
        instance_id: Some(instance_id),
        seq: i32::try_from(migrate_seq).unwrap_or(i32::MAX),
        at: time::OffsetDateTime::now_utc(),
        event_type: "SUTRA.INSTANCE_MIGRATED".to_owned(),
        node_id: None,
        diagnostic_code: None,
        // Metadata only — node ids, process ids and deployment ids, never a variable value.
        diagnostic_json: Some(
            serde_json::json!({
                "fromDeploymentId": source.as_str(),
                "toDeploymentId": ctx.target.as_str(),
                "fromProcessId": facts.process_id,
                "toProcessId": target_process_id,
                "processId": facts.process_id,
                "mapping": report.effective_mapping,
                "mappingSource": plan.mapping_source(),
                "resumed": plan.resume,
                "by": ctx.by.0,
            })
            .to_string(),
        ),
        payload_json: "{}".to_owned(),
        spool_ref: None,
        attempt: None,
        undecided: None,
        masked_json: None,
        redaction_off: false,
        point: None,
        point_key: None,
        fields_json: None,
        correlation_json: None,
        trace_id: None,
    };
    let migration = sutra_persistence::step::InstanceMigration {
        from: source.clone(),
        to: ctx.target.clone(),
        instance_id,
        snapshot: migrated_snapshot,
        node_mapping: report.effective_mapping.clone(),
        process_id: cross_process.then(|| target_process_id.clone()),
        rearm_parks,
        claim_owner: claim_owner.clone(),
    };
    match sutra_persistence::step::commit_instance_migration(&pool, &migration).await {
        Ok(mut outcome) => {
            // The journal is in the audit database: it moves after the instance has, always —
            // the history endpoint resolves scope from the row's owning deployment, so a trail
            // left behind would be silently unreachable.
            let own = own_audit(ctx.state).await;
            let carry = match &own {
                Ok(own) => {
                    carry_migrated_journal(
                        own.as_ref().map(|a| (&a.pool, a.owner)),
                        ctx.state.audit_spool.as_ref(),
                        ctx.state.audit_sql_shipped.as_ref(),
                        ctx.state.hand_over.as_ref(),
                        &source,
                        &ctx.target,
                        instance_id,
                    )
                    .await
                }
                Err(d) => Err(format!(
                    "the instance migrated but its journal did not move: {}",
                    d.message
                )),
            };
            outcome.audit_rows = carry.as_ref().copied().unwrap_or(0);
            // The event is written whatever became of the journal, after it, and says so when
            // the journal stayed behind.
            let mut event = audit;
            if carry.is_err() {
                event.diagnostic_json = event.diagnostic_json.map(|raw| {
                    let mut body: serde_json::Value =
                        serde_json::from_str(&raw).unwrap_or_default();
                    body["journalCarried"] = serde_json::Value::Bool(false);
                    body.to_string()
                });
            }
            let store = ctx
                .state
                .audit_routes
                .for_admin(ctx.target.as_str(), Some(&target_process_id));
            let sql = own.ok().flatten().map(|a| a.store);
            let recorded = record_admin_event(
                ctx.state.audit_spool.as_ref(),
                sql.as_ref(),
                store.as_deref(),
                &event,
            )
            .await;
            let audit_error = match (&carry, &recorded) {
                (Err(e), _) => Some(e.clone()),
                (Ok(_), Err(e)) => Some(format!(
                    "the instance migrated but the migration event was not recorded: {e}"
                )),
                (Ok(_), Ok(_)) => None,
            };
            if let Some(map) = response.as_object_mut() {
                if let Some(e) = audit_error {
                    map.insert("auditCarryError".to_owned(), serde_json::Value::String(e));
                }
                if recorded == Ok(false) {
                    map.insert("auditEvent".to_owned(), NO_AUDIT_STORE.into());
                }
            }
            info!(
                instance_id = %id,
                from = source.as_str(),
                to = ctx.target.as_str(),
                from_process = facts.process_id,
                to_process = target_process_id,
                wait_rows = outcome.wait_rows,
                alias_rows = outcome.alias_rows,
                subject_rows = outcome.subject_rows,
                audit_rows = outcome.audit_rows,
                rearmed = outcome.rearmed_rows,
                resumed = plan.resume,
                "instance MIGRATED (snapshot re-pinned + node ids rewritten + waits/aliases/\
                 subjects moved in one two-scope transaction; journal carried in the audit \
                 database)"
            );
            if let Some(map) = response.as_object_mut() {
                map.insert("migrated".to_owned(), serde_json::Value::Bool(true));
                map.insert(
                    "rewrites".to_owned(),
                    serde_json::json!({
                        "waitRows": outcome.wait_rows,
                        "aliasRows": outcome.alias_rows,
                        "subjectRows": outcome.subject_rows,
                        "auditRows": outcome.audit_rows,
                        "rearmedParks": outcome.rearmed_rows,
                        "outboxRows": 0,
                    }),
                );
                map.insert("auditSeq".to_owned(), serde_json::Value::from(migrate_seq));
                map.insert("resumed".to_owned(), serde_json::Value::Bool(plan.resume));
            }
            migrate_attempt(instance_id, MigrationOutcome::Migrated, response)
        }
        Err(sutra_persistence::PersistenceError::AliasCollision {
            alias_name,
            alias_value,
            ..
        }) => {
            release(pool.clone(), source.clone(), claim_owner.clone()).await;
            migrate_attempt(
                instance_id,
                MigrationOutcome::Bounced,
                migrate_refusal_body(
                    crate::migrate::MIGRATE_ALIAS_CONFLICT,
                    format!(
                        "<q:alias {alias_name}> = '{alias_value}' is already bound to a different \
                         live instance under {} — the whole migration was rolled back",
                        ctx.target.as_str()
                    ),
                    response,
                ),
            )
        }
        Err(e) => {
            release(pool.clone(), source.clone(), claim_owner.clone()).await;
            warn!(instance_id = %id, error = %e, "instance migration commit failed");
            migrate_attempt(
                instance_id,
                MigrationOutcome::Bounced,
                migrate_refusal_body(
                    crate::migrate::MIGRATE_COMMIT_FAILED,
                    format!(
                        "the migration validated but its transaction did not commit — nothing \
                         moved: {e}"
                    ),
                    response,
                ),
            )
        }
    }
}

/// Resolve the migration target ONCE: it must be an ACTIVE, registered deployment with a published
/// node index. `Err` is the refusal both endpoints answer with.
fn resolve_migration_target(
    state: &AppState,
    target: &PersistDeploymentId,
    skeleton: serde_json::Value,
) -> Result<Arc<crate::migrate::DeploymentNodeIndex>, Box<axum::response::Response>> {
    let active = state
        .deploy_status
        .read()
        .map(|s| s.active.iter().any(|(dep, _)| dep == target.as_str()))
        .unwrap_or(false);
    let index = state
        .node_indexes
        .read()
        .ok()
        .and_then(|m| m.get(target.as_str()).cloned());
    match index {
        Some(index) if active => Ok(index),
        // Boxed: an axum `Response` is a large `Err` variant to carry around by value.
        _ => Err(Box::new(migrate_refusal(
            StatusCode::UNPROCESSABLE_ENTITY,
            crate::migrate::MIGRATE_TARGET_NOT_ACTIVE,
            format!(
                "deployment '{}' is not an ACTIVE, registered deployment on this engine — a \
                 migration target must be serving intake (DRAINING deployments retire as soon as \
                 they are quiescent, so migrating onto one would strand the instance again)",
                target.as_str()
            ),
            skeleton,
        ))),
    }
}

/// `POST /admin/instances/{id}/migrate` — re-pin one live instance onto another ACTIVE
/// deployment, rewriting every node id its durable state names.
///
/// Body: `{ targetDeploymentId, targetProcessId?, nodeMapping?, dryRun?, resume? }`. The response
/// is ALWAYS the full validation report — on a dry run, on a refusal and on a success alike — so
/// the same document an operator inspects before migrating is the one they get back afterwards.
///
/// ## Terminal, FAILED, and `resume`
///
/// COMPLETED / TERMINATED are a validation error: they are retained history, and re-pinning history
/// would rewrite the record of where it ran. FAILED is ALLOWED and is the prime use case — repair
/// the model, migrate the dead instance onto it, then decide what to do. Migration on its own still
/// does NOT resume anything: `resume: true` is the explicit opt-in that clears the failure state and
/// re-arms the instance's parks inside the migration's own transaction, and it is a validation error
/// on any instance that is not FAILED (a suspended instance is not stuck — it resumes by
/// correlation or by its timers, with no operator action at all).
pub(crate) async fn instance_migrate_response(
    state: &AppState,
    id: &str,
    body: serde_json::Value,
    by: &AdminActor,
) -> axum::response::Response {
    let Some(instance_id) = parse_uuid(id) else {
        return bad_uuid(id).into_response();
    };
    let bad_request = |error: String| {
        (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "instanceId": id, "error": error })),
        )
            .into_response()
    };
    let Some(target_raw) = body.get("targetDeploymentId").and_then(|v| v.as_str()) else {
        return bad_request("'targetDeploymentId' (string) is required".to_owned());
    };
    let plan = match parse_migration_plan(&body) {
        Ok(plan) => plan,
        Err(e) => return bad_request(e),
    };
    let target = match PersistDeploymentId::new(target_raw.to_owned()) {
        Ok(dep) => dep,
        Err(e) => return bad_request(format!("invalid targetDeploymentId '{target_raw}': {e}")),
    };
    let Some(pool) = state.pool.clone() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "instanceId": id,
                "error": "instance migration requires persistence (no datasource configured)",
            })),
        )
            .into_response();
    };

    let skeleton = serde_json::json!({
        "instanceId": id,
        "toDeploymentId": target.as_str(),
        "dryRun": plan.dry_run,
    });
    let target_index = match resolve_migration_target(state, &target, skeleton) {
        Ok(index) => index,
        Err(refusal) => return *refusal,
    };

    let ctx = MigrateContext {
        state,
        pool,
        target,
        target_index,
        plan: &plan,
        by,
    };
    let attempt = migrate_one(&ctx, instance_id, None).await;
    let status = StatusCode::from_u16(attempt.outcome.http_status()).unwrap_or(StatusCode::OK);
    let mut body = attempt.report;
    if attempt.outcome.retry_safe() {
        if let Some(map) = body.as_object_mut() {
            map.insert("retrySafe".to_owned(), serde_json::Value::Bool(true));
        }
    }
    (status, Json(body)).into_response()
}

/// `POST /admin/instances/migrate` — migrate a FILTERED POPULATION off one deployment pin (F2).
///
/// Body: `{ targetDeploymentId, filter: { sourceDeploymentId, processId?, status?, includeTerminal?,
/// limit? }, targetProcessId?, nodeMapping?, dryRun?, resume? }`.
///
/// ## The partial-failure contract
///
/// Every selected instance is validated, claimed, moved and reported ON ITS OWN — its own claim,
/// its own transaction, its own entry in `instances[]`. Nothing about one instance can decide
/// another's fate, and a mid-batch crash therefore leaves every instance either FULLY migrated or
/// completely untouched: there is no batch-wide transaction that could be half-applied, because
/// there is no batch-wide transaction at all.
///
/// The response is `200` whenever the batch itself ran — including a batch in which every instance
/// refused. The HTTP status describes the CALL (accepted, executed, reported in full); the per
/// instance verdicts are data. Callers key on `totals` and on each entry's `outcome`.
///
/// ## Contention is reported, never retried
///
/// An instance whose ownership claim is held bounces (`outcome: BOUNCED`, retry-safe) and the batch
/// moves on. It is deliberately NOT retried inside the call: a hidden retry loop on an admin surface
/// makes the runtime unbounded and turns the report into a claim about a moment that has already
/// passed. The caller re-runs the same request — the selector is deterministic, and whatever moved
/// is no longer under the source pin, so a re-run converges.
///
/// ## Selection
///
/// `filter.sourceDeploymentId` is required: one migration names one source graph and one target
/// graph, and a node mapping that is right for one source is meaningless for another. Order is by
/// instance id (stable across runs — `updated_at` is not, and paging a moving list is how a caller
/// silently skips work), then `limit` is applied. Retained TERMINAL rows are excluded unless
/// `includeTerminal` asks for them, in which case they are reported as explicit `INSTANCE_TERMINAL`
/// refusals rather than silently omitted.
pub(crate) async fn instances_migrate_batch_response(
    state: &AppState,
    body: serde_json::Value,
    by: &AdminActor,
) -> axum::response::Response {
    use sutra_persistence::stores::{InstanceFilter, InstanceStore};

    let bad_request = |error: String| {
        (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": error })),
        )
            .into_response()
    };
    let Some(target_raw) = body.get("targetDeploymentId").and_then(|v| v.as_str()) else {
        return bad_request("'targetDeploymentId' (string) is required".to_owned());
    };
    let target = match PersistDeploymentId::new(target_raw.to_owned()) {
        Ok(dep) => dep,
        Err(e) => return bad_request(format!("invalid targetDeploymentId '{target_raw}': {e}")),
    };
    let plan = match parse_migration_plan(&body) {
        Ok(plan) => plan,
        Err(e) => return bad_request(e),
    };
    let filter = match parse_batch_filter(body.get("filter"), &plan) {
        Ok(filter) => filter,
        Err(e) => return bad_request(e),
    };
    let source = match PersistDeploymentId::new(filter.source_deployment_id.clone()) {
        Ok(dep) => dep,
        Err(e) => {
            return bad_request(format!(
                "invalid filter.sourceDeploymentId '{}': {e}",
                filter.source_deployment_id
            ))
        }
    };
    let Some(pool) = state.pool.clone() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "error": "instance migration requires persistence (no datasource configured)",
            })),
        )
            .into_response();
    };
    let skeleton = serde_json::json!({
        "toDeploymentId": target.as_str(),
        "filter": filter.to_json(),
        "dryRun": plan.dry_run,
    });
    if source == target {
        return migrate_refusal(
            StatusCode::UNPROCESSABLE_ENTITY,
            crate::migrate::MIGRATE_TARGET_SAME_AS_SOURCE,
            format!(
                "the filter's source and the target are both {} — a migration must name a \
                 different target",
                target.as_str()
            ),
            skeleton,
        );
    }
    let target_index = match resolve_migration_target(state, &target, skeleton) {
        Ok(index) => index,
        Err(refusal) => return *refusal,
    };

    // Selection. The status filter is a snapshot field rather than a column, so the store applies
    // it after decode; the process filter costs one read per candidate and is therefore only paid
    // when it was asked for.
    let store = PgInstanceStore::new(pool.clone());
    let listing = InstanceFilter {
        status: filter.status.clone(),
        include_terminal: filter.include_terminal,
        alias: None,
    };
    let mut summaries = match store.list(&source, &listing).await {
        Ok(rows) => rows,
        Err(e) => {
            warn!(error = %e, "batch migrate selection failed");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    summaries.sort_by_key(|row| row.instance_id);
    let mut selected: Vec<Uuid> = Vec::new();
    for summary in summaries {
        if selected.len() as i64 >= filter.limit {
            break;
        }
        if let Some(want) = &filter.process_id {
            // The process id lives INSIDE the snapshot, so narrowing by it costs a read.
            let matches = match store.load(&source, summary.instance_id).await {
                Ok(Some(row)) => {
                    sutra_persistence::snapshot::InstanceSnapshot::peek(&row.serialised)
                        .map(|keys| keys.process_id == *want)
                        .unwrap_or(false)
                }
                Ok(None) => false,
                Err(e) => {
                    warn!(error = %e, "batch migrate candidate read failed");
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(serde_json::json!({ "error": e.to_string() })),
                    )
                        .into_response();
                }
            };
            if !matches {
                continue;
            }
        }
        selected.push(summary.instance_id);
    }

    let ctx = MigrateContext {
        state,
        pool,
        target: target.clone(),
        target_index,
        plan: &plan,
        by,
    };
    // The loop IS the partial-failure contract: one instance per iteration, one verdict per
    // instance, and no way for one to end the run. Sequential on purpose — a batch that fanned out
    // would multiply its claim contention against the very resume paths it is racing.
    let mut attempts = Vec::with_capacity(selected.len());
    for instance_id in selected {
        attempts.push(migrate_one(&ctx, instance_id, Some(source.clone())).await);
    }
    let report = crate::migrate::batch_report(&filter, target.as_str(), &plan, &attempts);
    info!(
        from = source.as_str(),
        to = target.as_str(),
        selected = attempts.len(),
        dry_run = plan.dry_run,
        resume = plan.resume,
        "batch instance migration completed (per-instance claims + transactions)"
    );
    (StatusCode::OK, Json(report)).into_response()
}

/// Parse + check the batch selector. Every refusal here is decided from the REQUEST alone, so it is
/// a `400` that never depends on a database being reachable.
fn parse_batch_filter(
    raw: Option<&serde_json::Value>,
    plan: &crate::migrate::MigrationPlan,
) -> Result<crate::migrate::BatchFilter, String> {
    use sutra_persistence::snapshot::{STATUS_FAILED, STATUS_SUSPENDED};

    let Some(raw) = raw.filter(|v| !v.is_null()) else {
        return Err(
            "'filter' (object) is required, and must name 'sourceDeploymentId' — a batch migration \
             moves instances off ONE pin, and a node mapping that is right for one source graph is \
             meaningless for another"
                .to_owned(),
        );
    };
    let Some(object) = raw.as_object() else {
        return Err("'filter' must be an object".to_owned());
    };
    let Some(source) = object
        .get("sourceDeploymentId")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
    else {
        return Err("'filter.sourceDeploymentId' (string) is required".to_owned());
    };
    let status = match object.get("status").filter(|v| !v.is_null()) {
        None => None,
        Some(value) => {
            let Some(status) = value.as_str() else {
                return Err("'filter.status' must be a string".to_owned());
            };
            if status != STATUS_SUSPENDED && status != STATUS_FAILED {
                return Err(format!(
                    "'filter.status' must be {STATUS_SUSPENDED} or {STATUS_FAILED}, not \
                     '{status}' — those are the only states an instance can be migrated in \
                     (a finished instance is retained history)"
                ));
            }
            Some(status.to_owned())
        }
    };
    let process_id = match object.get("processId").filter(|v| !v.is_null()) {
        None => None,
        Some(value) => Some(
            value
                .as_str()
                .filter(|p| !p.trim().is_empty())
                .ok_or_else(|| "'filter.processId' must be a non-empty string".to_owned())?
                .trim()
                .to_owned(),
        ),
    };
    let limit = match object.get("limit").filter(|v| !v.is_null()) {
        None => crate::migrate::BATCH_LIMIT_DEFAULT,
        Some(value) => value
            .as_i64()
            .filter(|n| *n > 0)
            .ok_or_else(|| "'filter.limit' must be a positive integer".to_owned())?
            .min(crate::migrate::BATCH_LIMIT_MAX),
    };
    let include_terminal = object
        .get("includeTerminal")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);

    // Two contradictions worth catching from the request alone rather than N times over in the
    // per-instance reports:
    if plan.resume && status.as_deref() == Some(STATUS_SUSPENDED) {
        return Err(format!(
            "'resume' with filter.status={STATUS_SUSPENDED} selects exactly the instances resume \
             refuses — only a FAILED instance has failure state to clear; a suspended one resumes \
             by correlation or by its timers"
        ));
    }
    if plan.target_process_id.is_some() && process_id.is_none() {
        return Err(
            "'targetProcessId' (a cross-process re-home) requires 'filter.processId' — re-homing a \
             MIXED population into one process is never what a caller means, and the node mapping \
             could only be right for one of them"
                .to_owned(),
        );
    }

    Ok(crate::migrate::BatchFilter {
        source_deployment_id: source.trim().to_owned(),
        process_id,
        status,
        include_terminal,
        limit,
    })
}

// ---- instance execution history (the audit journal, read side) ---------------------------
//
// The engine has written a per-token-move journal to `audit_event` since V201 and has never had a
// way to READ it back; P1-2 closes that. ADMIN-ONLY by construction: an audit row carries the
// captured business payload, exactly the posture a dead letter's bytes get, so there is
// deliberately no `/sutra/*` twin of this route.

/// One journal row as JSON. `payload`/`diagnostic` are rendered as parsed JSON when they hold
/// valid JSON (which is what the sink writes) and as a plain string otherwise, so a malformed or
/// hand-edited row degrades to something readable instead of failing the whole page.
fn audit_event_json(record: &AuditEventRecord) -> serde_json::Value {
    let rfc3339 = &time::format_description::well_known::Rfc3339;
    let as_json = |raw: &str| -> serde_json::Value {
        serde_json::from_str(raw).unwrap_or_else(|_| serde_json::Value::String(raw.to_owned()))
    };
    let mut event = serde_json::json!({
        "seq": record.seq,
        "ordinal": record.ordinal,
        "at": record.at.format(rfc3339).unwrap_or_default(),
        "eventType": record.event_type,
        "nodeId": record.node_id,
        "diagnosticCode": record.diagnostic_code,
        "diagnostic": record.diagnostic_json.as_deref().map(as_json),
        "payload": as_json(&record.payload_json),
    });
    // The pass that wrote the row, and why nobody knows whether its step committed: both left
    // out where the row has none.
    if let Some(attempt) = &record.attempt {
        event["attempt"] = serde_json::json!({
            "id": attempt.id,
            "base": attempt.base,
            "at": attempt.at.format(rfc3339).unwrap_or_default(),
        });
    }
    // The record was written while redaction was off: it is shown as stored.
    if record.redaction_off {
        event["redactionOff"] = serde_json::Value::Bool(true);
    }
    // What the record's content had masked: paths and codes, never a value.
    if let Some(masked) = &record.masked_json {
        event["masked"] = as_json(masked);
    }
    if let Some(undecided) = &record.undecided {
        event["undecided"] = serde_json::Value::String(undecided.clone());
    }
    // An audit point's members, under the names the audit line gives them; no other row has any.
    if let Some(point) = &record.point {
        event["point"] = serde_json::Value::String(point.clone());
        if let Some(key) = &record.point_key {
            event["key"] = serde_json::Value::String(key.clone());
        }
        event["fields"] = record
            .fields_json
            .as_deref()
            .map(as_json)
            .unwrap_or_else(|| serde_json::json!({}));
        if let Some(correlation) = &record.correlation_json {
            event["correlation"] = as_json(correlation);
        }
        if let Some(trace_id) = &record.trace_id {
            event["traceId"] = serde_json::Value::String(trace_id.clone());
        }
    }
    event
}

/// Where an instance-history page starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HistoryCursor {
    /// `?afterOrdinal=` — the journal ordinal, assigned in commit order: lossless while the
    /// instance is still writing. Also the cursor of a request that names neither (from 0).
    Ordinal(i64),
    /// `?afterSeq=` — the legacy cursor, kept for existing clients. The engine's per-instance
    /// seq, which a transport event shares with the engine event it followed, so a transport
    /// row written after a reader passed its seq is behind the cursor and never returned.
    Seq(i32),
}

/// The cursor (`?afterOrdinal=` wins over `?afterSeq=`; neither = the start of the journal by
/// ordinal) and `?limit=` clamped by the store's page ceiling. A cursor rather than an offset
/// because the journal of a still-running instance grows while it is being paged, and an offset
/// page would then skip or repeat rows.
fn history_paging(params: &HashMap<String, String>) -> (HistoryCursor, i64) {
    let cursor = match (params.get("afterOrdinal"), params.get("afterSeq")) {
        (Some(ordinal), _) => HistoryCursor::Ordinal(ordinal.parse::<i64>().unwrap_or(0).max(0)),
        (None, Some(seq)) => HistoryCursor::Seq(seq.parse::<i32>().unwrap_or(0).max(0)),
        (None, None) => HistoryCursor::Ordinal(0),
    };
    let limit = params
        .get("limit")
        .and_then(|l| l.parse::<i64>().ok())
        .unwrap_or(AUDIT_HISTORY_PAGE_DEFAULT)
        .clamp(1, AUDIT_HISTORY_PAGE_MAX);
    (cursor, limit)
}

/// `GET /admin/instances/{id}/history` — one page of an instance's audit journal.
///
/// This is the surface that makes "what did this instance actually do?" answerable. The retained
/// terminal snapshot (`GET /admin/instances/{id}`) says where an instance ended and with what
/// variables it was last durably parked; the journal says how it got there, one token move at a
/// time, with whatever payload the process chose to capture.
///
/// **The journal is read from the SQL audit store** — a database of its own
/// (`sutra.audit.sql.url`), never the engine's. Without one there is no journal to read and the
/// route answers `409` [`ADMIN_AUDIT_NO_SQL_STORE`]: the audit may be going to the file store,
/// which cannot be queried here. With one, a process without `<q:audit>` still has no rows, so an
/// empty page carries a `note` naming the reason, never implying the history was lost.
///
/// **Scope resolution outlives the instance.** The journal is NOT purged by
/// `sutra.instance.retention` (see [`crate::sweeper::TerminalRetentionSweeper`]), so an instance
/// whose snapshot has already been purged still has a readable history. The owning deployment is
/// therefore resolved from the instance row when one still exists, and otherwise by scanning the
/// live set for journal rows — a `404` is reserved for an id that neither owns a row nor appears
/// in any journal.
pub(crate) async fn instance_history_response(
    state: &AppState,
    id: &str,
    params: &HashMap<String, String>,
) -> axum::response::Response {
    let Some(instance_id) = parse_uuid(id) else {
        return bad_uuid(id).into_response();
    };
    let (cursor, limit) = history_paging(params);
    if state.audit_pool.is_none() || state.audit_identity.is_none() {
        return no_sql_audit_store(id).into_response();
    }
    let Some(pool) = state.pool.clone() else {
        return instance_not_found(id).into_response();
    };
    let failed = |error: String| {
        warn!(instance_id = %id, %error, "instance history read failed");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "instanceId": id, "error": error })),
        )
            .into_response()
    };
    let audit = match own_audit(state).await {
        Ok(Some(audit)) => audit,
        Ok(None) => return no_sql_audit_store(id).into_response(),
        Err(d) => return failed(d.message),
    };
    let instances = PgInstanceStore::new(pool.clone());

    // Prefer the deployment that still owns the instance row; fall back to the whole live set for
    // an instance whose snapshot was already purged.
    let mut owner = None;
    for dep in state.deployments.snapshot() {
        let Ok(pdep) = PersistDeploymentId::new(dep.value()) else {
            continue;
        };
        match instances.load(&pdep, instance_id).await {
            Ok(Some(_)) => {
                owner = Some(pdep);
                break;
            }
            Ok(None) => continue,
            Err(e) => {
                warn!(instance_id = %id, error = %e, "instance load failed during history read");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "instanceId": id, "error": e.to_string() })),
                )
                    .into_response();
            }
        }
    }
    // Then a finished instance whose deployment has retired: its row is still kept.
    if owner.is_none() {
        match find_retired_instance(&pool, instance_id).await {
            Ok(found) => owner = found.map(|(deployment, _)| deployment),
            Err(e) => {
                warn!(instance_id = %id, error = %e, "instance load failed during history read");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "instanceId": id, "error": e.to_string() })),
                )
                    .into_response();
            }
        }
    }
    let scopes: Vec<PersistDeploymentId> = match &owner {
        Some(dep) => vec![dep.clone()],
        None => state
            .deployments
            .snapshot()
            .iter()
            .filter_map(|d| PersistDeploymentId::new(d.value()).ok())
            .collect(),
    };

    // The instance is this engine's: rows of it without an engine are its own.
    if let Some(dep) = &owner {
        if let Err(e) = audit.store.adopt_instances(dep, &[instance_id]).await {
            return failed(e.to_string());
        }
    }
    let mut found: Option<(PersistDeploymentId, Vec<AuditEventRecord>)> = None;
    for dep in &scopes {
        let page = match cursor {
            HistoryCursor::Ordinal(after) => {
                audit
                    .store
                    .list_for_instance_after_ordinal(dep, instance_id, after, limit)
                    .await
            }
            HistoryCursor::Seq(after) => {
                audit
                    .store
                    .list_for_instance(dep, instance_id, after, limit)
                    .await
            }
        };
        match page {
            Ok(rows) if !rows.is_empty() => {
                found = Some((dep.clone(), rows));
                break;
            }
            Ok(_) => continue,
            Err(e) => {
                warn!(deployment = dep.as_str(), error = %e, "instance history read failed");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "instanceId": id, "error": e.to_string() })),
                )
                    .into_response();
            }
        }
    }

    // The first page, and an answer that finds nothing, count the rows this history leaves out.
    let first_page = matches!(cursor, HistoryCursor::Ordinal(0) | HistoryCursor::Seq(0));
    let unknown = found.is_none() && owner.is_none();
    let elsewhere = if first_page || unknown {
        match audit.across.rows_elsewhere(instance_id).await {
            Ok(rows) => Some(rows)
                .filter(|r| r.without_engine + r.other_engines > 0)
                .map(|r| {
                    serde_json::json!({
                        "withoutEngine": r.without_engine,
                        "otherEngines": r.other_engines,
                    })
                }),
            Err(e) => return failed(e.to_string()),
        }
    } else {
        None
    };
    let (deployment, records) = match found {
        Some((dep, rows)) => (Some(dep), rows),
        // No journal rows anywhere. If nothing owns the instance either, the id is simply unknown
        // — that is a genuine 404, not an empty history.
        None if unknown => {
            let (status, Json(mut body)) = instance_not_found(id);
            if let Some(elsewhere) = elsewhere {
                body["recordsElsewhere"] = elsewhere;
            }
            return (status, Json(body)).into_response();
        }
        None => (owner, Vec::new()),
    };

    let events: Vec<serde_json::Value> = records.iter().map(audit_event_json).collect();
    // A FULL page means there may be more; a short one is the end of the journal.
    let full = records.len() as i64 == limit;
    let next_after_seq = full.then(|| records.last().map(|r| r.seq)).flatten();
    let next_after_ordinal = full
        .then(|| records.last().and_then(|r| r.ordinal))
        .flatten();
    let (after_seq, after_ordinal) = match cursor {
        HistoryCursor::Ordinal(after) => (None, Some(after)),
        HistoryCursor::Seq(after) => (Some(after), None),
    };
    let mut body = serde_json::json!({
        "instanceId": id,
        "deploymentId": deployment.as_ref().map(|d| d.as_str().to_owned()),
        "events": events,
        "afterOrdinal": after_ordinal,
        "afterSeq": after_seq,
        "limit": limit,
        "nextAfterOrdinal": next_after_ordinal,
        "nextAfterSeq": next_after_seq,
        "auditEnabled": true,
    });
    if let Some(elsewhere) = elsewhere {
        body["recordsElsewhere"] = elsewhere;
    }
    if records.is_empty() {
        let note = "no audit events are recorded for this instance in the SQL audit store — \
                    either this process declares no <q:audit>, its audit goes to another store, \
                    or the requested page starts past the end of its journal";
        if let Some(map) = body.as_object_mut() {
            map.insert(
                "note".to_owned(),
                serde_json::Value::String(note.to_owned()),
            );
        }
    }
    (StatusCode::OK, Json(body)).into_response()
}

// ---- dead-letter (DLQ) admin surface -----------------------------------------------------
//
// Read + redrive for the `dead_letter` table. ADMIN-ONLY by construction: these helpers are
// reachable exclusively from the gated `/admin/dead-letters…` routes, never from a `/sutra/*`
// operate route, because a dead letter holds the raw business payload that failed. The projection
// below carries the payload's LENGTH and never its bytes — the bytes leave the store on exactly
// one path, the replay handler, which feeds them straight back into intake.

/// The deployments a dead-letter read applies to: an explicit `?deploymentId=` (the paged,
/// precise form) or, absent one, every live deployment (the fan-out convenience form, mirroring
/// how the instance list walks the live set). An invalid explicit id is a 400.
fn dead_letter_scopes(
    state: &AppState,
    params: &HashMap<String, String>,
) -> Result<Vec<PersistDeploymentId>, Box<axum::response::Response>> {
    match params.get("deploymentId").filter(|d| !d.is_empty()) {
        Some(dep) => match PersistDeploymentId::new(dep.clone()) {
            Ok(dep) => Ok(vec![dep]),
            // Boxed: an axum Response is a large value and this is the cold, error-only arm.
            Err(e) => Err(Box::new(
                (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
                    .into_response(),
            )),
        },
        None => Ok(state
            .deployments
            .snapshot()
            .iter()
            .filter_map(|d| PersistDeploymentId::new(d.value()).ok())
            .collect()),
    }
}

/// `?limit=` clamped by the store's own page ceiling, and `?offset=`. Offset is only meaningful
/// together with an explicit `?deploymentId=`: the fan-out form applies it per deployment before
/// merging, which is why the paged form is the one an operator should page with.
fn dead_letter_paging(params: &HashMap<String, String>) -> (i64, i64) {
    let limit = params
        .get("limit")
        .and_then(|l| l.parse::<i64>().ok())
        .unwrap_or(DEAD_LETTER_PAGE_DEFAULT)
        .clamp(1, DEAD_LETTER_PAGE_MAX);
    let offset = params
        .get("offset")
        .and_then(|o| o.parse::<i64>().ok())
        .unwrap_or(0)
        .max(0);
    (limit, offset)
}

/// One dead letter as JSON. `payloadBytes`/`replayable` are the payload's whole visible surface —
/// the captured business bytes are never rendered here.
fn dead_letter_json(record: &sutra_persistence::stores::DeadLetterRecord) -> serde_json::Value {
    let rfc3339 = &time::format_description::well_known::Rfc3339;
    serde_json::json!({
        "id": record.id,
        "deploymentId": record.deployment.as_str(),
        "channel": record.channel,
        "processId": record.process_id,
        "dedupKey": record.dedup_key,
        "failureCode": record.failure_code,
        "detail": record.detail,
        "receivedAt": record.received_at.format(rfc3339).unwrap_or_default(),
        "recordedAt": record.recorded_at.format(rfc3339).unwrap_or_default(),
        "payloadBytes": record.payload_bytes,
        "contentType": record.content_type,
        "tenant": record.tenant,
        "moduleKey": record.module_key,
        // What an operator actually wants to know before clicking redrive.
        "replayable": record.payload_bytes.is_some()
            && !record.module_key.is_empty()
            && !record.tenant.is_empty(),
    })
}

/// `GET /admin/dead-letters` — one page of dead letters, NEWEST FIRST. See
/// [`dead_letter_scopes`] / [`dead_letter_paging`] for the query semantics. A persistence-less
/// engine reports an empty set (there is no table to read).
pub(crate) async fn dead_letters_list_response(
    state: &AppState,
    params: &HashMap<String, String>,
) -> axum::response::Response {
    // Query validation comes FIRST: a malformed deploymentId is a 400 whatever the engine's
    // persistence posture is (an engine without a pool must not answer it "empty, all good").
    let scopes = match dead_letter_scopes(state, params) {
        Ok(scopes) => scopes,
        Err(response) => return *response,
    };
    let (limit, offset) = dead_letter_paging(params);
    let Some(pool) = state.pool.clone() else {
        return Json(serde_json::json!({ "deadLetters": [] })).into_response();
    };
    let store = PgDeadLetterStore::new(pool);
    let mut records = Vec::new();
    for dep in &scopes {
        match store.list(dep, limit, offset).await {
            Ok(rows) => records.extend(rows),
            Err(e) => {
                warn!(deployment = dep.as_str(), error = %e, "dead-letter list failed");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
                    .into_response();
            }
        }
    }
    // Merge the fan-out into one newest-first page (a single-scope read is already sorted).
    records.sort_by(|a, b| b.recorded_at.cmp(&a.recorded_at).then(b.id.cmp(&a.id)));
    records.truncate(limit as usize);
    Json(serde_json::json!({
        "deadLetters": records.iter().map(dead_letter_json).collect::<Vec<_>>(),
        "limit": limit,
        "offset": offset,
    }))
    .into_response()
}

/// `GET /admin/dead-letters/{id}` — one dead letter's metadata. Without `?deploymentId=` the live
/// set is walked (ids are per-database, so the first scope that owns the row answers).
pub(crate) async fn dead_letter_get_response(
    state: &AppState,
    id: &str,
    params: &HashMap<String, String>,
) -> axum::response::Response {
    let Some(row_id) = parse_dead_letter_id(id) else {
        return bad_dead_letter_id(id).into_response();
    };
    let scopes = match dead_letter_scopes(state, params) {
        Ok(scopes) => scopes,
        Err(response) => return *response,
    };
    let Some(pool) = state.pool.clone() else {
        return dead_letter_not_found(id).into_response();
    };
    let store = PgDeadLetterStore::new(pool);
    for dep in &scopes {
        match store.get(dep, row_id).await {
            Ok(Some(record)) => {
                return (StatusCode::OK, Json(dead_letter_json(&record))).into_response()
            }
            Ok(None) => continue,
            Err(e) => {
                warn!(deployment = dep.as_str(), error = %e, "dead-letter get failed");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
                    .into_response();
            }
        }
    }
    dead_letter_not_found(id).into_response()
}

/// `POST /admin/dead-letters/{id}/replay` — redrive one dead letter through the NORMAL intake
/// path.
///
/// The redrive is a genuinely fresh delivery, not a replay hook: the captured payload, headers,
/// content type, tenant and module key are handed to the same `ChannelEngine::dispatch` a
/// transport calls, with a **newly minted event id** so inbox dedup treats it as new work rather
/// than swallowing it as a duplicate of the arrival that died. Everything intake does — auth is
/// already past (this is the admin surface), quotas, the feature gate, payload cap, codec decode,
/// handler resolution — runs again, unchanged and unskipped.
///
/// Fails CLOSED and structurally, never by inventing a delivery: `404` no such row, `422` the row
/// carries no captured payload or no routing keys (pre-capture rows and outbound `required`
/// incidents), `503` no engine/persistence wired, `500` the engine rejected the redrive (its
/// diagnostic code + message are returned verbatim).
pub(crate) async fn dead_letter_replay_response(
    state: &AppState,
    id: &str,
    params: &HashMap<String, String>,
) -> axum::response::Response {
    let Some(row_id) = parse_dead_letter_id(id) else {
        return bad_dead_letter_id(id).into_response();
    };
    let scopes = match dead_letter_scopes(state, params) {
        Ok(scopes) => scopes,
        Err(response) => return *response,
    };
    let (Some(pool), Some(engine)) = (state.pool.clone(), state.engine.clone()) else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "deadLetterId": id,
                "error": "replay unavailable",
                "reason": "the engine is running without persistence and/or without a dispatch \
                           handle — there is no dead-letter store to redrive from",
            })),
        )
            .into_response();
    };
    let store = PgDeadLetterStore::new(pool);
    let mut found = None;
    for dep in &scopes {
        match store.replay_payload(dep, row_id).await {
            Ok(Some(payload)) => {
                found = Some(payload);
                break;
            }
            Ok(None) => continue,
            Err(e) => {
                warn!(deployment = dep.as_str(), error = %e, "dead-letter replay fetch failed");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
                    .into_response();
            }
        }
    }
    let Some(replay) = found else {
        return dead_letter_not_found(id).into_response();
    };
    let Some(body) = replay.payload.clone() else {
        return not_replayable(
            id,
            "no payload was captured for this dead letter (it predates payload capture, or it is \
             an outbound required-delivery incident — redrive that from the outbox instead)",
        );
    };
    if replay.module_key.is_empty() || replay.tenant.is_empty() {
        return not_replayable(
            id,
            "no routing keys were captured for this dead letter (tenant/moduleKey are NULL), so \
             the engine cannot resolve the channel binding to deliver it to",
        );
    }
    // A FRESH event id: the original arrival's dedup key is already in `inbox_seen`, so reusing it
    // would make the redrive a silent no-op (Duplicate) — the one failure mode a replay must not
    // have.
    let event_id = Uuid::new_v4().to_string();
    let message = sutra_channels::InboundMessage {
        tenant: replay.tenant.clone(),
        module_key: replay.module_key.clone(),
        channel: replay.channel.clone(),
        headers: replay.headers.clone(),
        body: body.into(),
        content_type: replay.content_type.clone(),
        idempotency_key: event_id.clone(),
        explicit_event_id: true,
        received_at: now_rfc3339(),
        cloud_event: None,
    };
    info!(
        dead_letter_id = row_id,
        deployment = replay.deployment.as_str(),
        channel = %replay.channel,
        event_id = %event_id,
        "replaying a dead letter through the normal intake path (fresh event id)"
    );
    match engine.dispatch(message).await {
        Ok(outcome) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "deadLetterId": row_id,
                "deploymentId": replay.deployment.as_str(),
                "channel": replay.channel,
                "eventId": event_id,
                "replayed": true,
                "outcome": dispatch_outcome_label(&outcome),
            })),
        )
            .into_response(),
        Err(diagnostic) => {
            warn!(
                dead_letter_id = row_id,
                code = %diagnostic.code,
                error = %diagnostic.message,
                "dead-letter replay was rejected by the engine"
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "deadLetterId": row_id,
                    "eventId": event_id,
                    "replayed": false,
                    "code": diagnostic.code,
                    "error": diagnostic.message,
                })),
            )
                .into_response()
        }
    }
}

/// The dispatch outcome as a stable label for the replay response (no payload, no reply body —
/// a redrive answers what HAPPENED, never what the flow produced).
fn dispatch_outcome_label(outcome: &sutra_channels::DispatchOutcome) -> serde_json::Value {
    match outcome {
        sutra_channels::DispatchOutcome::Completed { instance_id, .. } => serde_json::json!({
            "kind": "Completed", "instanceId": instance_id,
        }),
        sutra_channels::DispatchOutcome::Duplicate { .. } => {
            serde_json::json!({ "kind": "Duplicate" })
        }
        sutra_channels::DispatchOutcome::DeadLettered {
            code, cause_code, ..
        } => serde_json::json!({
            "kind": "DeadLettered", "code": code, "causeCode": cause_code,
        }),
        // Unreachable: `EngineHandle::dispatch` consumes every shard handoff on the
        // router side before answering.
        sutra_channels::DispatchOutcome::Handoff { .. } => {
            serde_json::json!({ "kind": "Handoff" })
        }
        // Unreachable for the same reason: the router drives a synchronous chain to its end.
        sutra_channels::DispatchOutcome::InlineCalls(_) => {
            serde_json::json!({ "kind": "InlineCalls" })
        }
    }
}

fn parse_dead_letter_id(id: &str) -> Option<i64> {
    id.parse::<i64>().ok().filter(|id| *id > 0)
}

fn bad_dead_letter_id(id: &str) -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({
            "deadLetterId": id, "error": "dead-letter id is not a positive integer"
        })),
    )
}

fn dead_letter_not_found(id: &str) -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(serde_json::json!({ "deadLetterId": id, "found": false })),
    )
}

fn not_replayable(id: &str, reason: &str) -> axum::response::Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(serde_json::json!({
            "deadLetterId": id, "replayed": false, "error": "not replayable", "reason": reason,
        })),
    )
        .into_response()
}

fn now_rfc3339() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

/// Project one decoded snapshot into the inspect response, replacing every `@sensitive`
/// variable's value with [`REDACTED_PLACEHOLDER`]. Pure over the decoded snapshot so the
/// security-critical redaction is unit-testable without a database.
/// The deployments a tenant-wide erasure covers: every live (active or draining) deployment this
/// engine serves for `tenant`, plus every archive-table row (`(deploymentId, tenant)`) of it.
/// Deduplicated and sorted, so the scan order is stable.
fn tenant_deployments(
    tenant: &str,
    live: &crate::migrate::SharedNodeIndex,
    archived: impl IntoIterator<Item = (String, String)>,
) -> Vec<String> {
    let mut ids: std::collections::BTreeSet<String> = archived
        .into_iter()
        .filter(|(_, t)| t == tenant)
        .map(|(id, _)| id)
        .collect();
    if let Ok(live) = live.read() {
        ids.extend(
            live.iter()
                .filter(|(_, index)| index.tenant() == tenant)
                .map(|(id, _)| id.clone()),
        );
    }
    ids.into_iter().collect()
}

fn inspect_projection(instance_id: Uuid, snapshot: &InstanceSnapshot) -> serde_json::Value {
    let sensitive: std::collections::BTreeSet<&str> =
        snapshot.sensitive().iter().map(String::as_str).collect();
    // `<v>.redacted` companions hold the DLP-masked projection intake stored; index them by their
    // base variable so the raw `<v>` is SHOWN AS its masked companion, never in the clear.
    let companions: std::collections::BTreeMap<&str, String> = snapshot
        .variables()
        .iter()
        .filter_map(|(name, value)| {
            name.strip_suffix(sutra_bpmn::REDACTION_COMPANION_SUFFIX)
                .map(|base| (base, value.to_canonical_string()))
        })
        .collect();
    // Variables are typed in the snapshot from v4 on, but this projection stays STRING-VALUED:
    // it is a published admin contract, and every value renders through the same display form it
    // had when the snapshot could hold nothing else. Typing changed what survives a wait, not what
    // an operator's inspect response looks like.
    let variables: serde_json::Map<String, serde_json::Value> = snapshot
        .variables()
        .iter()
        // The companions (a masked projection, and the list of what it masks) are internal: the
        // projection is surfaced through its base variable, neither on its own.
        .filter(|(name, _)| !sutra_bpmn::is_companion_name(name))
        .map(|(name, value)| {
            let shown = if sensitive.contains(name.as_str()) {
                REDACTED_PLACEHOLDER.to_owned()
            } else if let Some(masked) = companions.get(name.as_str()) {
                masked.clone()
            } else {
                value.to_canonical_string()
            };
            (name.clone(), serde_json::Value::String(shown))
        })
        .collect();
    // A node completed several times is listed once, at its first completion: the snapshot of a
    // process with a compensation boundary keeps an entry for each repeat.
    let mut listed = std::collections::BTreeSet::new();
    let completed: Vec<&String> = snapshot
        .completed_nodes()
        .iter()
        .filter(|node| listed.insert(node.as_str()))
        .collect();
    let mut projection = serde_json::json!({
        "instanceId": instance_id.to_string(),
        "deploymentId": snapshot.deployment_id(),
        "status": snapshot.status(),
        "completedNodes": completed,
        "waitingNodes": snapshot.waiting_nodes(),
        "sensitive": snapshot.sensitive(),
        "variables": variables,
    });
    // A FAILED instance names its cause by CODE only. The stable `SUTRA.*` code is safe on this
    // unauthenticated operate surface; the failure DETAIL is not — it can quote business data
    // lifted from the failing expression or task, so it stays in the snapshot for the admin path.
    if !snapshot.failure_code().is_empty() {
        if let Some(map) = projection.as_object_mut() {
            map.insert(
                "failureCode".to_owned(),
                serde_json::Value::String(snapshot.failure_code().to_owned()),
            );
        }
    }
    projection
}

/// One list-summary row as its JSON projection.
fn summary_json(summary: &InstanceSummary) -> serde_json::Value {
    serde_json::json!({
        "instanceId": summary.instance_id.to_string(),
        "deploymentId": summary.deployment_id,
        "status": summary.status,
    })
}

fn parse_uuid(id: &str) -> Option<Uuid> {
    Uuid::parse_str(id).ok()
}

/// `SUTRA.ADMIN.AUDIT.NO_SQL_STORE`: a feature that reads the audit journal was asked for on an
/// engine with no SQL audit store (`sutra.audit.sql.url`).
pub(crate) const ADMIN_AUDIT_NO_SQL_STORE: &str = "SUTRA.ADMIN.AUDIT.NO_SQL_STORE";

/// `409` for a history read with no SQL audit store to read from.
fn no_sql_audit_store(id: &str) -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::CONFLICT,
        Json(serde_json::json!({
            "instanceId": id,
            "code": ADMIN_AUDIT_NO_SQL_STORE,
            "error": "this engine has no SQL audit store (sutra.audit.sql.url), so there is no \
                      journal to read; audit written to the file store is read with \
                      `sutra audit-replay --from-jsonl`",
        })),
    )
}

fn bad_uuid(id: &str) -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "instanceId": id, "error": "instance id is not a UUID" })),
    )
}

fn instance_not_found(id: &str) -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(serde_json::json!({ "instanceId": id, "found": false })),
    )
}

/// 404 for the by-alias lookup — no live instance carries `(name, value)` (admin surface).
fn alias_not_found(name: &str, value: &str) -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(serde_json::json!({ "alias": name, "value": value, "found": false })),
    )
}

fn cancel_error(
    id: &str,
    stage: &str,
    e: &sutra_persistence::PersistenceError,
) -> (StatusCode, Json<serde_json::Value>) {
    warn!(instance_id = %id, stage, error = %e, "instance cancel failed");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(serde_json::json!({ "instanceId": id, "error": e.to_string() })),
    )
}

fn health_body(status: &str, check: &str, check_status: &str) -> serde_json::Value {
    serde_json::json!({
        "status": status,
        "checks": [{ "name": check, "status": check_status }]
    })
}

/// Resolve a data subject's instances via the HMAC blind index, then (unless `dryRun`)
/// delete the media their `q:audit` media events reference from the declared object stores,
/// hard-delete their state across the stores + null captured audit payloads (audit metadata is
/// retained; a media event keeps an amended payload saying its media was erased), and emit a metadata-only `SUTRA.SUBJECT_ERASED` audit event. Returns the matched /
/// erased instance ids. The `dryRun` path is GDPR requirement 6 (disclose the instances that WOULD
/// be purged). Body (JSON): `{keyId, subjectName, value, deploymentId?, dryRun?}` — with
/// `deploymentId` OMITTED the operation fans out across ALL of the tenant's active deployments (the
/// blind index is migration-stable, so one `keyId` matches the subject across versions). Fail-closed:
/// an unconfigured master key ⇒ 412 (no subjects are indexed).
///
/// **Reaches RETAINED terminal instances.** Terminal retention (P1-2) means a subject's finished
/// instances keep their `instance_state` row — and their variables — for `sutra.instance.retention`
/// rather than vanishing at completion. Erasure is unaffected by that marker (see the cascade
/// below): it resolves instances through `subject_index`, which the park step wrote regardless of
/// how the instance later ended, and deletes by key. So the population an erasure request most
/// often means — the subject's COMPLETED cases — is exactly the population retention keeps, and
/// exactly the population this reaches.
///
/// **Instances that move while it runs.** The erasure works in rounds: it reads the deployment set,
/// finds the subject's instances over all of it at one moment, erases them, and reads the set again.
/// It is complete when a round found nothing and the set did not change meanwhile. After
/// [`ERASURE_ROUNDS`] rounds without that, or when a search gives up behind a migration, the answer
/// is `503`: the erasure is not complete and the call is to be repeated. With `deploymentId` given,
/// it covers only instances stored under that deployment when the call runs.
pub(crate) async fn subject_erase_response(
    state: &AppState,
    body: serde_json::Value,
    by: &AdminActor,
) -> (StatusCode, Json<serde_json::Value>) {
    subject_erase_in_rounds(state, body, by, AUDIT_CARRY_SHIP_TIMEOUT, &|| {
        Box::pin(async {})
    })
    .await
}

/// The rounds an erasure makes before it answers that it is not complete.
const ERASURE_ROUNDS: u32 = 5;

/// The deployments of retired instances that one search of an erasure covers. Each group is
/// searched on its own, so that the placement lock is given back between them.
const FINISHED_SEARCH_GROUP: usize = 50;

/// Runs between a round's search and its erasure. It does nothing outside tests, which move an
/// instance here.
type BetweenSearchAndErasure =
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync;

/// An HTTP answer that ends an erasure early.
type ErasureRefusal = (StatusCode, Json<serde_json::Value>);

/// What the rounds of an erasure have seen and done so far.
#[derive(Default)]
struct ErasureTally {
    /// The subject's instances, each once, in the order found.
    matched: Vec<Uuid>,
    /// The deployments the answer counts: those of the live set a round searched, and every
    /// other one an instance was found in.
    scanned: std::collections::BTreeSet<String>,
    /// The instances erased, by the deployment they were erased under.
    erased: std::collections::BTreeMap<String, Vec<(PersistDeploymentId, Uuid)>>,
    /// The audit rows emptied, by instance.
    emptied: std::collections::BTreeMap<Uuid, EmptiedRows>,
    /// The audit rows of other engines, which stay, by instance.
    elsewhere: std::collections::BTreeMap<Uuid, Vec<OtherEngineRows>>,
    clear_file_records: u64,
    clear_files_skipped: std::collections::BTreeSet<String>,
    spool_quarantined: std::collections::BTreeSet<String>,
}

/// The audit rows of a set of instances: those emptied, and those of other engines.
#[derive(Default)]
struct RowsReport {
    emptied: EmptiedRows,
    /// `otherEngineRecords`, by engine.
    others: Vec<serde_json::Value>,
}

impl RowsReport {
    /// Adds the three counts to `target`, and the list of other engines when it is not empty.
    fn write(&self, target: &mut serde_json::Value) {
        target["ownRecords"] = self.emptied.own.into();
        target["recordsWithoutEngine"] = self.emptied.without_engine.into();
        target["formerNameRecords"] = self.emptied.former.into();
        if !self.others.is_empty() {
            target["otherEngineRecords"] = self.others.clone().into();
        }
    }
}

impl ErasureTally {
    fn report(&self, instances: &std::collections::BTreeSet<Uuid>) -> RowsReport {
        let mut report = RowsReport::default();
        for rows in instances.iter().filter_map(|id| self.emptied.get(id)) {
            report.emptied.own += rows.own;
            report.emptied.without_engine += rows.without_engine;
            report.emptied.former += rows.former;
        }
        let mut engines = std::collections::BTreeMap::new();
        for rows in instances
            .iter()
            .filter_map(|id| self.elsewhere.get(id))
            .flatten()
        {
            let of_engine = engines.entry(rows.engine).or_insert((rows, 0u64, 0u64));
            of_engine.1 += 1;
            of_engine.2 += rows.rows;
        }
        report.others = engines
            .into_values()
            .map(|(engine, instances, records)| {
                let last_seen = engine.last_seen_at.and_then(|at| {
                    at.format(&time::format_description::well_known::Rfc3339)
                        .ok()
                });
                serde_json::json!({
                    "engine": engine.engine_database,
                    "lastSeenAt": last_seen,
                    "instances": instances,
                    "records": records,
                })
            })
            .collect();
        report
    }

    fn erased_count(&self) -> usize {
        self.erased
            .values()
            .flatten()
            .map(|(_, id)| id)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    }

    fn record_erased(&mut self, deployment: &PersistDeploymentId, id: Uuid) {
        let of_deployment = self
            .erased
            .entry(deployment.as_str().to_owned())
            .or_default();
        if !of_deployment.iter().any(|(_, seen)| *seen == id) {
            of_deployment.push((deployment.clone(), id));
        }
    }
}

/// The deployments one round of an erasure searches: the one the caller named, or every
/// ACTIVE-or-DRAINING deployment of this tenant (keyId == the tenant label). DRAINING must be
/// included: instances stay parked on a flipped-away deployment until it retires, and erasure has
/// to reach them there. The live set comes from what this engine is serving (the watcher-published
/// per-deployment index, which covers a watched directory too), unioned with the deployment archive
/// table (the `db` source, and deployments other replicas serve).
async fn erasure_deployments(
    state: &AppState,
    pool: &PgPool,
    tenant: &str,
    named: Option<&str>,
) -> Result<Vec<PersistDeploymentId>, ErasureRefusal> {
    use sutra_persistence::stores::PgDeploymentArchiveStore;

    let ids: Vec<String> = match named {
        Some(d) => vec![d.to_owned()],
        None => {
            let archive = PgDeploymentArchiveStore::new(pool.clone());
            let served = archive.list_active_and_draining().await.map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(
                        serde_json::json!({ "error": format!("deployment enumeration failed: {e}") }),
                    ),
                )
            })?;
            tenant_deployments(
                tenant,
                &state.node_indexes,
                served
                    .into_iter()
                    .map(|row| (row.archive.deployment_id, row.archive.tenant)),
            )
        }
    };
    ids.into_iter()
        .map(|id| {
            PersistDeploymentId::new(&id).map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(
                        serde_json::json!({ "error": format!("invalid deploymentId '{id}': {e}") }),
                    ),
                )
            })
        })
        .collect()
}

/// Whether a search gave up behind a lock another transaction holds (`55P03`, `40P01`).
fn gave_up_on_a_lock(e: &sutra_persistence::PersistenceError) -> bool {
    matches!(
        e,
        sutra_persistence::PersistenceError::Database {
            source: sqlx::Error::Database(db),
            ..
        } if matches!(db.code().as_deref(), Some("55P03" | "40P01"))
    )
}

fn erasure_incomplete(why: &str, erased: usize) -> ErasureRefusal {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(serde_json::json!({
            "error": format!("the erasure is not complete, repeat the call: {why}"),
            "erasedCount": erased,
        })),
    )
}

/// The rounds of [`subject_erase_response`]'s erasure. `tally` holds what was done, also when the
/// answer is a refusal.
struct ErasureRounds<'a> {
    state: &'a AppState,
    pool: &'a PgPool,
    audit: Option<&'a OwnAudit>,
    /// The longest the rounds together wait for the audit stores.
    wait: std::time::Duration,
    tenant: &'a str,
    named: Option<&'a str>,
    subject_name: &'a str,
    blind: &'a str,
    dry_run: bool,
}

impl ErasureRounds<'_> {
    async fn run(
        &self,
        between: &BetweenSearchAndErasure,
        tally: &mut ErasureTally,
    ) -> Result<(), ErasureRefusal> {
        // One wait budget for the audit records of all rounds.
        let deadline = tokio::time::Instant::now() + self.wait;
        for _ in 0..ERASURE_ROUNDS {
            let searched = self.deployments().await?;
            tally
                .scanned
                .extend(searched.iter().map(|d| d.as_str().to_owned()));
            let mut found = self.search(&searched, tally).await?;
            // A finished instance stays in its deployment after that retired. Only live
            // instances move, so the live set stays one search.
            let finished = self.finished_deployments().await?;
            let retired: Vec<PersistDeploymentId> = finished
                .iter()
                .filter(|d| !searched.contains(d))
                .cloned()
                .collect();
            for group in retired.chunks(FINISHED_SEARCH_GROUP) {
                let of_group = self.search(group, tally).await?;
                tally
                    .scanned
                    .extend(of_group.iter().map(|(d, _)| d.as_str().to_owned()));
                found.extend(of_group);
            }
            for (_, id) in &found {
                if !tally.matched.contains(id) {
                    tally.matched.push(*id);
                }
            }
            // A dry run only discloses, in one round.
            if self.dry_run {
                return Ok(());
            }
            between().await;
            self.settle_records(&found, deadline, tally).await?;
            self.erase_rows(&found, tally).await?;
            // A step that ran on while the state went has its records in the spool now, or fails
            // to commit.
            self.settle_records(&found, deadline, tally).await?;
            self.finish(&found, tally).await?;
            // An instance that moved during its erasure kept its subject rows under the new
            // deployment, and one moved into a deployment that joined meanwhile changes the set.
            if found.is_empty()
                && self.deployments().await? == searched
                && self.finished_deployments().await? == finished
            {
                return Ok(());
            }
        }
        Err(erasure_incomplete(
            "instances of the subject kept appearing while they were erased",
            tally.erased_count(),
        ))
    }

    async fn search(
        &self,
        deployments: &[PersistDeploymentId],
        tally: &ErasureTally,
    ) -> Result<Vec<(PersistDeploymentId, Uuid)>, ErasureRefusal> {
        find_subject_instances_in(self.pool, deployments, self.subject_name, self.blind)
            .await
            .map_err(|e| {
                if gave_up_on_a_lock(&e) {
                    erasure_incomplete(
                        &format!("a migration held the search: {e}"),
                        tally.erased_count(),
                    )
                } else {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(
                            serde_json::json!({ "error": format!("disclosure query failed: {e}") }),
                        ),
                    )
                }
            })
    }

    /// Waits until the stores whose content an erasure changes, the SQL store and the file store,
    /// hold what the engine database and the spool have of the instances found: a row still on its
    /// way would escape it. An attempt of such an instance that is not decided yet is waited for;
    /// records of other instances and the other stores are not.
    async fn settle_records(
        &self,
        found: &[(PersistDeploymentId, Uuid)],
        deadline: tokio::time::Instant,
        tally: &ErasureTally,
    ) -> Result<(), ErasureRefusal> {
        let Some(spool) = &self.state.audit_spool else {
            return Ok(());
        };
        if found.is_empty() {
            return Ok(());
        }
        let behind = |e: String| {
            erasure_incomplete(
                &format!("an audit store is behind the spool: {e}"),
                tally.erased_count(),
            )
        };
        // What the steps of every replica have handed over for these instances.
        if let Some(hand_over) = &self.state.hand_over {
            let ids: Vec<Uuid> = found.iter().map(|(_, id)| *id).collect();
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            hand_over
                .settle_instances(&ids, &["sql", "jsonl"], left)
                .await
                .map_err(|d| behind(d.message))?;
        }
        spool.barrier().await.map_err(|e| behind(e.to_string()))?;
        let through = spool.durable_through();
        let instances: Vec<String> = found.iter().map(|(_, id)| id.to_string()).collect();
        let shippers = [
            self.state.audit_sql_shipped.as_ref(),
            self.state.clear_records.file_shipper(),
        ];
        for shipper in shippers.into_iter().flatten() {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            shipper
                .settle_instances(&instances, through, left)
                .await
                .map_err(|d| behind(d.message))?;
        }
        Ok(())
    }

    /// For each instance, over every listed deployment with rows of it and the one it was found
    /// in: the recordings; then, when every recording is gone, the instance row and the aliases,
    /// and the audit rows are emptied. The subject rows stay.
    async fn erase_rows(
        &self,
        found: &[(PersistDeploymentId, Uuid)],
        tally: &mut ErasureTally,
    ) -> Result<(), ErasureRefusal> {
        use sutra_persistence::stores::{AliasStore, InstanceStore, PgAliasStore};

        let instances = PgInstanceStore::new(self.pool.clone());
        let aliases = PgAliasStore::new(self.pool.clone());
        let failed = |message: String| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": message })),
            )
        };

        // Recorded media first: every object a media audit event of these instances references
        // is deleted, and the event amended to say so. A reference that cannot be deleted fails
        // the erasure before anything else is touched, so a re-run (once the store is declared
        // or reachable) finishes it — the media is never left dangling behind an erased subject.
        let mut reached = Vec::with_capacity(found.len());
        for (found_in, id) in found {
            let mut of_instance = Vec::new();
            let mut deployments =
                match self.audit {
                    Some(audit) => audit.across.deployments_of(*id).await.map_err(|e| {
                        failed(format!("media lookup failed on instance {id}: {e}"))
                    })?,
                    None => Vec::new(),
                };
            if !deployments.contains(found_in) {
                deployments.push(found_in.clone());
            }
            for deployment in deployments {
                let rows = match self.audit {
                    Some(audit) => audit
                        .across
                        .list_media_for_instance(&deployment, *id)
                        .await
                        .map_err(|e| {
                            failed(format!("media lookup failed on instance {id}: {e}"))
                        })?,
                    None => Vec::new(),
                };
                let mut amended = Vec::new();
                for (row_id, payload) in rows {
                    let erasure = crate::media::erase_media(
                        &payload,
                        crate::media::ERASED_FOR_SUBJECT,
                        &self.state.object_stores,
                    );
                    match erasure.await {
                        Ok(payload) => amended.push((row_id, payload)),
                        Err(failures) => {
                            return Err((
                                StatusCode::INTERNAL_SERVER_ERROR,
                                Json(serde_json::json!({
                                    "error": format!(
                                        "erasure stopped on instance {id}: recorded media could \
                                         not be deleted (nothing of this instance was erased; \
                                         re-run once resolved)"
                                    ),
                                    "media": failures,
                                    "erasedCount": tally.erased_count(),
                                })),
                            ));
                        }
                    }
                }
                of_instance.push((deployment, amended));
            }
            reached.push(of_instance);
        }
        for ((found_in, id), of_instance) in found.iter().zip(reached) {
            let cascade = async {
                // `delete` is unconditional on `terminal_at`, which is what makes erasure reach
                // the instances terminal retention now keeps: a finished instance's variables
                // stay in `instance_state` for the whole retention window.
                instances.delete(found_in, *id).await?;
                aliases.delete(found_in, *id).await?;
                if let Some(audit) = self.audit {
                    for (deployment, amended) in &of_instance {
                        let done = audit
                            .across
                            .redact_instance(deployment, *id, amended)
                            .await?;
                        let emptied = tally.emptied.entry(*id).or_default();
                        emptied.own += done.own;
                        emptied.without_engine += done.without_engine;
                        emptied.former += done.former;
                    }
                    let others = audit.across.rows_of_other_engines(*id).await?;
                    tally.elsewhere.insert(*id, others);
                }
                Ok::<(), sutra_persistence::PersistenceError>(())
            };
            cascade
                .await
                .map_err(|e| failed(format!("erasure failed on instance {id}: {e}")))?;
        }
        Ok(())
    }

    /// The clear records of the instances in the audit files and the spool, then the subject
    /// rows: they go last, so a call that stops before finds the instances again.
    async fn finish(
        &self,
        found: &[(PersistDeploymentId, Uuid)],
        tally: &mut ErasureTally,
    ) -> Result<(), ErasureRefusal> {
        use sutra_persistence::stores::{PgSubjectIndexStore, SubjectIndexStore};

        if found.is_empty() {
            return Ok(());
        }
        if let Some(spool) = &self.state.audit_spool {
            let ids = found.iter().map(|(_, id)| id.to_string()).collect();
            let done =
                crate::audit_clear::erase_for_instances(&self.state.clear_records, spool, ids)
                    .await
                    .map_err(|e| {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({
                                "error": format!(
                                    "the clear records in the audit files and spool could not be \
                                     removed, repeat the call: {e}"
                                ),
                                "erasedCount": tally.erased_count(),
                            })),
                        )
                    })?;
            tally.clear_file_records += done.file_records;
            tally.clear_files_skipped.extend(done.files_skipped);
            tally.spool_quarantined.extend(done.spool_quarantined);
        }
        let subjects = PgSubjectIndexStore::new(self.pool.clone());
        for (deployment, id) in found {
            if let Err(e) = subjects.delete(deployment, *id).await {
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({
                        "error": format!("erasure failed on instance {id}: {e}")
                    })),
                ));
            }
            tally.record_erased(deployment, *id);
        }
        Ok(())
    }

    async fn deployments(&self) -> Result<Vec<PersistDeploymentId>, ErasureRefusal> {
        erasure_deployments(self.state, self.pool, self.tenant, self.named).await
    }

    /// The deployments that hold finished instances, and every one the audit database lists,
    /// whatever its owner: subject rows stay after an instance was purged, and its audit rows can
    /// be older than any deployment still known. A named deployment is searched alone.
    async fn finished_deployments(&self) -> Result<Vec<PersistDeploymentId>, ErasureRefusal> {
        if self.named.is_some() {
            return Ok(Vec::new());
        }
        let failed = |e: sutra_persistence::PersistenceError| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": format!("deployment enumeration failed: {e}") })),
            )
        };
        let mut deployments = PgInstanceStore::new(self.pool.clone())
            .finished_deployments()
            .await
            .map_err(failed)?;
        if let Some(audit) = self.audit {
            deployments.extend(audit.across.listed_deployments().await.map_err(failed)?);
        }
        deployments.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        deployments.dedup();
        Ok(deployments)
    }
}

async fn subject_erase_in_rounds(
    state: &AppState,
    body: serde_json::Value,
    by: &AdminActor,
    wait: std::time::Duration,
    between: &BetweenSearchAndErasure,
) -> (StatusCode, Json<serde_json::Value>) {
    // Required string fields — a missing / non-string field is a 400.
    let field = |key: &str| -> Result<String, (StatusCode, Json<serde_json::Value>)> {
        body.get(key)
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .ok_or_else(|| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "error": format!("'{key}' (string) is required") })),
                )
            })
    };
    let key_id = match field("keyId") {
        Ok(s) => s,
        Err(e) => return e,
    };
    let subject_name = match field("subjectName") {
        Ok(s) => s,
        Err(e) => return e,
    };
    let value = match field("value") {
        Ok(s) => s,
        Err(e) => return e,
    };
    let dry_run = body
        .get("dryRun")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    // deploymentId is OPTIONAL — omitted ⇒ tenant-wide: every active deployment of this tenant,
    // and every deployment that holds a finished instance.
    let scoped_deployment = body
        .get("deploymentId")
        .and_then(|v| v.as_str())
        .map(str::to_owned);

    let Some(pool) = state.pool.clone() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({ "error": "no persistence configured" })),
        );
    };
    let Some(provider) = state.key_provider.clone() else {
        return (
            StatusCode::PRECONDITION_FAILED,
            Json(serde_json::json!({
                "error": "blind-indexing is disabled (sutra.crypto.master-key unset) — no subjects are indexed"
            })),
        );
    };
    // The migration-stable blind is the same across a tenant's deployments (keyId-derived).
    let blind = match provider.blind_index_key(&key_id) {
        Ok(indexer) => indexer.blind(&value),
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": format!("index key derivation failed: {e}") })),
            )
        }
    };

    // The journal is in the SQL audit store, a database of its own. Without one there is nothing
    // to redact here (the file store is append-only), and the response says so.
    let audit = match own_audit(state).await {
        Ok(audit) => audit,
        Err(d) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "error": format!("nothing was erased: {}", d.message),
                })),
            )
        }
    };
    let rounds = ErasureRounds {
        state,
        pool: &pool,
        audit: audit.as_ref(),
        wait,
        tenant: &key_id,
        named: scoped_deployment.as_deref(),
        subject_name: &subject_name,
        blind: &blind,
        dry_run,
    };
    let mut tally = ErasureTally::default();
    let outcome = rounds.run(between, &mut tally).await;
    // Whatever the outcome, what was erased is recorded, once for each deployment.
    let recorded =
        record_subject_erasure(state, audit.as_ref(), by, &subject_name, &blind, &tally).await;
    if let Err(e) = &recorded {
        warn!(error = %e, "the SUBJECT_ERASED audit event failed");
    }
    if let Err(refusal) = outcome {
        return refusal;
    }
    if let Err(e) = recorded {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "error": format!("erasure completed but the SUBJECT_ERASED audit event failed: {e}"),
                "erasedCount": tally.erased_count(),
            })),
        );
    }

    let instance_ids: Vec<String> = tally.matched.iter().map(Uuid::to_string).collect();
    let mut answer = (
        StatusCode::OK,
        Json(serde_json::json!({
            "subjectName": subject_name,
            "tenantWide": scoped_deployment.is_none(),
            "deploymentsScanned": tally.scanned.len(),
            "erased": !dry_run,
            "matched": instance_ids.len(),
            "erasedCount": tally.erased_count(),
            "instanceIds": instance_ids,
            "auditRedacted": audit.is_some() && !dry_run,
            "clearFileRecordsErased": tally.clear_file_records,
            "reason": if audit.is_none() { Some("no SQL audit store") } else { None },
        })),
    );
    tally
        .report(&tally.matched.iter().copied().collect())
        .write(&mut answer.1 .0);
    if !tally.clear_files_skipped.is_empty() {
        answer.1 .0["clearFilesSkipped"] = serde_json::json!(tally.clear_files_skipped);
    }
    if !tally.spool_quarantined.is_empty() {
        answer.1 .0["spoolQuarantined"] = serde_json::json!(tally.spool_quarantined);
    }
    if !dry_run && state.audit_spool.is_none() && audit.is_none() {
        answer.1 .0["auditEvent"] = NO_AUDIT_STORE.into();
    }
    answer
}

/// The longest `settle` of `GET /admin/audit/position`.
const POSITION_SETTLE_MAX: std::time::Duration = std::time::Duration::from_secs(30);

/// `SUTRA.ADMIN.AUDIT.NO_STORE`: the audit position was asked of an engine with no audit store.
const ADMIN_AUDIT_NO_STORE: &str = "SUTRA.ADMIN.AUDIT.NO_STORE";

/// `GET /admin/audit/position`: how far the audit records have come into each store.
///
/// A record comes to a store by one of two ways: over this process's spool, or, where steps hand
/// their records over, over the table in the engine database.
///
/// With `settle=<ISO 8601 duration up to PT30S>`, the spool is first asked for a sync, so that
/// records nothing waited for are covered, and then every store is waited for, both within that
/// time: to reach the spool's number, and to have taken the rows that wait in the table.
/// `settled: true` says that everything done before the request can be read in every store,
/// whichever way it went; it is the only member that says so. `settled: false` says that the time
/// ran out or the spool could not sync.
///
/// A store's `lastRefs` holds the references of the records it accepted last, one for each way it
/// has accepted a record by, and is empty when it has accepted none. An observer that is sent the
/// records waits for every one of them after a settled answer, compares each as a whole and need
/// not know how many ways there are.
///
/// `durable`, `stores[].shipped` and `stores[].last` are numbers of the spool of the process that
/// answers, and of nothing else. A record that was handed over is in none of them, so equal
/// numbers do not say that the store has everything. `durable` is the highest record number the
/// spool has synced. A store's `shipped` says that every record up to it whose outcome is known is
/// stored, or was not for that store; only the interruption record of a call chain whose calls are
/// out is left out of it.
///
/// `handOver` says for each store, for every replica, how many rows wait in the table (`waiting`),
/// the id of that stream of records (`source`) and the reference of the last record the store took
/// from it (`last`, which is also in `lastRefs`). It is absent where nothing is handed over.
pub(crate) async fn audit_position_response(
    state: &AppState,
    params: &HashMap<String, String>,
) -> (StatusCode, Json<serde_json::Value>) {
    let settle = match params.get("settle") {
        None => None,
        Some(raw) => {
            let duration = Some(raw.as_str())
                .filter(|r| r.starts_with('P'))
                .and_then(|r| crate::config::parse_duration(r).ok())
                .filter(|d| *d <= POSITION_SETTLE_MAX);
            match duration {
                Some(duration) => Some(duration),
                None => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(serde_json::json!({
                            "error": format!(
                                "settle: '{raw}' is not an ISO 8601 duration up to PT30S"
                            ),
                        })),
                    )
                }
            }
        }
    };
    let Some(spool) = &state.audit_spool else {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "code": ADMIN_AUDIT_NO_STORE,
                "error": "this engine has no audit store",
            })),
        );
    };
    // A record that no step waited for may not be synced yet: ask for the sync first, so that
    // `durable` covers every record appended before the request.
    let deadline = settle.map(|timeout| tokio::time::Instant::now() + timeout);
    let synced = match deadline {
        None => false,
        Some(deadline) => matches!(
            tokio::time::timeout_at(deadline, spool.barrier()).await,
            Ok(Ok(()))
        ),
    };
    let durable = spool.durable_through();
    let settled = match deadline {
        None => None,
        Some(_) if !synced => Some(false),
        Some(deadline) => {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            let mut waits = tokio::task::JoinSet::new();
            for shipper in &state.clear_records.shippers {
                if let Some(hand_over) = &state.hand_over {
                    let (hand_over, sink) = (hand_over.clone(), shipper.sink().to_string());
                    waits.spawn(async move { hand_over.settle(&sink, left).await.is_ok() });
                }
                let shipper = shipper.clone();
                waits.spawn(async move { shipper.ship_through(durable, left).await.is_ok() });
            }
            let mut all = true;
            while let Some(reached) = waits.join_next().await {
                all &= reached.unwrap_or(false);
            }
            Some(all)
        }
    };
    // Read after the wait, so that it names the last record the wait covered or a later one.
    let handed = match &state.hand_over {
        None => None,
        Some(hand_over) => {
            match hand_over_position(hand_over, &state.clear_records.shippers).await {
                Ok(handed) => handed,
                Err(e) => {
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(serde_json::json!({
                            "error": format!("the rows handed over could not be read: {e}"),
                        })),
                    )
                }
            }
        }
    };
    let spool_id = spool.spool_id();
    let stores: Vec<serde_json::Value> = state
        .clear_records
        .shippers
        .iter()
        .enumerate()
        .map(|(index, shipper)| {
            let last = shipper.last_sent();
            // `handed` has one entry for each store, in the same order.
            let handed_last = handed
                .as_ref()
                .and_then(|entries| entries[index]["last"].as_str())
                .map(str::to_owned);
            let last_refs: Vec<String> = last
                .map(|n| format!("{spool_id}:{n}"))
                .into_iter()
                .chain(handed_last)
                .collect();
            serde_json::json!({
                "store": shipper.sink(),
                "shipped": shipper.reached_through(),
                "last": last,
                "lastRefs": last_refs,
            })
        })
        .collect();
    let mut body = serde_json::json!({
        "spoolId": spool_id,
        "durable": durable,
        "stores": stores,
    });
    if let Some(settled) = settled {
        body["settled"] = serde_json::Value::Bool(settled);
    }
    if let Some(handed) = handed {
        body["handOver"] = serde_json::Value::Array(handed);
    }
    (StatusCode::OK, Json(body))
}

/// The member `handOver` of the audit position: for each store, in the order of `stores`, what
/// waits in the engine database. `None` where no row can be there; an error where rows may be
/// there that this role cannot see.
async fn hand_over_position(
    hand_over: &crate::audit_hand_over::HandOverLink,
    shippers: &[sutra_channels::ShipperProgress],
) -> Result<Option<Vec<serde_json::Value>>, String> {
    use sutra_persistence::stores::HandOverSight;
    match hand_over.store.sight().await.map_err(|e| e.to_string())? {
        HandOverSight::Empty => return Ok(None),
        HandOverSight::Hidden => return Err(crate::audit_hand_over::HIDDEN_ROWS.to_string()),
        HandOverSight::Seen => {}
    }
    let (states, backlog) = tokio::try_join!(hand_over.store.state(), hand_over.store.backlog())
        .map_err(|e| e.to_string())?;
    let stores = shippers.iter().map(|shipper| {
        let sink = shipper.sink();
        let state = states.iter().find(|state| state.sink == sink);
        serde_json::json!({
            "store": sink,
            "source": state.map(|state| state.source.to_string()),
            "waiting": backlog.get(sink).map_or(0, |waiting| waiting.rows),
            "last": state.and_then(|state| state.last_reference.as_deref()),
        })
    });
    Ok(Some(stores.collect()))
}

/// `POST /admin/audit/clear-records/erase` ([`crate::audit_clear::erase`]).
pub(crate) async fn clear_records_erase_response(
    state: &AppState,
    body: serde_json::Value,
    by: &AdminActor,
) -> (StatusCode, Json<serde_json::Value>) {
    let live: Vec<String> = state
        .deployments
        .snapshot()
        .iter()
        .map(|d| d.value().to_string())
        .collect();
    let audit = match own_audit(state).await {
        Ok(audit) => audit,
        Err(d) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "error": format!("nothing was erased: {}", d.message),
                })),
            )
        }
    };
    crate::audit_clear::erase(
        &state.clear_records,
        state.audit_spool.as_ref(),
        audit.as_ref(),
        &live,
        &by.0,
        &body,
    )
    .await
}

/// The audit store as an engine route uses it, or the answer that refuses the call.
async fn audit_of_engines(
    state: &AppState,
) -> Result<OwnAudit, (StatusCode, Json<serde_json::Value>)> {
    let refused = |status, error: String| (status, Json(serde_json::json!({ "error": error })));
    match own_audit(state).await {
        Ok(Some(audit)) => Ok(audit),
        Ok(None) => Err(refused(
            StatusCode::CONFLICT,
            "this engine has no SQL audit store (sutra.audit.sql.url)".to_string(),
        )),
        Err(d) => Err(refused(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("nothing was changed: {}", d.message),
        )),
    }
}

/// Where the events of an act on an engine's rows go.
fn audit_row_events(state: &AppState) -> Option<crate::audit_engines::AuditRowEvents> {
    state
        .audit_spool
        .clone()
        .map(|spool| crate::audit_engines::AuditRowEvents {
            spool,
            sinks: state
                .clear_records
                .shippers
                .iter()
                .map(|shipper| shipper.sink().to_string())
                .collect(),
        })
}

/// `GET /admin/audit/engines` ([`crate::audit_engines::list`]).
pub(crate) async fn audit_engines_response(
    state: &AppState,
) -> (StatusCode, Json<serde_json::Value>) {
    match audit_of_engines(state).await {
        Ok(audit) => {
            crate::audit_engines::list(&audit.across, audit.owner, &audit.former, state.audit_rows)
                .await
        }
        Err(answer) => answer,
    }
}

/// `POST /admin/audit/engines/adopt` ([`crate::audit_engines::adopt_former`]).
pub(crate) async fn audit_engines_adopt_response(
    state: &AppState,
    body: serde_json::Value,
    by: &AdminActor,
) -> (StatusCode, Json<serde_json::Value>) {
    match audit_of_engines(state).await {
        Ok(audit) => {
            crate::audit_engines::adopt_former(
                &audit.across,
                &audit.former,
                state.audit_rows,
                audit_row_events(state).as_ref(),
                &by.0,
                &body,
            )
            .await
        }
        Err(answer) => answer,
    }
}

/// `POST /admin/audit/engines/remove` ([`crate::audit_engines::remove`]).
pub(crate) async fn audit_engines_remove_response(
    state: &AppState,
    body: serde_json::Value,
    by: &AdminActor,
) -> (StatusCode, Json<serde_json::Value>) {
    match audit_of_engines(state).await {
        Ok(audit) => {
            crate::audit_engines::remove(
                &audit.across,
                audit.owner,
                audit_row_events(state).as_ref(),
                &by.0,
                &body,
            )
            .await
        }
        Err(answer) => answer,
    }
}

/// The metadata-only `SUTRA.SUBJECT_ERASED` events, one for each deployment with erased instances
/// — NO cleartext PII (the blind is an HMAC). Every event is tried; the first failure is returned.
async fn record_subject_erasure(
    state: &AppState,
    audit: Option<&OwnAudit>,
    by: &AdminActor,
    subject_name: &str,
    blind: &str,
    tally: &ErasureTally,
) -> Result<(), String> {
    use sutra_persistence::stores::AuditEventRow;

    let mut outcome = Ok(());
    // An instance erased under two deployments is counted in the first one's event only.
    let mut counted = std::collections::BTreeSet::new();
    for erased in tally.erased.values() {
        let mut detail = serde_json::json!({
            "subjectName": subject_name,
            "blind": blind,
            "erasedCount": erased.len(),
            "by": by.0,
        });
        let first: std::collections::BTreeSet<Uuid> = erased
            .iter()
            .map(|(_, id)| *id)
            .filter(|id| counted.insert(*id))
            .collect();
        tally.report(&first).write(&mut detail);
        // instance_id = None (a deployment-level event); NULLs are distinct in the (deployment,
        // instance, seq) unique index, so seq 0 never collides across erasures.
        let event = AuditEventRow {
            deployment: erased[0].0.clone(),
            instance_id: None,
            seq: 0,
            at: time::OffsetDateTime::now_utc(),
            event_type: "SUTRA.SUBJECT_ERASED".to_string(),
            node_id: None,
            diagnostic_code: None,
            diagnostic_json: Some(detail.to_string()),
            payload_json: "{}".to_string(),
            spool_ref: None,
            attempt: None,
            undecided: None,
            masked_json: None,
            redaction_off: false,
            point: None,
            point_key: None,
            fields_json: None,
            correlation_json: None,
            trace_id: None,
        };
        let store = state.audit_routes.for_admin(erased[0].0.as_str(), None);
        let recorded = record_admin_event(
            state.audit_spool.as_ref(),
            audit.map(|a| &a.store),
            store.as_deref(),
            &event,
        )
        .await;
        outcome = outcome.and(recorded.map(|_| ()));
    }
    outcome
}

/// A minimal, persistence-less [`AppState`] for in-crate tests (the admin-gate tests build
/// the admin router over it). Ready, no live deployments, no pool — enough for the activation-status
/// route to answer `200` while the gate decides the request's fate.
#[cfg(test)]
pub(crate) fn app_state_for_test() -> AppState {
    AppState {
        ready: Arc::new(AtomicBool::new(true)),
        deployments: LiveDeploymentSet::new(Vec::new()),
        deploy_status: Arc::new(std::sync::RwLock::new(Default::default())),
        api_specs: Arc::new(std::sync::RwLock::new(Default::default())),
        node_indexes: Arc::new(std::sync::RwLock::new(Default::default())),
        pool: None,
        deploy: None,
        key_provider: None,
        engine: None,
        instance_retention: crate::bridge::DEFAULT_INSTANCE_RETENTION,
        audit_pool: None,
        audit_identity: None,
        object_stores: Default::default(),
        audit_spool: None,
        audit_sql_shipped: None,
        audit_resolver: None,
        hand_over: None,
        step_database: None,
        audit_routes: Default::default(),
        clear_records: Default::default(),
        audit_rows: Default::default(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn the_boot_settings_win_over_the_environment() {
        let mut config = EngineConfig::default();
        for var in ["SUTRA_DB_MIGRATIONS", "SUTRA_AUDIT_DB_MIGRATIONS"] {
            assert_eq!(migration_roots(&config, var), migration_roots_from_env(var));
        }

        let tick = std::time::Duration::from_millis(7);
        config.boot = crate::config::BootSettings {
            migration_roots: Some(vec![PathBuf::from("given")]),
            timer_tick: Some(tick),
        };

        for var in ["SUTRA_DB_MIGRATIONS", "SUTRA_AUDIT_DB_MIGRATIONS"] {
            assert_eq!(migration_roots(&config, var), [PathBuf::from("given")]);
        }
        assert_eq!(timer_tick(&config), tick);
    }

    /// The answer of `GET /admin/audit/position` of an engine with no audit store, with and
    /// without the admin key.
    async fn position_of_no_store(
        key: Option<&str>,
        query: &str,
    ) -> (StatusCode, serde_json::Value) {
        use tower::ServiceExt;

        let gate = crate::admin::AdminGate::from_config(&crate::config::AdminAuthConfig {
            auth_scheme: Some("apikey".to_string()),
            auth_key_ref: Some("position-key".to_string()),
            ..Default::default()
        })
        .expect("gate");
        let mut request = axum::http::Request::builder()
            .method("GET")
            .uri(format!("/admin/audit/position{query}"));
        if let Some(key) = key {
            request = request.header("X-API-Key", key);
        }
        let response = crate::admin::admin_router(app_state_for_test(), gate)
            .oneshot(request.body(axum::body::Body::empty()).expect("request"))
            .await
            .expect("answer");
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, serde_json::from_slice(&body).unwrap_or_default())
    }

    #[tokio::test]
    async fn position_needs_admin() {
        assert!(PLATFORM_ROUTES.contains(&("GET", "/admin/audit/position")));
        let (status, _) = position_of_no_store(None, "").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = position_of_no_store(Some("wrong"), "").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn position_without_a_store_is_refused() {
        for query in ["", "?settle=PT1S"] {
            let (status, body) = position_of_no_store(Some("position-key"), query).await;
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(body["code"], "SUTRA.ADMIN.AUDIT.NO_STORE", "{body}");
        }
        for query in ["?settle=1", "?settle=PT31S", "?settle=soon"] {
            let (status, body) = position_of_no_store(Some("position-key"), query).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        }
    }

    /// A test store of the audit position: keeps the numbers it accepts, refuses while told to.
    struct PositionStore {
        name: &'static str,
        accepted: std::sync::Mutex<Vec<u64>>,
        refuses: AtomicBool,
    }

    impl PositionStore {
        fn named(name: &'static str, refuses: bool) -> Arc<PositionStore> {
            Arc::new(PositionStore {
                name,
                accepted: Default::default(),
                refuses: AtomicBool::new(refuses),
            })
        }

        fn accepted(&self) -> Vec<u64> {
            self.accepted.lock().expect("accepted").clone()
        }
    }

    impl sutra_channels::AuditSink for PositionStore {
        fn name(&self) -> &str {
            self.name
        }
        fn ship<'a>(
            &'a self,
            _spool_id: &'a str,
            records: &'a [sutra_channels::SpoolRecord],
        ) -> sutra_channels::BoxFuture<'a, Result<(), sutra_channels::Diagnostic>> {
            let result = if self.refuses.load(std::sync::atomic::Ordering::SeqCst) {
                Err(sutra_channels::Diagnostic::error(
                    sutra_channels::AUDIT_SINK_WRITE_FAILED,
                    "refused",
                ))
            } else {
                let mut accepted = self.accepted.lock().expect("accepted");
                accepted.extend(records.iter().map(|r| r.n));
                Ok(())
            };
            Box::pin(async move { result })
        }
    }

    /// A spool that syncs only when asked to, its shippers, and the state that answers for them.
    struct Positioned {
        dir: std::path::PathBuf,
        spool: sutra_channels::AuditSpool,
        shippers: Vec<sutra_channels::ShipperHandle>,
        state: AppState,
    }

    impl Positioned {
        fn open(
            stores: &[Arc<PositionStore>],
            faults: Option<Arc<sutra_channels::audit_spool::SpoolFaultInjector>>,
        ) -> Positioned {
            let dir = std::env::temp_dir().join(format!("sutra-position-{}", uuid::Uuid::new_v4()));
            let spool = sutra_channels::AuditSpool::open_with_faults(
                sutra_channels::AuditSpoolConfig {
                    dir: dir.clone(),
                    sync_linger: std::time::Duration::from_secs(10),
                    sinks: stores.iter().map(|s| s.name.to_string()).collect(),
                    ..Default::default()
                },
                faults,
            )
            .expect("spool opens");
            let shippers: Vec<_> = stores
                .iter()
                .map(|store| {
                    sutra_channels::spawn_audit_shipper(
                        &tokio::runtime::Handle::current(),
                        &spool,
                        Arc::clone(store) as Arc<dyn sutra_channels::AuditSink>,
                        sutra_channels::ShipperConfig {
                            batch_linger: std::time::Duration::ZERO,
                            backoff_max: std::time::Duration::from_millis(200),
                            ..Default::default()
                        },
                    )
                })
                .collect();
            let mut state = app_state_for_test();
            state.audit_spool = Some(spool.sender());
            state.clear_records.shippers = shippers.iter().map(|s| s.progress()).collect();
            Positioned {
                dir,
                spool,
                shippers,
                state,
            }
        }

        fn append(
            &self,
            sink: &str,
            event_type: &str,
            attempt: Option<&sutra_channels::AuditAttempt>,
        ) {
            self.spool.sender().append(sutra_channels::AuditEvent {
                sink: sink.to_string(),
                deployment_id: "deployment".to_string(),
                instance_id: "instance".to_string(),
                event_type: event_type.to_string(),
                payload_json: "{}".to_string(),
                attempt: attempt.cloned(),
                ..Default::default()
            });
        }

        async fn position(&self, settle: &str) -> serde_json::Value {
            let params = HashMap::from([("settle".to_string(), settle.to_string())]);
            let (status, Json(body)) = audit_position_response(&self.state, &params).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            body
        }

        async fn close(self) {
            for shipper in self.shippers {
                shipper.shutdown(std::time::Duration::from_secs(1)).await;
            }
            self.spool.shutdown().expect("spool closes");
            let _ = std::fs::remove_dir_all(self.dir);
        }
    }

    /// `lastRefs` of one store: the reference of record `n` of the answer's spool.
    fn assert_last_ref(body: &serde_json::Value, store: usize, n: u64) {
        let spool_id = body["spoolId"].as_str().expect("the spool id");
        assert_eq!(
            body["stores"][store]["lastRefs"],
            serde_json::json!([format!("{spool_id}:{n}")]),
            "{body}"
        );
    }

    fn assert_no_last_ref(body: &serde_json::Value, store: usize) {
        assert_eq!(
            body["stores"][store]["lastRefs"],
            serde_json::json!([]),
            "{body}"
        );
    }

    fn position_attempt(base: u32) -> sutra_channels::AuditAttempt {
        sutra_channels::AuditAttempt {
            id: uuid::Uuid::new_v4().to_string(),
            base,
            at: "2027-01-01T00:00:00Z".to_string(),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_settled_position_covers_what_was_not_synced() {
        let store = PositionStore::named("jsonl", false);
        let positioned = Positioned::open(&[Arc::clone(&store)], None);
        let attempt = position_attempt(0);
        let tracker = sutra_channels::AuditAttemptTracker::new();
        tracker.register("deployment", "instance", &attempt);
        positioned.append("jsonl", "NODE_LEFT", None);
        positioned.append("jsonl", "NODE_LEFT", Some(&attempt));
        tracker.settle(&positioned.spool.sender(), true);

        let body = positioned.position("PT5S").await;
        assert_eq!(body["settled"], true, "{body}");
        assert_eq!(body["durable"], 3, "{body}");
        assert_eq!(body["stores"][0]["shipped"], 3, "{body}");
        assert_eq!(body["stores"][0]["last"], 2, "{body}");
        assert_last_ref(&body, 0, 2);
        assert_eq!(store.accepted(), vec![1, 2]);
        positioned.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_settled_position_does_not_wait_for_a_chain_in_flight() {
        let store = PositionStore::named("jsonl", false);
        let positioned = Positioned::open(&[Arc::clone(&store)], None);
        let interruption = position_attempt(sutra_channels::audit_attempts::INTERRUPTION_BASE);
        positioned.append("jsonl", "SUTRA.INSTANCE_INTERRUPTED", Some(&interruption));
        positioned.append("jsonl", "NODE_LEFT", None);

        let body = positioned.position("PT5S").await;
        assert_eq!(body["settled"], true, "{body}");
        assert_eq!(body["stores"][0]["shipped"], 2, "{body}");
        assert_eq!(body["durable"], 2, "{body}");
        assert_eq!(store.accepted(), vec![2]);
        assert_last_ref(&body, 0, 2);
        assert_eq!(positioned.shippers[0].shipped_through(), 0);
        positioned.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_position_whose_spool_cannot_sync_is_not_settled() {
        let faults = Arc::new(sutra_channels::audit_spool::SpoolFaultInjector::default());
        let store = PositionStore::named("jsonl", false);
        let positioned = Positioned::open(&[store], Some(Arc::clone(&faults)));
        faults.fail_next_syncs(u64::MAX);
        positioned.append("jsonl", "NODE_LEFT", None);

        let body = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            positioned.position("PT1S"),
        )
        .await
        .expect("an answer within 3 s");
        assert_eq!(body["settled"], false, "{body}");
        assert_no_last_ref(&body, 0);
        faults.fail_next_syncs(0);
        positioned.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_position_waits_for_a_running_step() {
        let store = PositionStore::named("jsonl", false);
        let positioned = Positioned::open(&[Arc::clone(&store)], None);
        let attempt = position_attempt(0);
        let tracker = sutra_channels::AuditAttemptTracker::new();
        tracker.register("deployment", "instance", &attempt);
        positioned.append("jsonl", "NODE_LEFT", Some(&attempt));

        let body = positioned.position("PT1S").await;
        assert_eq!(body["settled"], false, "{body}");
        assert_no_last_ref(&body, 0);

        tracker.settle(&positioned.spool.sender(), true);
        let body = positioned.position("PT5S").await;
        assert_eq!(body["settled"], true, "{body}");
        assert_last_ref(&body, 0, 1);
        assert_eq!(store.accepted(), vec![1]);
        positioned.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_settled_position_covers_every_store() {
        let sql = PositionStore::named("sql", false);
        let files = PositionStore::named("jsonl", true);
        let positioned = Positioned::open(&[Arc::clone(&sql), Arc::clone(&files)], None);
        positioned.append("sql", "NODE_LEFT", None);
        positioned.append("jsonl", "NODE_LEFT", None);

        let body = positioned.position("PT1S").await;
        assert_eq!(body["settled"], false, "{body}");
        let durable = body["durable"].as_u64().expect("durable");
        assert_eq!(body["stores"][0]["shipped"], durable, "{body}");
        assert!(
            body["stores"][1]["shipped"].as_u64().expect("shipped") < durable,
            "{body}"
        );
        assert_last_ref(&body, 0, 1);
        assert_no_last_ref(&body, 1);

        files
            .refuses
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let body = positioned.position("PT30S").await;
        assert_eq!(body["settled"], true, "{body}");
        assert_eq!(body["stores"][0]["last"], 1, "{body}");
        assert_eq!(body["stores"][1]["last"], 2, "{body}");
        assert_last_ref(&body, 0, 1);
        assert_last_ref(&body, 1, 2);
        positioned.close().await;
    }

    #[test]
    fn history_shows_the_point_members() {
        let mut record = AuditEventRecord {
            id: 1,
            seq: 14,
            ordinal: Some(3),
            at: time::OffsetDateTime::UNIX_EPOCH,
            event_type: "POINT".into(),
            node_id: Some("LogReply".into()),
            diagnostic_code: None,
            diagnostic_json: None,
            payload_json: "{}".into(),
            attempt: None,
            undecided: None,
            masked_json: None,
            redaction_off: false,
            clear_erased_at: None,
            point: Some("in.partner.reply".into()),
            point_key: Some("A-17".into()),
            fields_json: Some(r#"{"orderRef":"A-17"}"#.into()),
            correlation_json: Some(r#"{"OrderRef":"A-17"}"#.into()),
            trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".into()),
        };
        let event = audit_event_json(&record);
        assert_eq!(event["point"], "in.partner.reply");
        assert_eq!(event["key"], "A-17");
        assert_eq!(event["fields"], serde_json::json!({ "orderRef": "A-17" }));
        assert_eq!(
            event["correlation"],
            serde_json::json!({ "OrderRef": "A-17" })
        );
        assert_eq!(event["traceId"], "4bf92f3577b34da6a3ce929d0e0e4736");

        record.point = None;
        record.event_type = "NODE_LEFT".into();
        let event = audit_event_json(&record);
        for member in ["point", "key", "fields", "correlation", "traceId"] {
            assert!(event.get(member).is_none(), "{member}: {event}");
        }
    }

    /// Drift gate: the committed `openapi/platform.yaml` path set must EXACTLY match
    /// the canonical [`PLATFORM_ROUTES`] table — no missing, no extra. Adding a platform route
    /// without documenting it (or vice-versa) fails here.
    #[tokio::test]
    async fn the_engine_routes_have_the_admin_gate() {
        use tower::ServiceExt;

        let gate = crate::admin::AdminGate::from_config(&crate::config::AdminAuthConfig {
            auth_scheme: Some("apikey".to_string()),
            auth_key_ref: Some("engine-routes-key".to_string()),
            ..Default::default()
        })
        .expect("gate");
        for (method, path) in [
            ("GET", "/admin/audit/engines"),
            ("POST", "/admin/audit/engines/adopt"),
            ("POST", "/admin/audit/engines/remove"),
        ] {
            assert!(PLATFORM_ROUTES.contains(&(method, path)), "{path}");
            // With the key the handler answers: this engine has no SQL audit store.
            for (key, expected) in [
                (None, StatusCode::UNAUTHORIZED),
                (Some("engine-routes-key"), StatusCode::CONFLICT),
            ] {
                let mut request = axum::http::Request::builder()
                    .method(method)
                    .uri(path)
                    .header("Content-Type", "application/json");
                if let Some(key) = key {
                    request = request.header("X-API-Key", key);
                }
                let request = request.body(axum::body::Body::from("{}")).expect("request");
                let response = crate::admin::admin_router(app_state_for_test(), gate.clone())
                    .oneshot(request)
                    .await
                    .expect("answer");
                assert_eq!(response.status(), expected, "{method} {path}");
            }
        }
    }

    #[test]
    fn openapi_platform_spec_matches_the_route_table() {
        let spec_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(3) // crates/sutra-engine -> crates -> rust -> <repo root>
            .expect("repo root")
            .join("openapi/platform.yaml");
        let text = std::fs::read_to_string(&spec_path)
            .unwrap_or_else(|e| panic!("read {}: {e}", spec_path.display()));
        let doc: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(&text).expect("parse platform.yaml");

        let methods = ["get", "post", "put", "delete", "patch"];
        let mut spec: Vec<(String, String)> = Vec::new();
        for (path, ops) in doc
            .get("paths")
            .and_then(|p| p.as_mapping())
            .expect("paths mapping")
        {
            let path = path.as_str().expect("path is a string");
            for (method, _op) in ops.as_mapping().expect("operations mapping") {
                let m = method.as_str().unwrap_or_default();
                if methods.contains(&m) {
                    spec.push((m.to_uppercase(), path.to_string()));
                }
            }
        }
        spec.sort();

        let mut table: Vec<(String, String)> = PLATFORM_ROUTES
            .iter()
            .map(|(m, p)| ((*m).to_string(), (*p).to_string()))
            .collect();
        table.sort();

        assert_eq!(
            spec, table,
            "openapi/platform.yaml drifted from PLATFORM_ROUTES (server.rs) — update the spec + the \
             route table together"
        );
    }

    fn vars(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn names(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    // ---- redaction projection (tier-1, no DB — the security-critical part) -----------------

    /// Tenant-wide erasure must reach deployments served from a watched directory, which never
    /// appear in the deployment archive table — and must not reach another tenant's deployments.
    #[test]
    fn tenant_erasure_covers_live_deployments_whatever_their_source() {
        let live: crate::migrate::SharedNodeIndex = Arc::new(std::sync::RwLock::new(
            [
                ("dep-watched", "acme"),
                ("dep-other", "globex"),
                ("dep-both", "acme"),
            ]
            .into_iter()
            .map(|(id, tenant)| {
                (
                    id.to_owned(),
                    Arc::new(crate::migrate::DeploymentNodeIndex::default().with_tenant(tenant)),
                )
            })
            .collect(),
        ));
        let archived = vec![
            ("dep-both".to_owned(), "acme".to_owned()),
            ("dep-replica".to_owned(), "acme".to_owned()),
            ("dep-x".to_owned(), "globex".to_owned()),
        ];
        assert_eq!(
            tenant_deployments("acme", &live, archived),
            vec!["dep-both", "dep-replica", "dep-watched"]
        );
        assert_eq!(
            tenant_deployments("acme", &live, Vec::new()),
            vec!["dep-both", "dep-watched"],
            "an empty archive table (watched directory) still covers the live deployments"
        );
    }

    #[test]
    fn inspect_projection_redacts_sensitive_variable_values() {
        let snapshot = InstanceSnapshot::of_suspended(
            "pay",
            "dep-0123456789abcdef01234567",
            names(&["S"]),
            vars(&[("ssn", "000-00-0000"), ("amount", "42")]),
            names(&["W"]),
            "",
            0,
        )
        .with_sensitive(names(&["ssn"]));

        let body = inspect_projection(Uuid::nil(), &snapshot);

        // The sensitive value is replaced by the placeholder; the non-sensitive one is shown.
        assert_eq!(
            body["variables"]["ssn"],
            serde_json::json!(REDACTED_PLACEHOLDER)
        );
        assert_eq!(body["variables"]["amount"], serde_json::json!("42"));
        // Belt-and-braces: the raw secret must not appear ANYWHERE in the rendered body.
        assert!(
            !body.to_string().contains("000-00-0000"),
            "sensitive value leaked into the inspect projection"
        );
        // Structural fields survive.
        assert_eq!(body["status"], serde_json::json!("SUSPENDED"));
        assert_eq!(
            body["deploymentId"],
            serde_json::json!("dep-0123456789abcdef01234567")
        );
        assert_eq!(body["waitingNodes"], serde_json::json!(["W"]));
        assert_eq!(body["sensitive"], serde_json::json!(["ssn"]));
    }

    #[test]
    fn inspect_projection_reports_a_failed_instance_by_code_and_never_by_detail() {
        // P0-4 visibility: `GET /sutra/instances/{id}` shows FAILED and names the stable code.
        // The DETAIL is deliberately absent — it can quote business data, and this route is the
        // UNAUTHENTICATED operate surface (the admin path reads the snapshot for the rest).
        let snapshot = InstanceSnapshot::of_suspended(
            "pay",
            "dep-0123456789abcdef01234567",
            names(&["S"]),
            vars(&[("amount", "42")]),
            names(&["W"]),
            "",
            0,
        )
        .with_failure(
            "SUTRA.RUNTIME.TASK.UNCAUGHT",
            "debtor account 'GB33BUKB20201555555555' was rejected",
        );

        let body = inspect_projection(Uuid::nil(), &snapshot);

        assert_eq!(body["status"], serde_json::json!("FAILED"));
        assert_eq!(
            body["failureCode"],
            serde_json::json!("SUTRA.RUNTIME.TASK.UNCAUGHT")
        );
        assert!(
            !body.to_string().contains("GB33BUKB"),
            "the failure detail must not reach the unauthenticated operate surface"
        );
        // The frontier it died at is still reported — that is what an operator needs.
        assert_eq!(body["waitingNodes"], serde_json::json!(["W"]));
    }

    #[test]
    fn a_healthy_instance_projects_no_failure_code() {
        let snapshot = InstanceSnapshot::of_suspended(
            "pay",
            "dep-0123456789abcdef01234567",
            names(&["S"]),
            vars(&[]),
            names(&["W"]),
            "",
            0,
        );
        assert!(inspect_projection(Uuid::nil(), &snapshot)
            .get("failureCode")
            .is_none());
    }

    #[test]
    fn inspect_projection_lists_a_completed_node_once() {
        // A process with a compensation boundary stores an entry for each repeated completion.
        let snapshot = InstanceSnapshot::of_suspended(
            "pay",
            "dep-0123456789abcdef01234567",
            names(&["S", "book", "S", "undoBook", "book"]),
            BTreeMap::new(),
            names(&["W"]),
            "",
            0,
        );

        let body = inspect_projection(Uuid::nil(), &snapshot);

        assert_eq!(
            body["completedNodes"],
            serde_json::json!(["S", "book", "undoBook"])
        );
    }

    #[test]
    fn inspect_projection_shows_all_when_nothing_is_sensitive() {
        let snapshot = InstanceSnapshot::of_suspended(
            "pay",
            "dep-0123456789abcdef01234567",
            names(&["S"]),
            vars(&[("amount", "42")]),
            names(&["W"]),
            "",
            0,
        );

        let body = inspect_projection(Uuid::nil(), &snapshot);

        assert_eq!(body["variables"]["amount"], serde_json::json!("42"));
        assert!(body["sensitive"].as_array().unwrap().is_empty());
    }

    #[test]
    fn inspect_projection_shows_the_masked_companion_in_place_of_the_raw_payload() {
        // Intake stored the raw payload AND its DLP-masked projection (`payload.redacted`).
        let snapshot = InstanceSnapshot::of_suspended(
            "pay",
            "dep-0123456789abcdef01234567",
            names(&["S"]),
            vars(&[
                ("payload", "{\"pan\":\"4111111111111111\",\"note\":\"hi\"}"),
                (
                    "payload.redacted",
                    "{\"pan\":\"[REDACTED]\",\"note\":\"hi\"}",
                ),
                ("amount", "42"),
            ]),
            names(&["W"]),
            "",
            0,
        );

        let body = inspect_projection(Uuid::nil(), &snapshot);

        // `payload` is shown AS its masked companion, never the raw value.
        assert_eq!(
            body["variables"]["payload"],
            serde_json::json!("{\"pan\":\"[REDACTED]\",\"note\":\"hi\"}")
        );
        // The companion is internal — not surfaced under its own name.
        assert!(body["variables"].get("payload.redacted").is_none());
        // Unrelated variables are unaffected.
        assert_eq!(body["variables"]["amount"], serde_json::json!("42"));
        // The raw PAN must not leak anywhere in the rendered body.
        assert!(
            !body.to_string().contains("4111111111111111"),
            "raw payload leaked past the masked companion"
        );
    }

    // ---- instance history paging + rendering (tier-1, no DB) -------------------------------

    #[test]
    fn history_paging_defaults_and_clamps() {
        let empty = HashMap::new();
        assert_eq!(
            history_paging(&empty),
            (HistoryCursor::Ordinal(0), AUDIT_HISTORY_PAGE_DEFAULT)
        );

        let params = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect()
        };
        assert_eq!(
            history_paging(&params(&[("afterSeq", "17"), ("limit", "5")])),
            (HistoryCursor::Seq(17), 5)
        );
        // The ordinal cursor wins when both are given.
        assert_eq!(
            history_paging(&params(&[("afterSeq", "17"), ("afterOrdinal", "9")])).0,
            HistoryCursor::Ordinal(9)
        );
        // A page bigger than the ceiling is clamped, not honoured — one request must never
        // materialise a long-lived instance's whole journal (each row can carry a payload).
        assert_eq!(
            history_paging(&params(&[("limit", "99999")])).1,
            AUDIT_HISTORY_PAGE_MAX
        );
        assert_eq!(history_paging(&params(&[("limit", "0")])).1, 1);
        // Garbage falls back to the defaults rather than 400-ing a read-only surface.
        assert_eq!(
            history_paging(&params(&[("afterSeq", "abc"), ("limit", "-3")])),
            (HistoryCursor::Seq(0), 1)
        );
    }

    #[test]
    fn audit_event_json_parses_json_columns_and_degrades_readably() {
        let record = AuditEventRecord {
            id: 7,
            seq: 3,
            ordinal: Some(3),
            at: time::OffsetDateTime::UNIX_EPOCH,
            event_type: "NODE_LEFT".to_owned(),
            node_id: Some("Approve".to_owned()),
            diagnostic_code: Some("SUTRA.RUNTIME.TASK.UNCAUGHT".to_owned()),
            diagnostic_json: Some("{\"message\":\"boom\"}".to_owned()),
            payload_json: "{\"amount\":42}".to_owned(),
            attempt: None,
            undecided: None,
            masked_json: None,
            redaction_off: false,
            clear_erased_at: None,
            point: None,
            point_key: None,
            fields_json: None,
            correlation_json: None,
            trace_id: None,
        };
        let body = audit_event_json(&record);
        assert!(body.get("attempt").is_none() && body.get("undecided").is_none());
        assert!(body.get("masked").is_none() && body.get("redactionOff").is_none());
        let mut passed = record.clone();
        passed.redaction_off = true;
        passed.attempt = Some(sutra_persistence::stores::AuditRowAttempt {
            id: "a-1".to_owned(),
            base: 2,
            at: time::OffsetDateTime::UNIX_EPOCH,
        });
        passed.undecided = Some("behind".to_owned());
        passed.masked_json = Some(r#"[{"in":"payload","code":"C"}]"#.to_owned());
        let marked = audit_event_json(&passed);
        assert_eq!(
            marked["masked"],
            serde_json::json!([{"in": "payload", "code": "C"}])
        );
        assert_eq!(
            marked["attempt"],
            serde_json::json!({"id": "a-1", "base": 2, "at": "1970-01-01T00:00:00Z"})
        );
        assert_eq!(marked["undecided"], "behind");
        assert_eq!(marked["redactionOff"], true);
        assert_eq!(body["seq"], serde_json::json!(3));
        assert_eq!(body["eventType"], serde_json::json!("NODE_LEFT"));
        assert_eq!(body["nodeId"], serde_json::json!("Approve"));
        // JSON columns come back as JSON, not as escaped strings.
        assert_eq!(body["payload"]["amount"], serde_json::json!(42));
        assert_eq!(body["diagnostic"]["message"], serde_json::json!("boom"));

        // A row whose payload is not JSON still renders — as a string, never as a failed page.
        let mut odd = record.clone();
        odd.payload_json = "not json at all".to_owned();
        odd.diagnostic_json = None;
        let body = audit_event_json(&odd);
        assert_eq!(body["payload"], serde_json::json!("not json at all"));
        assert_eq!(body["diagnostic"], serde_json::Value::Null);
    }

    /// A redacted audit row (post-GDPR-erasure) renders as an empty object, and the trail row
    /// itself survives — the property the retention purge deliberately does not disturb.
    #[test]
    fn audit_event_json_renders_a_redacted_payload_as_an_empty_object() {
        let record = AuditEventRecord {
            id: 1,
            seq: 1,
            ordinal: Some(1),
            at: time::OffsetDateTime::UNIX_EPOCH,
            event_type: "NODE_ENTERED".to_owned(),
            node_id: None,
            diagnostic_code: None,
            diagnostic_json: None,
            payload_json: "{}".to_owned(),
            attempt: None,
            undecided: None,
            masked_json: None,
            redaction_off: false,
            clear_erased_at: None,
            point: None,
            point_key: None,
            fields_json: None,
            correlation_json: None,
            trace_id: None,
        };
        let body = audit_event_json(&record);
        assert_eq!(body["payload"], serde_json::json!({}));
        assert_eq!(body["eventType"], serde_json::json!("NODE_ENTERED"));
    }

    // ---- the operate surface over retained terminal instances (docker) ----------------------
    //
    // These drive the `pub(crate)` handlers directly against a real migrated database — the same
    // code path the router calls, minus the socket. They are the endpoint-level half of P1-2; the
    // store-level half lives in `sutra-persistence`'s pg suite.

    #[cfg(test)]
    mod retention_docker {
        use std::sync::atomic::AtomicU32;
        use std::sync::OnceLock;

        use sqlx::postgres::PgPoolOptions;
        use sqlx::PgPool;
        use sutra_persistence::stores::{AuditEventRow, InstanceState};
        use sutra_persistence::DeploymentId as PersistDeploymentId;
        use uuid::Uuid;

        use super::*;

        const DEP: &str = "dep-000000000000000000000042";

        static CONTAINER: OnceLock<(
            testcontainers::Container<testcontainers_modules::postgres::Postgres>,
            u16,
        )> = OnceLock::new();
        static DB_SEQ: AtomicU32 = AtomicU32::new(0);

        fn container_port() -> u16 {
            let (_, port) = CONTAINER.get_or_init(|| {
                // The blocking testcontainers runner drives its own runtime — start it on a
                // dedicated OS thread so we never enter it from inside a tokio worker.
                std::thread::spawn(|| {
                    use testcontainers::runners::SyncRunner;
                    use testcontainers::ImageExt;
                    let container = testcontainers_modules::postgres::Postgres::default()
                        .with_tag("16-alpine")
                        .start()
                        .expect("start postgres:16-alpine (docker required)");
                    sutra_testkit::reap_on_exit(container.id());
                    let port = container.get_host_port_ipv4(5432).expect("mapped 5432");
                    (container, port)
                })
                .join()
                .expect("container bootstrap thread")
            });
            *port
        }

        async fn fresh_pool() -> PgPool {
            let port = container_port();
            let admin = PgPoolOptions::new()
                .max_connections(1)
                .connect(&format!(
                    "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
                ))
                .await
                .expect("admin pool");
            let db = format!(
                "retention_it_{}",
                DB_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            );
            sqlx::query(&format!("CREATE DATABASE {db}"))
                .execute(&admin)
                .await
                .expect("create database");
            drop(admin);

            let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .ancestors()
                .nth(3)
                .expect("repo root")
                .to_path_buf();
            let roots = [
                repo.join("rust/crates/sutra-persistence/migrations/shipped/core"),
                repo.join("rust/crates/sutra-persistence/migrations/shipped/audit"),
            ];
            let root_refs: Vec<&std::path::Path> = roots.iter().map(PathBuf::as_path).collect();
            let scripts =
                sutra_persistence::migrate::collect_migrations(&root_refs).expect("collect");
            let mut conn = sqlx::postgres::PgConnectOptions::new()
                .host("127.0.0.1")
                .port(port)
                .username("postgres")
                .password("postgres")
                .database(&db)
                .connect()
                .await
                .expect("migration connection");
            sutra_persistence::migrate::apply_migrations(&mut conn, &scripts)
                .await
                .expect("apply migrations");
            drop(conn);

            PgPoolOptions::new()
                .max_connections(4)
                .connect(&format!(
                    "postgres://postgres:postgres@127.0.0.1:{port}/{db}"
                ))
                .await
                .expect("pool")
        }

        fn state_with(pool: PgPool, retention: std::time::Duration, audit_sql: bool) -> AppState {
            // The journal tests that predate the separate audit database keep both on one
            // database; the audit-database tests below give it a database of its own.
            let audit_pool = audit_sql.then(|| pool.clone());
            let pool_of_engine = pool.clone();
            AppState {
                ready: Arc::new(AtomicBool::new(true)),
                deployments: LiveDeploymentSet::new(vec![
                    sutra_executor::DeploymentId::of(DEP).expect("deployment id")
                ]),
                deploy_status: Arc::new(std::sync::RwLock::new(Default::default())),
                api_specs: Arc::new(std::sync::RwLock::new(Default::default())),
                node_indexes: Arc::new(std::sync::RwLock::new(Default::default())),
                pool: Some(pool),
                deploy: None,
                key_provider: None,
                engine: None,
                instance_retention: retention,
                audit_identity: audit_pool.clone().map(|audit| {
                    crate::audit_owner::AuditIdentity::new(pool_of_engine.clone(), audit)
                }),
                audit_pool,
                object_stores: Default::default(),
                audit_spool: None,
                audit_sql_shipped: None,
                audit_resolver: None,
                hand_over: None,
                step_database: None,
                audit_routes: Default::default(),
                clear_records: Default::default(),
                audit_rows: Default::default(),
            }
        }

        /// A fresh database with the AUDIT family only (V2xx), as a separate audit database is
        /// migrated at startup.
        async fn fresh_audit_pool() -> PgPool {
            let port = container_port();
            let admin = PgPoolOptions::new()
                .max_connections(1)
                .connect(&format!(
                    "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
                ))
                .await
                .expect("admin pool");
            let db = format!(
                "retention_audit_{}",
                DB_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            );
            sqlx::query(&format!("CREATE DATABASE {db}"))
                .execute(&admin)
                .await
                .expect("create database");
            drop(admin);
            let options = sqlx::postgres::PgConnectOptions::new()
                .host("127.0.0.1")
                .port(port)
                .username("postgres")
                .password("postgres")
                .database(&db);
            let roots = shipped_roots();
            let applied = tokio::task::spawn_blocking(move || {
                run_engine_migrations(
                    options,
                    &roots,
                    sutra_persistence::migrate::MigrationFamily::Audit,
                )
            })
            .await
            .unwrap()
            .expect("audit migrations");
            assert!(applied > 0);
            PgPoolOptions::new()
                .max_connections(4)
                .connect(&format!(
                    "postgres://postgres:postgres@127.0.0.1:{port}/{db}"
                ))
                .await
                .expect("pool")
        }

        fn shipped_roots() -> Vec<PathBuf> {
            let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .ancestors()
                .nth(3)
                .expect("repo root")
                .to_path_buf();
            vec![
                repo.join("rust/crates/sutra-persistence/migrations/shipped/core"),
                repo.join("rust/crates/sutra-persistence/migrations/shipped/audit"),
                repo.join("rust/crates/sutra-persistence/migrations/shipped/deploy"),
            ]
        }

        async fn table_exists(pool: &PgPool, table: &str) -> bool {
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM pg_tables WHERE tablename = $1")
                .bind(table)
                .fetch_one(pool)
                .await
                .unwrap()
                == 1
        }

        /// The owner of the engine whose engine database is `engine`.
        async fn owner_in(engine: &PgPool, audit: &PgPool) -> AuditOwner {
            AuditIdentity::new(engine.clone(), audit.clone())
                .owner()
                .await
                .expect("owner")
        }

        /// The audit store of the engine that a state made by [`set_audit`] stands for.
        async fn own_store(audit: &PgPool) -> PgAuditEventStore {
            PgAuditEventStore::new(audit.clone(), owner_in(audit, audit).await)
        }

        /// Give `state` the audit database `audit`, which also names its engine.
        fn set_audit(state: &mut AppState, audit: &PgPool) {
            state.audit_identity = Some(AuditIdentity::new(audit.clone(), audit.clone()));
            state.audit_pool = Some(audit.clone());
        }

        /// The engine database gets every family but audit.
        #[ignore = "docker"]
        #[tokio::test]
        async fn engine_db_gets_no_audit_event_table() {
            let port = container_port();
            let admin = PgPoolOptions::new()
                .max_connections(1)
                .connect(&format!(
                    "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
                ))
                .await
                .expect("admin pool");
            let db = format!(
                "retention_engine_{}",
                DB_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            );
            sqlx::query(&format!("CREATE DATABASE {db}"))
                .execute(&admin)
                .await
                .expect("create database");
            drop(admin);
            let options = sqlx::postgres::PgConnectOptions::new()
                .host("127.0.0.1")
                .port(port)
                .username("postgres")
                .password("postgres")
                .database(&db);
            let roots = shipped_roots();
            tokio::task::spawn_blocking(move || {
                run_engine_migrations(
                    options,
                    &roots,
                    sutra_persistence::migrate::MigrationFamily::Engine,
                )
            })
            .await
            .unwrap()
            .expect("engine migrations");
            let pool = PgPoolOptions::new()
                .max_connections(1)
                .connect(&format!(
                    "postgres://postgres:postgres@127.0.0.1:{port}/{db}"
                ))
                .await
                .expect("pool");
            assert!(table_exists(&pool, "instance_state").await);
            assert!(
                !table_exists(&pool, "audit_event").await,
                "audit never shares the engine database"
            );
        }

        /// History reads the journal from the audit database, not the engine's.
        #[ignore = "docker"]
        #[tokio::test]
        async fn history_reads_audit_pool() {
            let pool = fresh_pool().await;
            let audit = fresh_audit_pool().await;
            let id = park(&pool).await;
            audit_event(&audit, id, 1, "INSTANCE_STARTED", "{}".to_owned()).await;
            let mut state = state_with(pool, std::time::Duration::from_secs(3600), false);
            set_audit(&mut state, &audit);
            let body =
                body_of(instance_history_response(&state, &id.to_string(), &HashMap::new()).await)
                    .await;
            let events = body["events"].as_array().unwrap();
            assert_eq!(events.len(), 1, "{body}");
            assert_eq!(events[0]["eventType"], "INSTANCE_STARTED");
        }

        /// With no SQL audit store there is no journal to read: 409.
        #[ignore = "docker"]
        #[tokio::test]
        async fn history_without_sql_store_is_409() {
            let pool = fresh_pool().await;
            let id = park(&pool).await;
            let state = state_with(pool, std::time::Duration::from_secs(3600), false);
            let response =
                instance_history_response(&state, &id.to_string(), &HashMap::new()).await;
            assert_eq!(response.status(), StatusCode::CONFLICT);
            let body = body_of(response).await;
            assert_eq!(body["code"], ADMIN_AUDIT_NO_SQL_STORE);
        }

        /// A migration carries the journal inside the audit database and opens the target
        /// journal with the migration's own event.
        #[ignore = "docker"]
        #[tokio::test]
        async fn migration_carries_journal_in_audit_db() {
            let audit = fresh_audit_pool().await;
            let id = Uuid::new_v4();
            audit_event(&audit, id, 1, "NODE_ENTERED", "{}".to_owned()).await;
            audit_event(&audit, id, 2, "NODE_LEFT", "{}".to_owned()).await;
            let target = PersistDeploymentId::new("dep-000000000000000000000043").unwrap();
            let event = AuditEventRow {
                deployment: target.clone(),
                instance_id: Some(id),
                seq: 3,
                at: time::OffsetDateTime::now_utc(),
                event_type: "SUTRA.INSTANCE_MIGRATED".to_owned(),
                node_id: None,
                diagnostic_code: None,
                diagnostic_json: Some("{}".to_owned()),
                payload_json: "{}".to_owned(),
                spool_ref: None,
                attempt: None,
                undecided: None,
                masked_json: None,
                redaction_off: false,
                point: None,
                point_key: None,
                fields_json: None,
                correlation_json: None,
                trace_id: None,
            };
            let carried = carry_migrated_journal(
                Some((&audit, owner_in(&audit, &audit).await)),
                None,
                None,
                None,
                &dep(),
                &target,
                id,
            )
            .await
            .expect("carry");
            assert_eq!(carried, 2);
            let store = own_store(&audit).await;
            assert_eq!(
                record_admin_event(None, Some(&store), None, &event).await,
                Ok(true)
            );
            let moved = own_store(&audit)
                .await
                .list_for_instance(&target, id, 0, 100)
                .await
                .unwrap();
            assert_eq!(
                moved
                    .iter()
                    .map(|r| r.event_type.as_str())
                    .collect::<Vec<_>>(),
                ["NODE_ENTERED", "NODE_LEFT", "SUTRA.INSTANCE_MIGRATED"]
            );
            assert!(
                payloads(&audit, id).await.is_empty(),
                "nothing left under the source"
            );
            assert_eq!(
                carry_migrated_journal(None, None, None, None, &dep(), &target, id)
                    .await
                    .unwrap(),
                0,
                "no SQL audit store, no journal to carry"
            );
            assert_eq!(
                record_admin_event(None, None, None, &event).await,
                Ok(false),
                "no audit store, nothing to record in"
            );
        }

        async fn aged_audit_event(pool: &PgPool, id: Uuid, seq: i32, payload: String, age_s: i64) {
            own_store(pool)
                .await
                .insert(&AuditEventRow {
                    deployment: dep(),
                    instance_id: Some(id),
                    seq,
                    at: time::OffsetDateTime::now_utc() - time::Duration::seconds(age_s),
                    event_type: "NODE_LEFT".to_owned(),
                    node_id: None,
                    diagnostic_code: None,
                    diagnostic_json: None,
                    payload_json: payload,
                    spool_ref: None,
                    attempt: None,
                    undecided: None,
                    masked_json: None,
                    redaction_off: false,
                    point: None,
                    point_key: None,
                    fields_json: None,
                    correlation_json: None,
                    trace_id: None,
                })
                .await
                .expect("audit insert");
        }

        fn audit_sweeper(
            audit: &PgPool,
            retention: Option<std::time::Duration>,
        ) -> Option<crate::sweeper::AuditRetentionSweeper> {
            crate::sweeper::AuditRetentionSweeper::new(
                crate::audit_owner::AuditIdentity::new(audit.clone(), audit.clone()),
                LiveDeploymentSet::new(vec![
                    sutra_executor::DeploymentId::of(DEP).expect("deployment id")
                ]),
                Arc::new(sutra_channels::AlwaysLeading),
                crate::config::AuditRetentionConfig {
                    retention,
                    sweep_interval: std::time::Duration::from_secs(600),
                    batch: 2,
                },
            )
        }

        /// Without `sutra.audit.retention` no sweeper exists and old audit is kept.
        #[ignore = "docker"]
        #[tokio::test]
        async fn sweeper_keeps_audit_without_retention() {
            let audit = fresh_audit_pool().await;
            let id = Uuid::new_v4();
            aged_audit_event(&audit, id, 1, "{}".to_owned(), 86_400 * 400).await;
            assert!(audit_sweeper(&audit, None).is_none());
            assert_eq!(payloads(&audit, id).await.len(), 1);
        }

        /// Rows past the retention are deleted batch by batch (batch 2, five rows), newer
        /// rows are kept.
        #[ignore = "docker"]
        #[tokio::test]
        async fn sweeper_deletes_audit_past_retention() {
            let audit = fresh_audit_pool().await;
            let id = Uuid::new_v4();
            for seq in 1..=5 {
                aged_audit_event(&audit, id, seq, "{}".to_owned(), 7_200).await;
            }
            aged_audit_event(&audit, id, 6, "{}".to_owned(), 0).await;
            let sweeper = audit_sweeper(&audit, Some(std::time::Duration::from_secs(3600)))
                .expect("a retention builds a sweeper");
            assert_eq!(sweeper.sweep_once().await, 5);
            assert_eq!(payloads(&audit, id).await.len(), 1, "the recent row stays");
        }

        /// A media event whose object is not erased yet is never deleted; once it
        /// is amended as erased, it goes like any other row.
        #[ignore = "docker"]
        #[tokio::test]
        async fn sweeper_keeps_pending_media() {
            let audit = fresh_audit_pool().await;
            let id = Uuid::new_v4();
            let media = serde_json::json!({"media": [{"kind": "media", "uri": "s3://b/k"}]});
            aged_audit_event(&audit, id, 1, media.to_string(), 7_200).await;
            let erased = serde_json::json!({"media": [], crate::media::MEDIA_ERASURE_KEY: {"reason": "retention"}});
            aged_audit_event(&audit, id, 2, erased.to_string(), 7_200).await;
            let sweeper =
                audit_sweeper(&audit, Some(std::time::Duration::from_secs(3600))).expect("sweeper");
            assert_eq!(
                sweeper.sweep_once().await,
                1,
                "only the erased media event goes"
            );
            let left = payloads(&audit, id).await;
            assert_eq!(left, vec![media], "the pending media event stays");
        }

        /// Erasure redacts the journal in the audit database; without one it says the
        /// audit was not redacted, and why.
        #[ignore = "docker"]
        #[tokio::test]
        async fn erasure_redacts_in_audit_db() {
            use sutra_crypto::KeyProvider;
            use sutra_persistence::stores::{PgSubjectIndexStore, SubjectIndexStore};
            let pool = fresh_pool().await;
            let audit = fresh_audit_pool().await;
            let provider = Arc::new(sutra_crypto::HkdfKeyProvider::new(b"erasure-audit-db"));
            let mut state = state_with(pool.clone(), std::time::Duration::from_secs(3600), false);
            state.key_provider = Some(provider.clone() as Arc<dyn KeyProvider + Send + Sync>);
            set_audit(&mut state, &audit);
            let id = park(&pool).await;
            let blind = provider.blind_index_key("acme").unwrap().blind("caller-9");
            PgSubjectIndexStore::new(pool.clone())
                .record(&dep(), id, "caller", &blind)
                .await
                .unwrap();
            audit_event(
                &audit,
                id,
                1,
                "NODE_ENTERED",
                serde_json::json!({"ssn": "000-00-0000"}).to_string(),
            )
            .await;
            let body = serde_json::json!({"keyId": "acme", "subjectName": "caller",
                "value": "caller-9", "deploymentId": DEP});
            let (status, Json(answer)) =
                subject_erase_response(&state, body, &AdminActor::anonymous()).await;
            assert_eq!(status, StatusCode::OK, "{answer}");
            assert_eq!(answer["auditRedacted"], true);
            assert_eq!(payloads(&audit, id).await, vec![serde_json::json!({})]);

            // No SQL audit store: the erasure still runs, and reports the audit untouched.
            let id = park(&pool).await;
            let blind = provider.blind_index_key("acme").unwrap().blind("caller-10");
            PgSubjectIndexStore::new(pool.clone())
                .record(&dep(), id, "caller", &blind)
                .await
                .unwrap();
            state.audit_pool = None;
            let body = serde_json::json!({"keyId": "acme", "subjectName": "caller",
                "value": "caller-10", "deploymentId": DEP});
            let (status, Json(answer)) =
                subject_erase_response(&state, body, &AdminActor::anonymous()).await;
            assert_eq!(status, StatusCode::OK, "{answer}");
            assert_eq!(answer["erasedCount"], 1);
            assert_eq!(answer["auditRedacted"], false);
            assert_eq!(answer["reason"], "no SQL audit store");
        }

        fn dep() -> PersistDeploymentId {
            PersistDeploymentId::new(DEP).expect("persistence deployment id")
        }

        /// Persist a parked instance carrying one `@sensitive` variable, and return its id.
        async fn park(pool: &PgPool) -> Uuid {
            park_as(pool, "pay").await
        }

        async fn park_as(pool: &PgPool, process: &str) -> Uuid {
            let id = Uuid::new_v4();
            let snapshot = InstanceSnapshot::of_suspended(
                process,
                DEP,
                vec!["S".to_owned()],
                [
                    ("ssn".to_owned(), "000-00-0000".to_owned()),
                    ("amount".to_owned(), "42".to_owned()),
                ]
                .into_iter()
                .collect(),
                vec!["W".to_owned()],
                "S",
                0,
            )
            .with_sensitive(vec!["ssn".to_owned()]);
            PgInstanceStore::new(pool.clone())
                .persist(
                    &dep(),
                    &InstanceState {
                        instance_id: id,
                        serialised: snapshot.write(),
                    },
                )
                .await
                .expect("persist");
            id
        }

        /// The routes of a deployment with an audited process `pay` and a process `quiet`
        /// that is not.
        fn audited_routes() -> crate::admin_audit::AuditRoutes {
            let bpmn = |id: &str, extension: &str| {
                format!(
                    r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="{id}">
    <bpmn:extensionElements>{extension}</bpmn:extensionElements>
    <bpmn:startEvent id="S"/>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f" sourceRef="S" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#
                )
            };
            let modules: Vec<_> = [bpmn("pay", "<q:audit/>"), bpmn("quiet", "")]
                .iter()
                .map(|text| {
                    Arc::new(
                        sutra_bpmn::BpmnModelLoader::new()
                            .load(text.as_bytes())
                            .expect("BPMN loads"),
                    )
                })
                .collect();
            let index: crate::migrate::SharedNodeIndex = Default::default();
            index.write().expect("index lock").insert(
                DEP.to_owned(),
                Arc::new(crate::migrate::DeploymentNodeIndex::of_modules(&modules)),
            );
            crate::admin_audit::AuditRoutes::new(index, None)
        }

        /// While the spool cannot take its event, an audited instance is not cancelled; one
        /// whose process is not audited is.
        #[ignore = "docker"]
        #[tokio::test]
        async fn a_cancel_is_refused_while_the_spool_is_down() {
            use sutra_channels::audit_spool::{AuditSpool, AuditSpoolConfig, SpoolFaultInjector};

            let pool = fresh_pool().await;
            let instances = PgInstanceStore::new(pool.clone());
            for how in ["failing", "full", "stopped"] {
                let dir =
                    std::env::temp_dir().join(format!("sutra-cancel-{how}-{}", Uuid::new_v4()));
                let faults = Arc::new(SpoolFaultInjector::default());
                let mut config = AuditSpoolConfig {
                    dir: dir.clone(),
                    sync_linger: std::time::Duration::ZERO,
                    sinks: ["jsonl".to_string()].into_iter().collect(),
                    ..AuditSpoolConfig::default()
                };
                if how == "full" {
                    config.max_bytes = 1;
                }
                let spool = AuditSpool::open_with_faults(config, Some(Arc::clone(&faults)))
                    .expect("spool opens");
                let sender = spool.sender();
                let mut spool = Some(spool);
                match how {
                    "failing" => faults.fail_next_syncs(u64::MAX),
                    // The first batch puts the spool over its limit: later ones are refused.
                    "full" => {
                        sender.append(sutra_channels::AuditEvent {
                            sink: "jsonl".to_owned(),
                            event_type: "NODE_LEFT".to_owned(),
                            payload_json: "{}".to_owned(),
                            ..Default::default()
                        });
                        let _ = sender.barrier_once(std::time::Duration::from_secs(5)).await;
                    }
                    _ => spool.take().expect("open").shutdown().expect("shutdown"),
                }
                let mut state =
                    state_with(pool.clone(), std::time::Duration::from_secs(3600), false);
                state.audit_spool = Some(sender);
                state.audit_routes = audited_routes();

                let id = park(&pool).await;
                let before = instances
                    .load(&dep(), id)
                    .await
                    .unwrap()
                    .unwrap()
                    .serialised;
                let started = std::time::Instant::now();
                let response = instance_cancel_response(
                    &state,
                    &id.to_string(),
                    &AdminActor::anonymous(),
                    "admin",
                )
                .await;
                assert!(
                    started.elapsed() < std::time::Duration::from_secs(1),
                    "{how}: {:?}",
                    started.elapsed()
                );
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{how}");
                let body = body_of(response).await;
                assert_eq!(
                    body["code"],
                    sutra_channels::audit_spool::AUDIT_SPOOL_SYNC_FAILED,
                    "{how}: {body}"
                );
                assert_eq!(
                    instances
                        .load(&dep(), id)
                        .await
                        .unwrap()
                        .unwrap()
                        .serialised,
                    before,
                    "{how}: the instance is unchanged"
                );

                let quiet = park_as(&pool, "quiet").await;
                let response = instance_cancel_response(
                    &state,
                    &quiet.to_string(),
                    &AdminActor::anonymous(),
                    "admin",
                )
                .await;
                assert_eq!(response.status(), StatusCode::OK, "{how}");
                faults.fail_next_syncs(0);
                drop(spool);
                let _ = std::fs::remove_dir_all(dir);
            }
        }

        async fn body_of(response: axum::response::Response) -> serde_json::Value {
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            serde_json::from_slice(&bytes).expect("json body")
        }

        /// An instance whose `sensitive` variable is encrypted at rest inspects like a plaintext
        /// one: the endpoint decrypts with the engine's key provider and still redacts the value,
        /// instead of answering "snapshot decode failed".
        #[ignore = "docker"]
        #[tokio::test]
        async fn an_encrypted_instance_is_inspectable_with_sensitive_values_redacted() {
            use sutra_crypto::KeyProvider;
            let pool = fresh_pool().await;
            let provider = Arc::new(sutra_crypto::HkdfKeyProvider::new(b"inspect-test"));
            let mut state = state_with(pool.clone(), std::time::Duration::from_secs(3600), false);
            state.key_provider = Some(provider.clone() as Arc<dyn KeyProvider + Send + Sync>);
            let id = Uuid::new_v4();
            let snapshot = InstanceSnapshot::of_suspended(
                "pay",
                DEP,
                vec!["S".to_owned()],
                [
                    ("ssn".to_owned(), "000-00-0000".to_owned()),
                    ("amount".to_owned(), "42".to_owned()),
                ]
                .into_iter()
                .collect(),
                vec!["W".to_owned()],
                "S",
                0,
            )
            .with_sensitive(vec!["ssn".to_owned()]);
            let key = provider.data_key("acme").unwrap();
            let cipher = sutra_crypto::Aes256GcmCipher::new(&key);
            let instance = id.to_string();
            let ctx = sutra_persistence::snapshot::SnapshotCrypto::new(&cipher, "acme", &instance);
            let names = ["ssn".to_owned()].into_iter().collect();
            let serialised = snapshot.write_encrypted(Some(&ctx), &names).unwrap();
            assert!(
                InstanceSnapshot::read(&serialised).is_err(),
                "the fixture really is encrypted"
            );
            PgInstanceStore::new(pool.clone())
                .persist(
                    &dep(),
                    &InstanceState {
                        instance_id: id,
                        serialised,
                    },
                )
                .await
                .expect("persist");

            let response = instance_inspect_response(&state, &instance).await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = body_of(response).await;
            assert_eq!(
                body["variables"]["ssn"],
                serde_json::json!(REDACTED_PLACEHOLDER)
            );
            assert_eq!(body["variables"]["amount"], serde_json::json!("42"));
            assert!(!body.to_string().contains("000-00-0000"));
        }

        /// The headline P1-2 behaviour on the read surface: a finished instance ANSWERS instead of
        /// 404-ing, reports its terminal status, and still redacts its `@sensitive` values.
        #[ignore = "docker"]
        #[tokio::test]
        async fn a_terminal_instance_is_inspectable_with_variables_still_redacted() {
            let pool = fresh_pool().await;
            let state = state_with(pool.clone(), std::time::Duration::from_secs(3600), false);
            let id = park(&pool).await;
            let store = PgInstanceStore::new(pool.clone());

            // Before: parked, and reported as SUSPENDED.
            let response = instance_inspect_response(&state, &id.to_string()).await;
            assert_eq!(response.status(), StatusCode::OK);

            // Finish it the way the terminal step does: re-stamp + mark terminal.
            let bytes = store.load(&dep(), id).await.unwrap().unwrap().serialised;
            let terminal = InstanceSnapshot::mark_terminal(&bytes, STATUS_COMPLETED).unwrap();
            store.mark_terminal(&dep(), id, &terminal).await.unwrap();

            let response = instance_inspect_response(&state, &id.to_string()).await;
            assert_eq!(
                response.status(),
                StatusCode::OK,
                "a completed instance used to 404 the instant it finished"
            );
            let body = body_of(response).await;
            assert_eq!(body["status"], serde_json::json!(STATUS_COMPLETED));
            assert_eq!(body["deploymentId"], serde_json::json!(DEP));
            assert_eq!(body["variables"]["amount"], serde_json::json!("42"));
            assert_eq!(
                body["variables"]["ssn"],
                serde_json::json!(REDACTED_PLACEHOLDER),
                "retention must not become a way to read sensitive values back"
            );
            assert!(!body.to_string().contains("000-00-0000"));
        }

        /// The list keeps meaning "in flight" by default and opens up on request.
        #[ignore = "docker"]
        #[tokio::test]
        async fn the_list_hides_terminal_instances_until_asked() {
            let pool = fresh_pool().await;
            let state = state_with(pool.clone(), std::time::Duration::from_secs(3600), false);
            let live = park(&pool).await;
            let done = park(&pool).await;
            let store = PgInstanceStore::new(pool.clone());
            let bytes = store.load(&dep(), done).await.unwrap().unwrap().serialised;
            let terminal = InstanceSnapshot::mark_terminal(&bytes, STATUS_COMPLETED).unwrap();
            store.mark_terminal(&dep(), done, &terminal).await.unwrap();

            let params = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
                pairs
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect()
            };

            let body = body_of(instances_list_response(&state, &params(&[])).await).await;
            let ids: Vec<&str> = body["instances"]
                .as_array()
                .unwrap()
                .iter()
                .map(|i| i["instanceId"].as_str().unwrap())
                .collect();
            assert_eq!(
                ids,
                vec![live.to_string()],
                "default list is in-flight only"
            );

            let body = body_of(
                instances_list_response(&state, &params(&[("includeTerminal", "true")])).await,
            )
            .await;
            assert_eq!(body["instances"].as_array().unwrap().len(), 2);

            // Asking for a terminal status implies the flag — the obvious query works.
            let body =
                body_of(instances_list_response(&state, &params(&[("status", "COMPLETED")])).await)
                    .await;
            let ids: Vec<&str> = body["instances"]
                .as_array()
                .unwrap()
                .iter()
                .map(|i| i["instanceId"].as_str().unwrap())
                .collect();
            assert_eq!(ids, vec![done.to_string()]);
        }

        /// Cancel retains the instance as TERMINATED, and a SECOND cancel is a 409 rather than a
        /// history rewrite.
        #[ignore = "docker"]
        #[tokio::test]
        async fn cancel_retains_as_terminated_and_refuses_to_recancel() {
            let pool = fresh_pool().await;
            let state = state_with(pool.clone(), std::time::Duration::from_secs(3600), false);
            let id = park(&pool).await;

            let response = instance_cancel_response(
                &state,
                &id.to_string(),
                &AdminActor::anonymous(),
                "admin",
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = body_of(response).await;
            assert_eq!(body["status"], serde_json::json!("CANCELLED"));
            assert_eq!(
                body["persistedStatus"],
                serde_json::json!(STATUS_TERMINATED)
            );
            assert_eq!(body["retained"], serde_json::json!(true));

            // The row survives and reports TERMINATED.
            let body = body_of(instance_inspect_response(&state, &id.to_string()).await).await;
            assert_eq!(body["status"], serde_json::json!(STATUS_TERMINATED));

            // A repeat cancel must NOT re-stamp it.
            let response = instance_cancel_response(
                &state,
                &id.to_string(),
                &AdminActor::anonymous(),
                "admin",
            )
            .await;
            assert_eq!(response.status(), StatusCode::CONFLICT);
            let body = body_of(response).await;
            assert_eq!(body["status"], serde_json::json!(STATUS_TERMINATED));
        }

        /// `PT0S` restores the pre-P1-2 posture end to end: cancel deletes, inspect 404s.
        #[ignore = "docker"]
        #[tokio::test]
        async fn zero_retention_cancel_deletes_the_row_outright() {
            let pool = fresh_pool().await;
            let state = state_with(pool.clone(), std::time::Duration::ZERO, false);
            let id = park(&pool).await;

            let body = body_of(
                instance_cancel_response(
                    &state,
                    &id.to_string(),
                    &AdminActor::anonymous(),
                    "admin",
                )
                .await,
            )
            .await;
            assert_eq!(body["retained"], serde_json::json!(false));
            assert_eq!(body["persistedStatus"], serde_json::Value::Null);

            assert_eq!(
                instance_inspect_response(&state, &id.to_string())
                    .await
                    .status(),
                StatusCode::NOT_FOUND,
                "PT0S keeps no history, exactly as before P1-2"
            );
        }

        /// A cancel that fails at its last write leaves the wait and the alias as they were: the
        /// trigger makes every `UPDATE` of `instance_state` raise, which stands for a process or a
        /// connection lost after the wait and alias writes and before the instance row is marked.
        #[ignore = "docker"]
        #[tokio::test]
        async fn a_cancel_that_fails_part_way_changes_nothing() {
            use sutra_persistence::stores::{
                AliasStore, PgAliasStore, PgWaitStateStore, WaitStateStore, WaitingFilter,
            };
            let pool = fresh_pool().await;
            let state = state_with(pool.clone(), std::time::Duration::from_secs(3600), false);
            let id = park(&pool).await;
            let waits = PgWaitStateStore::new(pool.clone());
            waits
                .record_waiting(&dep(), id, "pay", "W", None)
                .await
                .expect("wait row");
            let aliases = PgAliasStore::new(pool.clone());
            assert!(aliases
                .record(&dep(), id, "orderId", "O-1", true)
                .await
                .expect("alias row"));
            for statement in [
                "CREATE FUNCTION refuse_instance_update() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN RAISE EXCEPTION 'instance_state update refused'; END $$",
                "CREATE TRIGGER refuse_instance_update BEFORE UPDATE ON instance_state \
                 FOR EACH ROW EXECUTE FUNCTION refuse_instance_update()",
            ] {
                sqlx::query(statement)
                    .execute(&pool)
                    .await
                    .expect("trigger");
            }

            let response = instance_cancel_response(
                &state,
                &id.to_string(),
                &AdminActor::anonymous(),
                "admin",
            )
            .await;
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

            let waiting = waits
                .list_waiting(&dep(), &WaitingFilter::default(), 10, 0)
                .await
                .expect("waits");
            assert_eq!(waiting.len(), 1, "the wait is still WAITING");
            assert_eq!(
                aliases
                    .find_live(&dep(), "orderId", "O-1")
                    .await
                    .expect("alias lookup"),
                Some(id),
                "the alias is still live"
            );
        }

        /// The history endpoint: seq order, cursor paging, and the full row (payload included).
        #[ignore = "docker"]
        #[tokio::test]
        async fn history_pages_the_journal_by_seq_cursor() {
            let pool = fresh_pool().await;
            let state = state_with(pool.clone(), std::time::Duration::from_secs(3600), true);
            let id = park(&pool).await;
            let audit = own_store(&pool).await;
            for seq in 1..=5 {
                audit
                    .insert(&AuditEventRow {
                        deployment: dep(),
                        instance_id: Some(id),
                        seq,
                        at: time::OffsetDateTime::now_utc(),
                        event_type: "NODE_ENTERED".to_owned(),
                        node_id: Some(format!("N{seq}")),
                        diagnostic_code: None,
                        diagnostic_json: None,
                        payload_json: format!("{{\"step\":{seq}}}"),
                        spool_ref: None,
                        attempt: None,
                        undecided: None,
                        masked_json: None,
                        redaction_off: false,
                        point: None,
                        point_key: None,
                        fields_json: None,
                        correlation_json: None,
                        trace_id: None,
                    })
                    .await
                    .expect("audit insert");
            }

            let params = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
                pairs
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect()
            };

            let body = body_of(
                instance_history_response(&state, &id.to_string(), &params(&[("limit", "2")]))
                    .await,
            )
            .await;
            assert_eq!(body["instanceId"], serde_json::json!(id.to_string()));
            assert_eq!(body["deploymentId"], serde_json::json!(DEP));
            assert_eq!(body["auditEnabled"], serde_json::json!(true));
            assert!(
                body.get("note").is_none(),
                "a non-empty page carries no note"
            );
            let events = body["events"].as_array().unwrap();
            assert_eq!(events.len(), 2);
            assert_eq!(events[0]["seq"], serde_json::json!(1));
            assert_eq!(events[0]["nodeId"], serde_json::json!("N1"));
            assert_eq!(events[0]["payload"]["step"], serde_json::json!(1));
            assert_eq!(events[1]["seq"], serde_json::json!(2));
            assert_eq!(body["nextAfterSeq"], serde_json::json!(2));
            assert_eq!(body["nextAfterOrdinal"], serde_json::json!(2));
            assert_eq!(events[1]["ordinal"], serde_json::json!(2));

            // The ordinal cursor pages the same journal.
            let by_ordinal = body_of(
                instance_history_response(
                    &state,
                    &id.to_string(),
                    &params(&[("limit", "2"), ("afterOrdinal", "2")]),
                )
                .await,
            )
            .await;
            assert_eq!(
                by_ordinal["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|e| e["ordinal"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![3, 4]
            );
            assert_eq!(by_ordinal["afterOrdinal"], serde_json::json!(2));

            // Follow the cursor to the end; the last (short) page reports no successor.
            let body = body_of(
                instance_history_response(
                    &state,
                    &id.to_string(),
                    &params(&[("limit", "2"), ("afterSeq", "2")]),
                )
                .await,
            )
            .await;
            assert_eq!(
                body["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|e| e["seq"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                vec![3, 4]
            );
            let body = body_of(
                instance_history_response(
                    &state,
                    &id.to_string(),
                    &params(&[("limit", "2"), ("afterSeq", "4")]),
                )
                .await,
            )
            .await;
            assert_eq!(body["events"].as_array().unwrap().len(), 1);
            assert_eq!(body["nextAfterSeq"], serde_json::Value::Null);
        }

        /// The journal OUTLIVES the instance row: history still answers after the retention purge
        /// has removed the snapshot. This is the property that makes the two lifecycles separate.
        #[ignore = "docker"]
        #[tokio::test]
        async fn history_survives_the_retention_purge_of_the_instance_row() {
            let pool = fresh_pool().await;
            let state = state_with(pool.clone(), std::time::Duration::from_secs(3600), true);
            let id = park(&pool).await;
            own_store(&pool)
                .await
                .insert(&AuditEventRow {
                    deployment: dep(),
                    instance_id: Some(id),
                    seq: 1,
                    at: time::OffsetDateTime::now_utc(),
                    event_type: "INSTANCE_COMPLETED".to_owned(),
                    node_id: None,
                    diagnostic_code: None,
                    diagnostic_json: None,
                    payload_json: "{}".to_owned(),
                    spool_ref: None,
                    attempt: None,
                    undecided: None,
                    masked_json: None,
                    redaction_off: false,
                    point: None,
                    point_key: None,
                    fields_json: None,
                    correlation_json: None,
                    trace_id: None,
                })
                .await
                .expect("audit insert");

            let store = PgInstanceStore::new(pool.clone());
            let bytes = store.load(&dep(), id).await.unwrap().unwrap().serialised;
            let terminal = InstanceSnapshot::mark_terminal(&bytes, STATUS_COMPLETED).unwrap();
            store.mark_terminal(&dep(), id, &terminal).await.unwrap();
            // The purge sweeper's own operation, with a zero window.
            assert_eq!(
                store
                    .purge_terminal(&dep(), std::time::Duration::ZERO)
                    .await
                    .unwrap(),
                1
            );

            // The snapshot is gone…
            assert_eq!(
                instance_inspect_response(&state, &id.to_string())
                    .await
                    .status(),
                StatusCode::NOT_FOUND
            );
            // …and the journal is not.
            let body =
                body_of(instance_history_response(&state, &id.to_string(), &HashMap::new()).await)
                    .await;
            assert_eq!(body["events"].as_array().unwrap().len(), 1);
            assert_eq!(
                body["events"][0]["eventType"],
                serde_json::json!("INSTANCE_COMPLETED")
            );
        }

        // ---- recorded media: erasure and retention delete it -----------------------------

        /// Register in `stores` an in-memory store over `bucket` holding one recording, and
        /// return the store with its reference.
        async fn recording(
            stores: &sutra_objectstore::ObjectStores,
            bucket: &str,
        ) -> (sutra_objectstore::MemoryObjectStore, serde_json::Value) {
            use sutra_objectstore::ObjectStore;
            let location =
                sutra_objectstore::StoreLocation::parse(&format!("memory://{bucket}/calls"))
                    .unwrap();
            let raw = sutra_objectstore::MemoryObjectStore::new(location.clone());
            stores.register(sutra_objectstore::NamedStore::new(
                bucket,
                Arc::new(raw.clone()),
                location,
                None,
                "recordings",
            ));
            let stored = raw
                .put("c1.wav", b"RIFF-recording".to_vec(), "audio/wav")
                .await
                .unwrap();
            let reference = serde_json::json!({"kind": "media", "uri": stored.uri,
                "sha256": stored.sha256, "bytes": stored.bytes, "callId": "c1"});
            (raw, reference)
        }

        /// Settings for a store over `bucket` in `minio`, signing with `secret`.
        fn s3_settings(
            minio: &sutra_testkit::minio::MinioContainer,
            bucket: &str,
            secret: &str,
        ) -> sutra_objectstore::StoreSettings {
            sutra_objectstore::StoreSettings {
                name: bucket.to_string(),
                location: sutra_objectstore::StoreLocation::parse(&format!("s3://{bucket}/calls"))
                    .unwrap(),
                endpoint: Some(minio.endpoint().to_string()),
                region: sutra_testkit::minio::MINIO_REGION.into(),
                access_key: Some(sutra_testkit::minio::MINIO_ACCESS_KEY.into()),
                secret_key: Some(secret.to_string()),
                kek_secret: None,
                key_id: "recordings".into(),
            }
        }

        /// Store one recording in `bucket` on a real S3-compatible store and register that
        /// bucket in `stores` signing with `registered_secret` (a wrong secret
        /// makes the store refuse the delete). Returns the uploading store and the reference.
        async fn s3_recording(
            stores: &sutra_objectstore::ObjectStores,
            minio: &sutra_testkit::minio::MinioContainer,
            bucket: &str,
            registered_secret: &str,
        ) -> (sutra_objectstore::NamedStore, serde_json::Value) {
            let uploader = sutra_objectstore::NamedStore::open(&s3_settings(
                minio,
                bucket,
                sutra_testkit::minio::MINIO_SECRET_KEY,
            ))
            .unwrap();
            uploader.store().ensure_bucket().await.unwrap();
            let stored = uploader
                .store()
                .put("c1.wav", b"RIFF-recording".to_vec(), "audio/wav")
                .await
                .unwrap();
            stores.register(
                sutra_objectstore::NamedStore::open(&s3_settings(minio, bucket, registered_secret))
                    .unwrap(),
            );
            let reference = serde_json::json!({"kind": "media", "uri": stored.uri,
                "sha256": stored.sha256, "bytes": stored.bytes, "callId": "c1"});
            (uploader, reference)
        }

        async fn audit_event(pool: &PgPool, id: Uuid, seq: i32, event_type: &str, payload: String) {
            own_store(pool)
                .await
                .insert(&AuditEventRow {
                    deployment: dep(),
                    instance_id: Some(id),
                    seq,
                    at: time::OffsetDateTime::now_utc(),
                    event_type: event_type.to_owned(),
                    node_id: None,
                    diagnostic_code: None,
                    diagnostic_json: None,
                    payload_json: payload,
                    spool_ref: None,
                    attempt: None,
                    undecided: None,
                    masked_json: None,
                    redaction_off: false,
                    point: None,
                    point_key: None,
                    fields_json: None,
                    correlation_json: None,
                    trace_id: None,
                })
                .await
                .expect("audit insert");
        }

        async fn payloads(pool: &PgPool, id: Uuid) -> Vec<serde_json::Value> {
            own_store(pool)
                .await
                .list_for_instance(&dep(), id, 0, 100)
                .await
                .unwrap()
                .into_iter()
                .map(|r| serde_json::from_str(&r.payload_json).unwrap())
                .collect()
        }

        /// Erasure deletes the recordings an erased subject's media events reference, redacts
        /// the rest of the journal as before, and leaves each media event saying what was erased.
        #[ignore = "docker"]
        #[tokio::test]
        async fn subject_erasure_deletes_recorded_media_and_amends_its_events() {
            use sutra_crypto::KeyProvider;
            use sutra_persistence::stores::{PgSubjectIndexStore, SubjectIndexStore};
            let pool = fresh_pool().await;
            let provider = Arc::new(sutra_crypto::HkdfKeyProvider::new(b"erasure-media-test"));
            let mut state = state_with(pool.clone(), std::time::Duration::from_secs(3600), true);
            state.key_provider = Some(provider.clone() as Arc<dyn KeyProvider + Send + Sync>);
            let id = park(&pool).await;
            let blind = provider.blind_index_key("acme").unwrap().blind("caller-7");
            PgSubjectIndexStore::new(pool.clone())
                .record(&dep(), id, "caller", &blind)
                .await
                .unwrap();
            let (raw, reference) = recording(&state.object_stores, "erasure-media-it").await;
            audit_event(
                &pool,
                id,
                1,
                "NODE_ENTERED",
                serde_json::json!({"media": [reference.clone()]}).to_string(),
            )
            .await;
            audit_event(
                &pool,
                id,
                2,
                "NODE_ENTERED",
                serde_json::json!({"ssn": "000-00-0000"}).to_string(),
            )
            .await;

            let body = serde_json::json!({"keyId": "acme", "subjectName": "caller",
                "value": "caller-7", "deploymentId": DEP});
            let (status, Json(answer)) =
                subject_erase_response(&state, body, &AdminActor::anonymous()).await;
            assert_eq!(status, StatusCode::OK, "{answer}");
            assert_eq!(answer["erasedCount"], 1);
            assert!(raw.keys().is_empty(), "the recording is deleted");
            let events = payloads(&pool, id).await;
            assert_eq!(
                events[0]["media"][0],
                serde_json::json!({"kind": "media", "uri": reference["uri"],
                    "sha256": reference["sha256"], "bytes": reference["bytes"], "erased": true})
            );
            assert_eq!(
                events[0][crate::media::MEDIA_ERASURE_KEY]["reason"],
                crate::media::ERASED_FOR_SUBJECT
            );
            assert_eq!(events[1], serde_json::json!({}), "other payloads redacted");
        }

        /// A recording no declared store holds stops the erasure before anything is deleted, so
        /// it can be re-run — the media is never left dangling behind an erased subject.
        #[ignore = "docker"]
        #[tokio::test]
        async fn subject_erasure_refuses_to_leave_undeletable_media_behind() {
            use sutra_crypto::KeyProvider;
            use sutra_persistence::stores::{PgSubjectIndexStore, SubjectIndexStore};
            let pool = fresh_pool().await;
            let provider = Arc::new(sutra_crypto::HkdfKeyProvider::new(b"erasure-media-test"));
            let mut state = state_with(pool.clone(), std::time::Duration::from_secs(3600), true);
            state.key_provider = Some(provider.clone() as Arc<dyn KeyProvider + Send + Sync>);
            let id = park(&pool).await;
            let blind = provider.blind_index_key("acme").unwrap().blind("caller-8");
            PgSubjectIndexStore::new(pool.clone())
                .record(&dep(), id, "caller", &blind)
                .await
                .unwrap();
            audit_event(
                &pool,
                id,
                1,
                "NODE_ENTERED",
                serde_json::json!({"media": [{"kind": "media",
                    "uri": "s3://erasure-undeclared-it/c.wav", "sha256": "00"}]})
                .to_string(),
            )
            .await;
            let body = serde_json::json!({"keyId": "acme", "subjectName": "caller",
                "value": "caller-8", "deploymentId": DEP});
            let (status, Json(answer)) =
                subject_erase_response(&state, body, &AdminActor::anonymous()).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
            assert!(answer["media"][0]
                .as_str()
                .unwrap()
                .contains("erasure-undeclared-it"));
            // Nothing was erased: the instance and its journal are intact for the re-run.
            assert!(PgInstanceStore::new(pool.clone())
                .load(&dep(), id)
                .await
                .unwrap()
                .is_some());
            assert!(payloads(&pool, id).await[0].get("mediaErasure").is_none());
        }

        /// Terminal retention deletes the recordings of the instances it purges — retained rows
        /// past the window and rows already gone with a completion event — amends their events,
        /// and keeps (and retries) an instance whose recording cannot be deleted.
        #[ignore = "docker"]
        #[tokio::test]
        async fn retention_deletes_recorded_media_before_the_purge() {
            let pool = fresh_pool().await;
            let store = PgInstanceStore::new(pool.clone());
            let finish = |id: Uuid| {
                let store = store.clone();
                async move {
                    let bytes = store.load(&dep(), id).await.unwrap().unwrap().serialised;
                    let terminal =
                        InstanceSnapshot::mark_terminal(&bytes, STATUS_COMPLETED).unwrap();
                    store.mark_terminal(&dep(), id, &terminal).await.unwrap();
                }
            };
            let stores = sutra_objectstore::ObjectStores::default();
            let (raw, reference) = recording(&stores, "retention-media-it").await;
            let media = serde_json::json!({"media": [reference.clone()]}).to_string();
            // A retained terminal instance with a recording.
            let retained = park(&pool).await;
            audit_event(&pool, retained, 1, "NODE_LEFT", media.clone()).await;
            finish(retained).await;
            // An instance deleted at terminal (`retention: PT0S`): no row, a completion event.
            let deleted = Uuid::new_v4();
            let (raw_b, reference_b) = recording(&stores, "retention-media-it-b").await;
            audit_event(
                &pool,
                deleted,
                1,
                "NODE_LEFT",
                serde_json::json!({"media": [reference_b]}).to_string(),
            )
            .await;
            audit_event(&pool, deleted, 2, "INSTANCE_COMPLETED", "{}".into()).await;
            // A finished instance whose recording no declared store holds.
            let stuck = park(&pool).await;
            audit_event(
                &pool,
                stuck,
                1,
                "NODE_LEFT",
                serde_json::json!({"media": [{"kind": "media",
                    "uri": "s3://retention-undeclared-it/c.wav", "sha256": "00"}]})
                .to_string(),
            )
            .await;
            finish(stuck).await;
            // A running instance with a recording: untouched.
            let running = park(&pool).await;
            audit_event(&pool, running, 1, "NODE_LEFT", media.clone()).await;

            let sweeper = crate::sweeper::TerminalRetentionSweeper::new(
                pool.clone(),
                Some(crate::audit_owner::AuditIdentity::new(
                    pool.clone(),
                    pool.clone(),
                )),
                LiveDeploymentSet::new(vec![
                    sutra_executor::DeploymentId::of(DEP).expect("deployment id")
                ]),
                Arc::new(sutra_channels::AlwaysLeading),
                crate::sweeper::TerminalRetentionConfig {
                    retention: std::time::Duration::ZERO,
                    interval: std::time::Duration::from_secs(3600),
                },
            )
            .with_object_stores(stores);
            assert_eq!(sweeper.purge_once().await, 1, "only the retained instance");
            assert!(raw.keys().is_empty() && raw_b.keys().is_empty());
            for id in [retained, deleted] {
                let events = payloads(&pool, id).await;
                assert_eq!(events[0]["media"][0]["erased"], true);
                assert_eq!(
                    events[0][crate::media::MEDIA_ERASURE_KEY]["reason"],
                    crate::media::ERASED_FOR_RETENTION
                );
            }
            assert!(store.load(&dep(), retained).await.unwrap().is_none());
            assert!(
                store.load(&dep(), stuck).await.unwrap().is_some(),
                "kept for the retry"
            );
            assert!(payloads(&pool, stuck).await[0]
                .get("mediaErasure")
                .is_none());
            assert!(store.load(&dep(), running).await.unwrap().is_some());
            assert!(payloads(&pool, running).await[0]
                .get("mediaErasure")
                .is_none());
            // A second sweep changes nothing for the erased ones and still keeps the stuck one.
            assert_eq!(sweeper.purge_once().await, 0);
            assert!(store.load(&dep(), stuck).await.unwrap().is_some());
        }

        /// Subject erasure against a real S3-compatible store: the recording is deleted from it,
        /// and a store that refuses the delete stops the erasure with nothing changed.
        #[ignore = "docker"]
        #[tokio::test]
        async fn subject_erasure_deletes_recordings_from_a_real_s3_store() {
            use sutra_crypto::KeyProvider;
            use sutra_persistence::stores::{PgSubjectIndexStore, SubjectIndexStore};
            let minio = sutra_testkit::minio::MinioContainer::start();
            let pool = fresh_pool().await;
            let provider = Arc::new(sutra_crypto::HkdfKeyProvider::new(b"erasure-s3-test"));
            let mut state = state_with(pool.clone(), std::time::Duration::from_secs(3600), true);
            state.key_provider = Some(provider.clone() as Arc<dyn KeyProvider + Send + Sync>);
            let subject = |id: Uuid, value: &'static str| {
                let pool = pool.clone();
                let blind = provider.blind_index_key("acme").unwrap().blind(value);
                async move {
                    PgSubjectIndexStore::new(pool)
                        .record(&dep(), id, "caller", &blind)
                        .await
                        .unwrap();
                }
            };

            // Deleted from the store, and the event says so.
            let (uploader, reference) = s3_recording(
                &state.object_stores,
                &minio,
                "erasure-s3-ok",
                sutra_testkit::minio::MINIO_SECRET_KEY,
            )
            .await;
            let id = park(&pool).await;
            subject(id, "caller-s3-1").await;
            audit_event(
                &pool,
                id,
                1,
                "NODE_ENTERED",
                serde_json::json!({"media": [reference.clone()]}).to_string(),
            )
            .await;
            let body = serde_json::json!({"keyId": "acme", "subjectName": "caller",
                "value": "caller-s3-1", "deploymentId": DEP});
            let (status, Json(answer)) =
                subject_erase_response(&state, body, &AdminActor::anonymous()).await;
            assert_eq!(status, StatusCode::OK, "{answer}");
            assert_eq!(uploader.store().get("c1.wav").await.unwrap(), None);
            let events = payloads(&pool, id).await;
            assert_eq!(events[0]["media"][0]["erased"], true);
            assert_eq!(
                events[0][crate::media::MEDIA_ERASURE_KEY]["reason"],
                crate::media::ERASED_FOR_SUBJECT
            );

            // The store refuses the delete (the engine signs with the wrong secret): 500, the
            // recording is still there, and the instance and its journal are intact.
            let (uploader, reference) = s3_recording(
                &state.object_stores,
                &minio,
                "erasure-s3-refused",
                "not-the-secret",
            )
            .await;
            let id = park(&pool).await;
            subject(id, "caller-s3-2").await;
            audit_event(
                &pool,
                id,
                1,
                "NODE_ENTERED",
                serde_json::json!({"media": [reference]}).to_string(),
            )
            .await;
            let body = serde_json::json!({"keyId": "acme", "subjectName": "caller",
                "value": "caller-s3-2", "deploymentId": DEP});
            let (status, Json(answer)) =
                subject_erase_response(&state, body, &AdminActor::anonymous()).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{answer}");
            assert!(answer["media"][0]
                .as_str()
                .unwrap()
                .contains("erasure-s3-refused"));
            assert!(uploader.store().get("c1.wav").await.unwrap().is_some());
            assert!(PgInstanceStore::new(pool.clone())
                .load(&dep(), id)
                .await
                .unwrap()
                .is_some());
            assert!(payloads(&pool, id).await[0].get("mediaErasure").is_none());
        }

        /// Terminal retention against a real S3-compatible store: the purged instance's
        /// recording is deleted from it; an instance whose store refuses the delete is kept, with
        /// its recording, for the next sweep.
        #[ignore = "docker"]
        #[tokio::test]
        async fn retention_deletes_recordings_from_a_real_s3_store() {
            let minio = sutra_testkit::minio::MinioContainer::start();
            let pool = fresh_pool().await;
            let store = PgInstanceStore::new(pool.clone());
            let finish = |id: Uuid| {
                let store = store.clone();
                async move {
                    let bytes = store.load(&dep(), id).await.unwrap().unwrap().serialised;
                    let terminal =
                        InstanceSnapshot::mark_terminal(&bytes, STATUS_COMPLETED).unwrap();
                    store.mark_terminal(&dep(), id, &terminal).await.unwrap();
                }
            };
            let stores = sutra_objectstore::ObjectStores::default();
            let (uploader, reference) = s3_recording(
                &stores,
                &minio,
                "retention-s3-ok",
                sutra_testkit::minio::MINIO_SECRET_KEY,
            )
            .await;
            let purged = park(&pool).await;
            audit_event(
                &pool,
                purged,
                1,
                "NODE_LEFT",
                serde_json::json!({"media": [reference]}).to_string(),
            )
            .await;
            finish(purged).await;
            let (refusing, refused_reference) =
                s3_recording(&stores, &minio, "retention-s3-refused", "not-the-secret").await;
            let kept = park(&pool).await;
            audit_event(
                &pool,
                kept,
                1,
                "NODE_LEFT",
                serde_json::json!({"media": [refused_reference]}).to_string(),
            )
            .await;
            finish(kept).await;

            let sweeper = crate::sweeper::TerminalRetentionSweeper::new(
                pool.clone(),
                Some(crate::audit_owner::AuditIdentity::new(
                    pool.clone(),
                    pool.clone(),
                )),
                LiveDeploymentSet::new(vec![
                    sutra_executor::DeploymentId::of(DEP).expect("deployment id")
                ]),
                Arc::new(sutra_channels::AlwaysLeading),
                crate::sweeper::TerminalRetentionConfig {
                    retention: std::time::Duration::ZERO,
                    interval: std::time::Duration::from_secs(3600),
                },
            )
            .with_object_stores(stores);
            assert_eq!(sweeper.purge_once().await, 1, "only the deletable one");
            assert_eq!(uploader.store().get("c1.wav").await.unwrap(), None);
            assert_eq!(payloads(&pool, purged).await[0]["media"][0]["erased"], true);
            assert!(store.load(&dep(), purged).await.unwrap().is_none());
            assert!(refusing.store().get("c1.wav").await.unwrap().is_some());
            assert!(store.load(&dep(), kept).await.unwrap().is_some());
            assert!(payloads(&pool, kept).await[0].get("mediaErasure").is_none());
        }

        /// An empty page NAMES the reason. With the journal switched off, "no events" must never
        /// read as "this instance did nothing".
        #[ignore = "docker"]
        #[tokio::test]
        async fn history_of_an_unaudited_instance_explains_why_it_is_empty() {
            let pool = fresh_pool().await;
            let id = park(&pool).await;

            // No SQL audit store: nothing to read (409), never an empty page that could read as
            // "this instance did nothing".
            let off = state_with(pool.clone(), std::time::Duration::from_secs(3600), false);
            assert_eq!(
                instance_history_response(&off, &id.to_string(), &HashMap::new())
                    .await
                    .status(),
                StatusCode::CONFLICT
            );

            // With the journal ON but the process not declaring `<q:audit>`, the note differs.
            let on = state_with(pool, std::time::Duration::from_secs(3600), true);
            let body =
                body_of(instance_history_response(&on, &id.to_string(), &HashMap::new()).await)
                    .await;
            assert_eq!(body["auditEnabled"], serde_json::json!(true));
            assert!(body["note"].as_str().unwrap().contains("<q:audit>"));

            // An id nobody has ever heard of is still a 404, not an empty page.
            assert_eq!(
                instance_history_response(&on, &Uuid::new_v4().to_string(), &HashMap::new())
                    .await
                    .status(),
                StatusCode::NOT_FOUND
            );
        }

        /// REGRESSION (the reason `count_active` had to change): a DRAINING deployment whose only
        /// remaining instances are RETAINED TERMINAL ones must still retire. Before the
        /// `terminal_at IS NULL` predicate, retention would have pinned every draining deployment
        /// open for a full week.
        #[ignore = "docker"]
        #[tokio::test]
        async fn the_deploy_quiescence_gate_retires_with_only_terminal_instances_left() {
            let pool = fresh_pool().await;
            let id = park(&pool).await;
            let store = PgInstanceStore::new(pool.clone());
            let draining = vec![sutra_executor::DeploymentId::of(DEP).expect("deployment id")];
            let some_pool = Some(pool.clone());

            // A live parked instance holds the deployment open — the pre-existing behaviour.
            assert!(
                crate::deploy::quiescent_ids(&draining, &some_pool)
                    .await
                    .is_empty(),
                "a parked instance must keep its deployment DRAINING"
            );

            // Finishing it releases the gate even though the ROW is still there.
            let bytes = store.load(&dep(), id).await.unwrap().unwrap().serialised;
            let terminal = InstanceSnapshot::mark_terminal(&bytes, STATUS_COMPLETED).unwrap();
            store.mark_terminal(&dep(), id, &terminal).await.unwrap();
            assert_eq!(
                crate::deploy::quiescent_ids(&draining, &some_pool).await,
                draining,
                "a retained terminal row is history, not work — it must not pin a DRAINING \
                 deployment open for the retention window"
            );

            // A FAILED instance, by contrast, still counts: it needs a human before its
            // deployment may retire.
            let failed = park(&pool).await;
            let bytes = store
                .load(&dep(), failed)
                .await
                .unwrap()
                .unwrap()
                .serialised;
            let marked =
                InstanceSnapshot::mark_failed(&bytes, "SUTRA.RUNTIME.TASK.UNCAUGHT", "boom")
                    .unwrap();
            store
                .persist(
                    &dep(),
                    &InstanceState {
                        instance_id: failed,
                        serialised: marked,
                    },
                )
                .await
                .unwrap();
            assert!(
                crate::deploy::quiescent_ids(&draining, &some_pool)
                    .await
                    .is_empty(),
                "a FAILED instance is not finished — it must keep its deployment DRAINING"
            );
        }

        /// The quiescence gate's third leg: a parked external task is a worker-owed result whose
        /// completion re-enters through this deployment's channels, so it must pin the
        /// deployment DRAINING exactly as a pending outbox row does. A `failed` (terminal) task
        /// releases the gate, mirroring the outbox's poisoned posture.
        #[ignore = "docker"]
        #[tokio::test]
        async fn the_deploy_quiescence_gate_counts_parked_external_tasks() {
            use sutra_persistence::stores::{
                ExternalTaskRow, ExternalTaskStore, PgExternalTaskStore,
            };

            let pool = fresh_pool().await;
            let draining = vec![sutra_executor::DeploymentId::of(DEP).expect("deployment id")];
            let some_pool = Some(pool.clone());

            let store = PgExternalTaskStore::new(pool.clone());
            let now = time::OffsetDateTime::now_utc();
            let task = ExternalTaskRow {
                deployment: dep(),
                task_id: Uuid::new_v4(),
                instance_id: Uuid::new_v4(),
                channel: "score-in".into(),
                tenant: "acme".into(),
                module_key: "acme/scoring/1".into(),
                body: b"{}".to_vec().into(),
                content_type: Some("application/json".into()),
                headers: Default::default(),
                outbox_key: "quiescence-pin-probe".into(),
                traceparent: None,
                created_at: now,
                fetchable_at: now,
                lock_owner: None,
                lock_expires_at: None,
                attempt_count: 0,
                retries_left: 0,
                last_error: None,
                failed: false,
            };
            assert!(store.park(&task).await.expect("park"));
            assert!(
                crate::deploy::quiescent_ids(&draining, &some_pool)
                    .await
                    .is_empty(),
                "a parked external task is work a worker still owes — it must keep its \
                 deployment DRAINING"
            );

            // Spend the budget: the row turns terminal (`failed`) and stops pinning.
            let locked = store
                .fetch_and_lock(
                    &dep(),
                    &["score-in".into()],
                    "w1",
                    now,
                    now + time::Duration::minutes(5),
                    1,
                )
                .await
                .expect("fetch");
            assert_eq!(locked.len(), 1);
            assert!(store
                .fail(&dep(), task.task_id, "w1", now, 0, now, "gave up")
                .await
                .expect("fail"));
            assert_eq!(
                crate::deploy::quiescent_ids(&draining, &some_pool).await,
                draining,
                "a terminal external task is retained history, not pending work"
            );
        }

        /// A search for an instance while the instance moves between deployments. The move is held
        /// open between its two deployments' writes by a trigger that makes the delete of the
        /// instance row sleep; the search starts while it sleeps.
        mod moving_instance {
            use std::time::Duration;

            use sutra_crypto::KeyProvider;
            use sutra_persistence::step::{commit_instance_migration, InstanceMigration};
            use sutra_persistence::stores::{
                AliasStore, PgAliasStore, PgSubjectIndexStore, SubjectIndexStore,
            };

            use super::*;

            const DEP_A: &str = DEP;
            const DEP_B: &str = "dep-000000000000000000000043";
            const DEP_C: &str = "dep-000000000000000000000044";
            const MOVER: &str = "test::migrate";

            /// A database with every engine family, the deployment archive included, and its URL.
            async fn engine_database() -> (PgPool, String) {
                let port = container_port();
                let admin = PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&format!(
                        "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
                    ))
                    .await
                    .expect("admin pool");
                let db = format!(
                    "moving_it_{}",
                    DB_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                );
                sqlx::query(&format!("CREATE DATABASE {db}"))
                    .execute(&admin)
                    .await
                    .expect("create database");
                drop(admin);
                // The shipped families and the Rust-only addendum that marks timer waits, which a
                // migration reads.
                let mut roots = shipped_roots();
                roots.push(
                    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                        .join("../sutra-persistence/migrations/native"),
                );
                let root_refs: Vec<&std::path::Path> = roots.iter().map(PathBuf::as_path).collect();
                let scripts =
                    sutra_persistence::migrate::collect_migrations(&root_refs).expect("collect");
                let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/{db}");
                let mut conn = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
                    .await
                    .expect("migration connection");
                sutra_persistence::migrate::apply_migrations(&mut conn, &scripts)
                    .await
                    .expect("apply migrations");
                drop(conn);
                let pool = PgPoolOptions::new()
                    .max_connections(8)
                    .connect(&url)
                    .await
                    .expect("pool");
                (pool, url)
            }

            fn pin(dep: &str) -> PersistDeploymentId {
                PersistDeploymentId::new(dep).expect("persistence deployment id")
            }

            fn live(deps: &[&str]) -> Vec<sutra_executor::DeploymentId> {
                deps.iter()
                    .map(|d| sutra_executor::DeploymentId::of(d).expect("deployment id"))
                    .collect()
            }

            /// An engine state serving `deps`, in this order.
            fn serving(pool: &PgPool, deps: &[&str]) -> AppState {
                let state = state_with(pool.clone(), Duration::from_secs(3600), false);
                state.deployments.replace(live(deps));
                state
            }

            /// Park an instance under `dep`, with a live alias `orderId` = its own id and a subject
            /// row for `blind`.
            async fn park_in(pool: &PgPool, dep: &str, blind: &str) -> Uuid {
                let id = Uuid::new_v4();
                let snapshot = InstanceSnapshot::of_suspended(
                    "pay",
                    dep,
                    vec!["S".to_owned()],
                    [("amount".to_owned(), "42".to_owned())]
                        .into_iter()
                        .collect(),
                    vec!["W".to_owned()],
                    "S",
                    0,
                );
                PgInstanceStore::new(pool.clone())
                    .persist(
                        &pin(dep),
                        &InstanceState {
                            instance_id: id,
                            serialised: snapshot.write(),
                        },
                    )
                    .await
                    .expect("persist");
                PgAliasStore::new(pool.clone())
                    .record(&pin(dep), id, "orderId", &id.to_string(), true)
                    .await
                    .expect("alias row");
                PgSubjectIndexStore::new(pool.clone())
                    .record(&pin(dep), id, "caller", blind)
                    .await
                    .expect("subject row");
                id
            }

            async fn move_instance(pool: PgPool, id: Uuid, from: &'static str, to: &'static str) {
                let store = PgInstanceStore::new(pool.clone());
                assert!(store.claim(&pin(from), id, MOVER).await.expect("claim"));
                let row = store
                    .load(&pin(from), id)
                    .await
                    .expect("load")
                    .expect("the instance to move");
                let snapshot = InstanceSnapshot::migrate_pinned(
                    &row.serialised,
                    to,
                    None,
                    &Default::default(),
                    Some(1),
                )
                .expect("re-pin");
                commit_instance_migration(
                    &pool,
                    &InstanceMigration {
                        from: pin(from),
                        to: pin(to),
                        instance_id: id,
                        snapshot,
                        node_mapping: Default::default(),
                        process_id: None,
                        rearm_parks: None,
                        claim_owner: MOVER.to_owned(),
                    },
                )
                .await
                .expect("the move commits");
            }

            async fn slow_deletes(pool: &PgPool) {
                for statement in [
                    "CREATE FUNCTION slow_instance_delete() RETURNS trigger LANGUAGE plpgsql \
                     AS $$ BEGIN PERFORM pg_sleep(0.3); RETURN OLD; END $$",
                    "CREATE TRIGGER slow_instance_delete BEFORE DELETE ON instance_state \
                     FOR EACH ROW EXECUTE FUNCTION slow_instance_delete()",
                ] {
                    sqlx::query(statement).execute(pool).await.expect("trigger");
                }
            }

            /// Returns once a session of this database is in the given wait.
            async fn wait_for(pool: &PgPool, column: &str, value: &str) {
                let sql = format!(
                    "SELECT COUNT(*) FROM pg_stat_activity \
                     WHERE datname = current_database() AND {column} = '{value}'"
                );
                for _ in 0..1000 {
                    let waiting: i64 = sqlx::query_scalar(&sql)
                        .fetch_one(pool)
                        .await
                        .expect("activity");
                    if waiting > 0 {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                panic!("no session reached {column} = {value}");
            }

            /// Starts a move and returns once it is held open.
            async fn start_move(
                pool: &PgPool,
                id: Uuid,
                from: &'static str,
                to: &'static str,
            ) -> tokio::task::JoinHandle<()> {
                let moving = tokio::spawn(move_instance(pool.clone(), id, from, to));
                wait_for(pool, "wait_event", "PgSleep").await;
                moving
            }

            /// Instance, alias and subject rows of an instance, under any deployment.
            async fn rows_left(pool: &PgPool, id: Uuid) -> i64 {
                sqlx::query_scalar(
                    "SELECT (SELECT COUNT(*) FROM instance_state WHERE instance_id = $1) \
                          + (SELECT COUNT(*) FROM alias_index WHERE instance_id = $1) \
                          + (SELECT COUNT(*) FROM subject_index WHERE instance_id = $1)",
                )
                .bind(id)
                .fetch_one(pool)
                .await
                .expect("row count")
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn a_cancel_that_meets_a_migration_finds_the_instance() {
                let (pool, _) = engine_database().await;
                let id = park_in(&pool, DEP_A, "b").await;
                slow_deletes(&pool).await;
                let state = serving(&pool, &[DEP_B, DEP_A]);

                let moving = start_move(&pool, id, DEP_A, DEP_B).await;
                let response = instance_cancel_response(
                    &state,
                    &id.to_string(),
                    &AdminActor::anonymous(),
                    "admin",
                )
                .await;
                moving.await.expect("move task");

                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(body_of(response).await["deploymentId"], DEP_B);
                let row = PgInstanceStore::new(pool.clone())
                    .load(&pin(DEP_B), id)
                    .await
                    .expect("load")
                    .expect("the row under the target");
                assert_eq!(
                    InstanceSnapshot::read(&row.serialised).unwrap().status(),
                    STATUS_TERMINATED
                );
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn a_cancel_finds_an_instance_moved_to_a_new_deployment() {
                let (pool, _) = engine_database().await;
                let id = park_in(&pool, DEP_A, "b").await;
                slow_deletes(&pool).await;
                let state = serving(&pool, &[DEP_A]);

                let moving = start_move(&pool, id, DEP_A, DEP_B).await;
                let searching = state.clone();
                let cancel = tokio::spawn(async move {
                    instance_cancel_response(
                        &searching,
                        &id.to_string(),
                        &AdminActor::anonymous(),
                        "admin",
                    )
                    .await
                });
                // The cancel has read the live set once it waits on the move.
                wait_for(&pool, "wait_event_type", "Lock").await;
                state.deployments.replace(live(&[DEP_A, DEP_B]));
                moving.await.expect("move task");
                let response = cancel.await.expect("cancel task");

                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(body_of(response).await["deploymentId"], DEP_B);
            }

            /// The state's pool has one connection. A second user of it, queued behind the
            /// request's first query, holds it from that query until the move has committed, so a
            /// request that asks one deployment per transaction asks the source after the commit.
            #[ignore = "docker"]
            #[tokio::test]
            async fn an_inspect_that_meets_a_migration_finds_the_instance() {
                let (pool, url) = engine_database().await;
                let single = PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&url)
                    .await
                    .expect("single-connection pool");
                slow_deletes(&pool).await;
                let state = serving(&single, &[DEP_B, DEP_A]);

                let mut answers = Vec::new();
                for by_alias in [false, true] {
                    let id = park_in(&pool, DEP_A, "b").await;
                    let held = single.acquire().await.expect("connection");
                    let searching = state.clone();
                    let request = tokio::spawn(async move {
                        let key = id.to_string();
                        if by_alias {
                            instance_by_alias_response(&searching, "orderId", &key).await
                        } else {
                            instance_inspect_response(&searching, &key).await
                        }
                    });
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    let (release, released) = tokio::sync::oneshot::channel::<()>();
                    let queued = single.clone();
                    let holder = tokio::spawn(async move {
                        let connection = queued.acquire().await.expect("connection");
                        released.await.expect("release");
                        drop(connection);
                    });
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    let moving = start_move(&pool, id, DEP_A, DEP_B).await;
                    drop(held);
                    moving.await.expect("move task");
                    release.send(()).expect("holder waits");
                    holder.await.expect("holder task");
                    let response = request.await.expect("request task");
                    let status = response.status();
                    let body = body_of(response).await;
                    answers.push((by_alias, status, body["deploymentId"].clone()));
                }

                assert_eq!(
                    answers,
                    vec![
                        (false, StatusCode::OK, serde_json::json!(DEP_B)),
                        (true, StatusCode::OK, serde_json::json!(DEP_B)),
                    ],
                    "(by alias, status, deployment)"
                );
            }

            fn erasing(pool: &PgPool, indexed: &[&str]) -> (AppState, String) {
                let provider = Arc::new(sutra_crypto::HkdfKeyProvider::new(b"erasure-move-test"));
                let blind = provider.blind_index_key("acme").unwrap().blind("caller-1");
                let mut state = serving(pool, indexed);
                state.key_provider = Some(provider as Arc<dyn KeyProvider + Send + Sync>);
                for dep in indexed {
                    index(&state, dep);
                }
                (state, blind)
            }

            /// Publish `dep` in the live index as a deployment of the tenant.
            fn index(state: &AppState, dep: &str) {
                state.node_indexes.write().expect("index lock").insert(
                    dep.to_owned(),
                    Arc::new(crate::migrate::DeploymentNodeIndex::default().with_tenant("acme")),
                );
            }

            fn erasure_body() -> serde_json::Value {
                serde_json::json!({"keyId": "acme", "subjectName": "caller", "value": "caller-1"})
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn an_erasure_that_meets_a_migration_misses_nothing() {
                let mut missed = Vec::new();
                for (name, from, to, indexed, joins) in [
                    ("A to B", DEP_A, DEP_B, &[DEP_A, DEP_B][..], None),
                    ("B to A", DEP_B, DEP_A, &[DEP_A, DEP_B][..], None),
                    ("into a new one", DEP_A, DEP_C, &[DEP_A][..], Some(DEP_C)),
                ] {
                    let (pool, _) = engine_database().await;
                    let (state, blind) = erasing(&pool, indexed);
                    let id = park_in(&pool, from, &blind).await;
                    slow_deletes(&pool).await;

                    let moving = start_move(&pool, id, from, to).await;
                    let erasing = state.clone();
                    let erasure = tokio::spawn(async move {
                        subject_erase_response(&erasing, erasure_body(), &AdminActor::anonymous())
                            .await
                    });
                    // The erasure has read its deployment set once it waits on the move.
                    wait_for(&pool, "wait_event_type", "Lock").await;
                    if let Some(dep) = joins {
                        index(&state, dep);
                    }
                    moving.await.expect("move task");
                    let (status, Json(answer)) = erasure.await.expect("erasure task");

                    let left = rows_left(&pool, id).await;
                    if status != StatusCode::OK || left != 0 {
                        missed.push(format!("{name}: {status}, {left} rows left, {answer}"));
                    }
                }
                assert!(missed.is_empty(), "{missed:#?}");
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn an_erasure_that_cannot_finish_says_so() {
                let (pool, _) = engine_database().await;
                let (state, blind) = erasing(&pool, &[DEP_A, DEP_B]);
                let id = park_in(&pool, DEP_A, &blind).await;
                // Every round finds the instance, and it has moved on before it is erased.
                let moves = Arc::new(std::sync::atomic::AtomicU32::new(0));
                let (moved, mover) = (moves.clone(), pool.clone());
                let move_again =
                    move || -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
                        let round = moved.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let (from, to) = if round % 2 == 0 {
                            (DEP_A, DEP_B)
                        } else {
                            (DEP_B, DEP_A)
                        };
                        Box::pin(move_instance(mover.clone(), id, from, to))
                    };

                let (status, Json(answer)) = subject_erase_in_rounds(
                    &state,
                    erasure_body(),
                    &AdminActor::anonymous(),
                    AUDIT_CARRY_SHIP_TIMEOUT,
                    &move_again,
                )
                .await;

                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
                assert_eq!(moves.load(std::sync::atomic::Ordering::SeqCst), 5);
                assert!(
                    rows_left(&pool, id).await > 0,
                    "the instance has moved away"
                );

                let (status, Json(answer)) =
                    subject_erase_response(&state, erasure_body(), &AdminActor::anonymous()).await;
                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(answer["erasedCount"], 1);
                assert_eq!(rows_left(&pool, id).await, 0);
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn an_erasure_of_one_deployment_stays_there() {
                let (pool, _) = engine_database().await;
                let (state, blind) = erasing(&pool, &[DEP_A, DEP_B]);
                let id = park_in(&pool, DEP_A, &blind).await;
                move_instance(pool.clone(), id, DEP_A, DEP_B).await;
                let mut body = erasure_body();
                body["deploymentId"] = serde_json::json!(DEP_A);

                let (status, Json(answer)) =
                    subject_erase_response(&state, body, &AdminActor::anonymous()).await;

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(answer["matched"], 0);
                assert_eq!(answer["erasedCount"], 0);
                assert_eq!(rows_left(&pool, id).await, 3, "the instance stands");
            }

            /// An audit database of its own, the spool and the SQL store's shipper, wired into
            /// `state` as the engine wires them.
            struct Audited {
                audit: PgPool,
                spool: sutra_channels::AuditSpool,
                shipper: sutra_channels::ShipperHandle,
                dir: PathBuf,
            }

            impl Audited {
                async fn wire(state: &mut AppState) -> Audited {
                    let audit = fresh_audit_pool().await;
                    let dir =
                        std::env::temp_dir().join(format!("sutra-erasure-{}", Uuid::new_v4()));
                    let spool =
                        sutra_channels::AuditSpool::open(sutra_channels::AuditSpoolConfig {
                            dir: dir.clone(),
                            sync_linger: Duration::from_millis(2),
                            sinks: ["sql".to_string()].into_iter().collect(),
                            ..Default::default()
                        })
                        .expect("spool opens");
                    let shipper = sutra_channels::spawn_audit_shipper(
                        &tokio::runtime::Handle::current(),
                        &spool,
                        Arc::new(crate::audit_sinks::SqlAuditStore::new(
                            crate::audit_owner::AuditIdentity::new(audit.clone(), audit.clone()),
                        )),
                        Default::default(),
                    );
                    set_audit(state, &audit);
                    state.audit_spool = Some(spool.sender());
                    state.audit_sql_shipped = Some(shipper.progress());
                    Audited {
                        audit,
                        spool,
                        shipper,
                        dir,
                    }
                }

                async fn append(&self, events: Vec<sutra_channels::AuditEvent>) {
                    let sender = self.spool.sender();
                    for event in events {
                        sender.append(event);
                    }
                    sender.barrier().await.expect("spool syncs");
                }

                async fn close(self) {
                    self.shipper.shutdown(Duration::from_millis(200)).await;
                    self.spool.shutdown().expect("spool closes");
                    let _ = std::fs::remove_dir_all(self.dir);
                }
            }

            const PASS_AT: &str = "2026-11-24T10:00:00Z";

            fn pass(id: &str) -> sutra_channels::AuditAttempt {
                sutra_channels::AuditAttempt {
                    id: id.to_owned(),
                    base: 0,
                    at: PASS_AT.to_owned(),
                }
            }

            /// A record of a step that is still running until its marker follows.
            fn step_record(instance: Uuid, attempt: &str) -> sutra_channels::AuditEvent {
                sutra_channels::AuditEvent {
                    sink: "sql".to_owned(),
                    deployment_id: DEP_A.to_owned(),
                    instance_id: instance.to_string(),
                    seq: 1,
                    at: PASS_AT.to_owned(),
                    event_type: "NODE_ENTERED".to_owned(),
                    payload_json: serde_json::json!({"ssn": "000-00-0000"}).to_string(),
                    attempt: Some(pass(attempt)),
                    ..Default::default()
                }
            }

            fn committed(instance: Uuid, attempt: &str) -> sutra_channels::AuditEvent {
                sutra_channels::OpenAttempt {
                    attempt: pass(attempt),
                    deployment_id: DEP_A.to_owned(),
                    instance_id: instance.to_string(),
                    last_seq: 1,
                    terminal: false,
                    prepared: Vec::new(),
                    interruption: false,
                    records: sutra_channels::AttemptRecords::Spooled,
                }
                .marker(true)
            }

            /// Retain an instance as finished, as its last step does.
            async fn finish(pool: &PgPool, dep: &str, id: Uuid) {
                let store = PgInstanceStore::new(pool.clone());
                let row = store
                    .load(&pin(dep), id)
                    .await
                    .expect("load")
                    .expect("the instance to finish");
                let marked = store
                    .mark_terminal(&pin(dep), id, &row.serialised)
                    .await
                    .expect("mark terminal");
                assert_eq!(marked, 1);
            }

            async fn erase(state: &AppState) -> (StatusCode, serde_json::Value) {
                let (status, Json(answer)) =
                    subject_erase_response(state, erasure_body(), &AdminActor::anonymous()).await;
                (status, answer)
            }

            #[ignore = "docker"]
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn an_erasure_does_not_wait_for_another_instances_step() {
                let (pool, _) = engine_database().await;
                let (mut state, blind) = erasing(&pool, &[DEP_A]);
                let audited = Audited::wire(&mut state).await;
                let id = park_in(&pool, DEP_A, &blind).await;
                let other = park_in(&pool, DEP_A, "other").await;
                audited
                    .append(vec![
                        step_record(other, "running"),
                        step_record(id, "done"),
                        committed(id, "done"),
                    ])
                    .await;

                let (status, answer) = tokio::time::timeout(Duration::from_secs(5), erase(&state))
                    .await
                    .expect("the erasure answers while the other step runs");

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(answer["erasedCount"], 1);
                assert_eq!(
                    payloads(&audited.audit, id).await,
                    vec![serde_json::json!({})]
                );
                audited.close().await;
            }

            #[ignore = "docker"]
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn a_migration_does_not_wait_for_another_instances_step() {
                let (pool, _) = engine_database().await;
                let mut state = serving(&pool, &[DEP_A, DEP_B]);
                let audited = Audited::wire(&mut state).await;
                let model = br#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="pay">
    <bpmn:startEvent id="S"/>
    <bpmn:receiveTask id="W">
      <bpmn:extensionElements><q:source channel="answers"/></bpmn:extensionElements>
    </bpmn:receiveTask>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="W"/>
    <bpmn:sequenceFlow id="f2" sourceRef="W" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;
                let modules = [Arc::new(
                    sutra_bpmn::BpmnModelLoader::new()
                        .load(model)
                        .expect("BPMN loads"),
                )];
                for dep in [DEP_A, DEP_B] {
                    state.node_indexes.write().expect("index lock").insert(
                        dep.to_owned(),
                        Arc::new(crate::migrate::DeploymentNodeIndex::of_modules(&modules)),
                    );
                }
                state.deploy_status.write().expect("status lock").active =
                    vec![(DEP_B.to_owned(), "pay".to_owned())];
                let id = park_in(&pool, DEP_A, "b").await;
                let other = park_in(&pool, DEP_A, "b").await;
                audited
                    .append(vec![
                        step_record(other, "running"),
                        step_record(id, "done"),
                        committed(id, "done"),
                    ])
                    .await;

                let key = id.to_string();
                let response = tokio::time::timeout(
                    Duration::from_secs(5),
                    instance_migrate_response(
                        &state,
                        &key,
                        serde_json::json!({"targetDeploymentId": DEP_B}),
                        &AdminActor::anonymous(),
                    ),
                )
                .await
                .expect("the migration answers while the other step runs");

                let status = response.status();
                let body = body_of(response).await;
                assert_eq!(status, StatusCode::OK, "{body}");
                assert!(body.get("auditCarryError").is_none(), "{body}");
                let moved = own_store(&audited.audit)
                    .await
                    .list_for_instance(&pin(DEP_B), id, 0, 100)
                    .await
                    .expect("journal");
                assert!(
                    moved.iter().any(|r| r.event_type == "NODE_ENTERED"),
                    "the journal moved with the instance"
                );
                audited.close().await;
            }

            #[ignore = "docker"]
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn an_erasure_waits_for_the_instances_own_records() {
                let (pool, _) = engine_database().await;
                let (mut state, blind) = erasing(&pool, &[DEP_A]);
                let audited = Audited::wire(&mut state).await;
                let id = park_in(&pool, DEP_A, &blind).await;
                audited.append(vec![step_record(id, "late")]).await;
                let sender = audited.spool.sender();
                let marker = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    sender.append(committed(id, "late"));
                });

                let (status, answer) = erase(&state).await;

                marker.await.expect("marker task");
                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(
                    payloads(&audited.audit, id).await,
                    vec![serde_json::json!({})],
                    "the late record is stored and emptied"
                );
                audited.close().await;
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn an_erasure_reaches_a_finished_instance_of_a_retired_deployment() {
                let (pool, _) = engine_database().await;
                let (state, blind) = erasing(&pool, &[DEP_A]);
                let id = park_in(&pool, DEP_C, &blind).await;
                finish(&pool, DEP_C, id).await;

                let (status, answer) = erase(&state).await;

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(answer["matched"], 1);
                assert_eq!(answer["erasedCount"], 1);
                assert_eq!(rows_left(&pool, id).await, 0);
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn a_finished_instance_of_a_retired_deployment_can_be_read() {
                let (pool, _) = engine_database().await;
                let mut state = serving(&pool, &[DEP_A]);
                set_audit(&mut state, &fresh_audit_pool().await);
                let id = park_in(&pool, DEP_C, "b").await;
                finish(&pool, DEP_C, id).await;

                let inspect = instance_inspect_response(&state, &id.to_string()).await;
                assert_eq!(inspect.status(), StatusCode::OK);
                assert_eq!(body_of(inspect).await["deploymentId"], DEP_C);

                let history =
                    instance_history_response(&state, &id.to_string(), &HashMap::new()).await;
                assert_eq!(history.status(), StatusCode::OK);
                assert_eq!(body_of(history).await["deploymentId"], DEP_C);
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn an_erasure_searches_more_finished_deployments_than_one_group() {
                let (pool, _) = engine_database().await;
                let (state, blind) = erasing(&pool, &[DEP_A]);
                let mut wanted = None;
                for n in 0..=FINISHED_SEARCH_GROUP {
                    let dep = format!("dep-{:024}", 100 + n);
                    let last = n == FINISHED_SEARCH_GROUP;
                    let id = park_in(&pool, &dep, if last { &blind } else { "other" }).await;
                    finish(&pool, &dep, id).await;
                    if last {
                        wanted = Some(id);
                    }
                }

                let (status, answer) = erase(&state).await;

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(answer["erasedCount"], 1);
                assert_eq!(answer["deploymentsScanned"], 2);
                assert_eq!(rows_left(&pool, wanted.expect("the last one")).await, 0);
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn an_erasure_does_not_count_a_foreign_deployment() {
                let (pool, _) = engine_database().await;
                let (state, _) = erasing(&pool, &[DEP_A]);
                let id = park_in(&pool, DEP_C, "another-tenants-value").await;
                finish(&pool, DEP_C, id).await;
                let before = rows_left(&pool, id).await;

                let (status, answer) = erase(&state).await;

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(answer["matched"], 0);
                assert_eq!(answer["deploymentsScanned"], 1);
                assert_eq!(rows_left(&pool, id).await, before);
            }

            /// The engine's key, as `state` finds it.
            async fn owner_of(state: &AppState) -> AuditOwner {
                let identity = state.audit_identity.as_ref().expect("identity");
                identity.owner().await.expect("owner")
            }

            /// A state whose engine database is `pool` and whose audit database is `audit`.
            async fn sharing(
                pool: &PgPool,
                audit: &PgPool,
                indexed: &[&str],
            ) -> (AppState, String, AuditOwner) {
                let (mut state, blind) = erasing(pool, indexed);
                state.audit_identity = Some(AuditIdentity::new(pool.clone(), audit.clone()));
                state.audit_pool = Some(audit.clone());
                let owner = owner_of(&state).await;
                (state, blind, owner)
            }

            /// A row written straight into the audit table, under `engine` (0: none).
            async fn row_of(
                audit: &PgPool,
                dep: &str,
                id: Uuid,
                engine: i64,
                seq: i32,
                value: &str,
            ) {
                sqlx::query(
                    "INSERT INTO audit_event \
                       (deployment_id, instance_id, seq, at, event_type, payload_json, engine) \
                     VALUES ($1, $2, $3, now(), 'NODE_ENTERED', $4, $5)",
                )
                .bind(dep)
                .bind(id)
                .bind(seq)
                .bind(value)
                .bind(engine)
                .execute(audit)
                .await
                .expect("audit row");
            }

            fn ssn(value: &str) -> String {
                serde_json::json!({ "ssn": value }).to_string()
            }

            /// `(seq, payload)` of an instance's rows, over all engines and deployments.
            async fn stored(audit: &PgPool, id: Uuid) -> Vec<(i32, serde_json::Value)> {
                let rows: Vec<(i32, String)> = sqlx::query_as(
                    "SELECT seq, payload_json FROM audit_event WHERE instance_id = $1 ORDER BY seq",
                )
                .bind(id)
                .fetch_all(audit)
                .await
                .expect("rows");
                rows.into_iter()
                    .map(|(seq, payload)| (seq, serde_json::from_str(&payload).expect("JSON")))
                    .collect()
            }

            async fn history(state: &AppState, id: Uuid) -> (StatusCode, serde_json::Value) {
                let response =
                    instance_history_response(state, &id.to_string(), &HashMap::new()).await;
                (response.status(), body_of(response).await)
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn an_erasure_reaches_records_written_under_a_former_engine_database() {
                let (pool, _) = engine_database().await;
                sqlx::query(
                    "INSERT INTO engine_identity (engine_database, left_at) \
                     VALUES ('db-former', now())",
                )
                .execute(&pool)
                .await
                .expect("former name");
                let audit = fresh_audit_pool().await;
                let (state, blind, _) = sharing(&pool, &audit, &[DEP_A]).await;
                let former = AuditOwner::of("db-former").key();
                let id = park_in(&pool, DEP_A, &blind).await;
                let (raw, reference) = recording(&state.object_stores, "erasure-former-it").await;
                let media = serde_json::json!({"media": [reference]}).to_string();
                row_of(&audit, DEP_A, id, former, 1, &media).await;
                row_of(&audit, DEP_C, id, former, 2, &ssn("000-00-0000")).await;

                let (status, answer) = erase(&state).await;

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(answer["formerNameRecords"], 2, "{answer}");
                assert!(raw.keys().is_empty(), "the recording is deleted");
                let rows = stored(&audit, id).await;
                assert_eq!(rows[0].1["media"][0]["erased"], true);
                assert_eq!(rows[1].1, serde_json::json!({}));
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn an_erasure_reaches_the_records_of_a_purged_instance_of_a_retired_deployment() {
                let (pool, _) = engine_database().await;
                let audit = fresh_audit_pool().await;
                let (state, blind, _) = sharing(&pool, &audit, &[DEP_A]).await;
                let id = park_in(&pool, DEP_C, &blind).await;
                for table in ["instance_state", "alias_index"] {
                    sqlx::query(&format!("DELETE FROM {table} WHERE instance_id = $1"))
                        .bind(id)
                        .execute(&pool)
                        .await
                        .expect("purge");
                }
                row_of(&audit, DEP_C, id, 0, 1, &ssn("000-00-0000")).await;

                let rename = |from: &'static str, to: &'static str| {
                    let audit = audit.clone();
                    async move {
                        sqlx::query(&format!("ALTER TABLE {from} RENAME TO {to}"))
                            .execute(&audit)
                            .await
                            .expect("rename");
                    }
                };
                rename("audit_deployment", "audit_deployment_away").await;
                let (status, answer) = erase(&state).await;
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{answer}");
                assert_eq!(rows_left(&pool, id).await, 1, "the subject row stands");
                assert_eq!(stored(&audit, id).await[0].1["ssn"], "000-00-0000");
                rename("audit_deployment_away", "audit_deployment").await;

                let (status, answer) = erase(&state).await;

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(answer["erasedCount"], 1);
                assert_eq!(answer["recordsWithoutEngine"], 1);
                assert_eq!(rows_left(&pool, id).await, 0);
                assert_eq!(stored(&audit, id).await[0].1, serde_json::json!({}));
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn an_erasure_reports_the_records_of_another_engine_and_leaves_them() {
                let (pool, _) = engine_database().await;
                let (other_pool, _) = engine_database().await;
                let audit = fresh_audit_pool().await;
                let (state, blind, mine) = sharing(&pool, &audit, &[DEP_A]).await;
                let (mut other, _, theirs) = sharing(&other_pool, &audit, &[DEP_A]).await;
                let id = park_in(&pool, DEP_A, &blind).await;
                PgSubjectIndexStore::new(other_pool.clone())
                    .record(&pin(DEP_A), id, "caller", &blind)
                    .await
                    .expect("subject row");
                // Both engines declare both stores: their recording must stay because it is not
                // this engine's, not because this engine has no store for it.
                other.object_stores = state.object_stores.clone();
                let (raw, reference) = recording(&state.object_stores, "engines-mine-it").await;
                let (their_raw, their_reference) =
                    recording(&state.object_stores, "engines-theirs-it").await;
                let media = |r: serde_json::Value| serde_json::json!({ "media": [r] }).to_string();
                row_of(&audit, DEP_A, id, mine.key(), 1, &media(reference)).await;
                row_of(&audit, DEP_A, id, theirs.key(), 2, &media(their_reference)).await;
                row_of(&audit, DEP_A, id, theirs.key(), 3, &ssn("000-00-0000")).await;
                let their_name: String = sqlx::query_scalar(
                    "SELECT engine_database::text FROM audit_engine WHERE engine = $1",
                )
                .bind(theirs.key())
                .fetch_one(&audit)
                .await
                .expect("the other engine's name");
                let before = stored(&audit, id).await;

                let (status, answer) = erase(&state).await;

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(answer["ownRecords"], 1);
                let listed = &answer["otherEngineRecords"];
                assert_eq!(listed[0]["engine"], their_name.as_str(), "{answer}");
                assert!(listed[0]["lastSeenAt"].is_string(), "{answer}");
                assert_eq!(listed[0]["instances"], 1);
                assert_eq!(listed[0]["records"], 2);
                assert!(raw.keys().is_empty());
                assert!(!their_raw.keys().is_empty(), "their recording stays");
                assert_eq!(stored(&audit, id).await[1..], before[1..]);
                let event: String = sqlx::query_scalar(
                    "SELECT diagnostic_json FROM audit_event \
                     WHERE event_type = 'SUTRA.SUBJECT_ERASED'",
                )
                .fetch_one(&audit)
                .await
                .expect("the event");
                let event: serde_json::Value = serde_json::from_str(&event).expect("JSON");
                assert_eq!(&event["otherEngineRecords"], listed);
                assert_eq!(event["ownRecords"], 1);

                let (status, answer) = erase(&other).await;

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(answer["ownRecords"], 2);
                assert!(their_raw.keys().is_empty());
                assert_eq!(stored(&audit, id).await[2].1, serde_json::json!({}));
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn an_erasure_stops_at_a_recording_it_cannot_delete() {
                use sutra_objectstore::ObjectStore;
                let (pool, _) = engine_database().await;
                sqlx::query(
                    "INSERT INTO engine_identity (engine_database, left_at) \
                     VALUES ('db-former', now())",
                )
                .execute(&pool)
                .await
                .expect("former name");
                let audit = fresh_audit_pool().await;
                let (state, blind, _) = sharing(&pool, &audit, &[DEP_A]).await;
                let id = park_in(&pool, DEP_A, &blind).await;
                let location =
                    sutra_objectstore::StoreLocation::parse("memory://erasure-late-it/calls")
                        .expect("location");
                let raw = sutra_objectstore::MemoryObjectStore::new(location.clone());
                let put = raw
                    .put("c1.wav", b"RIFF-recording".to_vec(), "audio/wav")
                    .await
                    .expect("put");
                let media = serde_json::json!({"media": [{"kind": "media", "uri": put.uri,
                    "sha256": put.sha256, "bytes": put.bytes, "callId": "c1"}]});
                let former = AuditOwner::of("db-former").key();
                row_of(&audit, DEP_A, id, former, 1, &media.to_string()).await;

                let (status, answer) = erase(&state).await;

                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{answer}");
                assert_eq!(rows_left(&pool, id).await, 3, "nothing was erased");
                assert_eq!(stored(&audit, id).await[0].1, media);

                state
                    .object_stores
                    .register(sutra_objectstore::NamedStore::new(
                        "erasure-late-it",
                        Arc::new(raw.clone()),
                        location,
                        None,
                        "recordings",
                    ));
                let (status, answer) = erase(&state).await;

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert!(raw.keys().is_empty());
                assert_eq!(rows_left(&pool, id).await, 0);
                assert_eq!(stored(&audit, id).await[0].1["media"][0]["erased"], true);
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn the_history_shows_the_engines_own_records_only() {
                let (pool, _) = engine_database().await;
                let audit = fresh_audit_pool().await;
                let (state, _, mine) = sharing(&pool, &audit, &[DEP_A]).await;
                let theirs = AuditOwner::of("db-other").key();
                let id = Uuid::new_v4();
                row_of(&audit, DEP_A, id, mine.key(), 1, "{}").await;
                row_of(&audit, DEP_A, id, 0, 2, "{}").await;
                row_of(&audit, DEP_A, id, theirs, 3, "{}").await;
                let counts = serde_json::json!({"withoutEngine": 1, "otherEngines": 1});

                let (status, body) = history(&state, id).await;

                assert_eq!(status, StatusCode::OK, "{body}");
                assert_eq!(body["events"].as_array().expect("events").len(), 1);
                assert_eq!(body["events"][0]["seq"], 1);
                assert_eq!(body["recordsElsewhere"], counts);

                let unseen = Uuid::new_v4();
                row_of(&audit, DEP_A, unseen, 0, 1, "{}").await;
                row_of(&audit, DEP_A, unseen, theirs, 2, "{}").await;
                let (status, body) = history(&state, unseen).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
                assert_eq!(body["recordsElsewhere"], counts);
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn the_history_of_a_stored_instance_shows_its_old_records_at_once() {
                let (pool, _) = engine_database().await;
                let audit = fresh_audit_pool().await;
                let (state, _, _) = sharing(&pool, &audit, &[DEP_A]).await;
                let id = park_in(&pool, DEP_A, "b").await;
                row_of(&audit, DEP_A, id, 0, 1, "{}").await;
                row_of(&audit, DEP_A, id, 0, 2, "{}").await;

                let (status, body) = history(&state, id).await;

                assert_eq!(status, StatusCode::OK, "{body}");
                assert_eq!(body["events"].as_array().expect("events").len(), 2);
                assert!(body.get("recordsElsewhere").is_none(), "{body}");
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn clear_records_of_another_engine_stay() {
                let (pool, _) = engine_database().await;
                let audit = fresh_audit_pool().await;
                let (state, _, mine) = sharing(&pool, &audit, &[DEP_A]).await;
                let theirs = AuditOwner::of("db-other").key();
                let id = Uuid::new_v4();
                row_of(&audit, DEP_A, id, mine.key(), 1, &ssn("111-11-1111")).await;
                row_of(&audit, DEP_A, id, theirs, 2, &ssn("222-22-2222")).await;
                sqlx::query("UPDATE audit_event SET redaction_off = true")
                    .execute(&audit)
                    .await
                    .expect("clear records");
                let elsewhere = serde_json::json!({"withoutEngine": 0, "otherEngines": 1});

                for dry_run in [true, false] {
                    let (status, Json(answer)) = clear_records_erase_response(
                        &state,
                        serde_json::json!({ "dryRun": dry_run }),
                        &AdminActor::anonymous(),
                    )
                    .await;
                    assert_eq!(status, StatusCode::OK, "{answer}");
                    assert_eq!(answer["sql"]["records"], 1, "{answer}");
                    assert_eq!(answer["recordsElsewhere"], elsewhere, "{answer}");
                }
                let rows = stored(&audit, id).await;
                assert_eq!(rows[0].1, serde_json::json!({}));
                assert_eq!(rows[1].1["ssn"], "222-22-2222");
            }

            // ---- an erasure with audit files and a spool -------------------------------------

            const ERASED: &str = "111-11-1111";
            const KEPT: &str = "222-22-2222";

            /// A store that takes nothing.
            struct Down;

            impl sutra_channels::AuditSink for Down {
                fn name(&self) -> &str {
                    "otel"
                }
                fn ship<'a>(
                    &'a self,
                    _spool_id: &'a str,
                    _records: &'a [sutra_channels::SpoolRecord],
                ) -> sutra_channels::BoxFuture<'a, Result<(), sutra_channels::Diagnostic>>
                {
                    Box::pin(async {
                        Err(sutra_channels::Diagnostic::error(
                            sutra_channels::AUDIT_SINK_WRITE_FAILED,
                            "down",
                        ))
                    })
                }
            }

            /// An audit database, a spool, the SQL and file shippers and, when asked, a telemetry
            /// store that is down, wired into `state` as the engine wires them.
            struct Filed {
                audit: PgPool,
                dir: PathBuf,
                spool: sutra_channels::AuditSpool,
                shippers: Vec<sutra_channels::ShipperHandle>,
            }

            impl Filed {
                async fn wire(state: &mut AppState, telemetry: bool) -> Filed {
                    let audit = fresh_audit_pool().await;
                    let dir = std::env::temp_dir().join(format!("sutra-filed-{}", Uuid::new_v4()));
                    Filed::open(state, audit, dir, Duration::from_secs(900), telemetry)
                }

                fn open(
                    state: &mut AppState,
                    audit: PgPool,
                    dir: PathBuf,
                    dedup_window: Duration,
                    telemetry: bool,
                ) -> Filed {
                    let spool =
                        sutra_channels::AuditSpool::open(sutra_channels::AuditSpoolConfig {
                            dir: dir.join("spool"),
                            sync_linger: Duration::from_millis(2),
                            sinks: ["sql", "jsonl", "otel"].map(String::from).into(),
                            ..Default::default()
                        })
                        .expect("spool opens");
                    let mut config = sutra_channels::AuditFilesConfig::new(dir.join("files"));
                    config.dedup_window = dedup_window;
                    let files = Arc::new(
                        sutra_channels::JsonlFileStore::open(config, spool.sender().spool_id())
                            .expect("file store opens"),
                    );
                    let mut sinks: Vec<Arc<dyn sutra_channels::AuditSink>> = vec![
                        Arc::new(crate::audit_sinks::SqlAuditStore::new(AuditIdentity::new(
                            audit.clone(),
                            audit.clone(),
                        ))),
                        files.clone(),
                    ];
                    if telemetry {
                        sinks.push(Arc::new(Down));
                    }
                    let shippers: Vec<_> = sinks
                        .into_iter()
                        .map(|sink| {
                            sutra_channels::spawn_audit_shipper(
                                &tokio::runtime::Handle::current(),
                                &spool,
                                sink,
                                Default::default(),
                            )
                        })
                        .collect();
                    set_audit(state, &audit);
                    state.audit_spool = Some(spool.sender());
                    state.audit_sql_shipped = Some(shippers[0].progress());
                    state.clear_records = crate::audit_clear::ClearRecords {
                        shippers: shippers.iter().map(|s| s.progress()).collect(),
                        files: Some(files),
                        ..Default::default()
                    };
                    Filed {
                        audit,
                        dir,
                        spool,
                        shippers,
                    }
                }

                async fn append(&self, events: Vec<sutra_channels::AuditEvent>) {
                    let sender = self.spool.sender();
                    for event in events {
                        sender.append(event);
                    }
                    sender.barrier().await.expect("spool syncs");
                }

                /// Waits until the SQL and file stores hold all the spool has.
                async fn shipped(&self) {
                    let sender = self.spool.sender();
                    sender.barrier().await.expect("spool syncs");
                    for shipper in &self.shippers[..2] {
                        shipper
                            .ship_through(sender.durable_through(), Duration::from_secs(20))
                            .await
                            .expect("shipped");
                    }
                }

                async fn in_rows(&self, value: &str) -> bool {
                    sqlx::query_scalar(
                        "SELECT EXISTS (SELECT 1 FROM audit_event \
                           WHERE strpos(payload_json, $1) > 0)",
                    )
                    .bind(value)
                    .fetch_one(&self.audit)
                    .await
                    .expect("rows")
                }

                fn in_files(&self, value: &str) -> bool {
                    holds(&self.dir.join("files"), value)
                }

                fn in_spool(&self, value: &str) -> bool {
                    holds(&self.dir.join("spool"), value)
                }

                async fn stop(self) -> (PgPool, PathBuf) {
                    for shipper in self.shippers {
                        shipper.shutdown(Duration::from_millis(200)).await;
                    }
                    self.spool.shutdown().expect("spool closes");
                    (self.audit, self.dir)
                }

                async fn close(self) {
                    let (_, dir) = self.stop().await;
                    let _ = std::fs::remove_dir_all(dir);
                }
            }

            /// Whether a file under `dir` holds `value`.
            fn holds(dir: &std::path::Path, value: &str) -> bool {
                let Ok(entries) = std::fs::read_dir(dir) else {
                    return false;
                };
                entries.flatten().any(|entry| {
                    let path = entry.path();
                    if path.is_dir() {
                        holds(&path, value)
                    } else {
                        std::fs::read(&path).is_ok_and(|bytes| {
                            bytes.windows(value.len()).any(|w| w == value.as_bytes())
                        })
                    }
                })
            }

            /// A clear record of `instance` for `sink`, of a step that runs until its marker.
            fn clear(
                sink: &str,
                instance: Uuid,
                attempt: &str,
                value: &str,
            ) -> sutra_channels::AuditEvent {
                sutra_channels::AuditEvent {
                    sink: sink.to_owned(),
                    payload_json: ssn(value),
                    redaction_off: true,
                    ..step_record(instance, attempt)
                }
            }

            fn in_both(
                instance: Uuid,
                attempt: &str,
                value: &str,
            ) -> Vec<sutra_channels::AuditEvent> {
                ["sql", "jsonl"]
                    .map(|sink| clear(sink, instance, attempt, value))
                    .into()
            }

            /// The instance to erase with its step done, and another one whose step stays open.
            async fn two_instances(pool: &PgPool, blind: &str, filed: &Filed) -> (Uuid, Uuid) {
                let id = park_in(pool, DEP_A, blind).await;
                let other = park_in(pool, DEP_A, "other").await;
                let mut events = in_both(other, "running", KEPT);
                events.extend(in_both(id, "done", ERASED));
                events.push(committed(id, "done"));
                filed.append(events).await;
                (id, other)
            }

            async fn erase_at_once(state: &AppState) -> (StatusCode, serde_json::Value) {
                tokio::time::timeout(Duration::from_secs(5), erase(state))
                    .await
                    .expect("the erasure answers")
            }

            #[ignore = "docker"]
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn an_erasure_with_audit_files_does_not_wait_for_another_instances_step() {
                let (pool, _) = engine_database().await;
                let (mut state, blind) = erasing(&pool, &[DEP_A]);
                let filed = Filed::wire(&mut state, false).await;
                let (_, other) = two_instances(&pool, &blind, &filed).await;

                let (status, answer) = erase_at_once(&state).await;

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(answer["erasedCount"], 1);
                assert!(!filed.in_rows(ERASED).await);
                assert!(!filed.in_files(ERASED));
                assert!(!filed.in_spool(ERASED));

                filed.append(vec![committed(other, "running")]).await;
                filed.shipped().await;
                assert!(filed.in_rows(KEPT).await);
                assert!(filed.in_files(KEPT));
                filed.close().await;
            }

            #[ignore = "docker"]
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn a_restart_after_an_erasure_brings_no_value_back() {
                let (pool, _) = engine_database().await;
                let (mut state, blind) = erasing(&pool, &[DEP_A]);
                let audit = fresh_audit_pool().await;
                let dir = std::env::temp_dir().join(format!("sutra-filed-{}", Uuid::new_v4()));
                let filed = Filed::open(&mut state, audit, dir, Duration::ZERO, false);
                let (_, other) = two_instances(&pool, &blind, &filed).await;
                let (status, answer) = erase_at_once(&state).await;
                assert_eq!(status, StatusCode::OK, "{answer}");

                let (audit, dir) = filed.stop().await;
                let filed = Filed::open(&mut state, audit, dir, Duration::ZERO, false);
                filed.append(vec![committed(other, "running")]).await;
                filed.shipped().await;

                assert!(filed.in_files(KEPT));
                assert!(!filed.in_files(ERASED));
                assert!(!filed.in_rows(ERASED).await);
                filed.close().await;
            }

            #[ignore = "docker"]
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn an_erasure_waits_for_its_own_records_in_the_files() {
                let (pool, _) = engine_database().await;
                let (mut state, blind) = erasing(&pool, &[DEP_A]);
                let filed = Filed::wire(&mut state, false).await;
                let id = park_in(&pool, DEP_A, &blind).await;
                filed.append(in_both(id, "late", ERASED)).await;
                let sender = filed.spool.sender();
                let marker = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    sender.append(committed(id, "late"));
                });

                let (status, answer) = erase(&state).await;

                marker.await.expect("marker task");
                assert_eq!(status, StatusCode::OK, "{answer}");
                filed.shipped().await;
                assert!(!filed.in_files(ERASED));
                assert!(!filed.in_spool(ERASED));
                filed.close().await;
            }

            #[ignore = "docker"]
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn an_erasure_names_the_instance_it_waited_for() {
                let (pool, _) = engine_database().await;
                let (mut state, blind) = erasing(&pool, &[DEP_A]);
                let filed = Filed::wire(&mut state, false).await;
                let id = park_in(&pool, DEP_A, &blind).await;
                filed.append(in_both(id, "open", ERASED)).await;

                let (status, Json(answer)) = subject_erase_in_rounds(
                    &state,
                    erasure_body(),
                    &AdminActor::anonymous(),
                    Duration::from_secs(1),
                    &|| Box::pin(async {}),
                )
                .await;

                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
                let error = answer["error"].as_str().expect("error");
                assert!(error.contains(&id.to_string()), "{answer}");
                assert_eq!(rows_left(&pool, id).await, 3, "nothing erased");
                assert!(filed.in_spool(ERASED));

                filed.append(vec![committed(id, "open")]).await;
                let (status, answer) = erase(&state).await;
                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(rows_left(&pool, id).await, 0);
                assert!(!filed.in_files(ERASED));
                filed.close().await;
            }

            #[ignore = "docker"]
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn a_telemetry_store_that_is_down_does_not_hold_an_erasure() {
                let (pool, _) = engine_database().await;
                let (mut state, blind) = erasing(&pool, &[DEP_A]);
                let filed = Filed::wire(&mut state, true).await;
                let id = park_in(&pool, DEP_A, &blind).await;
                let mut events = in_both(id, "done", ERASED);
                events.push(clear("otel", id, "done", ERASED));
                events.push(committed(id, "done"));
                filed.append(events).await;

                let (status, answer) = erase_at_once(&state).await;

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert!(!filed.in_spool(ERASED), "its record has no value");
                assert!(!filed.in_files(ERASED));
                filed.close().await;
            }

            #[ignore = "docker"]
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn an_erasure_stopped_at_the_files_is_finished_by_the_next_call() {
                let (pool, _) = engine_database().await;
                let (mut state, blind) = erasing(&pool, &[DEP_A]);
                let filed = Filed::wire(&mut state, false).await;
                let id = park_in(&pool, DEP_A, &blind).await;
                let mut events = in_both(id, "done", ERASED);
                events.push(committed(id, "done"));
                filed.append(events).await;
                filed.shipped().await;
                let (files, away) = (filed.dir.join("files"), filed.dir.join("away"));
                std::fs::rename(&files, &away).expect("move away");

                let (status, answer) = erase(&state).await;

                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{answer}");
                assert_eq!(rows_left(&pool, id).await, 1, "the subject row stands");
                std::fs::rename(&away, &files).expect("move back");
                let (status, answer) = erase(&state).await;
                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(rows_left(&pool, id).await, 0);
                assert!(!filed.in_files(ERASED));
                assert!(!filed.in_spool(ERASED));
                filed.close().await;
            }

            #[ignore = "docker"]
            #[tokio::test]
            async fn an_erasure_during_a_migrations_journal_carry_leaves_nothing_in_clear() {
                let (pool, _) = engine_database().await;
                let (mut state, blind) = erasing(&pool, &[DEP_A, DEP_B]);
                let audit = fresh_audit_pool().await;
                set_audit(&mut state, &audit);
                let id = park_in(&pool, DEP_A, &blind).await;
                audit_event(
                    &audit,
                    id,
                    1,
                    "NODE_ENTERED",
                    serde_json::json!({"ssn": "000-00-0000"}).to_string(),
                )
                .await;
                let moved = Arc::new(AtomicBool::new(false));
                let (once, mover) = (moved.clone(), pool.clone());
                let move_once =
                    move || -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
                        let first = !once.swap(true, std::sync::atomic::Ordering::SeqCst);
                        let mover = mover.clone();
                        Box::pin(async move {
                            if first {
                                move_instance(mover, id, DEP_A, DEP_B).await;
                            }
                        })
                    };

                let (status, Json(answer)) = subject_erase_in_rounds(
                    &state,
                    erasure_body(),
                    &AdminActor::anonymous(),
                    AUDIT_CARRY_SHIP_TIMEOUT,
                    &move_once,
                )
                .await;
                carry_migrated_journal(
                    Some((&audit, owner_in(&audit, &audit).await)),
                    None,
                    None,
                    None,
                    &pin(DEP_A),
                    &pin(DEP_B),
                    id,
                )
                .await
                .expect("carry");

                assert_eq!(status, StatusCode::OK, "{answer}");
                assert_eq!(rows_left(&pool, id).await, 0);
                let left = payloads(&audit, id).await;
                assert!(left.iter().all(|p| *p == serde_json::json!({})), "{left:?}");
                let journal = own_store(&audit)
                    .await
                    .list_for_instance(&pin(DEP_B), id, 0, 100)
                    .await
                    .expect("journal");
                assert!(!journal.is_empty(), "the journal was carried");
                assert!(
                    journal
                        .iter()
                        .all(|r| !r.payload_json.contains("000-00-0000")),
                    "nothing in clear under the target"
                );
            }
        }
    }
}
