//! The engine's two leader-gated `instance_state` housekeeping loops, which share one shape
//! (gate → tick → per-deployment pass) and nothing else:
//!
//! * [`StuckInstanceScanner`] — clears per-instance ownership CLAIMS whose owner has gone silent.
//!   Minutes-scale, non-destructive, the backstop the ownership protocol is designed around.
//! * [`TerminalRetentionSweeper`] — PURGES finished instances past `sutra.instance.retention`.
//!   Days-scale and destructive; it is the second half of P1-2's retain-instead-of-delete.
//!
//! ---
//!
//! The stuck-instance scanner: a leader-gated interval loop that clears per-instance
//! ownership claims whose owner has gone silent — the backstop the ownership protocol is
//! designed around, and the type `V402__instance_claim_columns.sql` has named since the
//! claim columns shipped.
//!
//! **What it does and does not do.** The resume paths (relay correlation, timer fire) claim
//! an instance before rehydrating it and release the claim when the step commits. A replica
//! that dies mid-step never reaches its release, so the row stays owned by an identity that
//! no longer exists — and because an owner id is per-process (`<host>-<pid>-<rand>`), even
//! the SAME pod coming back cannot re-adopt it. The scanner clears exactly those claims:
//! every row whose `last_heartbeat_at` lapsed past `claim_timeout` becomes unowned again.
//!
//! It **never resumes anything**. Clearing the claim is the whole job; the next relay
//! delivery or due timer re-drives the instance through the ordinary path. That keeps the
//! scanner a pure GC role with no execution semantics of its own — nothing to get wrong
//! about frontiers, deployments or ordering — and means a mis-tuned `claim_timeout` costs
//! availability (a resume bounces until the sweep) rather than correctness.
//!
//! **Singleton by lease, like the timer poller.** Every replica could run this safely (the
//! sweep is an idempotent UPDATE), but there is nothing to gain from N replicas issuing the
//! same UPDATE every minute, so it runs under the [`INSTANCE_SWEEPER_ROLE`] DB lease —
//! copying [`crate::timer::spawn_timer_poller`]'s gate-then-tick shape. A follower ticks and
//! returns immediately; leadership flips are picked up on the next tick.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use sutra_channels::audit_spool::AuditSpoolSender;
use sutra_channels::LeaderGate;
use sutra_objectstore::ObjectStores;
use sutra_persistence::placement::find_instance_in;
use sutra_persistence::scope::AuditOwner;
use sutra_persistence::stores::{
    InstanceStore, PgAuditAcrossStore, PgAuditEventStore, PgCapacitySlotStore,
    PgInflightChainStore, PgInstanceStore, PgLeaseStore,
};
use sutra_persistence::DeploymentId as PersistDeploymentId;
use tracing::{debug, info, warn};

use crate::audit_engines::{AdoptionPass, AuditRowEvents, AuditRowSettings, UnownedAdoption};
use crate::audit_owner::AuditIdentity;
use crate::running_lease::RunningLease;

/// The DB-lease role the stuck-instance scanner runs under (the election daemon owns the
/// lease; the gate is injected, exactly as for the timer poller).
pub const INSTANCE_SWEEPER_ROLE: &str = "instance-sweeper";

/// Scanner knobs — `sutra.instance.sweep-interval` / `sutra.instance.claim-timeout`
/// (env `SUTRA_INSTANCE_SWEEP_INTERVAL` / `SUTRA_INSTANCE_CLAIM_TIMEOUT`).
///
/// The first two are read together: `claim_timeout` is how long a silent owner keeps an instance
/// (its unavailability window), `interval` is the resolution at which that window is
/// enforced. A pass that runs longer than `claim_timeout` keeps its claim fresh
/// ([`crate::claim_keeper`]), for at most `max_pass_duration`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StuckInstanceScannerConfig {
    /// Sweep cadence (`sutra.instance.sweep-interval`). Default `PT1M`.
    pub interval: std::time::Duration,
    /// How long a claim survives without a heartbeat before the sweep clears it
    /// (`sutra.instance.claim-timeout`). Default `PT5M`.
    pub claim_timeout: std::time::Duration,
    /// How long a running pass may keep its instance (`sutra.instance.max-pass-duration`,
    /// `SUTRA_INSTANCE_MAX_PASS_DURATION`). Default `PT1H`; `None` (`PT0S`) for no limit.
    pub max_pass_duration: Option<std::time::Duration>,
    /// How old a synchronous-call chain's in-flight marker may grow before the sweep treats
    /// its holder as gone and releases what it held (`sutra.instance.inflight-chain-max-age`).
    /// Default `PT15M` — longer than any sensible `<q:timeout>` of a synchronous call, so a
    /// live chain is never swept from under its holder.
    pub inflight_chain_max_age: std::time::Duration,
}

impl Default for StuckInstanceScannerConfig {
    fn default() -> StuckInstanceScannerConfig {
        StuckInstanceScannerConfig {
            interval: std::time::Duration::from_secs(60),
            claim_timeout: std::time::Duration::from_secs(300),
            max_pass_duration: Some(std::time::Duration::from_secs(3600)),
            inflight_chain_max_age: std::time::Duration::from_secs(900),
        }
    }
}

/// How long after the loop's start the markers and slots are swept once more: a scanner with a
/// running lease judges no holder until it has held that for 30 s.
const SWEEP_ONCE_MORE_AFTER: Duration = Duration::from_secs(31);

/// How long an engine's own lease is kept after it ran out.
const ENDED_ENGINE_LEASE_KEPT: time::Duration = time::Duration::days(1);

/// The stuck-instance scanner. Holds the pool, the LIVE deployment set (read per tick, so a
/// deployment activation flip is picked up without a restart), the leader gate and the knobs.
pub struct StuckInstanceScanner {
    store: PgInstanceStore,
    inflight: PgInflightChainStore,
    /// Present when capacity pools are declared: the capacity-slot sweep runs with the in-flight
    /// chain sweep.
    capacity: Option<PgCapacitySlotStore>,
    pool: PgPool,
    deployments: sutra_channels::LiveDeploymentSet,
    gate: Arc<dyn LeaderGate>,
    config: StuckInstanceScannerConfig,
    leases: PgLeaseStore,
    running_lease: Option<Arc<RunningLease>>,
    /// The replica id of the engine this scanner sweeps for: what it holds itself, it leaves.
    holder: String,
}

impl StuckInstanceScanner {
    /// Wire a scanner. Nothing runs until [`Self::spawn`].
    pub fn new(
        pool: PgPool,
        deployments: sutra_channels::LiveDeploymentSet,
        gate: Arc<dyn LeaderGate>,
        config: StuckInstanceScannerConfig,
    ) -> StuckInstanceScanner {
        StuckInstanceScanner {
            inflight: PgInflightChainStore::new(pool.clone()),
            capacity: None,
            pool: pool.clone(),
            leases: PgLeaseStore::new(pool.clone()),
            store: PgInstanceStore::new(pool),
            deployments,
            gate,
            config,
            running_lease: None,
            holder: sutra_channels::replica_id().to_string(),
        }
    }

    /// Sweep for the engine `replica_id`, whose markers and slots are its own, and not for the
    /// process's id.
    #[must_use]
    pub fn with_holder(mut self, replica_id: &str) -> StuckInstanceScanner {
        self.holder = replica_id.to_string();
        self
    }

    /// The engine's own running lease. While it does not judge yet, both sweeps of markers and
    /// slots release by age alone.
    #[must_use]
    pub fn with_running_lease(mut self, lease: Arc<RunningLease>) -> StuckInstanceScanner {
        self.running_lease = Some(lease);
        self
    }

    /// Whether a sweep may take a holder of this host for dead. A scanner without a running
    /// lease always may.
    fn judges_holders(&self) -> bool {
        self.running_lease
            .as_ref()
            .is_none_or(|lease| lease.judges())
    }

    /// Also return stranded capacity-pool slots on every tick (see
    /// [`Self::sweep_capacity_slots`]). Off unless pools are declared.
    #[must_use]
    pub fn with_capacity_sweep(mut self, enabled: bool) -> StuckInstanceScanner {
        self.capacity = enabled.then(|| PgCapacitySlotStore::new(self.pool.clone()));
        self
    }

    /// Return the capacity-pool slots nothing will ever release: those of an instance that has
    /// finished, and those of an instance that was never stored and has no in-flight chain
    /// marker once its holder is a process of this host without a running lease or the slot is
    /// older than
    /// `inflight_chain_max_age`. Runs right after [`Self::sweep_inflight_chains`] (whose
    /// released markers make a dead chain's slot eligible), on EVERY replica, ungated, over
    /// every live deployment — like that sweep, only this replica can tell its own host's dead
    /// processes apart, and the release is idempotent. Returns the slots released.
    pub async fn sweep_capacity_slots(&self) -> u64 {
        let Some(capacity) = &self.capacity else {
            return 0;
        };
        let holder = self.holder.as_str();
        let host = holder.rsplitn(3, '-').nth(2).unwrap_or(holder).to_string();
        let mut released = 0;
        for deployment in self.deployments.snapshot() {
            let Ok(dep) = PersistDeploymentId::new(deployment.value()) else {
                continue;
            };
            let max_age = self.config.inflight_chain_max_age;
            let swept = if self.judges_holders() {
                capacity.sweep(&dep, &host, holder, max_age).await
            } else {
                capacity.sweep_aged(&dep, max_age).await
            };
            match swept {
                Ok(0) => {}
                Ok(count) => {
                    info!(
                        deployment = deployment.value(),
                        released = count,
                        "returned capacity-pool slots whose holder finished or is gone"
                    );
                    released += count;
                }
                Err(e) => {
                    warn!(deployment = deployment.value(), error = %e,
                          "capacity-slot sweep failed for deployment");
                }
            }
        }
        released
    }

    /// One sweep across every live deployment, returning the number of claims cleared.
    /// Ungated (the caller decides) and per-deployment isolated: one deployment's failure is
    /// logged and the sweep continues, so a single bad scope cannot stall the role.
    pub async fn sweep_once(&self) -> u64 {
        let mut swept = 0;
        for deployment in self.deployments.snapshot() {
            let dep = match PersistDeploymentId::new(deployment.value()) {
                Ok(dep) => dep,
                Err(e) => {
                    warn!(deployment = deployment.value(), error = %e,
                          "instance sweeper skips deployment");
                    continue;
                }
            };
            match self
                .store
                .sweep_stuck(&dep, self.config.claim_timeout)
                .await
            {
                Ok(0) => {}
                Ok(cleared) => {
                    // Loud on purpose: every row here is an instance a replica died holding.
                    info!(
                        deployment = deployment.value(),
                        cleared,
                        claim_timeout_s = self.config.claim_timeout.as_secs(),
                        "stuck-instance sweep cleared expired ownership claims (the next relay \
                         or timer re-drives those instances)"
                    );
                    swept += cleared;
                }
                Err(e) => {
                    warn!(deployment = deployment.value(), error = %e,
                          "stuck-instance sweep failed for deployment");
                }
            }
        }
        swept
    }

    /// Release the in-flight markers synchronous-call chains left behind: those held by a
    /// process of this host that holds no running lease (it ended, so they can never end), and
    /// those older than `inflight_chain_max_age` whoever held them. Each releases its delivery's
    /// inbox dedup rows — the client's retry then runs again — and the admission row of an
    /// instance that never reached a stored row. Runs on EVERY replica, ungated, over every live
    /// deployment (each pass is deployment-scoped, so row security holds): only a replica of the
    /// same host judges a holder, and the release is idempotent.
    pub async fn sweep_inflight_chains(&self) -> u64 {
        let holder = self.holder.as_str();
        // `replica_id` is `<host>-<pid>-<rand>`; the host part is everything before the last
        // two segments.
        let host = holder.rsplitn(3, '-').nth(2).unwrap_or(holder).to_string();
        let mut released = 0;
        for deployment in self.deployments.snapshot() {
            let Ok(dep) = PersistDeploymentId::new(deployment.value()) else {
                continue;
            };
            let max_age = self.config.inflight_chain_max_age;
            let swept = if self.judges_holders() {
                self.inflight.sweep(&dep, &host, holder, max_age).await
            } else {
                self.inflight.sweep_aged(&dep, max_age).await
            };
            match swept {
                Ok(0) => {}
                Ok(count) => {
                    info!(
                        deployment = deployment.value(),
                        released = count,
                        max_age_s = self.config.inflight_chain_max_age.as_secs(),
                        "released the in-flight markers of synchronous call chains whose \
                         holder is gone (their deliveries can be retried)"
                    );
                    released += count;
                }
                Err(e) => {
                    warn!(deployment = deployment.value(), error = %e,
                          "in-flight chain sweep failed for deployment");
                }
            }
        }
        released
    }

    /// Delete the running leases of engines that ended more than a day ago.
    async fn forget_ended_engine_leases(&self) {
        let before = time::OffsetDateTime::now_utc() - ENDED_ENGINE_LEASE_KEPT;
        if let Err(e) = self.leases.forget_ended_engines(before).await {
            warn!(error = %e, "deleting the ended engine leases failed");
        }
    }

    /// Spawn the interval loop. Runs until aborted (`RunningEngine::shutdown` / `drain`). The
    /// first tick is immediate, so the in-flight chain sweep also runs at startup; it runs once
    /// more 31 s later, when a running lease taken at startup judges.
    pub fn spawn(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(self.config.interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let once_more = tokio::time::sleep(SWEEP_ONCE_MORE_AFTER);
            tokio::pin!(once_more);
            let mut swept_once_more = false;
            loop {
                tokio::select! {
                    _ = interval.tick() => {}
                    () = &mut once_more, if !swept_once_more => {
                        swept_once_more = true;
                        self.sweep_inflight_chains().await;
                        self.sweep_capacity_slots().await;
                        continue;
                    }
                }
                self.sweep_inflight_chains().await;
                self.sweep_capacity_slots().await;
                if !self.gate.is_leading() {
                    continue;
                }
                self.forget_ended_engine_leases().await;
                let swept = self.sweep_once().await;
                debug!(
                    swept,
                    role = INSTANCE_SWEEPER_ROLE,
                    "stuck-instance sweep tick"
                );
            }
        })
    }
}

// ---- terminal retention (P1-2) ----------------------------------------------------------------

/// The DB-lease role the terminal-retention purge runs under. A SEPARATE role from
/// [`INSTANCE_SWEEPER_ROLE`] on purpose: the two sweeps have different cadences (claims lapse in
/// minutes, retention windows in days) and very different blast radii (clearing a claim is
/// reversible, deleting a row is not), so an operator must be able to see — and an election to
/// place — them independently.
pub const RETENTION_SWEEPER_ROLE: &str = "retention-sweeper";

/// Terminal-retention knobs — `sutra.instance.retention` /
/// `sutra.instance.retention-sweep-interval` (env `SUTRA_INSTANCE_RETENTION` /
/// `SUTRA_INSTANCE_RETENTION_SWEEP_INTERVAL`).
///
/// `retention` is the contract an operator reasons about: how long after finishing an instance
/// stays queryable. `interval` is only the resolution at which that contract is enforced, so it is
/// deliberately coarse (hourly by default) — a purge is a bulk DELETE over an indexed predicate and
/// there is nothing to gain from running it every minute.
///
/// `retention = PT0S` is a valid, meaningful setting and NOT a degenerate one: it restores the
/// pre-P1-2 behaviour by making the terminal step delete the row outright
/// ([`crate::bridge::PersistenceBridge::with_retention`]). The sweeper still runs under it, and
/// still does the right thing — it purges the terminal rows written before the operator flipped
/// the key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalRetentionConfig {
    /// How long a finished (COMPLETED / TERMINATED) instance row is kept
    /// (`sutra.instance.retention`). Default `P7D`; `PT0S` = delete at terminal.
    pub retention: std::time::Duration,
    /// Purge cadence (`sutra.instance.retention-sweep-interval`). Default `PT1H`.
    pub interval: std::time::Duration,
}

impl Default for TerminalRetentionConfig {
    fn default() -> TerminalRetentionConfig {
        TerminalRetentionConfig {
            retention: crate::bridge::DEFAULT_INSTANCE_RETENTION,
            interval: std::time::Duration::from_secs(3600),
        }
    }
}

/// The terminal-retention purge sweeper: the other half of P1-2's retain-instead-of-delete.
///
/// [`crate::bridge::PersistenceBridge::commit_complete`] (and the admin cancel) stop deleting a
/// finished instance's row and stamp `terminal_at` on it instead; without this loop that table
/// would grow forever. Every tick, on the leader, it deletes every terminal row whose
/// `terminal_at` is at or past the retention window, per live deployment.
///
/// **Recorded media goes first.** Before the purge, the objects the `q:audit` media events of
/// the expiring instances reference are deleted from the declared object stores and each event
/// is amended to say so ([`crate::media`]); an instance whose media could not be deleted is kept
/// out of the purge and retried on the next tick.
///
/// **Scope of the delete, stated precisely.** It removes rows from `instance_state` and nothing
/// else. In particular it never deletes from `audit_event` (media events are amended, not
/// removed): the per-token-move journal is the compliance
/// record that an instance RAN, it is opt-in and separately configured, and GDPR erasure treats it
/// as something to REDACT (null the captured payloads, keep the metadata trail) rather than to
/// delete — so folding it into an instance-state retention clock would quietly destroy evidence an
/// operator deliberately asked to keep. An audit-journal retention policy is its own feature with
/// its own key ([`AuditRetentionSweeper`], `sutra.audit.retention`).
///
/// The media events are in the SQL audit store, a database of its own: with no SQL audit store
/// there are none to read, the media step is skipped (an INFO line, once), and the purge runs.
///
/// **Deployments that are no longer live are reached too.** The purge, with its media step, goes
/// over the live deployments and over every other one that still holds a finished instance; the
/// media step alone also covers the rest of the audit database's list.
///
/// **Only this engine's audit rows.** The media step reads and amends the rows of the engine
/// [`AuditIdentity`] names, so "no row here" is asked of the right database. Recordings of an
/// instance with no row and no terminal event (cancelled by an engine of an earlier release) are
/// due once the instance's newest event is past the retention.
///
/// **Rows without an engine** (written by an earlier release) of an instance this engine still has,
/// or has a subject row of, become its own before the media step and the purge: the purge would
/// remove the proof. Once every deployment was covered the engine is noted as settled, and the
/// step is skipped until an earlier release writes again.
///
/// **Singleton by lease, like the stuck-instance scanner.** The DELETE is idempotent, so every
/// replica could run it safely; running it on one keeps the write amplification at 1×. It shares
/// the same gate-then-tick shape as [`StuckInstanceScanner`] and the timer poller, under its own
/// [`RETENTION_SWEEPER_ROLE`].
pub struct TerminalRetentionSweeper {
    /// The engine database's pool.
    pool: PgPool,
    store: PgInstanceStore,
    /// The engine and audit database of the SQL audit store; `None` without one.
    identity: Option<AuditIdentity>,
    /// The engine's object stores, in which the media step deletes recordings.
    object_stores: ObjectStores,
    /// Whether the "no SQL audit store" INFO line was logged.
    no_audit_logged: std::sync::atomic::AtomicBool,
    /// Whether the warning that the deployment list cannot be used was logged.
    list_unusable_warned: AtomicBool,
    /// Whether the warning that the deployments with finished instances cannot be listed was
    /// logged.
    finished_unlisted_warned: AtomicBool,
    deployments: sutra_channels::LiveDeploymentSet,
    gate: Arc<dyn LeaderGate>,
    config: TerminalRetentionConfig,
    /// The work on audit rows without an engine; `None` without a SQL audit store.
    adoption: Option<tokio::sync::Mutex<UnownedAdoption>>,
}

impl TerminalRetentionSweeper {
    /// Wire a sweeper over the engine pool and, when there is one, the SQL audit store's
    /// [`AuditIdentity`]. Nothing runs until [`Self::spawn`].
    pub fn new(
        pool: PgPool,
        identity: Option<AuditIdentity>,
        deployments: sutra_channels::LiveDeploymentSet,
        gate: Arc<dyn LeaderGate>,
        config: TerminalRetentionConfig,
    ) -> TerminalRetentionSweeper {
        TerminalRetentionSweeper {
            identity,
            object_stores: ObjectStores::default(),
            no_audit_logged: std::sync::atomic::AtomicBool::new(false),
            list_unusable_warned: AtomicBool::new(false),
            finished_unlisted_warned: AtomicBool::new(false),
            store: PgInstanceStore::new(pool.clone()),
            pool,
            deployments,
            gate,
            config,
            adoption: None,
        }
    }

    /// The object stores the media step deletes recordings from: the engine's own. Without them
    /// every recording is kept and reported.
    pub fn with_object_stores(mut self, stores: ObjectStores) -> TerminalRetentionSweeper {
        self.object_stores = stores;
        self
    }

    /// Also attends to the audit rows without an engine: the lease holder warns of them and, with
    /// `adopt_unowned`, adopts them, recording it through `spool` into every store of `sinks`.
    /// Without an [`AuditIdentity`] this has no effect.
    pub fn with_unowned_adoption(
        mut self,
        spool: AuditSpoolSender,
        sinks: Vec<String>,
        adopt_unowned: bool,
        audit_retention: Option<Duration>,
    ) -> TerminalRetentionSweeper {
        self.adoption = self.identity.clone().map(|identity| {
            tokio::sync::Mutex::new(UnownedAdoption::new(
                identity,
                AuditRowSettings {
                    adopt_unowned,
                    retention: audit_retention,
                },
                AuditRowEvents { spool, sinks },
            ))
        });
        self
    }

    /// One pass over the audit rows without an engine, as `adopt_unowned` says. `true` when a
    /// later pass has work: the loop makes it after ten minutes.
    pub async fn adopt_unowned_once(&self) -> bool {
        match &self.adoption {
            Some(adoption) => adoption.lock().await.run_once().await == AdoptionPass::Again,
            None => false,
        }
    }

    /// The warnings of the audit rows of a former name and of engines that are gone.
    pub async fn warn_unattended_once(&self) {
        if let Some(adoption) = &self.adoption {
            adoption.lock().await.warn_unattended().await;
        }
    }

    /// One purge across every live deployment and every other one with a finished instance,
    /// returning the number of rows purged, and the media step over every other listed deployment.
    /// Ungated (the caller decides) and per-deployment isolated: one deployment's failure is
    /// logged and the sweep continues, so a single bad scope cannot stall the role. Skipped
    /// while the engine of a SQL audit store is not known.
    pub async fn purge_once(&self) -> u64 {
        let audit = match &self.identity {
            None => None,
            Some(identity) => match sweep_audit(identity).await {
                Ok(audit) => Some(audit),
                Err(d) => {
                    warn!(code = %d.code, error = %d.message,
                          "terminal-retention sweep skipped: the engine's name is unknown");
                    return 0;
                }
            },
        };
        let audit = audit.as_ref();
        let mut purged = 0;
        let live = live_deployments(&self.deployments, "retention sweeper");
        let list = self.read_deployment_list(audit, &live).await;
        let retired = self.finished_beyond(&live).await;
        let mut covered = retired.is_some();
        let retired = retired.unwrap_or_default();
        let holding: Vec<&PersistDeploymentId> = live.iter().chain(&retired).collect();
        for &dep in &holding {
            if let Some(audit) = audit.filter(|audit| audit.adopting) {
                match self.adopt_own(audit, dep).await {
                    Ok(0) => {}
                    Ok(rows) => info!(
                        deployment = dep.as_str(),
                        rows,
                        "terminal retention took over audit rows without an engine of this \
                         engine's instances"
                    ),
                    Err(e) => {
                        warn!(deployment = dep.as_str(), error = %e,
                              "retention sweeper could not take over the audit rows of its \
                               instances; the deployment's purge waits a tick");
                        covered = false;
                        continue;
                    }
                }
            }
            purged += self.purge_deployment(audit, dep, &list).await;
        }
        // A deployment without a finished instance has no purge to hold back: what could not be
        // erased is listed again by the next sweep.
        for dep in list.searched.iter().filter(|id| !holding.contains(id)) {
            self.erase_expired_media(audit, dep, &list).await;
        }
        if let Some(audit) = audit.filter(|audit| audit.adopting && covered) {
            if let Err(e) = audit.store.mark_engine_settled().await {
                warn!(error = %e, "retention sweeper could not note this engine as settled");
            }
        }
        purged
    }

    /// Take over the rows without an engine of the instances this engine has a row or a subject
    /// row of in `dep`. Returns the rows taken over.
    async fn adopt_own(
        &self,
        audit: &SweepAudit,
        dep: &PersistDeploymentId,
    ) -> Result<u64, sutra_persistence::PersistenceError> {
        if !audit.across.has_rows_without_engine(dep).await? {
            return Ok(0);
        }
        let mut taken = 0;
        for of_subjects in [false, true] {
            let mut after = None;
            loop {
                let page = if of_subjects {
                    self.store
                        .instance_ids_of_subjects_page(dep, after, ADOPT_PAGE)
                        .await?
                } else {
                    self.store.instance_ids_page(dep, after, ADOPT_PAGE).await?
                };
                let Some(&last) = page.last() else {
                    break;
                };
                after = Some(last);
                taken += audit.store.adopt_instances(dep, &page).await?;
                if (page.len() as i64) < ADOPT_PAGE {
                    break;
                }
            }
        }
        Ok(taken)
    }

    /// The deployments that hold a finished instance and are not in `live`; `None` when they
    /// cannot be listed.
    async fn finished_beyond(
        &self,
        live: &[PersistDeploymentId],
    ) -> Option<Vec<PersistDeploymentId>> {
        match self.store.finished_deployments().await {
            Ok(finished) => Some(
                finished
                    .into_iter()
                    .filter(|dep| !live.contains(dep))
                    .collect(),
            ),
            Err(e) => {
                if !self.finished_unlisted_warned.swap(true, Ordering::Relaxed) {
                    warn!(error = %e,
                          "retention cannot list the deployments with finished instances; it \
                           covers the live ones only");
                }
                None
            }
        }
    }

    /// The recordings of one deployment's expired instances, then the purge of their rows, which
    /// spares those whose recording could not be deleted. Returns the rows purged.
    async fn purge_deployment(
        &self,
        audit: Option<&SweepAudit>,
        dep: &PersistDeploymentId,
        list: &DeploymentList,
    ) -> u64 {
        let Some(keep) = self.erase_expired_media(audit, dep, list).await else {
            return 0;
        };
        match self
            .store
            .purge_terminal_except(dep, self.config.retention, &keep)
            .await
        {
            Ok(0) => 0,
            Ok(rows) => {
                // Loud on purpose: this is the moment finished instances stop being
                // answerable, and an operator debugging a 404 must be able to find the line
                // that says why.
                info!(
                    deployment = dep.as_str(),
                    purged = rows,
                    retention_s = self.config.retention.as_secs(),
                    "terminal-retention purge removed finished instances past their \
                     retention window (their audit journal is untouched)"
                );
                rows
            }
            Err(e) => {
                warn!(deployment = dep.as_str(), error = %e,
                      "terminal-retention purge failed for deployment");
                0
            }
        }
    }

    /// Where this sweep looks for an instance: the live deployments and those on this engine's
    /// list.
    async fn read_deployment_list(
        &self,
        audit: Option<&SweepAudit>,
        live: &[PersistDeploymentId],
    ) -> DeploymentList {
        let mut list = DeploymentList {
            searched: live.to_vec(),
            complete: false,
        };
        let Some(audit) = audit else {
            return list;
        };
        match audit.store.list_deployments().await {
            Ok(listed) => {
                for deployment in listed {
                    if !live.contains(&deployment.id) {
                        list.searched.push(deployment.id);
                    }
                }
                list.complete = true;
            }
            Err(e) => warn_list_unusable(&self.list_unusable_warned, &e),
        }
        list
    }

    /// Whether `instance`, which has no row under `dep`, is gone for good: no listed or live
    /// deployment holds it (it was not migrated). `false` while the list cannot be read, `Err`
    /// when the instance could not be searched for.
    async fn instance_is_gone(
        &self,
        list: &DeploymentList,
        instance: uuid::Uuid,
    ) -> Result<bool, sutra_persistence::PersistenceError> {
        if !list.complete {
            return Ok(false);
        }
        Ok(find_instance_in(&self.pool, &list.searched, instance)
            .await?
            .is_none())
    }

    /// Delete the recorded media of the instances whose retention has run out (the objects their
    /// `q:audit` media events reference) and amend each event to say so. Returns the instances
    /// whose media could not all be deleted: they are kept out of this purge, so their rows stay
    /// retained and the next sweep retries — a recording is never left behind without a trace.
    /// `None` when the media could not even be listed: the deployment's purge waits a tick.
    async fn erase_expired_media(
        &self,
        audit: Option<&SweepAudit>,
        dep: &PersistDeploymentId,
        list: &DeploymentList,
    ) -> Option<Vec<uuid::Uuid>> {
        let Some(audit) = audit.map(|audit| &audit.store) else {
            if !self.no_audit_logged.swap(true, Ordering::Relaxed) {
                info!(
                    "terminal retention: no SQL audit store, so no recorded media events to \
                     erase — the purge runs without the media step"
                );
            }
            return Some(Vec::new());
        };
        let rows = self.expired_media(audit, dep, list).await?;
        let mut keep = Vec::new();
        let mut erased = 0usize;
        for (row_id, instance, payload) in rows {
            let erasure = crate::media::erase_media(
                &payload,
                crate::media::ERASED_FOR_RETENTION,
                &self.object_stores,
            );
            match erasure.await {
                Ok(amended) => match audit.amend_payload(dep, row_id, &amended).await {
                    Ok(_) => erased += 1,
                    Err(e) => {
                        warn!(deployment = dep.as_str(), instance = %instance, error = %e,
                              "retention sweeper deleted media but could not amend its audit \
                               event; the instance is kept and retried");
                        keep.push(instance);
                    }
                },
                Err(failures) => {
                    warn!(deployment = dep.as_str(), instance = %instance, failures = ?failures,
                          "retention sweeper could not delete recorded media; the instance is \
                           kept and retried on the next sweep (declare the store holding it \
                           under sutra.object-stores.<name>)");
                    keep.push(instance);
                }
            }
        }
        if erased > 0 {
            info!(
                deployment = dep.as_str(),
                events = erased,
                "terminal retention deleted the recorded media of ended instances"
            );
        }
        keep.sort();
        keep.dedup();
        Some(keep)
    }

    /// Up to [`MEDIA_BATCH`] not-yet-erased media rows, as `(row id, instance, payload)`, of the
    /// instances retention is done with: a retained terminal row past the window, or no row at
    /// all (deleted at terminal, purged by an earlier sweep, cancelled) with an
    /// terminal event past the window, or whose newest event is past the window and which
    /// [`Self::instance_is_gone`]; and of the instances that were erased, at once. An instance
    /// still running or parked has a row without `terminal_at`, so it is selected only when it was
    /// erased. The media rows come from the
    /// audit database and the instance rows from the engine database, paged by row id. `None`
    /// when either could not be read: the deployment's purge waits a tick.
    async fn expired_media(
        &self,
        audit: &sutra_persistence::stores::PgAuditEventStore,
        dep: &PersistDeploymentId,
        list: &DeploymentList,
    ) -> Option<Vec<(i64, uuid::Uuid, String)>> {
        let retention = self.config.retention;
        let mut due = Vec::new();
        let mut after = 0i64;
        let mut gone: HashMap<uuid::Uuid, bool> = HashMap::new();
        // A search waits for a migration under way and then gives up; after one has, the rest of
        // this deployment's row-less instances wait for the next sweep.
        let mut search_failed = false;
        while (due.len() as i64) < MEDIA_BATCH {
            let page = match audit
                .list_media_page(dep, after, retention, MEDIA_BATCH)
                .await
            {
                Ok(page) => page,
                Err(e) => {
                    warn!(deployment = dep.as_str(), error = %e,
                          "retention sweeper could not list media; the purge waits a tick");
                    return None;
                }
            };
            let Some(last) = page.last() else {
                break;
            };
            after = last.id;
            let full = page.len() as i64 == MEDIA_BATCH;
            let mut instances: Vec<uuid::Uuid> = page.iter().map(|r| r.instance_id).collect();
            instances.sort();
            instances.dedup();
            let states = match self
                .store
                .terminal_retention_states(dep, &instances, retention)
                .await
            {
                Ok(states) => states,
                Err(e) => {
                    warn!(deployment = dep.as_str(), error = %e,
                          "retention sweeper could not read instance rows; the purge waits a tick");
                    return None;
                }
            };
            for row in page {
                // An erased instance's recording arrived after the erasure: nothing to wait for.
                let expired = row.instance_erased
                    || match states.get(&row.instance_id) {
                        Some(expired) => *expired,
                        None if row.terminal_event_expired => true,
                        None if !row.quiet_since_retention || search_failed => false,
                        None => match gone.get(&row.instance_id) {
                            Some(known) => *known,
                            None => match self.instance_is_gone(list, row.instance_id).await {
                                Ok(is_gone) => {
                                    gone.insert(row.instance_id, is_gone);
                                    is_gone
                                }
                                Err(e) => {
                                    warn!(deployment = dep.as_str(), error = %e,
                                          "retention sweeper could not search for an instance; its \
                                           media waits for the next sweep");
                                    search_failed = true;
                                    false
                                }
                            },
                        },
                    };
                if expired && (due.len() as i64) < MEDIA_BATCH {
                    due.push((row.id, row.instance_id, row.payload_json));
                }
            }
            if !full {
                break;
            }
        }
        Some(due)
    }

    /// Spawn the interval loop. Runs until aborted (`RunningEngine::shutdown` / `drain`).
    ///
    /// The work on the audit rows without an engine starts after the first sweep, so that the
    /// rows of this engine's own instances have been taken over before the rest is looked at.
    pub fn spawn(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(self.config.interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut swept = false;
            let mut adopt_at: Option<tokio::time::Instant> = None;
            let mut warn_at: Option<tokio::time::Instant> = None;
            // Until the first sweep: when to ask again whether this replica leads. The lease can
            // be another's at the start, and the work on the audit rows must not wait a whole
            // interval for it.
            let mut lead_at: Option<tokio::time::Instant> = None;
            loop {
                let due = adopt_at.into_iter().chain(warn_at).chain(lead_at).min();
                let sweeps = tokio::select! {
                    _ = interval.tick() => true,
                    () = wait_until(due) => {
                        lead_at.is_some_and(|at| at <= tokio::time::Instant::now())
                    }
                };
                if sweeps {
                    if self.gate.is_leading() {
                        let purged = self.purge_once().await;
                        debug!(
                            purged,
                            role = RETENTION_SWEEPER_ROLE,
                            "terminal-retention purge tick"
                        );
                        lead_at = None;
                        if !swept && self.adoption.is_some() {
                            swept = true;
                            adopt_at = Some(tokio::time::Instant::now());
                            warn_at = adopt_at;
                        }
                    } else {
                        lead_at = (!swept && self.adoption.is_some())
                            .then(|| tokio::time::Instant::now() + LEAD_CHECK);
                    }
                }
                let now = tokio::time::Instant::now();
                let leading = self.gate.is_leading();
                if adopt_at.is_some_and(|at| at <= now) {
                    let again = !leading || self.adopt_unowned_once().await;
                    adopt_at = again.then(|| tokio::time::Instant::now() + ADOPTION_RETRY);
                }
                if warn_at.is_some_and(|at| at <= now) {
                    if leading {
                        self.warn_unattended_once().await;
                    }
                    let wait = if leading {
                        WARN_INTERVAL
                    } else {
                        ADOPTION_RETRY
                    };
                    warn_at = Some(tokio::time::Instant::now() + wait);
                }
            }
        })
    }
}

/// Sleeps until `at`; for ever without one.
async fn wait_until(at: Option<tokio::time::Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// How often a replica that has not swept yet asks whether it leads.
const LEAD_CHECK: Duration = Duration::from_secs(10);

/// How long after a pass that left work the next one is made.
const ADOPTION_RETRY: Duration = Duration::from_secs(10 * 60);

/// How often the audit rows nobody attends to are counted.
const WARN_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

/// Instances whose audit rows one transaction takes over.
const ADOPT_PAGE: i64 = 500;

/// The SQL audit store as one sweep uses it, for the engine named when the sweep began.
struct SweepAudit {
    store: PgAuditEventStore,
    across: PgAuditAcrossStore,
    /// Whether rows without an engine of this engine's instances are still to be taken over.
    adopting: bool,
}

/// The stores of one sweep; an error when the engine is not known.
async fn sweep_audit(identity: &AuditIdentity) -> Result<SweepAudit, sutra_channels::Diagnostic> {
    let owner = identity.owner().await?;
    let former = identity
        .former()
        .await
        .iter()
        .map(|name| AuditOwner::of(name))
        .collect();
    let store = PgAuditEventStore::new(identity.audit_pool().clone(), owner);
    let adopting = match store.engine_settled().await {
        Ok(settled) => !settled,
        Err(e) => {
            warn!(error = %e, "retention sweeper could not read whether this engine is settled");
            true
        }
    };
    Ok(SweepAudit {
        across: PgAuditAcrossStore::new(identity.audit_pool().clone(), owner, former),
        store,
        adopting,
    })
}

/// Where one terminal-retention sweep looks for an instance.
struct DeploymentList {
    /// The live and the listed deployments.
    searched: Vec<PersistDeploymentId>,
    /// Whether the list was read, so that "not found" means gone.
    complete: bool,
}

/// The live deployments as the stores scope them.
fn live_deployments(
    deployments: &sutra_channels::LiveDeploymentSet,
    sweeper: &str,
) -> Vec<PersistDeploymentId> {
    deployments
        .snapshot()
        .into_iter()
        .filter_map(
            |deployment| match PersistDeploymentId::new(deployment.value()) {
                Ok(dep) => Some(dep),
                Err(e) => {
                    warn!(deployment = deployment.value(), error = %e, sweeper,
                      "sweep skips deployment");
                    None
                }
            },
        )
        .collect()
}

/// Warn, once per sweeper, that the audit database's deployment list cannot be used.
fn warn_list_unusable(warned: &AtomicBool, error: &sutra_persistence::PersistenceError) {
    if !warned.swap(true, Ordering::Relaxed) {
        warn!(
            error = %error,
            "retention cannot use the audit deployment list, so what belongs to deployments that \
             are no longer live is kept; give the audit database role its rights: \
             GRANT SELECT, DELETE, UPDATE ON audit_deployment TO <role>"
        );
    }
}

/// Media rows the terminal-retention sweep handles per deployment per tick.
const MEDIA_BATCH: i64 = 1000;

/// How much longer than the retention a deployment has to be unwritten before it leaves the list:
/// more than the hour in which a writer does not refresh its entry.
const FORGET_MARGIN: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

/// The DB-lease role the audit retention sweeper runs under: its own, like
/// [`RETENTION_SWEEPER_ROLE`], so a destructive audit delete elects independently.
pub const AUDIT_RETENTION_ROLE: &str = "audit-retention";

/// The audit retention sweeper (`sutra.audit.retention`): deletes audit rows older than the
/// retention from the SQL audit store's database, per deployment, in batches of
/// `sutra.audit.retention-batch`, looping while a batch comes back full.
///
/// Only the rows of this engine are deleted, never those of another or without one. The
/// deployments are the live ones and every one on this engine's list, so that the rows
/// of a deployment that is no longer served go too; once none is left and nothing has written it for
/// the retention plus a day, it is taken off the list.
///
/// A media event whose object is not yet erased is never deleted: it is the only record of an
/// object still to be deleted (terminal retention or an erasure amends it once the object is
/// gone, and the next sweep then takes it).
///
/// Each sweep ends by taking away the erasure marks older than the retention: a row that arrives
/// after that is itself past the retention.
///
/// Lease-gated singleton under [`AUDIT_RETENTION_ROLE`], like [`TerminalRetentionSweeper`]: the
/// lease lives in the engine database, the deletes run on the audit database.
pub struct AuditRetentionSweeper {
    identity: AuditIdentity,
    deployments: sutra_channels::LiveDeploymentSet,
    gate: Arc<dyn LeaderGate>,
    retention: std::time::Duration,
    config: crate::config::AuditRetentionConfig,
    /// Whether the warning that the deployment list cannot be used was logged.
    list_unusable_warned: AtomicBool,
}

impl AuditRetentionSweeper {
    /// Wire a sweeper over the audit database of `identity`. `None` when `sutra.audit.retention` is unset: audit is
    /// then kept forever and nothing runs. Nothing runs until [`Self::spawn`].
    pub fn new(
        identity: AuditIdentity,
        deployments: sutra_channels::LiveDeploymentSet,
        gate: Arc<dyn LeaderGate>,
        config: crate::config::AuditRetentionConfig,
    ) -> Option<AuditRetentionSweeper> {
        let retention = config.retention?;
        Some(AuditRetentionSweeper {
            identity,
            deployments,
            gate,
            retention,
            config,
            list_unusable_warned: AtomicBool::new(false),
        })
    }

    /// One sweep across every live and listed deployment, returning the rows deleted. Ungated (the
    /// caller decides) and per-deployment isolated: one deployment's failure is logged and the
    /// sweep goes on.
    pub async fn sweep_once(&self) -> u64 {
        let batch = i64::from(self.config.batch);
        let mut deleted = 0;
        let live = live_deployments(&self.deployments, "audit retention");
        let mut gone = Vec::new();
        let audit = match self.identity.owner().await {
            Ok(owner) => PgAuditEventStore::new(self.identity.audit_pool().clone(), owner),
            Err(d) => {
                warn!(code = %d.code, error = %d.message,
                      "audit retention sweep skipped: the engine's name is unknown");
                return 0;
            }
        };
        match audit.list_deployments().await {
            Ok(listed) => gone.extend(
                listed
                    .into_iter()
                    .map(|d| d.id)
                    .filter(|id| !live.contains(id)),
            ),
            Err(e) => warn_list_unusable(&self.list_unusable_warned, &e),
        }
        let deployments = live
            .iter()
            .map(|dep| (dep, true))
            .chain(gone.iter().map(|dep| (dep, false)));
        for (dep, is_live) in deployments {
            let mut here = 0;
            let mut drained = false;
            loop {
                match audit.delete_expired_batch(dep, self.retention, batch).await {
                    Ok(rows) => {
                        here += rows;
                        if (rows as i64) < batch {
                            drained = true;
                            break;
                        }
                    }
                    Err(e) => {
                        warn!(deployment = dep.as_str(), error = %e,
                              "audit retention delete failed for deployment");
                        break;
                    }
                }
            }
            if here > 0 {
                info!(
                    deployment = dep.as_str(),
                    deleted = here,
                    retention_s = self.retention.as_secs(),
                    "audit retention deleted audit rows past their retention"
                );
            }
            deleted += here;
            if !is_live && drained {
                self.forget_if_empty(&audit, dep).await;
            }
        }
        if let Err(e) = audit.forget_erased(self.retention).await {
            warn!(error = %e, "audit retention could not forget old erasures");
        }
        deleted
    }

    /// Take a deployment that is not live off the list once it has no row left.
    async fn forget_if_empty(&self, audit: &PgAuditEventStore, dep: &PersistDeploymentId) {
        let unwritten_for = self.retention.saturating_add(FORGET_MARGIN);
        match audit.forget_empty_deployment(dep, unwritten_for).await {
            Ok(true) => info!(
                deployment = dep.as_str(),
                "audit retention took a deployment without audit rows off the list"
            ),
            Ok(false) => {}
            Err(e) => warn_list_unusable(&self.list_unusable_warned, &e),
        }
    }

    /// Spawn the interval loop (`sutra.audit.retention-sweep-interval`). Runs until aborted.
    pub fn spawn(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(self.config.sweep_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                if !self.gate.is_leading() {
                    continue;
                }
                let deleted = self.sweep_once().await;
                debug!(deleted, role = AUDIT_RETENTION_ROLE, "audit retention tick");
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_audit_retention_role_is_its_own_lease() {
        assert_eq!(AUDIT_RETENTION_ROLE, "audit-retention");
        assert_ne!(AUDIT_RETENTION_ROLE, RETENTION_SWEEPER_ROLE);
        assert_ne!(AUDIT_RETENTION_ROLE, INSTANCE_SWEEPER_ROLE);
    }

    #[test]
    fn retention_defaults_are_a_week_kept_and_an_hourly_purge() {
        let c = TerminalRetentionConfig::default();
        assert_eq!(c.retention, std::time::Duration::from_secs(604_800), "P7D");
        assert_eq!(c.interval, std::time::Duration::from_secs(3600), "PT1H");
        assert!(
            c.interval < c.retention,
            "a purge cadence coarser than the retention window would keep rows for an \
             unpredictable multiple of the configured window"
        );
    }

    #[test]
    fn the_two_sweeper_roles_are_distinct_lease_names() {
        // They elect independently; a single lease would couple a minutes-scale GC to a
        // days-scale destructive purge.
        assert_ne!(INSTANCE_SWEEPER_ROLE, RETENTION_SWEEPER_ROLE);
        assert_eq!(RETENTION_SWEEPER_ROLE, "retention-sweeper");
    }

    #[test]
    fn defaults_are_the_documented_sweep_and_claim_windows() {
        let c = StuckInstanceScannerConfig::default();
        assert_eq!(c.interval, std::time::Duration::from_secs(60), "PT1M");
        assert_eq!(c.claim_timeout, std::time::Duration::from_secs(300), "PT5M");
        assert!(
            c.claim_timeout > c.interval,
            "a claim must outlive several sweep ticks — otherwise a live owner's instance \
             could be reclaimed mid-step"
        );
    }
}
