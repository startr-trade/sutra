//! The deployments source and two-phase activation.
//!
//! The engine consumes a DIRECTORY of sealed `.sutra` archives (`sutra.deployments.dir`;
//! directory-only in v1 — k8s mounts a volume). Every archive is read through the
//! verifying reader ([`sutra_loader::read_archive_file`]: manifest schema → per-artifact
//! digests → recomputed deploymentId → full parse + fail-closed validation) and prepared
//! into a [`DeploymentPlan`] fully OFF-LINE. A bad archive is rejected with its
//! `SUTRA.DEPLOY.*` diagnostic and changes NOTHING — other deployments are unaffected,
//! and a rewrite of a live archive that fails verification leaves the old deployment
//! serving (prepare fully, then swap).
//!
//! Activation is a pointer flip: the engine actor rebuilds its registries from the new
//! plan set BETWEEN dispatches ([`EngineHandle::update`] — the actor serialises, so
//! in-flight dispatches finish on the old snapshot and new intake sees the new one),
//! then the HTTP route table swaps ([`ChannelRouteTable::swap`] — a request resolves
//! against exactly one snapshot). Flipped-away deployments move to DRAINING: their
//! processes/artifacts stay registered under their own ids so instances PINNED to them
//! keep resuming via relay and timer, and they RETIRE (deregister) once quiescent
//! — zero active instances and zero pending outbox rows. Rollback is the same
//! mechanism: swap the old file back.
//!
//! The `db` source ([`DeployController`]) runs the SAME lifecycle from the
//! `deployment_archive` table rather than from a folder: a hot-deploy demotes the slot's prior
//! row to `draining`, the flip re-plans BOTH sets from their stored bytes (so a fresh pod or a
//! peer replica serves the pinned definitions too — the plan need not be resident anywhere),
//! and [`spawn_deploy_quiescence_sweep`] retires the drained rows on the same
//! zero-instances/zero-outbox gate the watch loop uses.
//!
//! Watching is a boring interval poll (`sutra.deployments.poll-interval`, default PT2S)
//! over `(len, mtime)` stamps — hot-reload degenerates to "archive file added / removed
//! / changed" (archive immutability is verified, not policed).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use sqlx::PgPool;
use sutra_bpmn::ProcessModule;
use sutra_channels::http::EngineHandle;
use sutra_channels::{
    describe_endpoint_refusal, find_endpoint_collisions, ChannelDefinition, DeclaredEndpoint,
    EndpointSharing, LiveDeploymentSet,
};
use sutra_executor::emission::CloudEventLite;
use sutra_executor::DeploymentId;
use sutra_persistence::stores::{
    ActiveArchive, EndpointHolderRow, OutboxEntry, OutboxStore, PgEndpointHolderStore,
    PgOutboxStore, ReplyMode, TimerScheduleArming,
};
use sutra_persistence::DeploymentId as PersistDeploymentId;
use sutra_transport_spi::TransportChannels;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::runtime::Handle;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::assembly::{build_engine, plan_deployment, DeploymentPlan, EngineOwned};
use crate::capacity::DeclaredPools;
use crate::deployment_facts::{
    already_shared_endpoints, compare_deployment_versions, deployment_slot,
    evaluate_candidate_with_holds, holder_record_refusal, settle_claims, ConnectionView,
    DeployWarning, DeploymentFacts, DrainingHold, EndpointHolding, EndpointKey, SettledClaim,
    CHANNEL_NAME_ENDPOINT,
};

// ---- Activation diagnostics (the SUTRA.DEPLOY.* runtime-activation slice; the
// archive/package codes — SUTRA.DEPLOY.ARCHIVE.* etc. — live in sutra-loader) ---------

/// The configured deployments dir does not exist / is not a directory (boot refusal).
pub const DEPLOY_SOURCE_MISSING: &str = "SUTRA.DEPLOY.SOURCE.MISSING";
/// The configured deployments dir exists but cannot be LISTED by the engine user (boot
/// refusal — a permissions mistake must never boot a silently-empty engine).
pub const DEPLOY_SOURCE_UNREADABLE: &str = "SUTRA.DEPLOY.SOURCE.UNREADABLE";
/// Two archive files carry the same deploymentId. First archive in path order wins
/// (identical content — the later duplicate contributes nothing).
pub const DEPLOY_SOURCE_DUPLICATE_ID: &str = "SUTRA.DEPLOY.SOURCE.DUPLICATE_ID";
/// A flip touched `transport: rabbitmq` definitions — broker consumer topology is wired
/// at boot only in v1; HTTP routes and registries flip live.
pub const DEPLOY_ACTIVATE_BROKER_TOPOLOGY_STATIC: &str =
    "SUTRA.DEPLOY.ACTIVATE.BROKER_TOPOLOGY_STATIC";

/// The advisory-lock key serialising deploy admission across replicas: the ASCII of `sutradep`.
const DEPLOY_ADMISSION_LOCK: i64 = 0x7375_7472_6164_6570;

/// `(len, mtime)` change stamp of one archive file — the poll comparator.
#[derive(Clone, Copy, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    mtime: Option<SystemTime>,
}

/// One tracked `.sutra` path.
struct ArchiveFile {
    stamp: FileStamp,
    /// The deployment this path currently CONTRIBUTES. A rewrite that fails
    /// verification keeps the previous contribution (the old deployment stays live).
    current: Option<DeploymentId>,
    /// The last verification/preparation error for this path's current bytes, if the most
    /// recent (len,mtime) change was REJECTED, or why its archive was refused an endpoint —
    /// surfaced as a `Failed` slot in the deployment-status endpoint. Cleared when the path next
    /// prepares cleanly and is judged.
    last_error: Option<String>,
    /// The higher versions serving in this archive's place, when it is superseded.
    superseded_by: Vec<String>,
    /// What this file may claim though this replica cannot serve it. `None` once it verifies.
    unjudged: Option<UnjudgedClaim>,
}

/// A file this replica could not verify. Another replica may be able to, so it still stands in the
/// way of anything that would take what it holds.
#[derive(Clone)]
enum UnjudgedClaim {
    /// It reads, and something this replica lacks stops it serving, a secret say. Its claims are known.
    Known(Box<DeploymentFacts>),
    /// It does not read. Nothing can be said about what it claims.
    Unreadable,
}

/// Why an archive failed preparation, and what that leaves of its claims.
struct ArchiveRejection {
    reason: String,
    unjudged: Option<UnjudgedClaim>,
}

/// Who holds which exclusive endpoint, as far as this replica can know. With a database that is
/// the shared record, so restarts and peers read one answer. Without one, what this process has seen
/// is all there is, and it is gone at a restart.
struct HolderLedger {
    held: BTreeMap<EndpointKey, EndpointHolding>,
    /// What this replica itself claimed last. Only a hold this replica watched end may be released:
    /// a replica whose folder is behind must not delete a peer's newer record.
    claimed: BTreeMap<EndpointKey, String>,
    store: Option<(PgEndpointHolderStore, Handle)>,
}

impl HolderLedger {
    /// Read the shared record, if there is one.
    fn refresh(&mut self) -> Result<(), String> {
        let Some((store, runtime)) = &self.store else {
            return Ok(());
        };
        let rows = runtime.block_on(store.load()).map_err(|e| e.to_string())?;
        self.held = rows
            .into_iter()
            .map(|row| {
                (
                    (row.transport, row.identity),
                    EndpointHolding {
                        owner: row.owner,
                        deployment_id: row.holder_deployment_id,
                        label: row.holder_label,
                        also_held_by: row.also_held_by.into_iter().collect(),
                    },
                )
            })
            .collect();
        Ok(())
    }

    /// Record `claims` as held, replacing any record of an owner that no longer claims the
    /// endpoint, and let go of what this replica held and no longer claims. `Ok(false)` when a peer
    /// got an endpoint first: nothing changed, and the caller judges again.
    fn record(&mut self, claims: BTreeMap<EndpointKey, EndpointHolding>) -> Result<bool, String> {
        let changed: Vec<(EndpointHolderRow, Option<String>)> = claims
            .iter()
            .filter(|(key, holding)| self.held.get(*key) != Some(*holding))
            .map(|(key, holding)| {
                let row = EndpointHolderRow {
                    transport: key.0.clone(),
                    identity: key.1.clone(),
                    owner: holding.owner.clone(),
                    holder_deployment_id: holding.deployment_id.clone(),
                    holder_label: holding.label.clone(),
                    also_held_by: holding.also_held_by.iter().cloned().collect(),
                };
                let stale_owner = self.held.get(key).map(|held| held.owner.clone());
                (row, stale_owner)
            })
            .collect();
        let released: Vec<(EndpointKey, String)> = self
            .claimed
            .iter()
            .filter(|(key, owner)| {
                claims
                    .get(*key)
                    .is_none_or(|holding| holding.owner != **owner)
            })
            .map(|(key, owner)| (key.clone(), owner.clone()))
            .collect();
        if let Some((store, runtime)) = &self.store {
            if !runtime
                .block_on(store.claim(&changed))
                .map_err(|e| e.to_string())?
            {
                return Ok(false);
            }
            for ((transport, identity), owner) in &released {
                if claims.contains_key(&(transport.clone(), identity.clone())) {
                    continue;
                }
                runtime
                    .block_on(store.release(transport, identity, owner))
                    .map_err(|e| e.to_string())?;
            }
        }
        for ((key, owner), _) in released.iter().map(|r| (r, ())) {
            if self
                .held
                .get(&key.clone())
                .is_some_and(|h| h.owner == *owner)
            {
                self.held.remove(key);
            }
        }
        self.claimed = claims
            .iter()
            .map(|(key, holding)| (key.clone(), holding.owner.clone()))
            .collect();
        self.held.extend(claims);
        Ok(true)
    }
}

/// One archive as the settling sees it.
struct JudgedArchive {
    path: PathBuf,
    plan: DeploymentPlan,
    /// This plan is the path's latest bytes, not the earlier content the path falls back on.
    latest: bool,
}

/// A point-in-time view of the deployment state machine, published by the watcher after
/// every scan/flip for the `/sutra/deployments` endpoints (deploy readiness).
///
/// The deploymentId IS the content generation (sha256 of the archive manifest), so a slot's
/// `deployment_id` doubles as its observed generation. A caller waits until the id it deployed
/// appears here `Active`; it fails fast when that slot is `Failed`.
#[derive(Clone, Default)]
pub(crate) struct DeploymentStatusSnapshot {
    /// Deployments currently serving intake — `(deploymentId, slot)`; slot is the archive
    /// filename (the ConfigMap key).
    pub(crate) active: Vec<(String, String)>,
    /// ASYNC deploys accepted (`202`) but whose activation flip has not yet completed —
    /// `(deploymentId, slot)`. A caller polls until its id moves from here to `active` (or `failed`).
    pub(crate) pending: Vec<(String, String)>,
    /// Deployments flipped away and finishing in-flight work (deploymentIds).
    pub(crate) draining: Vec<String>,
    /// Slots whose most recent bytes were REJECTED — `(slot, error)`. The slot keeps
    /// serving its previous deployment (or none); this is what lets a caller fail fast.
    pub(crate) failed: Vec<(String, String)>,
    /// What each ACTIVE deployment claims — what `POST /admin/deployments/check` judges a
    /// candidate against. Never serialized.
    pub(crate) facts: Vec<DeploymentFacts>,
    /// What draining versions keep until they retire: another owner's candidate claiming any of it
    /// is refused. Never serialized.
    pub(crate) holds: Vec<DrainingHold>,
    /// Running instances of each draining deployment, by id, as last counted.
    pub(crate) draining_instances: BTreeMap<String, u64>,
    /// What each DRAINING deployment claims and subscribes to: the older versions a candidate's
    /// upgrade warnings compare with. Never serialized.
    pub(crate) draining_facts: Vec<DeploymentFacts>,
}

/// Shared, watcher-published deployment status read by the HTTP endpoints.
pub(crate) type SharedDeploymentStatus =
    std::sync::Arc<std::sync::RwLock<DeploymentStatusSnapshot>>;

/// Shared, watcher-published per-deployment OpenAPI specs — deploymentId → generated spec —
/// read by the `GET /sutra/deployments/{id}/openapi` endpoint. Republished on every flip alongside
/// the status snapshot, so the served surface always matches the live active/draining set.
pub(crate) type SharedApiSpecs = std::sync::Arc<
    std::sync::RwLock<std::collections::HashMap<String, std::sync::Arc<serde_json::Value>>>,
>;

impl DeploymentStatusSnapshot {
    /// A flip failed, so the engine still serves the set of the last flip that landed, and what
    /// the directory wants instead is not served. Report that truth: a caller waiting on an
    /// unserved deployment must get a failed verdict, not Active.
    fn report_unapplied(&mut self, last_applied: &DeploymentStatusSnapshot, error: &str) {
        for (id, slot) in &self.active {
            if !last_applied.active.iter().any(|(served, _)| served == id) {
                self.failed.push((slot.clone(), error.to_string()));
            }
        }
        self.active = last_applied.active.clone();
        self.draining = last_applied.draining.clone();
        self.facts = last_applied.facts.clone();
        self.holds = last_applied.holds.clone();
        self.draining_facts = last_applied.draining_facts.clone();
    }

    /// The whole snapshot as the `/sutra/deployments` JSON body.
    pub(crate) fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "active": self.active.iter()
                .map(|(id, slot)| serde_json::json!({"deploymentId": id, "slot": slot, "phase": "Active", "ready": true}))
                .collect::<Vec<_>>(),
            "pending": self.pending.iter()
                .map(|(id, slot)| serde_json::json!({"deploymentId": id, "slot": slot, "phase": "Pending", "ready": false}))
                .collect::<Vec<_>>(),
            "draining": self.draining,
            // A version that keeps feeding itself never retires: this is how an operator sees it.
            "drainingInstances": self.draining.iter()
                .filter_map(|id| self.draining_instances.get(id).map(|n| (id.clone(), serde_json::json!(n))))
                .collect::<serde_json::Map<String, serde_json::Value>>(),
            "failed": self.failed.iter()
                .map(|(slot, err)| serde_json::json!({"slot": slot, "phase": "Failed", "error": err}))
                .collect::<Vec<_>>(),
        })
    }

    /// One deployment's status by id (the content-hash deploymentId), or `None` if the engine
    /// has never seen it (caller keeps waiting — e.g. kubelet has not synced the ConfigMap yet).
    pub(crate) fn lookup(&self, id: &str) -> Option<serde_json::Value> {
        if let Some((_, slot)) = self.active.iter().find(|(dep, _)| dep == id) {
            return Some(serde_json::json!({
                "deploymentId": id, "slot": slot, "phase": "Active", "ready": true
            }));
        }
        if let Some((_, slot)) = self.pending.iter().find(|(dep, _)| dep == id) {
            return Some(serde_json::json!({
                "deploymentId": id, "slot": slot, "phase": "Pending", "ready": false
            }));
        }
        if self.draining.iter().any(|dep| dep == id) {
            let mut found = serde_json::json!({
                "deploymentId": id, "phase": "Draining", "ready": false
            });
            if let Some(n) = self.draining_instances.get(id) {
                found["instances"] = serde_json::json!(n);
            }
            return Some(found);
        }
        None
    }
}

/// The engine's deployment state machine: what each archive path contributes, the
/// prepared plans (REGISTERED), the active set, and the DRAINING tail.
pub(crate) struct DeploymentDirectory {
    dir: PathBuf,
    files: HashMap<PathBuf, ArchiveFile>,
    /// Prepared archive plans by id — REGISTERED deployments (active or draining).
    prepared: HashMap<String, DeploymentPlan>,
    /// Archive deployments currently serving intake, in path order.
    active: Vec<DeploymentId>,
    /// Flipped-away deployments, most recently drained first (DRAINING).
    draining: Vec<DeploymentId>,
    /// Each path's latest verified bytes, whatever became of them: a superseded or refused
    /// archive's bytes will not change when what stood in its way leaves, so the stamp comparison
    /// would never look at it again.
    verified: BTreeMap<PathBuf, DeploymentPlan>,
    /// The folder needs judging: a file changed, or an earlier judgement could not finish.
    unsettled: bool,
    /// Why each path's latest bytes were refused while earlier content of it keeps serving.
    held_back: BTreeMap<PathBuf, String>,
    ledger: HolderLedger,
    /// Something listed could not even be examined this scan, so what it holds is not known.
    listing_incomplete: bool,
    /// The engine this runs in has a database, which some channels need.
    persistence: bool,
    /// The first judgement of this process. What it finds on an endpoint an earlier engine let
    /// deployments share was running before it, so it goes on running. Anything later is new.
    booting: bool,
    /// What was last said about deployments sharing such an endpoint, so it is said once.
    already_shared_reported: Vec<String>,
    /// Running instances of each DRAINING deployment, by id, as the last sweep counted them. What a
    /// refusal naming a draining version says, and what the status endpoint shows.
    draining_instances: BTreeMap<String, u64>,
    /// Retired here lately: their plans stay prepared until a sweep lets them go, so one an
    /// instance landed on after all can be opened again.
    recently_retired: RecentlyRetired,
    /// The audit stores each archive's audited processes resolve their destination against.
    audit_stores: AuditStores,
    /// The capacity pools of this engine, which each archive is planned against.
    pools: Arc<DeclaredPools>,
}

impl DeploymentDirectory {
    /// Boot construction: verify the dir exists (fail-closed, [`DEPLOY_SOURCE_MISSING`])
    /// and run the first scan. Individual bad archives are rejected-and-logged, never
    /// fatal — an empty or partially-bad dir boots an engine that serves the rest. The superseded
    /// versions a boot finds go straight to DRAINING: instances parked on them before the restart
    /// must have their definition to resume into.
    ///
    /// Blocks on `holders` when there is one, so it runs on a blocking thread.
    pub(crate) fn open(
        dir: PathBuf,
        holders: Option<(PgEndpointHolderStore, Handle)>,
        persistence: bool,
        audit_stores: AuditStores,
        pools: Arc<DeclaredPools>,
    ) -> Result<DeploymentDirectory, Box<dyn std::error::Error>> {
        if !dir.is_dir() {
            return Err(format!(
                "[{DEPLOY_SOURCE_MISSING}] sutra.deployments.dir '{}' is not a \
                 directory — the deployments source must exist (it may be empty)",
                dir.display()
            )
            .into());
        }
        if let Err(e) = std::fs::read_dir(&dir) {
            return Err(format!(
                "[{DEPLOY_SOURCE_UNREADABLE}] sutra.deployments.dir '{}' cannot be \
                 listed by the engine user: {e} — refusing to boot a silently-empty \
                 deployments source (check mount permissions; the engine container \
                 runs unprivileged)",
                dir.display()
            )
            .into());
        }
        let mut directory = DeploymentDirectory {
            dir,
            files: HashMap::new(),
            prepared: HashMap::new(),
            active: Vec::new(),
            draining: Vec::new(),
            verified: BTreeMap::new(),
            unsettled: true,
            held_back: BTreeMap::new(),
            ledger: HolderLedger {
                held: BTreeMap::new(),
                claimed: BTreeMap::new(),
                store: holders,
            },
            listing_incomplete: false,
            persistence,
            booting: true,
            already_shared_reported: Vec::new(),
            draining_instances: BTreeMap::new(),
            recently_retired: RecentlyRetired::default(),
            audit_stores,
            pools,
        };
        directory.scan();
        if directory.unsettled {
            // Nothing can be judged without the record, and guessing could hand a holder's endpoint
            // to another owner.
            return Err("the endpoint holder record could not be read or written at boot".into());
        }
        directory.booting = false;
        directory.activate_desired();
        directory.drain_inactive_at_boot();
        Ok(directory)
    }

    /// Poll the directory once: re-read added/changed files through the verifying
    /// reader, drop removed paths. Returns `true` when the DESIRED active set differs
    /// from the current one (a flip is needed).
    pub(crate) fn scan(&mut self) -> bool {
        let dir = self.dir.clone();
        // A folder that cannot be listed says nothing about its files. Taking that as all of them
        // gone would drain everything and let go of what they hold.
        let Some(listed) = list_archives(&dir) else {
            return self.desired_active() != self.active;
        };
        let seen: HashSet<PathBuf> = listed.iter().cloned().collect();
        let files_before = self.files.len();
        // Removals first: an archive swapped for a differently named one in the same tick must
        // not collide with the file it replaces.
        self.files.retain(|path, file| {
            let kept = seen.contains(path);
            if !kept {
                if let Some(id) = &file.current {
                    info!(
                        path = %path.display(),
                        deployment = id.value(),
                        "archive removed — deployment will drain"
                    );
                }
            }
            kept
        });
        let known = self.verified.len();
        self.verified.retain(|path, _| seen.contains(path));
        self.held_back.retain(|path, _| seen.contains(path));
        if self.verified.len() != known || self.files.len() != files_before {
            self.unsettled = true;
        }
        self.listing_incomplete = false;
        let host = sutra_transport_spi::PreflightHost {
            persistence: self.persistence,
        };
        for path in listed {
            let Some(stamp) = stamp_of(&path) else {
                // Raced a writer or a remover: the next tick settles it, and this one cannot say.
                self.listing_incomplete = true;
                continue;
            };
            if self.files.get(&path).is_some_and(|f| f.stamp == stamp) {
                continue;
            }
            // New or changed content — prepare fully off-line; rejection changes NOTHING.
            self.unsettled = true;
            match prepare_archive(&path, host, &self.audit_stores, &self.pools) {
                Ok(plan) => {
                    // A new verdict replaces any earlier refusal of this path's old bytes.
                    self.held_back.remove(&path);
                    let (current, superseded_by) = self
                        .files
                        .get(&path)
                        .map(|f| (f.current.clone(), f.superseded_by.clone()))
                        .unwrap_or_default();
                    self.files.insert(
                        path.clone(),
                        ArchiveFile {
                            stamp,
                            current,
                            last_error: None,
                            superseded_by,
                            unjudged: None,
                        },
                    );
                    self.verified.insert(path, plan);
                }
                Err(ArchiveRejection { reason, unjudged }) => {
                    error!(
                        path = %path.display(),
                        error = %reason,
                        "archive rejected — the deployments source keeps its previous \
                         state for this path (a rejected archive changes nothing)"
                    );
                    let msg = reason;
                    self.verified.remove(&path);
                    self.held_back.remove(&path);
                    match self.files.get_mut(&path) {
                        // Known path: keep the previous contribution live, remember the
                        // stamp so the same bad bytes are not re-verified every tick, and
                        // record the error for the status endpoint.
                        Some(file) => {
                            file.stamp = stamp;
                            file.last_error = Some(msg);
                            file.unjudged = unjudged;
                        }
                        None => {
                            self.files.insert(
                                path,
                                ArchiveFile {
                                    stamp,
                                    current: None,
                                    last_error: Some(msg),
                                    superseded_by: Vec::new(),
                                    unjudged,
                                },
                            );
                        }
                    }
                }
            }
        }
        // A refused archive is judged every scan: what stood in its way may have gone.
        if self.unsettled || self.has_refused_archive() {
            self.settle();
        }
        self.desired_active() != self.active
    }

    fn has_refused_archive(&self) -> bool {
        !self.held_back.is_empty()
            || self.verified.keys().any(|path| {
                self.files
                    .get(path)
                    .is_some_and(|f| f.current.is_none() && f.superseded_by.is_empty())
            })
    }

    /// Judge the whole folder and apply the answer. It is a function of the files and the holder
    /// record alone, so a restart, a new pod and a running engine all come to the same answer, and
    /// nothing depends on the order files arrived in or on how they sort.
    ///
    /// If the record cannot be read or a peer keeps getting there first, nothing changes and the
    /// next scan tries again.
    fn settle(&mut self) {
        if let Err(e) = self.ledger.refresh() {
            error!(
                error = %e,
                "endpoint holder record unreadable — the deployments folder keeps its current state"
            );
            self.unsettled = true;
            return;
        }
        for _ in 0..3 {
            let (judged, outcomes, holds) = self.judge();
            let claims = active_claims(&judged, &outcomes, &holds);
            match self.ledger.record(claims) {
                Ok(true) => {
                    self.apply_settlement(judged, outcomes);
                    self.unsettled = false;
                    return;
                }
                Ok(false) => {
                    if let Err(e) = self.ledger.refresh() {
                        error!(error = %e, "endpoint holder record unreadable");
                        break;
                    }
                }
                Err(e) => {
                    error!(
                        error = %e,
                        "endpoint holder record unwritable — the deployments folder keeps its \
                         current state"
                    );
                    break;
                }
            }
        }
        self.unsettled = true;
    }

    /// What each path offers, and what becomes of it. A path whose latest bytes are refused, or do
    /// not verify, falls back on the content it already serves, and that content is judged again in
    /// the same light: it may be all that path has left.
    ///
    /// A superseded version keeps the endpoints of channels nothing newer of its owner declares, so
    /// another owner claiming one is refused until it retires. Which versions are superseded is
    /// settled first, without those holds, since a hold never decides between versions of one owner.
    fn judge(&mut self) -> (Vec<JudgedArchive>, Vec<SettledClaim>, Vec<DrainingHold>) {
        let mut fell_back: BTreeMap<PathBuf, String> = BTreeMap::new();
        loop {
            let judged = self.judged_archives(&fell_back);
            let facts: Vec<DeploymentFacts> = judged
                .iter()
                .map(|archive| {
                    let slot = archive
                        .path
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_default();
                    archive.plan.facts.clone().in_slot(&slot)
                })
                .collect();
            // What cannot serve here still claims: it goes after the archives, so the outcomes that
            // get applied are the archives' alone.
            let mut facts = facts;
            facts.extend(self.unjudged_claims(&judged, &facts));
            let holders = self.holders_for(&facts);
            let unheld = settle_claims(&facts, &holders, &[]);
            let holds = self.holds_for(&judged, &unheld);
            let outcomes = settle_claims(&facts, &holders, &holds);
            let mut more = false;
            for (archive, outcome) in judged.iter().zip(&outcomes) {
                let SettledClaim::Refused { reason } = outcome else {
                    continue;
                };
                let serves_other_content = self
                    .files
                    .get(&archive.path)
                    .and_then(|f| f.current.as_ref())
                    .is_some_and(|id| {
                        id != &archive.plan.dep && self.prepared.contains_key(id.value())
                    });
                if archive.latest && serves_other_content {
                    fell_back.insert(archive.path.clone(), reason.clone());
                    more = true;
                }
            }
            if !more {
                self.held_back = fell_back;
                return (judged, outcomes, holds);
            }
        }
    }

    /// The archives to judge, one per path, the first path of any id, in path order.
    fn judged_archives(&self, fell_back: &BTreeMap<PathBuf, String>) -> Vec<JudgedArchive> {
        let ordered: BTreeMap<&PathBuf, &ArchiveFile> = self.files.iter().collect();
        let mut seen: HashSet<String> = HashSet::new();
        let mut out = Vec::new();
        for (path, file) in ordered {
            let latest = self
                .verified
                .get(path)
                .filter(|_| !fell_back.contains_key(path));
            let judged = match latest {
                Some(plan) => Some((plan, true)),
                None => file
                    .current
                    .as_ref()
                    .and_then(|id| self.prepared.get(id.value()))
                    .map(|plan| (plan, false)),
            };
            let Some((plan, latest)) = judged else {
                continue;
            };
            if seen.insert(plan.dep.value().to_string()) {
                out.push(JudgedArchive {
                    path: path.clone(),
                    plan: plan.clone(),
                    latest,
                });
            }
        }
        out
    }

    /// The claims of what this replica cannot judge. Another replica may serve these files, so they
    /// must not lose what they hold because of this one: an endpoint passes on only when its holder's
    /// file is gone, not when it is merely unjudged.
    ///
    /// A file that reads claims what it says, unless a version of its owner is being judged anyway:
    /// what this replica cannot serve must not supersede what it can. A file that does not read could
    /// be anyone, so while there is one, every recorded holder not otherwise accounted for stands.
    fn unjudged_claims(
        &self,
        judged: &[JudgedArchive],
        candidates: &[DeploymentFacts],
    ) -> Vec<DeploymentFacts> {
        let judged_paths: HashSet<&PathBuf> = judged.iter().map(|a| &a.path).collect();
        let mut claims: Vec<DeploymentFacts> = Vec::new();
        let mut unreadable = self.listing_incomplete;
        let ordered: BTreeMap<&PathBuf, &ArchiveFile> = self.files.iter().collect();
        for (path, file) in ordered {
            if judged_paths.contains(path) {
                continue;
            }
            match &file.unjudged {
                Some(UnjudgedClaim::Known(facts)) => {
                    if !candidates.iter().any(|c| c.owner == facts.owner) {
                        let slot = path
                            .file_name()
                            .map(|n| n.to_string_lossy().into_owned())
                            .unwrap_or_default();
                        claims.push(facts.as_ref().clone().in_slot(&slot));
                    }
                }
                Some(UnjudgedClaim::Unreadable) => unreadable = true,
                None => {}
            }
        }
        if !unreadable {
            return claims;
        }
        for (key, holding) in &self.ledger.held {
            let accounted_for = candidates.iter().chain(&claims).any(|c| {
                c.owner == holding.owner
                    && c.endpoints
                        .iter()
                        .any(|e| e.transport == key.0 && e.claim.identity == key.1)
            });
            let taken_by_another = candidates.iter().any(|c| {
                c.owner != holding.owner
                    && c.endpoints.iter().any(|e| {
                        e.transport == key.0
                            && e.claim.identity == key.1
                            && e.claim.sharing != EndpointSharing::Broadcast
                    })
            });
            if accounted_for || !taken_by_another {
                continue;
            }
            claims.push(DeploymentFacts {
                deployment_id: holding.deployment_id.clone(),
                label: holding.label.clone(),
                owner: holding.owner.clone(),
                slot: "a file that cannot be read here".to_string(),
                endpoints: vec![DeclaredEndpoint {
                    deployment_id: holding.deployment_id.clone(),
                    deployment_label: holding.label.clone(),
                    owner: holding.owner.clone(),
                    channel: String::new(),
                    transport: key.0.clone(),
                    claim: sutra_channels::EndpointClaim::exclusive(key.1.clone()),
                }],
                ..DeploymentFacts::default()
            });
        }
        claims
    }

    /// The holds of the versions that would drain if `outcomes` were applied: the judged archives
    /// they supersede that serve or drain now (at boot, every one: a boot drains them all), and
    /// what else drains here keeping its channels. A superseded archive that has retired holds
    /// nothing, though its file stays.
    fn holds_for(&self, judged: &[JudgedArchive], outcomes: &[SettledClaim]) -> Vec<DrainingHold> {
        let judged_ids: HashSet<&str> = judged.iter().map(|a| a.plan.dep.value()).collect();
        let current = self.draining_plans();
        let mut active: Vec<ServedChannels<'_>> = Vec::new();
        let mut draining: Vec<ServedChannels<'_>> = Vec::new();
        for (archive, outcome) in judged.iter().zip(outcomes) {
            match outcome {
                SettledClaim::Active => active.push(ServedChannels::of(&archive.plan)),
                SettledClaim::Superseded { .. }
                    if self.booting
                        || self.draining.contains(&archive.plan.dep)
                        || self.active.contains(&archive.plan.dep) =>
                {
                    draining.push(ServedChannels {
                        retains_channels: true,
                        ..ServedChannels::of(&archive.plan)
                    })
                }
                SettledClaim::Superseded { .. } => {}
                SettledClaim::Refused { .. } => {}
            }
        }
        for plan in current
            .iter()
            .filter(|p| p.retains_channels && !judged_ids.contains(p.dep.value()))
        {
            draining.push(ServedChannels::of(plan));
        }
        draining_holds(&active, &draining, &self.draining_instances)
    }

    /// Who holds each endpoint these candidates claim. The record says, when the owner it names
    /// still claims the endpoint here; a record of an owner with no claim here is stale. Beneath the
    /// record is what this engine serves right now, which holds an endpoint until told otherwise.
    /// On an endpoint that can have several, everything serving it holds it.
    ///
    /// At boot, where nothing records an endpoint an earlier engine let deployments share, whoever
    /// is on it now was running before: they all hold it.
    fn holders_for(&self, facts: &[DeploymentFacts]) -> BTreeMap<EndpointKey, EndpointHolding> {
        let mut holders: BTreeMap<EndpointKey, EndpointHolding> = BTreeMap::new();
        for file in self.files.values() {
            let Some(plan) = file
                .current
                .as_ref()
                .and_then(|id| self.prepared.get(id.value()))
            else {
                continue;
            };
            for endpoint in &plan.facts.endpoints {
                let key = (endpoint.transport.clone(), endpoint.claim.identity.clone());
                add_holder(&mut holders, key, endpoint, &plan.facts);
            }
        }
        if self.booting {
            for candidate in facts {
                for endpoint in &candidate.endpoints {
                    if matches!(
                        endpoint.claim.sharing,
                        EndpointSharing::ExclusiveToNewDeployments { .. }
                    ) {
                        let key = (endpoint.transport.clone(), endpoint.claim.identity.clone());
                        add_holder(&mut holders, key, endpoint, candidate);
                    }
                }
            }
        }
        for (key, holding) in &self.ledger.held {
            let claimed_here = facts.iter().any(|candidate| {
                (candidate.owner == holding.owner || holding.names(&candidate.deployment_id))
                    && candidate.endpoints.iter().any(|endpoint| {
                        endpoint.transport == key.0 && endpoint.claim.identity == key.1
                    })
            });
            if claimed_here {
                holders.insert(key.clone(), holding.clone());
            }
        }
        holders
    }

    fn apply_settlement(&mut self, judged: Vec<JudgedArchive>, outcomes: Vec<SettledClaim>) {
        let judged_paths: HashSet<PathBuf> = judged.iter().map(|a| a.path.clone()).collect();
        let mut first_path_of: HashMap<String, Option<DeploymentId>> = HashMap::new();
        for (archive, outcome) in judged.into_iter().zip(outcomes) {
            let JudgedArchive { path, plan, latest } = archive;
            let id = plan.dep.clone();
            let Some(file) = self.files.get_mut(&path) else {
                continue;
            };
            match outcome {
                SettledClaim::Active => {
                    info!(
                        path = %path.display(),
                        deployment = id.value(),
                        "archive verified and prepared (REGISTERED)"
                    );
                    file.current = Some(id.clone());
                    file.superseded_by.clear();
                    if latest {
                        file.last_error = None;
                    }
                    first_path_of.insert(id.value().to_string(), Some(id));
                    self.prepared.insert(plan.dep.value().to_string(), plan);
                }
                SettledClaim::Superseded { by } => {
                    if file.superseded_by != by {
                        warn!(
                            code = sutra_channels::codes::DEPLOY_ENDPOINT_SUPERSEDED,
                            path = %path.display(),
                            deployment = id.value(),
                            "{} is an older version than {}, on an endpoint they share: it takes \
                             no new work. Its running instances stay on it, and its file may stay",
                            plan.facts.label,
                            by.join(", "),
                        );
                    }
                    file.current = None;
                    file.superseded_by = by;
                    if latest {
                        file.last_error = None;
                    }
                    first_path_of.insert(id.value().to_string(), None);
                }
                SettledClaim::Refused { reason } => {
                    if file.last_error.as_ref() != Some(&reason) {
                        error!(
                            path = %path.display(),
                            error = %reason,
                            "archive refused — it is not deployed"
                        );
                    }
                    file.current = None;
                    file.superseded_by.clear();
                    file.last_error = Some(reason);
                    first_path_of.insert(id.value().to_string(), None);
                }
            }
        }
        // Latest bytes refused, earlier content still serving: the path reports the refusal.
        for (path, reason) in &self.held_back {
            if let Some(file) = self.files.get_mut(path) {
                if file.last_error.as_ref() != Some(reason) {
                    error!(
                        path = %path.display(),
                        error = %reason,
                        "archive refused — the path keeps serving its previous content"
                    );
                }
                file.last_error = Some(reason.clone());
            }
        }
        let serving: Vec<DeploymentFacts> = self
            .files
            .values()
            .filter_map(|f| f.current.as_ref())
            .filter_map(|id| self.prepared.get(id.value()))
            .map(|plan| plan.facts.clone())
            .collect();
        let shared = already_shared_endpoints(&serving);
        if shared != self.already_shared_reported {
            for message in &shared {
                error!(
                    code = sutra_channels::codes::DEPLOY_ENDPOINT_ALREADY_SHARED,
                    "{message}"
                );
            }
            self.already_shared_reported = shared;
        }
        // A second path holding a judged id contributes whatever the first came to.
        for (path, file) in self.files.iter_mut() {
            if judged_paths.contains(path) {
                continue;
            }
            let Some(id) = self
                .verified
                .get(path)
                .map(|plan| plan.dep.value().to_string())
            else {
                continue;
            };
            if let Some(contribution) = first_path_of.get(&id) {
                file.current = contribution.clone();
            }
        }
    }

    /// What a boot verified and did not activate goes straight to DRAINING, registered so parked
    /// instances can resume into it: a superseded version, and a refused archive too, which may be
    /// what served before this restart. It carries no routes. Nothing pinned to it means the first
    /// sweep retires it.
    fn drain_inactive_at_boot(&mut self) {
        let inactive: Vec<DeploymentPlan> = self
            .verified
            .values()
            .filter(|plan| !self.active.contains(&plan.dep))
            .cloned()
            .collect();
        for plan in inactive {
            if !self.draining.contains(&plan.dep) {
                self.draining.push(plan.dep.clone());
            }
            self.prepared.insert(plan.dep.value().to_string(), plan);
        }
    }

    /// The desired ACTIVE archive set: each path's contribution in path order, first
    /// claimant wins on a duplicated id.
    fn desired_active(&self) -> Vec<DeploymentId> {
        let ordered: BTreeMap<&PathBuf, &ArchiveFile> = self.files.iter().collect();
        let mut out: Vec<DeploymentId> = Vec::new();
        for (path, file) in ordered {
            let Some(id) = &file.current else { continue };
            if out.contains(id) {
                warn!(
                    code = DEPLOY_SOURCE_DUPLICATE_ID,
                    path = %path.display(),
                    deployment = id.value(),
                    "archive carries a deploymentId already contributed by an earlier \
                     path — identical content, first path wins"
                );
                continue;
            }
            out.push(id.clone());
        }
        out
    }

    /// Move the state machine to the desired set: newly-flipped-away ids join the FRONT
    /// of the draining list; resurrected ids (rollback: the old file swapped back) leave
    /// it. Returns the ids that started draining.
    pub(crate) fn activate_desired(&mut self) -> Vec<DeploymentId> {
        let desired = self.desired_active();
        let mut newly_draining: Vec<DeploymentId> = Vec::new();
        for id in &self.active {
            if !desired.contains(id) && !self.draining.contains(id) {
                newly_draining.push(id.clone());
            }
        }
        self.draining.retain(|id| !desired.contains(id));
        let mut draining = newly_draining.clone();
        draining.extend(self.draining.iter().cloned());
        self.draining = draining;
        self.active = desired;
        newly_draining
    }

    /// The plans serving intake: the active archives in path order.
    pub(crate) fn active_plans(&self) -> Vec<DeploymentPlan> {
        let mut out: Vec<DeploymentPlan> = Vec::new();
        for id in &self.active {
            if let Some(plan) = self.prepared.get(id.value()) {
                out.push(plan.clone());
            }
        }
        out
    }

    /// Every live deployment's generated OpenAPI spec (active + draining), keyed by deploymentId —
    /// the cache the `GET /sutra/deployments/{id}/openapi` endpoint reads. Cheap: each spec is
    /// an `Arc` cloned from the already-prepared plan.
    pub(crate) fn api_specs(
        &self,
    ) -> std::collections::HashMap<String, std::sync::Arc<serde_json::Value>> {
        let mut out = std::collections::HashMap::new();
        for plan in self.active_plans().into_iter().chain(self.draining_plans()) {
            out.insert(plan.dep.value().to_string(), plan.openapi_spec.clone());
        }
        out
    }

    /// Every live deployment's node index (active + draining), keyed by deploymentId — what the
    /// admin instance-migration validator resolves both graphs from. DRAINING is included for the
    /// same reason it is in `api_specs`, and more sharply: a migration's SOURCE is by definition a
    /// deployment that has been flipped away from.
    pub(crate) fn node_indexes(
        &self,
    ) -> std::collections::HashMap<String, std::sync::Arc<crate::migrate::DeploymentNodeIndex>>
    {
        let mut out = std::collections::HashMap::new();
        for plan in self.active_plans().into_iter().chain(self.draining_plans()) {
            out.insert(
                plan.dep.value().to_string(),
                std::sync::Arc::new(plan.node_index()),
            );
        }
        out
    }

    /// The DRAINING plans (most recently drained first) — registered for pinned resume,
    /// no routes, no newly-claimed bindings.
    ///
    /// A plan keeps the channels nothing newer declares while a file still holds it as superseded:
    /// removing the file is an undeploy, and stops them.
    pub(crate) fn draining_plans(&self) -> Vec<DeploymentPlan> {
        self.draining
            .iter()
            .filter_map(|id| self.prepared.get(id.value()).cloned())
            .map(|mut plan| {
                plan.retains_channels = self.files.iter().any(|(path, file)| {
                    !file.superseded_by.is_empty()
                        && self
                            .verified
                            .get(path)
                            .is_some_and(|verified| verified.dep == plan.dep)
                });
                plan
            })
            .collect()
    }

    /// The draining ids that keep channels, for noticing that the served set changed without the
    /// active set changing: a superseded file removed, say.
    fn retaining_ids(&self) -> Vec<String> {
        self.draining_plans()
            .iter()
            .filter(|plan| plan.retains_channels)
            .map(|plan| plan.dep.value().to_string())
            .collect()
    }

    /// The watcher's published view of the state machine: active deployments (with
    /// their slot = archive filename), draining ids, and failed slots. The slot is the
    /// archive path whose `current` contributes the id.
    pub(crate) fn status_snapshot(&self) -> DeploymentStatusSnapshot {
        let slot_of = |id: &DeploymentId| -> String {
            self.files
                .iter()
                .find(|(_, f)| f.current.as_ref() == Some(id))
                .and_then(|(p, _)| p.file_name().map(|n| n.to_string_lossy().into_owned()))
                .unwrap_or_default()
        };
        let active = self
            .active_plans()
            .iter()
            .map(|p| (p.dep.value().to_string(), slot_of(&p.dep)))
            .collect();
        let draining = self
            .draining
            .iter()
            .map(|id| id.value().to_string())
            .collect();
        let failed = self
            .files
            .iter()
            .filter_map(|(p, f)| {
                f.last_error.as_ref().map(|e| {
                    (
                        p.file_name()
                            .map(|n| n.to_string_lossy().into_owned())
                            .unwrap_or_default(),
                        e.clone(),
                    )
                })
            })
            .collect();
        let active_plans = self.active_plans();
        let facts = active_plans
            .iter()
            .map(|p| p.facts.clone().in_slot(&slot_of(&p.dep)))
            .collect();
        let draining_plans = self.draining_plans();
        let holds = draining_holds(
            &active_plans
                .iter()
                .map(ServedChannels::of)
                .collect::<Vec<_>>(),
            &draining_plans
                .iter()
                .map(ServedChannels::of)
                .collect::<Vec<_>>(),
            &self.draining_instances,
        );
        let draining_facts = draining_plans.iter().map(|p| p.facts.clone()).collect();
        DeploymentStatusSnapshot {
            active,
            pending: Vec::new(),
            draining,
            failed,
            facts,
            holds,
            draining_instances: self.draining_instances.clone(),
            draining_facts,
        }
    }

    /// Every live id — active archives + draining — for the background loops.
    pub(crate) fn live_ids(&self) -> Vec<DeploymentId> {
        self.active_plans()
            .iter()
            .map(|p| p.dep.clone())
            .chain(self.draining.iter().cloned())
            .collect()
    }

    /// Drop retired ids from the DRAINING tail (and the REGISTERED map when no path
    /// still contributes them). Returns `true` when anything retired.
    fn retire(&mut self, retired: &[DeploymentId]) -> bool {
        if retired.is_empty() {
            return false;
        }
        self.draining.retain(|id| !retired.contains(id));
        for id in retired {
            // Kept prepared until the recheck lets it go.
            self.recently_retired.push(id.clone());
            info!(
                deployment = id.value(),
                "deployment retired (quiescent — zero instances, zero pending outbox)"
            );
        }
        true
    }

    /// Recheck what retired lately against this sweep's findings. One with work on it after all
    /// drains again; one quiet long enough is let go, its plan dropped unless something still
    /// contributes it. Returns `true` when anything drains again.
    fn recheck_retired(&mut self, found: &[(DeploymentId, bool)]) -> bool {
        let (reopen, let_go) = self.recently_retired.recheck(found);
        for id in let_go {
            let still_used = self.files.values().any(|f| f.current.as_ref() == Some(&id))
                || self.active.contains(&id)
                || self.draining.contains(&id);
            if !still_used {
                self.prepared.remove(id.value());
            }
        }
        let mut reopened = false;
        for id in reopen {
            if self.prepared.contains_key(id.value()) && !self.draining.contains(&id) {
                warn!(
                    deployment = id.value(),
                    "a retired deployment has work on it after all (an instance started as it \
                     retired): it drains again"
                );
                self.draining.push(id);
                reopened = true;
            }
        }
        reopened
    }
}

/// The exclusive endpoints of the deployments that came out active, as the record should hold them,
/// and those a draining version keeps: the record stays with it until it retires, and the hold that
/// ended is released then. What came out active is recorded last, so it wins an endpoint a hold
/// could not keep from it.
fn active_claims(
    judged: &[JudgedArchive],
    outcomes: &[SettledClaim],
    holds: &[DrainingHold],
) -> BTreeMap<EndpointKey, EndpointHolding> {
    let mut claims = BTreeMap::new();
    for hold in holds {
        for endpoint in &hold.facts.endpoints {
            let key = (endpoint.transport.clone(), endpoint.claim.identity.clone());
            add_holder(&mut claims, key, endpoint, &hold.facts);
        }
    }
    for (archive, outcome) in judged.iter().zip(outcomes) {
        if *outcome != SettledClaim::Active {
            continue;
        }
        let facts = &archive.plan.facts;
        for endpoint in &facts.endpoints {
            let key = (endpoint.transport.clone(), endpoint.claim.identity.clone());
            add_holder(&mut claims, key, endpoint, facts);
        }
    }
    claims
}

/// Add `facts` as a holder of `key`. An exclusive endpoint has one holder and the last word wins. One
/// that can have several names them all, the lowest id first, so every replica writes the same row.
fn add_holder(
    holders: &mut BTreeMap<EndpointKey, EndpointHolding>,
    key: EndpointKey,
    endpoint: &DeclaredEndpoint,
    facts: &DeploymentFacts,
) {
    let holding = EndpointHolding::by(facts);
    if endpoint.claim.sharing == EndpointSharing::Exclusive {
        holders.insert(key, holding);
        return;
    }
    let Some(held) = holders.get_mut(&key) else {
        holders.insert(key, holding);
        return;
    };
    if held.names(&facts.deployment_id) {
        return;
    }
    if holding.deployment_id < held.deployment_id {
        let previous = std::mem::replace(held, holding);
        held.also_held_by = previous.also_held_by;
        held.also_held_by.insert(previous.deployment_id);
    } else {
        held.also_held_by.insert(holding.deployment_id);
    }
}

/// List `*.sutra` files (sorted, so what a scan logs and reports comes in a stable order). `None` when
/// the folder cannot be listed this tick.
fn list_archives(dir: &Path) -> Option<Vec<PathBuf>> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        warn!(dir = %dir.display(), "deployments dir unreadable this tick");
        return None;
    };
    let mut out: Vec<PathBuf> = entries
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.is_file()
                && p.extension().is_some_and(|x| {
                    x.eq_ignore_ascii_case(sutra_loader::archive::ARCHIVE_EXTENSION)
                })
        })
        .collect();
    out.sort();
    Some(out)
}

fn stamp_of(path: &Path) -> Option<FileStamp> {
    let meta = std::fs::metadata(path).ok()?;
    Some(FileStamp {
        len: meta.len(),
        mtime: meta.modified().ok(),
    })
}

/// Read + verify one archive and prepare its plan — the whole off-line phase of the
/// two-phase activation. Any failure rejects the archive with its `SUTRA.DEPLOY.*`
/// (or plan-time) diagnostic.
///
/// A folder has no caller to answer, and what lands in it could displace what is serving. So an
/// archive whose routes could never be served is rejected here, before it can supersede anything,
/// and at a restart it gives the same answer it gave at runtime.
///
/// An archive that reads but cannot serve here still says what it claims, for a replica that can
/// serve it may hold those endpoints. One the holder record could not store fails alone, and claims
/// nothing: no replica can serve it.
fn prepare_archive(
    path: &Path,
    host: sutra_transport_spi::PreflightHost,
    stores: &AuditStores,
    pools: &DeclaredPools,
) -> Result<DeploymentPlan, ArchiveRejection> {
    let mut archive = sutra_loader::read_archive_file(path).map_err(|e| ArchiveRejection {
        reason: format!("{e}"),
        unjudged: Some(UnjudgedClaim::Unreadable),
    })?;
    // A folder deploy is the file appearing (or changing), so its findings are logged here.
    for diagnostic in apply_audit_destinations(&mut archive, stores) {
        diagnostic.log(&path.display().to_string());
    }
    // A folder can't say whether a file was ever deployed. Refusing could strand instances parked
    // on one that was, so it loads, and the log says what it dedupes.
    report_unrecognised_dedup_keys(&archive.deployment);
    let known = |reason: String| ArchiveRejection {
        reason,
        unjudged: Some(
            DeploymentFacts::of_loaded(&archive.deployment, ConnectionView::Declared)
                .map(|facts| UnjudgedClaim::Known(Box::new(facts)))
                .unwrap_or(UnjudgedClaim::Unreadable),
        ),
    };
    // A scan is a folder's deploy, so what a new deploy is refused for fails the archive here.
    refuse_send_faults(&archive.deployment).map_err(known)?;
    let plan = plan_deployment(&archive.deployment, pools).map_err(|e| known(format!("{e}")))?;
    for diagnostic in &plan.codec_diagnostics {
        diagnostic.log(&path.display().to_string());
    }
    if let Some(reason) = holder_record_refusal(&plan.facts) {
        return Err(ArchiveRejection {
            reason,
            unjudged: None,
        });
    }
    sutra_transport_spi::preflight_definitions(
        &plan.definitions,
        crate::assembly::envref_resolver,
        host,
    )
    .map_err(|d| known(format!("[{}] {}", d.code, d.message)))?;
    Ok(plan)
}

// ---- audit destinations (resolved once per deploy, per audited process) ----------------

/// A process declares no `<q:audit>`, so it is not audited (INFO).
pub const DEPLOY_AUDIT_NOT_DECLARED: &str = "SUTRA.DEPLOY.AUDIT.NOT_DECLARED";
/// No destination was named, and the engine has exactly one audit store, which is used (INFO).
pub const DEPLOY_AUDIT_SINK_DEFAULTED: &str = "SUTRA.DEPLOY.AUDIT.SINK_DEFAULTED";
/// An audited process's destination is not a store this engine has, or none resolves. The deploy
/// goes ahead; the process runs, and its audit events are counted as undeliverable (WARN).
pub const DEPLOY_AUDIT_SINK_MISSING: &str = "SUTRA.DEPLOY.AUDIT.SINK_MISSING";
/// A process's only `<q:audit>` carries just `version`: written as a module-version pin, it now
/// also turns audit on (INFO). `versionTag` is the pin that does not.
pub const DEPLOY_AUDIT_VERSION_PIN_AUDITS: &str = "SUTRA.DEPLOY.AUDIT.VERSION_PIN_AUDITS";
/// A process's audit points ask for message text while `sutra.audit.message-text` is off: the
/// points are recorded without it (INFO).
pub const DEPLOY_AUDIT_MESSAGE_NOT_RECORDED: &str = "SUTRA.DEPLOY.AUDIT.MESSAGE_NOT_RECORDED";

/// How loud a deploy diagnostic is. None of them refuses a deploy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeploySeverity {
    Info,
    Warn,
}

impl DeploySeverity {
    fn as_str(self) -> &'static str {
        match self {
            DeploySeverity::Info => "info",
            DeploySeverity::Warn => "warn",
        }
    }
}

/// One finding about a deploy that never refuses it: the deploy response's `diagnostics` entry
/// and a log line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DeployDiagnostic {
    pub(crate) severity: DeploySeverity,
    pub(crate) code: String,
    pub(crate) message: String,
}

impl DeployDiagnostic {
    fn info(code: &str, message: String) -> DeployDiagnostic {
        DeployDiagnostic {
            severity: DeploySeverity::Info,
            code: code.to_string(),
            message,
        }
    }

    pub(crate) fn warn(code: &str, message: String) -> DeployDiagnostic {
        DeployDiagnostic {
            severity: DeploySeverity::Warn,
            code: code.to_string(),
            message,
        }
    }

    pub(crate) fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "severity": self.severity.as_str(),
            "code": self.code,
            "message": self.message,
        })
    }

    /// Write this finding to the log at its own level.
    pub(crate) fn log(&self, deployment: &str) {
        match self.severity {
            DeploySeverity::Info => info!(code = %self.code, deployment, "{}", self.message),
            DeploySeverity::Warn => warn!(code = %self.code, deployment, "{}", self.message),
        }
    }
}

/// The audit stores this engine has, which a deploy resolves each audited process's destination
/// against: their names, and the engine's own default destination.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct AuditStores {
    pub(crate) default_sink: Option<String>,
    pub(crate) configured: BTreeSet<String>,
    /// `sutra.audit.message-text` is on.
    pub(crate) keeps_message_text: bool,
}

impl AuditStores {
    /// The stores `audit` configures, and the engine default (`sutra.audit.default-sink`). The
    /// SQL store is the audit database (`sutra.audit.sql.url`), never the engine's own; the JSONL
    /// store is the rotated directory or the legacy single file.
    pub(crate) fn of_config(audit: &crate::config::AuditConfig) -> AuditStores {
        let mut configured = BTreeSet::new();
        if audit.sql.enabled() {
            configured.insert("sql".to_string());
        }
        if audit.spool.files.is_some() || audit.jsonl_path.is_some() {
            configured.insert("jsonl".to_string());
        }
        if audit.otel_endpoint.is_some() {
            configured.insert("otel".to_string());
        }
        AuditStores {
            default_sink: audit.spool.default_sink.clone(),
            configured,
            keeps_message_text: audit.message_text.keep,
        }
    }
}

/// Whether a point `process` records, in it or in a process it contains, declares a `message`
/// field. `plan` is the whole process's audit plan, which holds the inner elements too.
fn asks_for_message_text(
    plan: &sutra_bpmn::AuditPlan,
    process: &sutra_bpmn::ProcessDefinition,
) -> bool {
    use sutra_bpmn::Node;
    process.nodes().iter().any(|node| {
        let asks = matches!(
            plan.disposition(node.id()),
            Some(sutra_bpmn::ElementAuditDisposition::Explicit { .. })
        ) && process
            .bindings_for(node.id())
            .audit
            .as_ref()
            .and_then(|a| a.point.as_ref())
            .is_some_and(|point| point.fields.iter().any(|f| f.name == "message"));
        let inner = match node {
            Node::MultiInstance { inner, .. } | Node::StandardLoop { inner, .. } => inner.as_ref(),
            other => other,
        };
        asks || match inner {
            Node::SubProcess { inner, .. }
            | Node::TransactionSubProcess { inner, .. }
            | Node::AdHocSubProcess { inner, .. }
            | Node::EventSubProcess { inner, .. } => asks_for_message_text(plan, inner),
            _ => false,
        }
    })
}

/// Resolve where each process of `module` sends its audit events, once, at deploy:
/// the manifest's `audit.sinks[<processId>]`, then its `audit.sink`, then the engine default;
/// when none of those names one and the engine has exactly ONE audit store, that store. Nothing
/// else is ever chosen. A destination never turns audit on: a process without `<q:audit>` stays
/// unaudited and earns an INFO line. A destination that is not a configured store (or none at
/// all) earns a WARN, and the process still deploys and runs — its events are counted as
/// undeliverable, never re-routed.
pub(crate) fn resolve_audit_destinations(
    module: ProcessModule,
    manifest: &sutra_bpmn::AuditDestinations,
    engine_default: Option<&str>,
    configured: &BTreeSet<String>,
) -> (ProcessModule, Vec<DeployDiagnostic>) {
    let mut diagnostics = Vec::new();
    let mut resolved = sutra_bpmn::AuditDestinations::default();
    let stores = || {
        if configured.is_empty() {
            "none".to_string()
        } else {
            configured.iter().cloned().collect::<Vec<_>>().join(", ")
        }
    };
    for process in module.processes() {
        let pid = &process.id;
        if process.audit.is_none() {
            diagnostics.push(DeployDiagnostic::info(
                DEPLOY_AUDIT_NOT_DECLARED,
                format!(
                    "process `{pid}` declares no `<q:audit>`: not audited (add `<q:audit/>` or \
                     run `sutra lint --fix audit`)"
                ),
            ));
            continue;
        }
        let named = manifest
            .per_process
            .get(pid)
            .map(String::as_str)
            .or(manifest.default.as_deref())
            .or(engine_default);
        let sink = match named {
            Some(name) => Some(name.to_string()),
            None if configured.len() == 1 => {
                let only = configured.iter().next().cloned().unwrap_or_default();
                diagnostics.push(DeployDiagnostic::info(
                    DEPLOY_AUDIT_SINK_DEFAULTED,
                    format!(
                        "process `{pid}` names no audit store: using `{only}`, the only one \
                         this engine has"
                    ),
                ));
                Some(only)
            }
            None => None,
        };
        let usable = sink.as_ref().is_some_and(|s| configured.contains(s));
        if !usable {
            let message = if configured.is_empty() {
                format!(
                    "process `{pid}` is audited into `{}`, but not recorded: no audit store on \
                     this engine",
                    sink.as_deref().unwrap_or("<none>")
                )
            } else {
                format!(
                    "process `{pid}` is audited into `{}`, which is not a configured audit store \
                     (configured: {}); its audit events are counted as undeliverable",
                    sink.as_deref().unwrap_or("<none>"),
                    stores()
                )
            };
            diagnostics.push(DeployDiagnostic::warn(DEPLOY_AUDIT_SINK_MISSING, message));
        }
        if let Some(sink) = sink {
            resolved.per_process.insert(pid.clone(), sink);
        }
    }
    (module.with_audit_destinations(&resolved), diagnostics)
}

/// Resolve the audit destinations of every module of `archive` in place
/// ([`resolve_audit_destinations`]), returning the findings: those, the version-only
/// `<q:audit>` pins, and an ignored manifest `audit.capture`.
pub(crate) fn apply_audit_destinations(
    archive: &mut sutra_loader::LoadedArchive,
    stores: &AuditStores,
) -> Vec<DeployDiagnostic> {
    let manifest_audit = archive.manifest.audit.clone().unwrap_or_default();
    let destinations = manifest_audit.destinations();
    let mut diagnostics = Vec::new();
    if let Some(ignored) = manifest_audit.ignored_capture() {
        diagnostics.push(DeployDiagnostic::warn(&ignored.code, ignored.message));
    }
    let deployment = &mut archive.deployment;
    for file in deployment.process_files.values() {
        for source in sutra_bpmn::scan_audit_sources(file.content.as_bytes()).unwrap_or_default() {
            if source.is_version_only() {
                diagnostics.push(DeployDiagnostic::info(
                    DEPLOY_AUDIT_VERSION_PIN_AUDITS,
                    format!(
                        "process `{}`: its only `<q:audit>` carries `version`, which now also \
                         turns audit on; use `versionTag` for the pin",
                        source.process_id
                    ),
                ));
            }
        }
    }
    let mut replaced: Vec<(Arc<ProcessModule>, Arc<ProcessModule>)> = Vec::new();
    for module in deployment.processes.values_mut() {
        if let Some((_, new)) = replaced.iter().find(|(old, _)| Arc::ptr_eq(old, module)) {
            *module = Arc::clone(new);
            continue;
        }
        let (resolved, found) = resolve_audit_destinations(
            (**module).clone(),
            &destinations,
            stores.default_sink.as_deref(),
            &stores.configured,
        );
        diagnostics.extend(found);
        if !stores.keeps_message_text {
            for process in resolved.processes() {
                if asks_for_message_text(process.audit_plan(), process) {
                    diagnostics.push(DeployDiagnostic::info(
                        DEPLOY_AUDIT_MESSAGE_NOT_RECORDED,
                        format!(
                            "process `{}`: its audit points ask for the message text, which is \
                             not recorded while sutra.audit.message-text is off",
                            process.id
                        ),
                    ));
                }
            }
        }
        let new = Arc::new(resolved);
        replaced.push((Arc::clone(module), Arc::clone(&new)));
        *module = new;
    }
    for file in deployment.process_files.values_mut() {
        if let Some((_, new)) = replaced
            .iter()
            .find(|(old, _)| Arc::ptr_eq(old, &file.module))
        {
            file.module = Arc::clone(new);
        }
    }
    diagnostics
}

/// Verify + prepare a [`DeploymentPlan`] from in-memory archive bytes — the DB/API-source
/// analogue of [`prepare_archive`] (which reads a file). Fully off-line: a bad archive is a
/// rejected `Err`, never a panic.
pub(crate) fn prepare_archive_bytes(
    bytes: &[u8],
    stores: &AuditStores,
    pools: &DeclaredPools,
) -> Result<DeploymentPlan, String> {
    let mut archive = sutra_loader::read_archive(bytes).map_err(|e| format!("{e}"))?;
    apply_audit_destinations(&mut archive, stores);
    report_unrecognised_dedup_keys(&archive.deployment);
    report_send_faults(&archive.deployment);
    plan_deployment(&archive.deployment, pools).map_err(|e| format!("{e}"))
}

/// The off-line half of a deploy: the candidate verified and planned before the store is asked,
/// with the findings the deploy answers with.
fn judge_candidate(
    bytes: &[u8],
    stores: &AuditStores,
    pools: &DeclaredPools,
) -> Result<
    (
        sutra_loader::LoadedArchive,
        DeploymentPlan,
        Vec<DeployDiagnostic>,
    ),
    String,
> {
    let mut archive = sutra_loader::read_archive(bytes).map_err(|e| format!("{e}"))?;
    refuse_unrecognised_dedup_keys(&archive.deployment)?;
    refuse_send_faults(&archive.deployment)?;
    let mut diagnostics = apply_audit_destinations(&mut archive, stores);
    // A bad candidate is refused here rather than stored and then dropped from every flip.
    let plan = prepare_archive_bytes(bytes, stores, pools)?;
    diagnostics.extend(plan.codec_diagnostics.iter().cloned());
    Ok((archive, plan, diagnostics))
}

/// A package that declares a `dedupKey` nothing reads keeps running, and each load says so.
fn report_unrecognised_dedup_keys(deployment: &sutra_loader::LoadedDeployment) {
    let package = format!(
        "{}--{}--{}",
        deployment.tenant, deployment.module, deployment.version
    );
    for found in sutra_loader::unrecognised_dedup_keys(deployment) {
        error!(
            code = sutra_bpmn::codes::PARSE_Q_SOURCE_DEDUP_KEY_UNRECOGNISED,
            "{}",
            found.describe_running(&package)
        );
    }
}

/// Why a NEW deploy of this package is refused, if it sends a literal `local://` address outside
/// itself or calls a process it does not have. A stored row keeps running with these
/// ([`report_send_faults`]); only a new deploy is refused.
pub(crate) fn refuse_send_faults(
    deployment: &sutra_loader::LoadedDeployment,
) -> Result<(), String> {
    match sutra_loader::deployment_send_faults(deployment)
        .into_iter()
        .find(|d| d.severity == sutra_loader::LintSeverity::Error)
    {
        Some(first) => Err(format!("[{}] {}", first.code, first.message)),
        None => Ok(()),
    }
}

/// A stored package with a fault a new deploy would be refused for keeps running, and each load
/// says so.
fn report_send_faults(deployment: &sutra_loader::LoadedDeployment) {
    for fault in sutra_loader::deployment_send_faults(deployment)
        .into_iter()
        .filter(|d| d.severity == sutra_loader::LintSeverity::Error)
    {
        error!(
            code = %fault.code,
            "stored deployment keeps running, though a new deploy of it would be refused: {}",
            fault.message
        );
    }
}

/// Why a NEW deploy of this package is refused, if it declares a `dedupKey` nothing reads.
pub(crate) fn refuse_unrecognised_dedup_keys(
    deployment: &sutra_loader::LoadedDeployment,
) -> Result<(), String> {
    match sutra_loader::unrecognised_dedup_keys(deployment).first() {
        Some(found) => Err(format!(
            "[{}] {}",
            sutra_bpmn::codes::PARSE_Q_SOURCE_DEDUP_KEY_UNRECOGNISED,
            found.describe_refusal()
        )),
        None => Ok(()),
    }
}

/// Build the boot-active plan set from the DB store's active rows (`(store_id, bytes)`): verify +
/// prepare each, logging REGISTERED / rejected exactly as the dir scan does. A bad row is dropped
/// (logged), never fatal — the engine serves the rest. This is the `db` deployment source's
/// boot-load (the dir source's [`DeploymentDirectory::open`] analogue).
pub(crate) fn plans_from_store(
    archives: Vec<(String, Vec<u8>)>,
    stores: &AuditStores,
    pools: &DeclaredPools,
) -> Vec<DeploymentPlan> {
    let mut plans = Vec::new();
    for (store_id, bytes) in archives {
        match prepare_archive_bytes(&bytes, stores, pools) {
            Ok(plan) => {
                info!(
                    deployment = plan.dep.value(),
                    store_id = %store_id,
                    "archive verified and prepared from store (REGISTERED)"
                );
                plans.push(plan);
            }
            Err(e) => {
                error!(store_id = %store_id, error = %e, "stored archive rejected — skipped");
            }
        }
    }
    plans
}

/// The `db` source's served set, settled: what a boot or a re-activation activates.
pub(crate) struct SettledStoreSet {
    pub(crate) active: Vec<DeploymentPlan>,
    pub(crate) draining: Vec<DeploymentPlan>,
    /// `(deployment id, slot)` of the active rows.
    pub(crate) id_slots: Vec<(String, String)>,
    /// `(slot, why)` of rows this settling took out of the active set.
    pub(crate) refused: Vec<(String, String)>,
}

/// Read the store's served set and settle any rows that share an endpoint. Only rows an older engine
/// accepted can: of two owners the earliest activated holds and the later stops being active; of two
/// versions of one owner the highest stays. Every replica reads the same rows and comes to the same
/// answer. A row that loses goes to draining rather than away, because instances may be parked on it.
pub(crate) async fn settled_store_set(
    store: &sutra_persistence::stores::PgDeploymentArchiveStore,
    stores: &AuditStores,
    pools: &DeclaredPools,
) -> Result<SettledStoreSet, String> {
    let served = store
        .list_active_and_draining()
        .await
        .map_err(|e| e.to_string())?;
    let (mut active_rows, mut draining_rows) = (Vec::new(), Vec::new());
    for row in served {
        match row.status {
            sutra_persistence::stores::ArchiveStatus::Draining => draining_rows.push(row),
            _ => active_rows.push(row),
        }
    }
    let activated: HashMap<String, Option<OffsetDateTime>> = active_rows
        .iter()
        .map(|row| (row.archive.deployment_id.clone(), row.activated_at))
        .collect();
    let mut id_slots: Vec<(String, String)> = active_rows
        .iter()
        .map(|row| (row.archive.deployment_id.clone(), row.archive.slot.clone()))
        .collect();
    let slot_of = |id_slots: &[(String, String)], id: &str| {
        id_slots
            .iter()
            .find(|(row, _)| row == id)
            .map(|(_, slot)| slot.clone())
            .unwrap_or_default()
    };
    let retaining: HashSet<String> = draining_rows
        .iter()
        .filter(|row| row.retains_channels)
        .map(|row| row.archive.deployment_id.clone())
        .collect();
    let bytes_of = |rows: Vec<sutra_persistence::stores::ServedArchiveRow>| {
        rows.into_iter()
            .map(|row| (row.archive.deployment_id, row.archive.bytes))
            .collect::<Vec<_>>()
    };
    let mut plans = plans_from_store(bytes_of(active_rows), stores, pools);
    let mut draining = plans_from_store(bytes_of(draining_rows), stores, pools);
    for plan in &mut draining {
        plan.retains_channels = retaining.contains(plan.dep.value());
    }

    // The earliest activated first, so the first claimant of an endpoint is its holder.
    let mut order: Vec<usize> = (0..plans.len()).collect();
    order.sort_by_key(|i| {
        let id = plans[*i].dep.value().to_string();
        let at = activated.get(&id).copied().flatten();
        (at.is_none(), at, id)
    });
    let mut holders: BTreeMap<EndpointKey, EndpointHolding> = BTreeMap::new();
    for i in order {
        let facts = &plans[i].facts;
        for endpoint in &facts.endpoints {
            let key = (endpoint.transport.clone(), endpoint.claim.identity.clone());
            // An active row on an endpoint an earlier engine let several share keeps running. A
            // new one was refused at its deploy, so a row here was admitted before.
            if matches!(
                endpoint.claim.sharing,
                EndpointSharing::ExclusiveToNewDeployments { .. }
            ) {
                add_holder(&mut holders, key, endpoint, facts);
            } else {
                holders
                    .entry(key)
                    .or_insert_with(|| EndpointHolding::by(facts));
            }
        }
    }
    let facts: Vec<DeploymentFacts> = plans
        .iter()
        .map(|p| p.facts.clone().in_slot(&slot_of(&id_slots, p.dep.value())))
        .collect();
    // Rows that already share an endpoint: the deploy path holds the gate, so no hold applies here.
    let outcomes = settle_claims(&facts, &holders, &[]);
    let mut refused = Vec::new();
    let mut kept = Vec::new();
    for message in already_shared_endpoints(&facts) {
        error!(
            code = sutra_channels::codes::DEPLOY_ENDPOINT_ALREADY_SHARED,
            "{message}"
        );
    }
    for (mut plan, outcome) in plans.drain(..).zip(outcomes) {
        let (reason, superseded) = match outcome {
            SettledClaim::Active => {
                kept.push(plan);
                continue;
            }
            SettledClaim::Superseded { by } => (
                format!(
                    "[{}] {} is an older version than {}, on an endpoint they share",
                    sutra_channels::codes::DEPLOY_ENDPOINT_SUPERSEDED,
                    plan.facts.label,
                    by.join(", ")
                ),
                true,
            ),
            SettledClaim::Refused { reason } => (reason, false),
        };
        let id = plan.dep.value().to_string();
        // Superseded by a higher version of its owner, it keeps what nothing newer declares; a row
        // that lost to another owner keeps nothing.
        store
            .demote_active(&id, superseded)
            .await
            .map_err(|e| e.to_string())?;
        plan.retains_channels = superseded;
        error!(
            deployment = %id,
            error = %reason,
            "stored deployment shares an endpoint with one that holds it — it is no longer active"
        );
        refused.push((slot_of(&id_slots, &id), reason));
        id_slots.retain(|(row, _)| row != &id);
        draining.push(plan);
    }
    Ok(SettledStoreSet {
        active: kept,
        draining,
        id_slots,
        refused,
    })
}

// ---- Channels a superseded version keeps ----------------------------------------------------

/// One deployment's channels as the serving set sees them: what it claims, what it declares, and
/// whether, draining, it keeps what nothing newer declares.
#[derive(Clone, Copy)]
pub(crate) struct ServedChannels<'a> {
    pub(crate) facts: &'a DeploymentFacts,
    pub(crate) definitions: &'a [ChannelDefinition],
    pub(crate) retains_channels: bool,
}

impl<'a> ServedChannels<'a> {
    pub(crate) fn of(plan: &'a DeploymentPlan) -> ServedChannels<'a> {
        ServedChannels {
            facts: &plan.facts,
            definitions: &plan.definitions,
            retains_channels: plan.retains_channels,
        }
    }
}

/// An inbound channel a draining deployment goes on serving.
#[derive(Clone)]
pub(crate) struct RetainedChannel {
    pub(crate) deployment: String,
    pub(crate) definition: ChannelDefinition,
    /// Its endpoints, the channel-name endpoint left out.
    pub(crate) endpoints: Vec<DeclaredEndpoint>,
}

/// The inbound channels draining deployments keep serving. A draining deployment keeps a channel
/// when it was superseded rather than undeployed (`retains_channels`), no version of its owner
/// that serves declares a channel of that name, and nothing that serves is on any of its
/// endpoints: on a topic too, or both versions would process every event. Another owner on a topic
/// does not take it. An owner with no active version keeps what it had until it retires.
///
/// What serves is the active set, then what this keeps: of two draining versions with one channel,
/// the higher version keeps it, and of two contents of one version, the first listed.
pub(crate) fn retained_channels(
    active: &[ServedChannels<'_>],
    draining: &[ServedChannels<'_>],
) -> Vec<RetainedChannel> {
    let mut names: HashSet<(String, String)> = HashSet::new();
    let mut identities: Vec<(String, String, String, EndpointSharing)> = Vec::new();
    let take = |names: &mut HashSet<(String, String)>,
                identities: &mut Vec<(String, String, String, EndpointSharing)>,
                owner: &str,
                name: &str,
                endpoints: &[DeclaredEndpoint]| {
        names.insert((owner.to_string(), name.to_string()));
        for e in endpoints {
            identities.push((
                owner.to_string(),
                e.transport.clone(),
                e.claim.identity.clone(),
                e.claim.sharing,
            ));
        }
    };
    let endpoints_of = |facts: &DeploymentFacts, channel: &str| -> Vec<DeclaredEndpoint> {
        facts
            .endpoints
            .iter()
            .filter(|e| e.channel == channel && e.transport != CHANNEL_NAME_ENDPOINT)
            .cloned()
            .collect()
    };
    for served in active {
        for def in served.definitions {
            let name = &def.binding.channel_name;
            let endpoints = endpoints_of(served.facts, name);
            take(
                &mut names,
                &mut identities,
                &served.facts.owner,
                name,
                &endpoints,
            );
        }
    }
    let mut order: Vec<usize> = (0..draining.len()).collect();
    order.sort_by(|a, b| {
        compare_deployment_versions(&draining[*b].facts.version, &draining[*a].facts.version)
    });
    let mut kept = Vec::new();
    for i in order {
        let served = &draining[i];
        if !served.retains_channels {
            continue;
        }
        let owner = &served.facts.owner;
        for def in served.definitions.iter().filter(|d| !d.is_outbound()) {
            let name = &def.binding.channel_name;
            if names.contains(&(owner.clone(), name.clone())) {
                continue;
            }
            let endpoints = endpoints_of(served.facts, name);
            let taken = endpoints.iter().any(|e| {
                identities
                    .iter()
                    .any(|(holder, transport, identity, sharing)| {
                        *transport == e.transport
                            && *identity == e.claim.identity
                            && (holder == owner
                                || *sharing != EndpointSharing::Broadcast
                                || e.claim.sharing != EndpointSharing::Broadcast)
                    })
            });
            if taken {
                continue;
            }
            take(&mut names, &mut identities, owner, name, &endpoints);
            kept.push(RetainedChannel {
                deployment: served.facts.deployment_id.clone(),
                definition: def.clone(),
                endpoints,
            });
        }
    }
    kept
}

/// What each retaining draining version keeps, as far as its own owner is concerned: the endpoints
/// of the channels no serving version of its owner declares or is on. That is what another owner is
/// refused, whatever it would take of it. `instances` counts each version's running instances, by
/// deployment id, where they were counted.
pub(crate) fn draining_holds(
    active: &[ServedChannels<'_>],
    draining: &[ServedChannels<'_>],
    instances: &BTreeMap<String, u64>,
) -> Vec<DrainingHold> {
    let owners: BTreeSet<&str> = draining
        .iter()
        .filter(|d| d.retains_channels)
        .map(|d| d.facts.owner.as_str())
        .collect();
    let mut holds = Vec::new();
    for owner in owners {
        let own_active: Vec<ServedChannels<'_>> = active
            .iter()
            .filter(|s| s.facts.owner == owner)
            .copied()
            .collect();
        let own_draining: Vec<ServedChannels<'_>> = draining
            .iter()
            .filter(|s| s.facts.owner == owner)
            .copied()
            .collect();
        let kept = retained_channels(&own_active, &own_draining);
        for served in draining.iter().filter(|d| d.facts.owner == owner) {
            let endpoints: Vec<DeclaredEndpoint> = kept
                .iter()
                .filter(|k| k.deployment == served.facts.deployment_id)
                .flat_map(|k| k.endpoints.iter().cloned())
                .collect();
            if endpoints.is_empty() {
                continue;
            }
            holds.push(DrainingHold {
                facts: DeploymentFacts {
                    endpoints,
                    ..served.facts.clone()
                },
                instances: instances.get(&served.facts.deployment_id).copied(),
            });
        }
    }
    holds
}

/// [`retained_channels`] over planned deployments.
pub(crate) fn retained_definitions(
    active: &[DeploymentPlan],
    draining: &[DeploymentPlan],
) -> Vec<RetainedChannel> {
    let active: Vec<ServedChannels<'_>> = active.iter().map(ServedChannels::of).collect();
    let draining: Vec<ServedChannels<'_>> = draining.iter().map(ServedChannels::of).collect();
    retained_channels(&active, &draining)
}

/// Every channel definition the transports serve: the active set's, then the retained ones.
pub(crate) fn served_definitions(
    active: &[DeploymentPlan],
    draining: &[DeploymentPlan],
) -> Vec<ChannelDefinition> {
    active
        .iter()
        .flat_map(|plan| plan.definitions.iter().cloned())
        .chain(
            retained_definitions(active, draining)
                .into_iter()
                .map(|kept| kept.definition),
        )
        .collect()
}

/// Everything the watcher needs to drive a flip.
pub(crate) struct ActivationHooks {
    pub(crate) engine: EngineHandle,
    pub(crate) deployments: LiveDeploymentSet,
    pub(crate) pool: Option<PgPool>,
    pub(crate) metrics_labels: Option<Vec<String>>,
    /// Global inbound payload-cap ceiling (`sutra.codec.max-payload-bytes`) rebuilt into
    /// each activated engine so a flip keeps the boot-time policy.
    pub(crate) payload_cap_bytes: u64,
    /// Crypto key provider (encryption at rest + GDPR blind-index recompute) — built once at boot
    /// and cloned into each activated engine so a flip keeps the same key material.
    /// Send+Sync so it can cross into the actor-thread `EngineHandle::update` closure.
    pub(crate) key_provider: Option<Arc<dyn sutra_crypto::KeyProvider + Send + Sync>>,
    /// Whether the durable dead-letter sink is wired on each activated engine
    /// (`sutra.incident.sql`), rebuilt on every flip like the audit config.
    pub(crate) incident_sql: bool,
    /// Terminal-instance retention (`sutra.instance.retention`) rebuilt into each activated
    /// engine, so a hot-deploy cannot silently flip a deployment back to delete-at-terminal
    /// (or on to retention) mid-flight.
    pub(crate) instance_retention: std::time::Duration,
    /// The runtime's outbox enqueue → dispatcher link, handed to every rebuilt lane's bridge.
    pub(crate) outbox_signal: sutra_channels::OutboxSignal,
    /// The process's redaction-off window, which the engine a flip rebuilds keeps.
    pub(crate) redaction_window: std::sync::Arc<sutra_channels::RedactionWindow>,
    /// The engine-PROCESS-scoped deferred-ack registry, re-registered on each
    /// activated engine (park-arm and settle hooks) so pending broker acks from a
    /// pre-flip activation still settle when their instance resumes post-flip.
    pub(crate) deferred_acks: std::sync::Arc<sutra_channels::DeferredAckRegistry>,
    /// The claims this process is working on, handed to every rebuilt lane's bridge, so that a
    /// pass or a chain that spans a flip keeps its claim.
    pub(crate) held_claims: std::sync::Arc<sutra_channels::HeldClaims>,
    /// Broker-topology rewire: every wired vendor transport, held behind the neutral
    /// [`sutra_transport_spi::TransportChannels`] trait (domain-neutrality refactor). On a
    /// flip the watcher reconciles each to the new active definitions (stop changed/removed,
    /// start added, keep unchanged) by iterating — naming no broker.
    pub(crate) transports: Vec<Arc<dyn TransportChannels>>,
    /// Deploy-readiness status: the watcher republishes the state-machine snapshot
    /// here after every tick; the `/sutra/deployments` endpoints read it.
    pub(crate) status: SharedDeploymentStatus,
    /// Per-deployment OpenAPI specs — republished after every flip alongside `status`, so
    /// `GET /sutra/deployments/{id}/openapi` tracks the live active/draining set.
    pub(crate) specs: SharedApiSpecs,
    /// Per-deployment node indexes — republished in lockstep with `specs`, so
    /// `POST /admin/instances/{id}/migrate` validates against the graphs that are live RIGHT NOW
    /// rather than against whatever a re-parse of a sealed archive would produce.
    pub(crate) node_indexes: crate::migrate::SharedNodeIndex,
    /// The process's audit spool and default store, re-applied to the rebuilt engine on every
    /// flip so the audit trail survives activation changes (`None` = no audit store).
    pub(crate) audit: Option<crate::assembly::AuditLink>,
    /// The audit stores this engine has and its default destination, which every deploy
    /// resolves destinations against ([`AuditStores::of_config`]).
    pub(crate) audit_stores: AuditStores,
    /// TEST-ONLY (P1-7 time-skipping test runtime): `EngineConfig::now_override`, re-applied to
    /// the rebuilt executor on every flip AND used (instead of the real wall clock) as the
    /// arming instant for the flip's timer-START schedules. `None` on every production boot.
    pub(crate) now_override: Option<sutra_executor::TestClock>,
    /// What this engine owns, handed to every rebuilt lane: its declared pools, their store and
    /// its read caches.
    pub(crate) owned: EngineOwned,
}

/// Apply the directory's current desired state to the running engine — the two-phase
/// swap: (1) build the new route set OFF-LINE (fail-fast: a route conflict aborts
/// the flip with the old state fully intact), (2) rebuild the engine registries on EVERY
/// shard's actor thread between that lane's dispatches, awaited on ALL lanes (the §5.1
/// fan-out barrier), (3) swap the HTTP route table, (4) refresh the
/// background loops' id set. In-flight dispatches finish on the old snapshot; requests
/// routed against the old table during (2)-(3) still resolve — the draining bindings
/// stay registered where unclaimed.
/// Flip the running engine to a new ACTIVE plan set: rebuild the actor-thread registries and
/// rewire every transport's channels. **Source-agnostic** — the dir watcher passes
/// `directory.active_plans()` etc.; the sync deploy API (db source) passes the store's active
/// plans. In-flight dispatches finish on the old snapshot; unchanged channels keep serving.
/// `(deployment id, owner id)` for each plan: what the inbox reads to dedupe per owner.
pub(crate) fn deployment_owner_rows<'a>(
    plans: impl IntoIterator<Item = &'a DeploymentPlan>,
) -> Vec<(String, String)> {
    plans
        .into_iter()
        .map(|plan| {
            (
                plan.dep.value().to_string(),
                crate::deployment_facts::deployment_owner_id(&plan.facts.owner),
            )
        })
        .collect()
}

/// Record each plan's owner before any of them serves, so its first dedup check already sees the
/// rows its owner's other versions wrote. No database, no record: the in-memory inbox is per
/// deployment.
pub(crate) async fn record_deployment_owners<'a>(
    pool: Option<&PgPool>,
    plans: impl IntoIterator<Item = &'a DeploymentPlan>,
) -> Result<(), String> {
    let Some(pool) = pool else {
        return Ok(());
    };
    sutra_persistence::stores::PgDeploymentOwnerStore::new(pool.clone())
        .upsert_many(&deployment_owner_rows(plans))
        .await
        .map_err(|e| format!("could not record the deployments' owners: {e}"))
}

pub(crate) async fn activate_plans(
    active: Vec<DeploymentPlan>,
    draining: Vec<DeploymentPlan>,
    live_ids: Vec<DeploymentId>,
    hooks: &ActivationHooks,
) -> Result<(), String> {
    let (active_count, draining_count) = (active.len(), draining.len());

    // The new active channel definitions the flip rewires every transport to (collected
    // before `active` is moved into the actor rebuild below). Each transport — HTTP included —
    // filters this set by its own `transport:` in `rewire`.
    let retained = retained_definitions(&active, &draining);
    let active_definitions: Vec<ChannelDefinition> = active
        .iter()
        .flat_map(|plan| plan.definitions.iter().cloned())
        .chain(retained.iter().map(|kept| kept.definition.clone()))
        .collect();

    // The last gate before anything changes. A deploy path has already judged its candidate; this
    // catches a set that arrived by another route (a peer replica's commit, a row stored by an
    // older engine), and asks every transport whether its rewire can succeed. A refusal here
    // leaves every registry, route and consumer as it was.
    let endpoints: Vec<DeclaredEndpoint> = active
        .iter()
        .flat_map(|plan| plan.facts.endpoints.iter().cloned())
        .chain(
            retained
                .iter()
                .flat_map(|kept| kept.endpoints.iter().cloned()),
        )
        // Refused to anything new, and allowed to go on for what already runs on it: a deploy path
        // has judged those, and a set can only hold what those let through.
        .filter(|endpoint| {
            !matches!(
                endpoint.claim.sharing,
                EndpointSharing::ExclusiveToNewDeployments { .. }
            )
        })
        .collect();
    let collisions = find_endpoint_collisions(&endpoints);
    if !collisions.is_empty() {
        return Err(describe_endpoint_refusal(&collisions));
    }
    prepare_transports(&hooks.transports, &active_definitions)?;
    // Before anything serves: a failure here leaves the old state serving.
    record_deployment_owners(hooks.pool.as_ref(), active.iter().chain(draining.iter())).await?;

    // The timer-start schedules the ACTIVE set declares, computed BEFORE `active` is moved into
    // the actor rebuild. The arming instant is read once so every relative `<timeDuration>` start
    // in this flip counts from the same moment.
    // TEST-ONLY (P1-7): `hooks.now_override` is `None` on every production boot, in which case
    // this is exactly `OffsetDateTime::now_utc()` as before.
    let arming_now = hooks
        .now_override
        .as_ref()
        .map(sutra_executor::TestClock::now)
        .unwrap_or_else(OffsetDateTime::now_utc);
    let active_schedules: Vec<(DeploymentId, Vec<TimerScheduleArming>)> = active
        .iter()
        .map(|plan| (plan.dep.clone(), plan.timer_schedules(arming_now)))
        .collect();
    // Schedules follow the ACTIVE deployment and NEVER the draining tail, so everything this
    // engine was serving a moment ago and is not activating now must stop minting work: the
    // deployment that just flipped away, the one a hot-deploy replaced in its slot, and the one
    // that finished draining and retired. `hooks.deployments` still holds the PREVIOUS live set
    // (it is replaced below), which is exactly the "was serving" list — union it with the
    // draining plans so a boot-time drained tail is covered too.
    let active_ids: BTreeSet<String> = active.iter().map(|p| p.dep.value().to_string()).collect();
    let obsolete_schedules: Vec<DeploymentId> = hooks
        .deployments
        .snapshot()
        .into_iter()
        .chain(draining.iter().map(|p| p.dep.clone()))
        .filter(|id| !active_ids.contains(id.value()))
        .fold(Vec::new(), |mut acc, id| {
            if !acc
                .iter()
                .any(|seen: &DeploymentId| seen.value() == id.value())
            {
                acc.push(id);
            }
            acc
        });

    // Coverage seed-at-deploy — once per activation. Since Phase 3 the covered-flag READ
    // rides along (`InitialCoverage`): the per-lane rebuild below runs ON each lane's
    // async actor task, so it must stay `block_on`-free — the snapshot is read HERE and
    // applied synchronously inside `build_engine` (`apply_initial_coverage`).
    let initial_coverage = crate::assembly::seed_declared_coverage(&active, &draining).await;

    // The flip's read-only registries — rebuilt ONCE for this activation, not once per lane
    // (execution scale-out §2 row 10). The plan set is shared for the same reason: with the
    // registries shared, a per-lane plan clone would be the last O(deployments × lanes) copy.
    // Both are `Arc`s the per-lane rebuild closures below merely point at, so the flip's cost is
    // one registry build no matter how many lanes swap onto it.
    let active = std::sync::Arc::new(active);
    let draining = std::sync::Arc::new(draining);
    let shared = crate::assembly::build_shared_registries(&active, &draining);

    let pool = hooks.pool.clone();
    let labels = hooks.metrics_labels.clone();
    let payload_cap_bytes = hooks.payload_cap_bytes;
    let audit = hooks.audit.clone();
    let key_provider = hooks.key_provider.clone();
    let incident_sql = hooks.incident_sql;
    let instance_retention = hooks.instance_retention;
    let outbox_signal = hooks.outbox_signal.clone();
    let redaction_window = std::sync::Arc::clone(&hooks.redaction_window);
    // The registry the engine's handle holds, so an activation keeps it.
    let transport_audit = hooks.engine.transport_audit();
    let deferred_acks = std::sync::Arc::clone(&hooks.deferred_acks);
    let held_claims = std::sync::Arc::clone(&hooks.held_claims);
    let now_override = hooks.now_override.clone();
    let owned = hooks.owned.clone();
    // Control-plane fan-out (execution scale-out §5.1): the factory below is called once
    // per shard ON THIS task, minting each lane its own rebuild closure over a CLONE of
    // the prepared plan set; `update` enqueues all of them and awaits all N swaps before
    // returning. Only after that barrier do the deployment-set replace, the timer-schedule
    // reconcile and the transport rewire below run — so none of those stages can race a
    // lane still serving the pre-flip engine. At `sutra.engine.shards = 1` this is exactly
    // the historic single swap.
    hooks
        .engine
        .update(|| {
            let active = std::sync::Arc::clone(&active);
            let draining = std::sync::Arc::clone(&draining);
            let shared = std::sync::Arc::clone(&shared);
            let pool = pool.clone();
            let labels = labels.clone();
            let audit = audit.clone();
            let key_provider = key_provider.clone();
            let deferred_acks = std::sync::Arc::clone(&deferred_acks);
            let held_claims = std::sync::Arc::clone(&held_claims);
            let now_override = now_override.clone();
            let owned = owned.clone();
            let initial_coverage = initial_coverage.clone();
            let outbox_signal = outbox_signal.clone();
            let redaction_window = std::sync::Arc::clone(&redaction_window);
            let transport_audit = std::sync::Arc::clone(&transport_audit);
            Box::new(move |engine: &mut sutra_channels::ChannelEngine| {
                // The rebuilt engine keeps the lane identity (and the lane's §6.1
                // counter handle) of the engine it replaces — the Update runs ON that
                // lane's actor thread (inside its async actor task since Phase 3, which
                // is why this closure must stay `block_on`-free), so each lane rebuilds
                // as itself.
                let shard = engine.shard();
                let shard_metrics = engine.shard_metrics();
                *engine = build_engine(
                    active,
                    draining,
                    shared,
                    pool,
                    labels,
                    payload_cap_bytes,
                    audit,
                    key_provider,
                    incident_sql,
                    instance_retention,
                    deferred_acks,
                    held_claims,
                    now_override,
                    shard,
                    shard_metrics,
                    initial_coverage,
                    outbox_signal,
                    redaction_window,
                    transport_audit,
                    owned,
                );
            })
        })
        .await
        .map_err(|d| format!("[{}] {}", d.code, d.message))?;
    // Every lane now serves the new set: the read caches of retired deployments go.
    hooks.owned.store_caches.retain(|id| {
        active
            .iter()
            .chain(draining.iter())
            .any(|plan| plan.dep.value() == id)
    });
    hooks.deployments.replace(live_ids);
    // Timer-start schedules ride the same flip: arm the ACTIVE set, retire everything that
    // stopped being active. Best-effort by design — a schedule write failure must not abort an
    // otherwise-good activation (the flip has already happened above), and the next flip
    // re-reconciles idempotently.
    reconcile_timer_schedules(&hooks.pool, &active_schedules, &obsolete_schedules).await;
    // Channel rewire — the SINGLE protocol-neutral activation path: reconcile every
    // transport's channels to the new active definitions by iterating the neutral trait. HTTP
    // (route-table swap) and the brokers (stop-changed/start-added consumer reconcile, with
    // at-least-once + inbox dedup keeping the handover lossless) flip through the SAME loop;
    // this names no protocol. Unchanged channels keep serving.
    for transport in &hooks.transports {
        transport.rewire(&active_definitions).await;
    }
    info!(
        active = active_count,
        draining = draining_count,
        "deployment activation flipped (registry swap + channel rewire across all transports)"
    );
    Ok(())
}

/// Ask every transport whether it can serve `definitions`, changing nothing.
fn prepare_transports(
    transports: &[Arc<dyn TransportChannels>],
    definitions: &[ChannelDefinition],
) -> Result<(), String> {
    for transport in transports {
        transport
            .prepare_rewire(definitions)
            .map_err(|d| format!("[{}] {}", d.code, d.message))?;
    }
    Ok(())
}

/// Arm the boot-time ACTIVE set's timer schedules.
///
/// Boot does NOT go through [`activate_plans`] — it builds the engine actor directly from the
/// prepared plans — and the dir watcher's first tick is deliberately skipped (boot already
/// activated). Without this call a statically-deployed engine would arm no schedules at all
/// until something in the deployments source happened to change, which is precisely the
/// situation a scheduled deployment is never in. Same idempotent upsert as the flip path, so a
/// restart re-arms without disturbing a schedule that is already counting down.
pub(crate) async fn arm_boot_schedules(
    pool: &Option<PgPool>,
    active: &[(DeploymentId, Vec<TimerScheduleArming>)],
) {
    reconcile_timer_schedules(pool, active, &[]).await;
}

/// Reconcile the durable timer-start schedule table against the flip that just happened.
///
/// Two halves, and the ORDER between them does not matter because they touch disjoint
/// deployment ids: arm every ACTIVE deployment's schedules (idempotent — a re-activation of a
/// still-armed deployment leaves its due-at alone; a re-activation of a RESOLVED one re-arms it
/// from scratch, which is what a rollback needs), and resolve every deployment that stopped
/// being active.
///
/// This is the single seam BOTH deploy sources reach: the dir watcher and the db-source deploy
/// controller each land in `activate_plans`, so hot-deploy slot replacement, undeploy and the
/// DRAINING-tail retirement are all covered without a second hook.
///
/// Failures are logged, never propagated: the registry flip has already committed, and a
/// schedule row that fails to arm now is armed by the next flip. Without a pool (persistence-less
/// host) there are no schedules at all and this is a no-op.
async fn reconcile_timer_schedules(
    pool: &Option<PgPool>,
    active: &[(DeploymentId, Vec<TimerScheduleArming>)],
    obsolete: &[DeploymentId],
) {
    let Some(pool) = pool else {
        return;
    };
    let store = sutra_persistence::stores::PgTimerScheduleStore::new(pool.clone());
    let persist_id = |id: &DeploymentId| match PersistDeploymentId::new(id.value()) {
        Ok(p) => Some(p),
        Err(e) => {
            warn!(deployment = id.value(), error = %e, "timer schedules skip deployment");
            None
        }
    };
    for (id, schedules) in active {
        let Some(persist) = persist_id(id) else {
            continue;
        };
        if let Err(e) = store.arm(&persist, schedules).await {
            warn!(deployment = id.value(), error = %e, "timer schedules could not be armed");
        } else if !schedules.is_empty() {
            info!(
                deployment = id.value(),
                schedules = schedules.len(),
                "timer-start schedules armed"
            );
        }
    }
    for id in obsolete {
        let Some(persist) = persist_id(id) else {
            continue;
        };
        match store.resolve_deployment(&persist).await {
            Ok(0) => {}
            Ok(n) => info!(
                deployment = id.value(),
                schedules = n,
                "timer-start schedules retired (deployment is no longer ACTIVE)"
            ),
            Err(e) => {
                warn!(deployment = id.value(), error = %e, "timer schedules could not be retired")
            }
        }
    }
}

/// The dir watcher's flip: activate the directory's current desired set.
async fn apply_activation(
    directory: &DeploymentDirectory,
    hooks: &ActivationHooks,
) -> Result<(), String> {
    activate_plans(
        directory.active_plans(),
        directory.draining_plans(),
        directory.live_ids(),
        hooks,
    )
    .await
}

/// The result of a successful sync deploy — the caller's finite `Active` signal.
pub(crate) struct DeployOutcome {
    pub(crate) deployment_id: String,
    pub(crate) slot: String,
    pub(crate) revision: i64,
    pub(crate) warnings: Vec<DeployWarning>,
    /// Findings that never refuse a deploy, at their own level (the audit destinations).
    pub(crate) diagnostics: Vec<DeployDiagnostic>,
}

/// The result of an ACCEPTED async deploy (`202`) — the row is durably stored ACTIVE and marked
/// PENDING; the activation flip runs in the background. The caller reaches `Active` by polling
/// `GET /sutra/deployments/{id}` or by awaiting the completion CloudEvent.
pub(crate) struct DeployAccepted {
    pub(crate) deployment_id: String,
    pub(crate) slot: String,
    pub(crate) revision: i64,
    pub(crate) warnings: Vec<DeployWarning>,
    /// Findings that never refuse a deploy, at their own level (the audit destinations).
    pub(crate) diagnostics: Vec<DeployDiagnostic>,
}

/// A warning an upgrade owes about an older version of the candidate's owner, before its parked
/// instances are counted.
pub(crate) enum UpgradeFinding {
    Changed(crate::deployment_facts::ChangedChannel),
    StartOnWait(crate::deployment_facts::NewStartOnWait),
}

impl UpgradeFinding {
    /// What `candidate` changes for each of `older` (versions of its owner only).
    pub(crate) fn of(
        candidate: &DeploymentFacts,
        older: &[&DeploymentFacts],
    ) -> Vec<UpgradeFinding> {
        let mut found = Vec::new();
        for old in older
            .iter()
            .filter(|o| o.owner == candidate.owner && o.deployment_id != candidate.deployment_id)
        {
            let (changed, starts) = crate::deployment_facts::compare_with_older(candidate, old);
            found.extend(changed.into_iter().map(UpgradeFinding::Changed));
            found.extend(starts.into_iter().map(UpgradeFinding::StartOnWait));
        }
        found
    }

    fn older_and_nodes(&self) -> (&str, &[String]) {
        match self {
            UpgradeFinding::Changed(c) => (&c.older_deployment_id, &c.wait_nodes),
            UpgradeFinding::StartOnWait(s) => (&s.older_deployment_id, &s.wait_nodes),
        }
    }

    fn warning(&self, parked: Option<u64>) -> DeployWarning {
        match self {
            UpgradeFinding::Changed(c) => c.warning(parked),
            UpgradeFinding::StartOnWait(s) => s.warning(parked),
        }
    }

    /// The warning, with the older version's parked instances counted on `conn`.
    pub(crate) async fn counted_on(&self, conn: &mut sqlx::PgConnection) -> DeployWarning {
        let (older, nodes) = self.older_and_nodes();
        let parked = match PersistDeploymentId::new(older) {
            Ok(dep) => sutra_persistence::stores::PgWaitStateStore::count_parked_on_nodes_in(
                conn, &dep, nodes,
            )
            .await
            .ok(),
            Err(_) => None,
        };
        self.warning(parked)
    }

    /// The warning, counted in a transaction of its own on `pool`, or uncounted without one.
    pub(crate) async fn counted(&self, pool: Option<&PgPool>) -> DeployWarning {
        let Some(pool) = pool else {
            return self.warning(None);
        };
        match pool.begin().await {
            Ok(mut tx) => {
                let warning = self.counted_on(&mut tx).await;
                let _ = tx.rollback().await;
                warning
            }
            Err(_) => self.warning(None),
        }
    }
}

/// What [`DeployController::admit`] decided about a candidate it did not refuse outright.
struct Admission {
    warnings: Vec<DeployWarning>,
    superseded_slots: Vec<String>,
    retained_collisions: Vec<crate::deployment_facts::RetainedCollision>,
    /// Counted and added to the warnings once nothing refuses the candidate.
    upgrade: Vec<UpgradeFinding>,
}

/// A stored row's channels, read without planning it: only what the deploy check needs.
struct StoredChannels {
    facts: DeploymentFacts,
    definitions: Vec<ChannelDefinition>,
    retains_channels: bool,
}

impl StoredChannels {
    fn of_row(row: &sutra_persistence::stores::ServedArchiveRow) -> Option<StoredChannels> {
        let slot = &row.archive.slot;
        let loaded = match sutra_loader::read_archive(&row.archive.bytes) {
            Ok(archive) => archive.deployment,
            Err(e) => {
                warn!(slot = %slot, error = %e, "stored archive skipped by the endpoint check");
                return None;
            }
        };
        let facts = match DeploymentFacts::of_loaded(&loaded, ConnectionView::Resolved) {
            Ok(facts) => facts.in_slot(slot),
            Err(e) => {
                warn!(slot = %slot, error = %e, "stored archive skipped by the endpoint check");
                return None;
            }
        };
        let definitions = loaded
            .channels_yaml
            .as_ref()
            .and_then(|yaml| {
                sutra_channels::load_channel_definitions(
                    yaml.as_bytes(),
                    &loaded.tenant,
                    &loaded.module,
                    &loaded.version,
                    "channels.yaml",
                )
                .ok()
            })
            .unwrap_or_default();
        Some(StoredChannels {
            facts,
            definitions,
            retains_channels: row.retains_channels,
        })
    }

    fn served(&self) -> ServedChannels<'_> {
        ServedChannels {
            facts: &self.facts,
            definitions: &self.definitions,
            retains_channels: self.retains_channels,
        }
    }
}

/// The synchronous deploy path for the `db` deployment source: validate the archive bytes →
/// store the row ACTIVE (replace-in-place) → run the activation flip → refresh the
/// deploy-status + OpenAPI-spec projections. Held in the admin `AppState`; the
/// `POST/DELETE /admin/deployments` handlers call it. It drives the SAME [`activate_plans`]
/// flip the dir watcher uses, so activation is confirmed in-process before the API returns —
/// no ConfigMap-propagation window.
pub(crate) struct DeployController {
    store: sutra_persistence::stores::PgDeploymentArchiveStore,
    hooks: ActivationHooks,
    /// Running instances of each draining row, by id, as the last sweep counted them.
    draining_instances: std::sync::Mutex<BTreeMap<String, u64>>,
    /// Rows this replica's sweep retired lately, rechecked until quiet twice in a row.
    recently_retired: std::sync::Mutex<RecentlyRetired>,
    /// Held across one whole [`Self::reactivate_from_store`]: the store read, the flip and the
    /// projection refresh. Three callers re-activate on their own tasks — the sync deploy API,
    /// the `LISTEN` convergence loop (which also hears this replica's own deploys) and the
    /// quiescence sweep — and a flip is two stages, the lanes' registry swap and then the
    /// transports' route rewire. Unserialized, one caller's flip could run between the other's
    /// two stages (routes naming a version the lanes no longer hold answer
    /// `RESOLVE.CHANNEL.UNKNOWN`), and a caller that read the store before a newer deploy
    /// committed could flip AFTER that deploy and serve the older set until the next notify.
    /// Under the lock every flip reads the store afresh and runs whole, so the last one serves
    /// the latest committed set.
    flip: tokio::sync::Mutex<()>,
}

impl DeployController {
    pub(crate) fn new(
        store: sutra_persistence::stores::PgDeploymentArchiveStore,
        hooks: ActivationHooks,
    ) -> DeployController {
        DeployController {
            store,
            hooks,
            draining_instances: std::sync::Mutex::new(BTreeMap::new()),
            recently_retired: std::sync::Mutex::new(RecentlyRetired::default()),
            flip: tokio::sync::Mutex::new(()),
        }
    }

    /// The audit stores a deploy resolves destinations against.
    fn audit_stores(&self) -> AuditStores {
        self.hooks.audit_stores.clone()
    }

    /// Recheck the rows this sweep retired lately: one an instance landed on after all is opened
    /// again, and the flip that follows serves it. Returns how many opened.
    async fn recheck_retired(&self) -> Result<usize, String> {
        let recent = self
            .recently_retired
            .lock()
            .map(|r| r.ids())
            .unwrap_or_default();
        if recent.is_empty() {
            return Ok(0);
        }
        let found: Vec<(DeploymentId, bool)> = quiescence(&recent, &self.hooks.pool)
            .await
            .into_iter()
            .map(|(id, _, quiescent)| (id, quiescent))
            .collect();
        let (reopen, _) = match self.recently_retired.lock() {
            Ok(mut r) => r.recheck(&found),
            Err(_) => return Ok(0),
        };
        let mut reopened = 0usize;
        for id in reopen {
            match self.store.reopen_retired(id.value()).await {
                Ok(true) => {
                    reopened += 1;
                    warn!(
                        deployment = id.value(),
                        "a retired deployment has work on it after all (an instance started as \
                         it retired): it drains again"
                    );
                }
                Ok(false) => {}
                Err(e) => {
                    warn!(deployment = id.value(), error = %e, "reopen of a retired deployment failed")
                }
            }
        }
        if reopened > 0 {
            self.reactivate_from_store().await?;
        }
        Ok(reopened)
    }

    fn draining_counts(&self) -> BTreeMap<String, u64> {
        self.draining_instances
            .lock()
            .map(|counts| counts.clone())
            .unwrap_or_default()
    }

    /// Deploy (or hot-deploy replace-in-place) a sealed `.sutra` archive: validate the bytes
    /// fail-closed, store the row ACTIVE for its slot, re-activate the whole active set (the
    /// flip), and refresh the projections. Returns id/slot/revision once ACTIVE.
    pub(crate) async fn deploy(&self, bytes: Vec<u8>) -> Result<DeployOutcome, String> {
        let (deployment_id, slot, revision, warnings, diagnostics) =
            self.admit_and_store(bytes).await?;
        self.reactivate_from_store()
            .await
            .map_err(|e| flip_failed_after_store(&slot, &e))?;
        info!(deployment = %deployment_id, slot = %slot, revision, "deployment ACTIVE via the sync deploy API");
        Ok(DeployOutcome {
            deployment_id,
            slot,
            revision,
            warnings,
            diagnostics,
        })
    }

    /// The durable half of a deploy: verify and plan the candidate, judge it against the store's
    /// other active rows, and only then store it ACTIVE. A refusal has changed nothing.
    ///
    /// The judgement and the write hold a database-wide advisory lock, so two replicas taking
    /// colliding deploys at once cannot each pass the check against a store without the other. All
    /// of it runs on the lock's own connection: a waiter holds one connection and needs no other, so
    /// waiters can never exhaust the pool out from under the deploy they are waiting for.
    async fn admit_and_store(
        &self,
        bytes: Vec<u8>,
    ) -> Result<
        (
            String,
            String,
            i64,
            Vec<DeployWarning>,
            Vec<DeployDiagnostic>,
        ),
        String,
    > {
        let stores = self.audit_stores();
        let (archive, plan, diagnostics) =
            judge_candidate(&bytes, &stores, &self.hooks.owned.pools)?;
        let dep = &archive.deployment;
        let deployment_id = dep.id.value().to_string();
        let (tenant, module, version) =
            (dep.tenant.clone(), dep.module.clone(), dep.version.clone());
        // The slot is the stable archive key — the tenant/module/version identity, which a
        // hot-deploy of new content targets in place (the ConfigMap-key / file-name analogue).
        let slot = deployment_slot(&tenant, &module, &version, &deployment_id);

        let mut tx = self.store.pool().begin().await.map_err(|e| e.to_string())?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(DEPLOY_ADMISSION_LOCK)
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        let served =
            sutra_persistence::stores::PgDeploymentArchiveStore::list_active_and_draining_in(
                &mut tx,
            )
            .await
            .map_err(|e| e.to_string())?;
        let Admission {
            mut warnings,
            superseded_slots,
            retained_collisions,
            upgrade,
        } = self.admit(&plan, &slot, served)?;
        if !retained_collisions.is_empty() {
            // Counted only on a refusal, on the lock's own connection.
            let mut described = Vec::new();
            for mut collision in retained_collisions {
                if let Ok(dep) = PersistDeploymentId::new(&collision.holder_deployment_id) {
                    collision.instances =
                        sutra_persistence::stores::PgInstanceStore::count_active_in(&mut tx, &dep)
                            .await
                            .ok()
                            .map(|n| u64::try_from(n).unwrap_or(0));
                }
                described.push(collision.describe());
            }
            return Err(described.join("; "));
        }
        for finding in &upgrade {
            let warning = finding.counted_on(&mut tx).await;
            warn!(code = %warning.code, slot = %slot, "{}", warning.message);
            warnings.push(warning);
        }
        let new = sutra_persistence::stores::NewArchive {
            deployment_id: deployment_id.clone(),
            slot: slot.clone(),
            tenant,
            module,
            version,
            // The content-hash deploymentId doubles as the integrity marker for v1 (a full-bytes
            // digest is a tracked refinement).
            checksum: deployment_id.clone(),
            bytes,
        };
        let revision =
            sutra_persistence::stores::PgDeploymentArchiveStore::upsert_active_superseding_in(
                &mut tx,
                &new,
                &superseded_slots,
            )
            .await
            .map_err(|e| e.to_string())?;
        // With the row: a peer replica that activates it from the store finds its owner recorded.
        sutra_persistence::stores::PgDeploymentOwnerStore::upsert_many_in(
            &mut tx,
            &deployment_owner_rows([&plan]),
        )
        .await
        .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        for diagnostic in &diagnostics {
            diagnostic.log(&deployment_id);
        }
        Ok((deployment_id, slot, revision, warnings, diagnostics))
    }

    /// Judge a planned candidate against the store's other rows: refuse an endpoint collision, and
    /// refuse a set some transport could not rewire to. An endpoint a draining version of another
    /// owner keeps comes back in [`Admission::retained_collisions`], for the caller to count that
    /// version's instances on its own connection before refusing. Returns the warnings and the
    /// slots of the same tenant and module this candidate supersedes.
    fn admit(
        &self,
        plan: &DeploymentPlan,
        slot: &str,
        served: Vec<sutra_persistence::stores::ServedArchiveRow>,
    ) -> Result<Admission, String> {
        let mut active: Vec<StoredChannels> = Vec::new();
        let mut draining: Vec<StoredChannels> = Vec::new();
        for row in served {
            let is_draining = row.status == sutra_persistence::stores::ArchiveStatus::Draining;
            if !is_draining && row.archive.slot == slot {
                continue;
            }
            let Some(stored) = StoredChannels::of_row(&row) else {
                continue;
            };
            if is_draining {
                draining.push(stored);
            } else {
                active.push(stored);
            }
        }
        let active_view: Vec<ServedChannels<'_>> =
            active.iter().map(StoredChannels::served).collect();
        let draining_view: Vec<ServedChannels<'_>> =
            draining.iter().map(StoredChannels::served).collect();
        // What draining versions keep now, as the serving set stands.
        let holds = draining_holds(&active_view, &draining_view, &BTreeMap::new());
        let others: Vec<DeploymentFacts> = active.iter().map(|s| s.facts.clone()).collect();
        let candidate = plan.facts.clone().in_slot(slot);
        let verdict = evaluate_candidate_with_holds(&candidate, &others, &holds);
        if !verdict.collisions.is_empty() {
            return Err(describe_endpoint_refusal(&verdict.collisions));
        }
        let superseded_slots: Vec<String> =
            verdict.superseded.iter().map(|s| s.slot.clone()).collect();
        if verdict.retained_collisions.is_empty() {
            // The set the flip will really serve: a superseded deployment is no part of it, beyond
            // the channels it keeps.
            let mut after_active: Vec<ServedChannels<'_>> = vec![ServedChannels::of(plan)];
            let mut after_draining: Vec<ServedChannels<'_>> = Vec::new();
            for stored in &active {
                if superseded_slots.contains(&stored.facts.slot) {
                    after_draining.push(ServedChannels {
                        retains_channels: true,
                        ..stored.served()
                    });
                } else {
                    after_active.push(stored.served());
                }
            }
            after_draining.extend(draining.iter().map(StoredChannels::served));
            let mut definitions: Vec<ChannelDefinition> = after_active
                .iter()
                .flat_map(|s| s.definitions.iter().cloned())
                .collect();
            definitions.extend(
                retained_channels(&after_active, &after_draining)
                    .into_iter()
                    .map(|kept| kept.definition),
            );
            prepare_transports(&self.hooks.transports, &definitions)?;
            for warning in &verdict.warnings {
                warn!(code = %warning.code, slot = %slot, "{}", warning.message);
            }
        }
        // What the candidate changes for the versions it supersedes and those already draining.
        let older: Vec<&DeploymentFacts> = active
            .iter()
            .filter(|s| superseded_slots.contains(&s.facts.slot))
            .chain(draining.iter())
            .map(|s| &s.facts)
            .collect();
        Ok(Admission {
            warnings: verdict.warnings,
            superseded_slots,
            retained_collisions: verdict.retained_collisions,
            upgrade: UpgradeFinding::of(&candidate, &older),
        })
    }

    /// Undeploy a slot (retire its active row) + re-activate the remaining set. `Ok(false)` when
    /// the slot had no active row.
    pub(crate) async fn undeploy(&self, slot: &str) -> Result<bool, String> {
        let retired = self
            .store
            .retire_slot(slot)
            .await
            .map_err(|e| e.to_string())?;
        if retired {
            self.reactivate_from_store()
                .await
                .map_err(|e| flip_failed_after_store(slot, &e))?;
        }
        Ok(retired)
    }

    /// Accept a deploy as a LONG-RUNNING operation: validate + store the row ACTIVE
    /// synchronously (the fast,
    /// fail-closed, DURABLE part), mark the id PENDING, then defer the potentially-long activation
    /// flip to a background task. Returns `DeployAccepted` for a `202` immediately — the caller
    /// observes completion by polling `GET /sutra/deployments/{id}` until Active, or by awaiting the
    /// completion CloudEvent. Suits large projects where the flip (registry rebuild + transport
    /// rewire) can outlast a k8s ingress `proxy-read-timeout`; the sync [`deploy`] stays the default
    /// for small/local archives.
    pub(crate) async fn deploy_async(
        self: &Arc<Self>,
        bytes: Vec<u8>,
        notify_sinks: Vec<String>,
    ) -> Result<DeployAccepted, String> {
        // Validate fail-closed and store ACTIVE — the same durable write the sync path does, so a
        // pod restart mid-flip boots the row from the store and pg LISTEN/NOTIFY converges the
        // fleet. Only the in-process flip is deferred.
        let (deployment_id, slot, revision, warnings, diagnostics) =
            self.admit_and_store(bytes).await?;
        // Publish the PENDING marker so a poller sees the accepted id before the flip lands (unless
        // a concurrent flip already made it active).
        if let Ok(mut s) = self.hooks.status.write() {
            let known = s
                .pending
                .iter()
                .chain(s.active.iter())
                .any(|(id, _)| id == &deployment_id);
            if !known {
                s.pending.push((deployment_id.clone(), slot.clone()));
            }
        }
        // Defer the (possibly long) activation flip; the caller already has its 202.
        let this = Arc::clone(self);
        let dep_id = deployment_id.clone();
        let dep_slot = slot.clone();
        tokio::spawn(async move {
            let result = this.reactivate_from_store().await;
            match &result {
                // `reactivate_from_store` carries pending→active (the flipped id drops out of
                // pending because it is now reported active), so nothing else to clear here.
                Ok(()) => info!(
                    deployment = %dep_id, slot = %dep_slot,
                    "async deployment ACTIVE (background flip complete)"
                ),
                Err(e) => {
                    this.fail_pending(&dep_id, &dep_slot, e);
                    error!(
                        deployment = %dep_id, slot = %dep_slot, error = %e,
                        "async deployment activation FAILED"
                    );
                }
            }
            // Completion notification (best-effort — never fails the deploy): emit a CloudEvent to
            // each requested sink through the durable outbox. On success the just-activated id is
            // live so the running dispatcher delivers it; a `.failed` event may be undeliverable
            // when the deployment never went live (the guaranteed failure signal is the status
            // poll, `GET /sutra/deployments/{id}`).
            this.emit_completion(&dep_id, &dep_slot, revision, &result, &notify_sinks)
                .await;
        });
        info!(
            deployment = %deployment_id, slot = %slot, revision,
            "deployment ACCEPTED (async) — stored ACTIVE, activation flip deferred"
        );
        Ok(DeployAccepted {
            deployment_id,
            slot,
            revision,
            warnings,
            diagnostics,
        })
    }

    /// Move a stuck-PENDING async deploy to the FAILED surface (fail-fast for pollers) when its
    /// background flip errored. The `failed` marker lives until the next successful flip recomputes
    /// the projection, matching the dir-watcher's fail semantics.
    fn fail_pending(&self, deployment_id: &str, slot: &str, err: &str) {
        if let Ok(mut s) = self.hooks.status.write() {
            s.pending.retain(|(id, _)| id != deployment_id);
            if !s.failed.iter().any(|(sl, _)| sl == slot) {
                s.failed.push((slot.to_string(), err.to_string()));
            }
        }
    }

    /// Emit the deploy-completion CloudEvent (`com.sutra.deployment.activated` /
    /// `com.sutra.deployment.failed`) to each requested sink by enqueuing one durable outbox row per
    /// destination — reusing the engine's existing outbound spine (outbox + dispatcher + the
    /// scheme-resolved `MessageSink`s: `http(s)://` webhooks, broker-scheme topics). Best-effort:
    /// any enqueue error is logged, never surfaced (the deploy already resolved). The row binds to
    /// the just-processed deployment id, so a `.activated` event delivers once that id is live; a
    /// `.failed` event for a deployment that never went live is not delivered by the
    /// deployment-scoped dispatcher — the guaranteed failure signal remains the status poll.
    async fn emit_completion(
        &self,
        deployment_id: &str,
        slot: &str,
        revision: i64,
        result: &Result<(), String>,
        sinks: &[String],
    ) {
        if sinks.is_empty() {
            return;
        }
        let Some(pool) = self.hooks.pool.clone() else {
            warn!(
                deployment = %deployment_id,
                "completion event requested but the engine has no db pool — skipping"
            );
            return;
        };
        let dep = match PersistDeploymentId::new(deployment_id) {
            Ok(d) => d,
            Err(e) => {
                warn!(deployment = %deployment_id, error = %e, "completion event: bad deployment id");
                return;
            }
        };
        let now = OffsetDateTime::now_utc();
        let (ce, body, outbox_key) = build_completion_event(
            deployment_id,
            slot,
            revision,
            result,
            now.format(&Rfc3339).ok(),
        );
        let cloud_event_json = sutra_channels::bridge::cloud_event_to_json(&ce);
        let store = PgOutboxStore::new(pool);
        for dest in sinks {
            let entry = OutboxEntry {
                deployment: dep.clone(),
                entry_id: Uuid::new_v4(),
                // Lifecycle event — no originating process instance.
                instance_id: Uuid::nil(),
                body: body.clone().into(),
                content_type: Some("application/json".to_string()),
                destination: dest.clone(),
                headers: BTreeMap::new(),
                // Best-effort: a failed completion notification must not raise an incident.
                required: false,
                mode: ReplyMode::CloudEventStructured,
                outbox_key: outbox_key.clone(),
                cloud_event_json: Some(cloud_event_json.clone()),
                auth_ref_json: None,
                labels: BTreeMap::new(),
                created_at: now,
                next_attempt_at: now,
                attempt_count: 0,
                last_diagnostic_json: None,
                traceparent: None,
                // Lifecycle event — no emitting BPMN node (like `instance_id`, nil above).
                node_id: None,
            };
            match store.enqueue(&entry).await {
                Ok(()) => info!(
                    deployment = %deployment_id, destination = %dest, ce_type = %ce.ce_type,
                    "enqueued deployment completion event"
                ),
                Err(e) => warn!(
                    deployment = %deployment_id, destination = %dest, error = %e,
                    "failed to enqueue deployment completion event"
                ),
            }
        }
    }

    /// Re-read the store's SERVED set, run the flip, and refresh the status + spec projections
    /// (what `/sutra/health/ready`, `/sutra/deployments`, and the CRD mirror read). Also the
    /// convergence entry point — [`spawn_deploy_listen`] calls it on a `LISTEN/NOTIFY` wakeup.
    ///
    /// The served set is ACTIVE **plus the DRAINING tail**, the same two-part shape the dir
    /// watcher flips. The tail is what keeps a hot-deploy honest: `upsert_active` demotes the
    /// slot's prior row to `draining` in the same transaction that activates the new content, so
    /// the flip that follows re-plans that demoted revision from its stored bytes and re-registers
    /// it under its own deployment id. Instances PINNED to it keep resuming (relay and timer both
    /// fail closed otherwise) until the quiescence sweep retires it. Re-planning from the TABLE
    /// rather than from a resident plan is deliberate — it is what lets a fresh pod, or a peer
    /// replica that never saw the deploy, serve the pinned definition too.
    pub(crate) async fn reactivate_from_store(&self) -> Result<(), String> {
        let _flip = self.flip.lock().await;
        let SettledStoreSet {
            active: plans,
            draining: draining_plans,
            id_slots,
            refused,
        } = settled_store_set(&self.store, &self.audit_stores(), &self.hooks.owned.pools).await?;
        let facts: Vec<DeploymentFacts> = plans
            .iter()
            .map(|p| {
                let slot = id_slots
                    .iter()
                    .find(|(id, _)| id == p.dep.value())
                    .map(|(_, slot)| slot.as_str())
                    .unwrap_or_default();
                p.facts.clone().in_slot(slot)
            })
            .collect();
        let served_ids: std::collections::HashSet<String> =
            plans.iter().map(|p| p.dep.value().to_string()).collect();
        let draining_ids: Vec<String> = draining_plans
            .iter()
            .map(|p| p.dep.value().to_string())
            .collect();
        // The background loops (outbox dispatcher, timer poller) cover both sets: a pinned
        // instance on a draining deployment still fires timers and still drains emissions.
        let live_ids: Vec<DeploymentId> = plans
            .iter()
            .chain(draining_plans.iter())
            .map(|p| p.dep.clone())
            .collect();
        // Specs cover both sets too — `GET /sutra/deployments/{id}/openapi` answers for a
        // draining id while it is still resumable (the dir source's `api_specs` does the same).
        let specs: std::collections::HashMap<String, std::sync::Arc<serde_json::Value>> = plans
            .iter()
            .chain(draining_plans.iter())
            .map(|p| (p.dep.value().to_string(), p.openapi_spec.clone()))
            .collect();
        // Node indexes cover both sets for the same reason, and one sharper one: an instance
        // migration reads its SOURCE graph from a deployment that has been flipped away from.
        let node_indexes: std::collections::HashMap<
            String,
            std::sync::Arc<crate::migrate::DeploymentNodeIndex>,
        > = plans
            .iter()
            .chain(draining_plans.iter())
            .map(|p| {
                (
                    p.dep.value().to_string(),
                    std::sync::Arc::new(p.node_index()),
                )
            })
            .collect();
        let draining_instances = self.draining_counts();
        let draining_facts: Vec<DeploymentFacts> =
            draining_plans.iter().map(|p| p.facts.clone()).collect();
        let holds = draining_holds(
            &plans.iter().map(ServedChannels::of).collect::<Vec<_>>(),
            &draining_plans
                .iter()
                .map(ServedChannels::of)
                .collect::<Vec<_>>(),
            &draining_instances,
        );
        activate_plans(plans, draining_plans, live_ids, &self.hooks).await?;
        // Status reflects only the successfully-served ids (a stored row that failed re-prepare is
        // dropped from the projection, not reported Active).
        if let Ok(mut s) = self.hooks.status.write() {
            let active: Vec<(String, String)> = id_slots
                .into_iter()
                .filter(|(id, _)| served_ids.contains(id))
                .collect();
            // Carry forward async-pending entries whose flip has not yet landed them in `active`
            // (a concurrent async deploy still mid-flight); the just-flipped id drops out here
            // because it is now reported active.
            let pending: Vec<(String, String)> = s
                .pending
                .iter()
                .filter(|(id, _)| !active.iter().any(|(a, _)| a == id))
                .cloned()
                .collect();
            *s = DeploymentStatusSnapshot {
                active,
                pending,
                draining: draining_ids,
                failed: refused,
                facts,
                holds,
                draining_instances,
                draining_facts,
            };
        }
        if let Ok(mut m) = self.hooks.specs.write() {
            *m = specs;
        }
        if let Ok(mut m) = self.hooks.node_indexes.write() {
            *m = node_indexes;
        }
        Ok(())
    }

    /// The db source's retire-when-quiescent sweep — the counterpart of the dir watcher's
    /// per-tick sweep, which the db source never had (its draining rows would otherwise be
    /// re-registered on every activation, forever).
    ///
    /// Each pass reads the served set, runs the SAME quiescence gate the watcher runs over the
    /// draining ids ([`quiescent_ids`]: zero active instances, zero pending outbox rows AND zero
    /// live external tasks), and
    /// flips each quiescent row `draining` → `retired`. Retired rows drop out of the served
    /// listing, so the re-activation that follows deregisters those definitions — and the store's
    /// notify carries the same conclusion to every peer replica. Returns how many rows retired.
    ///
    /// Fail-soft by construction: a row whose gate query errors is simply not retired this pass
    /// (the warning comes from the gate), and a retire that loses a race with a concurrent
    /// rollback re-deploy flips nothing — the guard is `status = 'draining'`.
    pub(crate) async fn sweep_quiescent_draining(&self) -> Result<usize, String> {
        self.recheck_retired().await?;
        let served = self
            .store
            .list_active_and_draining()
            .await
            .map_err(|e| e.to_string())?;
        let (_, draining) = split_served_archives(served);
        let candidates: Vec<DeploymentId> = draining
            .iter()
            .filter_map(|a| DeploymentId::of(&a.deployment_id).ok())
            .collect();
        if candidates.is_empty() {
            return Ok(0);
        }
        let found = quiescence(&candidates, &self.hooks.pool).await;
        let counts: BTreeMap<String, u64> = found
            .iter()
            .filter_map(|(id, n, _)| n.map(|n| (id.value().to_string(), n)))
            .collect();
        if let Ok(mut held) = self.draining_instances.lock() {
            *held = counts.clone();
        }
        if let Ok(mut s) = self.hooks.status.write() {
            s.draining_instances = counts;
        }
        let quiescent: Vec<DeploymentId> = found
            .into_iter()
            .filter(|(_, _, quiescent)| *quiescent)
            .map(|(id, _, _)| id)
            .collect();
        let mut retired = 0usize;
        for id in &quiescent {
            match self.store.retire_deployment(id.value()).await {
                Ok(true) => {
                    retired += 1;
                    if let Ok(mut recent) = self.recently_retired.lock() {
                        recent.push(id.clone());
                    }
                    info!(
                        deployment = id.value(),
                        "deployment retired (quiescent — zero instances, zero pending outbox)"
                    );
                }
                Ok(false) => {}
                Err(e) => {
                    warn!(deployment = id.value(), error = %e, "retire of a quiescent deployment failed")
                }
            }
        }
        if retired > 0 {
            self.reactivate_from_store().await?;
        }
        Ok(retired)
    }
}

/// The durable write landed and the flip after it did not. Not a refusal: the stored state is what a
/// restart serves, so a caller that took this for "nothing happened" would be wrong.
fn flip_failed_after_store(slot: &str, error: &str) -> String {
    format!(
        "[{}] slot {slot} is stored, but this replica could not flip to it and still serves its \
         previous state; a restart serves what is stored: {error}",
        sutra_channels::codes::DEPLOY_ACTIVATE_FLIP_FAILED
    )
}

/// Split a served listing into `(active, draining)`, preserving the store's order (per slot,
/// newest revision first) so the draining tail reaches the relay's scope walk most-recent-first.
fn split_served_archives(
    served: Vec<sutra_persistence::stores::ServedArchiveRow>,
) -> (Vec<ActiveArchive>, Vec<ActiveArchive>) {
    let (mut active, mut draining) = (Vec::new(), Vec::new());
    for row in served {
        match row.status {
            sutra_persistence::stores::ArchiveStatus::Draining => draining.push(row.archive),
            // `validated` / `retired` never reach here (the listing excludes them); anything
            // else is treated as live, which is the conservative reading for a serving row.
            _ => active.push(row.archive),
        }
    }
    (active, draining)
}

/// Spawn the db source's quiescence sweep: a boring interval poll that retires DRAINING
/// deployments once nothing is pinned to them any more. The dir source runs the same sweep
/// inside its watch loop; the db source has no watcher, so it gets its own task, riding the
/// SAME `sutra.deployments.poll-interval` cadence (floored at one second — the sweep touches
/// the db, and a quiescence decision is never urgent). Runs until aborted (engine shutdown).
pub(crate) fn spawn_deploy_quiescence_sweep(
    controller: Arc<DeployController>,
    poll_interval: std::time::Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(poll_interval.max(std::time::Duration::from_secs(1)));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // First tick fires immediately — skip it; boot just activated the served set.
        interval.tick().await;
        loop {
            interval.tick().await;
            if let Err(e) = controller.sweep_quiescent_draining().await {
                // Never fatal: the tail stays registered and the next tick retries.
                error!(error = %e, "draining-quiescence sweep failed — retrying next tick");
            }
        }
    })
}

/// Multi-replica convergence (pg): `LISTEN` on the `sutra_deployments` channel and re-activate the
/// store's active set whenever ANY replica commits a deploy/undeploy (the deploying replica
/// already flipped in-process; this converges the rest of the fleet). The deploying replica
/// also receives its own notification — the re-activate is idempotent. Best-effort: a
/// listener/connection error reconnects after a short backoff. (Non-pg dialects use a poll
/// fallback — a tracked follow-up.)
pub(crate) async fn spawn_deploy_listen(pool: PgPool, controller: Arc<DeployController>) {
    loop {
        match sqlx::postgres::PgListener::connect_with(&pool).await {
            Ok(mut listener) => {
                if let Err(e) = listener.listen("sutra_deployments").await {
                    error!(error = %e, "deploy convergence: LISTEN failed — retrying");
                } else {
                    info!("deploy convergence: LISTEN sutra_deployments (db source)");
                    loop {
                        match listener.recv().await {
                            Ok(notif) => {
                                let slot = notif.payload().to_string();
                                match controller.reactivate_from_store().await {
                                    Ok(()) => info!(
                                        slot = %slot,
                                        "deploy convergence: re-activated on notify"
                                    ),
                                    Err(e) => error!(
                                        slot = %slot, error = %e,
                                        "deploy convergence: re-activation failed"
                                    ),
                                }
                            }
                            Err(e) => {
                                error!(error = %e, "deploy convergence: listener error — reconnecting");
                                break;
                            }
                        }
                    }
                }
            }
            Err(e) => error!(error = %e, "deploy convergence: connect failed — retrying"),
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

/// Deployments retired lately, each with how many sweeps in a row have found it still quiescent.
/// A draining version's channels take starts, so an instance can land between the count that let
/// it retire and the retirement: a later sweep that finds work there opens it again.
#[derive(Default)]
pub(crate) struct RecentlyRetired {
    entries: Vec<(DeploymentId, u8)>,
}

/// How many sweeps in a row must find a retired deployment quiescent before it is let go.
const RETIRED_RECHECKS: u8 = 2;

impl RecentlyRetired {
    fn push(&mut self, id: DeploymentId) {
        if !self.entries.iter().any(|(known, _)| *known == id) {
            self.entries.push((id, 0));
        }
    }

    fn ids(&self) -> Vec<DeploymentId> {
        self.entries.iter().map(|(id, _)| id.clone()).collect()
    }

    /// Apply one sweep's findings: `(id, quiescent)`. Returns `(to_reopen, let_go)`. An id this
    /// sweep could not judge stays as it was.
    fn recheck(
        &mut self,
        found: &[(DeploymentId, bool)],
    ) -> (Vec<DeploymentId>, Vec<DeploymentId>) {
        let (mut reopen, mut let_go) = (Vec::new(), Vec::new());
        self.entries
            .retain_mut(|(id, quiet)| match found.iter().find(|(f, _)| f == id) {
                Some((_, false)) => {
                    reopen.push(id.clone());
                    false
                }
                Some((_, true)) => {
                    *quiet += 1;
                    if *quiet >= RETIRED_RECHECKS {
                        let_go.push(id.clone());
                        false
                    } else {
                        true
                    }
                }
                None => true,
            });
        (reopen, let_go)
    }
}

/// The DRAINING ids that are now quiescent: zero active instances AND zero pending
/// outbox rows. Persistence-less engines have nothing pinned — everything drains
/// immediately.
#[cfg(test)]
pub(crate) async fn quiescent_ids(
    draining: &[DeploymentId],
    pool: &Option<PgPool>,
) -> Vec<DeploymentId> {
    quiescence(draining, pool)
        .await
        .into_iter()
        .filter(|(_, _, quiescent)| *quiescent)
        .map(|(id, _, _)| id)
        .collect()
}

/// Each DRAINING id with its running instances, where they could be counted, and whether it is
/// quiescent: zero active instances, zero pending outbox rows and zero live external tasks. Without
/// a database nothing is pinned: everything is quiescent at once, with no instances.
pub(crate) async fn quiescence(
    draining: &[DeploymentId],
    pool: &Option<PgPool>,
) -> Vec<(DeploymentId, Option<u64>, bool)> {
    let Some(pool) = pool else {
        return draining
            .iter()
            .map(|id| (id.clone(), Some(0), true))
            .collect();
    };
    let mut out = Vec::new();
    for id in draining {
        let Ok(dep) = sutra_persistence::DeploymentId::new(id.value()) else {
            out.push((id.clone(), None, true));
            continue;
        };
        let instances = sutra_persistence::stores::InstanceStore::count_active(
            &sutra_persistence::stores::PgInstanceStore::new(pool.clone()),
            &dep,
        )
        .await;
        // All legs of the gate go through the deployment-SCOPED store path: the count runs
        // inside a transaction with the `sutra.deployment_id` GUC set. A raw-pool count leaves
        // the GUC unset, and under an enforcing RLS posture the policy then evaluates
        // `deployment_id = NULL` → 0 rows → the deployment retires with replies still pending.
        let outbox = PgOutboxStore::new(pool.clone())
            .count_pending_for_deployment(&dep)
            .await;
        // Third leg: a parked external task is undelivered work exactly like a pending outbox
        // row — a worker still owes this deployment a result, and its completion re-enters
        // through a channel the retirement would tear down. `failed` (terminal) rows do not
        // pin, mirroring the outbox's poisoned posture.
        let external = sutra_persistence::stores::ExternalTaskStore::count_pending_for_deployment(
            &sutra_persistence::stores::PgExternalTaskStore::new(pool.clone()),
            &dep,
        )
        .await;
        let counted = instances.as_ref().ok().map(|n| (*n).max(0) as u64);
        match (instances, outbox, external) {
            (Ok(0), Ok(0), Ok(0)) => out.push((id.clone(), counted, true)),
            (Ok(_), Ok(_), Ok(_)) => out.push((id.clone(), counted, false)),
            (i, o, x) => {
                if let Err(e) = i {
                    warn!(deployment = id.value(), error = %e, "quiescence instance check failed");
                }
                if let Err(e) = o {
                    warn!(deployment = id.value(), error = %e, "quiescence outbox check failed");
                }
                if let Err(e) = x {
                    warn!(deployment = id.value(), error = %e, "quiescence external-task check failed");
                }
                out.push((id.clone(), counted, false));
            }
        }
    }
    out
}

/// Spawn the deployments-dir watcher: a boring interval poll. Each tick: rescan; on a
/// desired-set change, run the two-phase flip; then retire any quiescent DRAINING
/// deployments (their registrations drop on the next rebuild). The task runs until
/// aborted (engine shutdown).
pub(crate) fn spawn_deployments_watch(
    mut directory: DeploymentDirectory,
    hooks: ActivationHooks,
    poll_interval: std::time::Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(poll_interval.max(std::time::Duration::from_millis(100)));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // First tick fires immediately — skip it; boot already activated the initial set.
        interval.tick().await;
        // Publish the boot-activated state now so /sutra/deployments is populated
        // before the first poll tick.
        if let Ok(mut s) = hooks.status.write() {
            *s = directory.status_snapshot();
        }
        if let Ok(mut m) = hooks.specs.write() {
            *m = directory.api_specs();
        }
        if let Ok(mut m) = hooks.node_indexes.write() {
            *m = directory.node_indexes();
        }
        // A failed apply (e.g. an auth reference that does not resolve) retries every tick until
        // a source change resolves it — the directory state is ahead of the engine then, and
        // the status reports what the engine really serves, not what the directory wants.
        let mut pending_apply = false;
        let mut apply_error: Option<String> = None;
        let mut last_applied = directory.status_snapshot();
        let mut last_retaining = directory.retaining_ids();
        let mut last_active: Vec<DeploymentId> = directory.active.clone();
        loop {
            interval.tick().await;
            // Scan on a blocking thread (fs walk + archive verification + BPMN parse).
            let (dir, changed) = match tokio::task::spawn_blocking(move || {
                let changed = directory.scan();
                (directory, changed)
            })
            .await
            {
                Ok(result) => result,
                Err(e) => {
                    error!(error = %e, "deployments watch scan task failed — watcher stopped");
                    return;
                }
            };
            directory = dir;

            let mut needs_apply = changed;
            if changed {
                let newly = directory.activate_desired();
                for id in &newly {
                    info!(
                        deployment = id.value(),
                        "deployment DRAINING (flipped away)"
                    );
                }
            }

            // Retirement sweep: quiescent DRAINING deployments deregister. The counts it reads are
            // what a refusal naming a draining version and the status endpoint say.
            let recent = directory.recently_retired.ids();
            if !recent.is_empty() {
                let rechecked: Vec<(DeploymentId, bool)> = quiescence(&recent, &hooks.pool)
                    .await
                    .into_iter()
                    .map(|(id, _, quiescent)| (id, quiescent))
                    .collect();
                if directory.recheck_retired(&rechecked) {
                    needs_apply = true;
                    directory.unsettled = true;
                }
            }
            if !directory.draining.is_empty() {
                let found = quiescence(&directory.draining, &hooks.pool).await;
                directory.draining_instances = found
                    .iter()
                    .filter_map(|(id, n, _)| n.map(|n| (id.value().to_string(), n)))
                    .collect();
                let retired: Vec<DeploymentId> = found
                    .into_iter()
                    .filter(|(_, _, quiescent)| *quiescent)
                    .map(|(id, _, _)| id)
                    .collect();
                if directory.retire(&retired) {
                    needs_apply = true;
                    // What they held is free now: judge again, so the record lets it go.
                    directory.unsettled = true;
                }
            } else {
                directory.draining_instances.clear();
            }

            // What draining versions keep can change while the active set does not.
            let retaining = directory.retaining_ids();
            if retaining != last_retaining {
                needs_apply = true;
            }
            if needs_apply || pending_apply {
                match apply_activation(&directory, &hooks).await {
                    Ok(()) => {
                        pending_apply = false;
                        apply_error = None;
                        last_applied = directory.status_snapshot();
                        last_retaining = retaining;
                        // A folder has no caller to answer: what an upgrade changes for the
                        // versions draining under it is logged, with their parked instances.
                        let draining = directory.draining_plans();
                        let older: Vec<&DeploymentFacts> =
                            draining.iter().map(|p| &p.facts).collect();
                        for plan in directory.active_plans() {
                            if last_active.contains(&plan.dep) {
                                continue;
                            }
                            for finding in UpgradeFinding::of(&plan.facts, &older) {
                                let warning = finding.counted(hooks.pool.as_ref()).await;
                                warn!(
                                    code = %warning.code,
                                    deployment = plan.dep.value(),
                                    "{}",
                                    warning.message
                                );
                            }
                        }
                        last_active = directory.active.clone();
                    }
                    Err(e) => {
                        // The flip aborted — old state stays live; next tick retries.
                        pending_apply = true;
                        error!(
                            error = %e,
                            "deployment activation failed — previous state stays live"
                        );
                        apply_error = Some(e);
                    }
                }
            }

            // Republish the state-machine snapshot every tick so /sutra/deployments
            // reflects the current active/draining/failed set — cheap (a small struct clone).
            if let Ok(mut s) = hooks.status.write() {
                let mut snapshot = directory.status_snapshot();
                if let Some(error) = &apply_error {
                    snapshot.report_unapplied(&last_applied, error);
                }
                *s = snapshot;
            }
            // Republish the per-deployment OpenAPI specs + node indexes in lockstep with status.
            if let Ok(mut m) = hooks.specs.write() {
                *m = directory.api_specs();
            }
            if let Ok(mut m) = hooks.node_indexes.write() {
                *m = directory.node_indexes();
            }
        }
    })
}

/// Build the deploy-completion CloudEvent + its `data` payload + the idempotency `outbox_key`,
/// separated from the outbox enqueue so the event contract is unit-testable without a db pool.
/// Success → `com.sutra.deployment.activated`; failure → `com.sutra.deployment.failed` (with the
/// error carried in `data.error`). The CE `id` and `outbox_key` are stable per (deployment,
/// outcome) so the same logical event is deduped across sinks and redelivery.
fn build_completion_event(
    deployment_id: &str,
    slot: &str,
    revision: i64,
    result: &Result<(), String>,
    time_str: Option<String>,
) -> (CloudEventLite, Vec<u8>, String) {
    let (ce_type, status_str, error) = match result {
        Ok(()) => ("com.sutra.deployment.activated", "activated", None),
        Err(e) => ("com.sutra.deployment.failed", "failed", Some(e.as_str())),
    };
    let mut data = serde_json::json!({
        "deploymentId": deployment_id,
        "slot": slot,
        "revision": revision,
        "status": status_str,
    });
    if let Some(err) = error {
        data["error"] = serde_json::json!(err);
    }
    let body = serde_json::to_vec(&data).unwrap_or_default();
    let ce = CloudEventLite {
        id: format!("{deployment_id}:{status_str}:{revision}"),
        source: "urn:sutra:deployment-controller".to_string(),
        spec_version: "1.0".to_string(),
        ce_type: ce_type.to_string(),
        subject: Some(deployment_id.to_string()),
        time: time_str,
        data_content_type: Some("application/json".to_string()),
    };
    let outbox_key = format!("dep-complete:{deployment_id}:{status_str}");
    (ce, body, outbox_key)
}

#[cfg(test)]
mod completion_event_tests {
    use super::build_completion_event;

    #[test]
    fn activated_event_carries_type_subject_and_data() {
        let (ce, body, key) = build_completion_event(
            "dep-0123456789abcdef01234567",
            "acme--pay--1.0.0",
            3,
            &Ok(()),
            Some("2026-07-24T00:00:00Z".to_string()),
        );
        assert_eq!(ce.ce_type, "com.sutra.deployment.activated");
        assert_eq!(ce.subject.as_deref(), Some("dep-0123456789abcdef01234567"));
        assert_eq!(ce.spec_version, "1.0");
        assert_eq!(ce.data_content_type.as_deref(), Some("application/json"));
        assert_eq!(key, "dep-complete:dep-0123456789abcdef01234567:activated");
        let data: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(data["status"], "activated");
        assert_eq!(data["slot"], "acme--pay--1.0.0");
        assert_eq!(data["revision"], 3);
        assert!(data.get("error").is_none(), "no error on success");
    }

    #[test]
    fn failed_event_carries_failed_type_and_error() {
        let (ce, body, key) = build_completion_event(
            "dep-0123456789abcdef01234567",
            "acme--pay--1.0.0",
            4,
            &Err("registry rebuild failed".to_string()),
            None,
        );
        assert_eq!(ce.ce_type, "com.sutra.deployment.failed");
        assert_eq!(key, "dep-complete:dep-0123456789abcdef01234567:failed");
        assert!(ce.time.is_none());
        let data: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(data["status"], "failed");
        assert_eq!(data["error"], "registry rebuild failed");
    }
}

#[cfg(test)]
mod status_snapshot_tests {
    use super::DeploymentStatusSnapshot;

    fn snapshot() -> DeploymentStatusSnapshot {
        DeploymentStatusSnapshot {
            active: vec![("id-active".into(), "t--m--v".into())],
            pending: vec![("id-pending".into(), "t--m--v2".into())],
            draining: vec!["id-draining".into()],
            failed: vec![("t--m--v3".into(), "boom".into())],
            facts: Vec::new(),
            holds: Vec::new(),
            draining_instances: [("id-draining".to_string(), 3)].into_iter().collect(),
            draining_facts: Vec::new(),
        }
    }

    #[test]
    fn a_failed_flip_reports_the_unapplied_deployment_failed_not_active() {
        let mut snap = snapshot();
        let last_applied = DeploymentStatusSnapshot {
            active: vec![("id-served".into(), "t--m--v".into())],
            ..Default::default()
        };
        snap.report_unapplied(&last_applied, "[CODE] no");
        assert_eq!(snap.active, last_applied.active);
        assert!(snap
            .failed
            .contains(&("t--m--v".to_string(), "[CODE] no".to_string())));
        assert!(snap.lookup("id-active").is_none());
        assert_eq!(snap.lookup("id-served").unwrap()["phase"], "Active");
    }

    #[test]
    fn to_json_reports_pending_array() {
        let json = snapshot().to_json();
        let pending = json["pending"].as_array().expect("pending array present");
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0]["deploymentId"], "id-pending");
        assert_eq!(pending[0]["slot"], "t--m--v2");
        assert_eq!(pending[0]["phase"], "Pending");
        assert_eq!(pending[0]["ready"], false);
        // The other buckets are unaffected.
        assert_eq!(json["active"].as_array().unwrap().len(), 1);
        assert_eq!(json["failed"].as_array().unwrap().len(), 1);
        // A draining version shows its running instances.
        assert_eq!(json["drainingInstances"]["id-draining"], 3);
        assert_eq!(snapshot().lookup("id-draining").unwrap()["instances"], 3);
    }

    #[test]
    fn lookup_reports_pending_between_active_and_draining() {
        let snap = snapshot();
        // A pending id resolves to phase Pending, not-ready, with its slot.
        let p = snap.lookup("id-pending").expect("pending id found");
        assert_eq!(p["phase"], "Pending");
        assert_eq!(p["ready"], false);
        assert_eq!(p["slot"], "t--m--v2");
        // Active still wins and reports ready; draining still reports Draining.
        assert_eq!(snap.lookup("id-active").unwrap()["phase"], "Active");
        assert_eq!(snap.lookup("id-active").unwrap()["ready"], true);
        assert_eq!(snap.lookup("id-draining").unwrap()["phase"], "Draining");
        // An unknown id is still None (caller keeps polling).
        assert!(snap.lookup("id-nope").is_none());
    }
}

#[cfg(test)]
mod retained_tests {
    use super::*;
    use sutra_channels::EndpointClaim;

    /// One version of `owner`: inbound http channels `(name, identity)`.
    struct Version {
        facts: DeploymentFacts,
        definitions: Vec<ChannelDefinition>,
    }

    fn version(owner: &str, id: &str, version: &str, channels: &[(&str, &str)]) -> Version {
        let (tenant, module) = owner.split_once('/').unwrap();
        let head = if channels.is_empty() {
            "channels: []\n"
        } else {
            "channels:\n"
        };
        let yaml: String = std::iter::once(head.to_string())
            .chain(channels.iter().map(|(name, path)| {
                format!("  - name: {name}\n    transport: http\n    bind: \"{path}\"\n    codec: json\n")
            }))
            .collect();
        let definitions = sutra_channels::load_channel_definitions(
            yaml.as_bytes(),
            tenant,
            module,
            version,
            "channels.yaml",
        )
        .unwrap();
        let label = format!("{tenant}--{module}--{version}");
        let endpoints = channels
            .iter()
            .map(|(name, path)| DeclaredEndpoint {
                deployment_id: id.to_string(),
                deployment_label: label.clone(),
                owner: owner.to_string(),
                channel: name.to_string(),
                transport: "http".to_string(),
                claim: EndpointClaim::exclusive(*path),
            })
            .collect();
        Version {
            facts: DeploymentFacts {
                deployment_id: id.to_string(),
                label,
                owner: owner.to_string(),
                version: version.to_string(),
                slot: format!("slot-{id}"),
                endpoints,
                ..DeploymentFacts::default()
            },
            definitions,
        }
    }

    fn served(v: &Version, retains: bool) -> ServedChannels<'_> {
        ServedChannels {
            facts: &v.facts,
            definitions: &v.definitions,
            retains_channels: retains,
        }
    }

    fn kept(
        active: &[ServedChannels<'_>],
        draining: &[ServedChannels<'_>],
    ) -> Vec<(String, String)> {
        retained_channels(active, draining)
            .into_iter()
            .map(|k| (k.deployment, k.definition.binding.channel_name))
            .collect()
    }

    #[test]
    fn retained_definitions_keep_only_what_no_newer_version_declares() {
        let v1 = version(
            "t/m",
            "v1",
            "1.0.0",
            &[("a", "POST /a"), ("only", "POST /only")],
        );
        let v2 = version("t/m", "v2", "2.0.0", &[("a", "POST /a2")]);
        assert_eq!(
            kept(&[served(&v2, false)], &[served(&v1, true)]),
            vec![("v1".to_string(), "only".to_string())],
            "'a' is taken by name, though v2 moved it"
        );
    }

    #[test]
    fn retained_definitions_drop_an_identity_taken_under_another_name() {
        let v1 = version(
            "t/m",
            "v1",
            "1.0.0",
            &[("old", "POST /x"), ("only", "POST /only")],
        );
        let v2 = version("t/m", "v2", "2.0.0", &[("renamed", "POST /x")]);
        assert_eq!(
            kept(&[served(&v2, false)], &[served(&v1, true)]),
            vec![("v1".to_string(), "only".to_string())]
        );
    }

    #[test]
    fn retained_definitions_drop_a_topic_the_successor_subscribes() {
        let mut v1 = version("t/m", "v1", "1.0.0", &[("events", "topic-x")]);
        let mut v2 = version("t/m", "v2", "2.0.0", &[("events-2", "topic-x")]);
        for v in [&mut v1, &mut v2] {
            for e in &mut v.facts.endpoints {
                e.claim = EndpointClaim::broadcast(e.claim.identity.clone());
            }
        }
        assert!(kept(&[served(&v2, false)], &[served(&v1, true)]).is_empty());
        // Another owner on the same topic does not take it.
        let mut other = version("t/other", "o1", "1.0.0", &[("events", "topic-x")]);
        other.facts.endpoints[0].claim = EndpointClaim::broadcast("topic-x");
        let v2_elsewhere = version("t/m", "v2", "2.0.0", &[("x", "POST /x")]);
        assert_eq!(
            kept(
                &[served(&v2_elsewhere, false), served(&other, false)],
                &[served(&v1, true)]
            ),
            vec![("v1".to_string(), "events".to_string())]
        );
    }

    #[test]
    fn retained_definitions_give_a_channel_two_draining_versions_have_to_the_newest() {
        let v1 = version("t/m", "v1", "1.9.0", &[("only", "POST /only")]);
        let v15 = version("t/m", "v15", "1.10.0", &[("only", "POST /only")]);
        let v2 = version("t/m", "v2", "2.0.0", &[("a", "POST /a")]);
        for draining in [
            [served(&v1, true), served(&v15, true)],
            [served(&v15, true), served(&v1, true)],
        ] {
            assert_eq!(
                kept(&[served(&v2, false)], &draining),
                vec![("v15".to_string(), "only".to_string())]
            );
        }
    }

    #[test]
    fn retained_definitions_hold_with_no_active_successor() {
        // Undeploying the successor does not stop what the older version keeps: it serves until it
        // retires.
        let v1 = version("t/m", "v1", "1.0.0", &[("only", "POST /only")]);
        assert_eq!(
            kept(&[], &[served(&v1, true)]),
            vec![("v1".to_string(), "only".to_string())]
        );
    }

    #[test]
    fn retained_definitions_need_the_flag() {
        let v1 = version("t/m", "v1", "1.0.0", &[("only", "POST /only")]);
        let v2 = version("t/m", "v2", "2.0.0", &[("a", "POST /a")]);
        assert!(kept(&[served(&v2, false)], &[served(&v1, false)]).is_empty());
    }

    #[test]
    fn retained_definitions_leave_out_outbound_channels() {
        let mut v1 = version("t/m", "v1", "1.0.0", &[]);
        v1.definitions = sutra_channels::load_channel_definitions(
            b"channels:\n  - name: out\n    direction: outbound\n    transport: http\n    bind: \"http://127.0.0.1:9/x\"\n",
            "t",
            "m",
            "1.0.0",
            "channels.yaml",
        )
        .unwrap();
        assert!(kept(&[], &[served(&v1, true)]).is_empty());
    }

    #[test]
    fn draining_holds_name_what_another_owner_would_be_refused() {
        let v1 = version(
            "t/m",
            "v1",
            "1.0.0",
            &[("a", "POST /a"), ("only", "POST /only")],
        );
        let v2 = version("t/m", "v2", "2.0.0", &[("a", "POST /a")]);
        // Another owner on the endpoint does not shrink the hold: the hold is what it is refused.
        let other = version("t/x", "x1", "1.0.0", &[("grab", "POST /only")]);
        let counts: BTreeMap<String, u64> = [("v1".to_string(), 4)].into_iter().collect();
        let holds = draining_holds(
            &[served(&v2, false), served(&other, false)],
            &[served(&v1, true)],
            &counts,
        );
        assert_eq!(holds.len(), 1);
        assert_eq!(holds[0].facts.deployment_id, "v1");
        assert_eq!(holds[0].instances, Some(4));
        let ids: Vec<&str> = holds[0]
            .facts
            .endpoints
            .iter()
            .map(|e| e.claim.identity.as_str())
            .collect();
        assert_eq!(ids, vec!["POST /only"]);
    }

    #[test]
    fn a_retired_deployment_is_let_go_after_two_quiet_sweeps_or_reopened() {
        let quiet = DeploymentId::of("dep-0000000000000000000000a1").unwrap();
        let busy = DeploymentId::of("dep-0000000000000000000000b2").unwrap();
        let mut recent = RecentlyRetired::default();
        recent.push(quiet.clone());
        recent.push(busy.clone());
        recent.push(busy.clone());
        assert_eq!(recent.ids().len(), 2, "one entry per id");
        let (reopen, let_go) = recent.recheck(&[(quiet.clone(), true), (busy.clone(), false)]);
        assert_eq!(reopen, vec![busy.clone()]);
        assert!(let_go.is_empty());
        // Not judged this sweep: it stays as it was.
        let (reopen, let_go) = recent.recheck(&[]);
        assert!(reopen.is_empty() && let_go.is_empty());
        let (reopen, let_go) = recent.recheck(&[(quiet.clone(), true)]);
        assert!(reopen.is_empty());
        assert_eq!(let_go, vec![quiet]);
        assert!(recent.ids().is_empty());
    }
}

#[cfg(test)]
mod audit_destination_tests {
    use super::*;

    const BPMN: &str = r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:q="urn:sutra:q:1.0">
          <bpmn:process id="audited">
            <bpmn:extensionElements><q:audit/></bpmn:extensionElements>
            <bpmn:startEvent id="S"/>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="E"/>
          </bpmn:process>
          <bpmn:process id="plain">
            <bpmn:startEvent id="S2"/>
            <bpmn:endEvent id="E2"/>
            <bpmn:sequenceFlow id="f2" sourceRef="S2" targetRef="E2"/>
          </bpmn:process>
        </bpmn:definitions>"#;

    fn loaded() -> ProcessModule {
        sutra_bpmn::BpmnModelLoader::new()
            .load(BPMN.as_bytes())
            .expect("loads")
    }

    fn stores(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    fn manifest(default: Option<&str>) -> sutra_bpmn::AuditDestinations {
        sutra_bpmn::AuditDestinations {
            default: default.map(str::to_string),
            per_process: BTreeMap::new(),
        }
    }

    fn sink_of(module: &ProcessModule, id: &str) -> Option<Option<String>> {
        module
            .process(id)
            .unwrap()
            .audit
            .as_ref()
            .map(|a| a.sink.clone())
    }

    fn codes(diagnostics: &[DeployDiagnostic]) -> Vec<(&str, DeploySeverity)> {
        diagnostics
            .iter()
            .map(|d| (d.code.as_str(), d.severity))
            .collect()
    }

    /// A manifest destination routes an audited process and never enables an undeclared one.
    #[test]
    fn manifest_sink_routes_without_enabling() {
        let (module, diagnostics) = resolve_audit_destinations(
            loaded(),
            &manifest(Some("jsonl")),
            None,
            &stores(&["jsonl", "sql"]),
        );
        assert_eq!(sink_of(&module, "audited"), Some(Some("jsonl".to_string())));
        assert_eq!(sink_of(&module, "plain"), None);
        assert!(!codes(&diagnostics).contains(&(DEPLOY_AUDIT_SINK_MISSING, DeploySeverity::Warn)));
    }

    /// A destination the engine has no store for warns and still deploys.
    #[test]
    fn sink_missing_warns_not_refused() {
        let (module, diagnostics) =
            resolve_audit_destinations(loaded(), &manifest(Some("otel")), None, &stores(&["sql"]));
        assert!(codes(&diagnostics).contains(&(DEPLOY_AUDIT_SINK_MISSING, DeploySeverity::Warn)));
        let missing = diagnostics
            .iter()
            .find(|d| d.code == DEPLOY_AUDIT_SINK_MISSING)
            .unwrap();
        assert!(
            missing.message.contains("audited") && missing.message.contains("otel"),
            "{}",
            missing.message
        );
        // The process keeps its declaration; the name rides its events and is counted.
        assert_eq!(sink_of(&module, "audited"), Some(Some("otel".to_string())));

        // No audit store at all: the warning says it is not recorded.
        let (_, none) = resolve_audit_destinations(loaded(), &manifest(None), None, &stores(&[]));
        let message = &none
            .iter()
            .find(|d| d.code == DEPLOY_AUDIT_SINK_MISSING)
            .unwrap()
            .message;
        assert!(
            message.contains("no audit store on this engine"),
            "{message}"
        );
    }

    /// Nothing named and exactly one store: that store, with an INFO line.
    #[test]
    fn sink_defaulted_to_only_store() {
        let (module, diagnostics) =
            resolve_audit_destinations(loaded(), &manifest(None), None, &stores(&["jsonl"]));
        assert_eq!(sink_of(&module, "audited"), Some(Some("jsonl".to_string())));
        assert!(codes(&diagnostics).contains(&(DEPLOY_AUDIT_SINK_DEFAULTED, DeploySeverity::Info)));
        assert!(!codes(&diagnostics).contains(&(DEPLOY_AUDIT_SINK_MISSING, DeploySeverity::Warn)));

        // The engine default wins over the single-store rule, and needs no INFO line.
        let (module, diagnostics) = resolve_audit_destinations(
            loaded(),
            &manifest(None),
            Some("jsonl"),
            &stores(&["jsonl"]),
        );
        assert_eq!(sink_of(&module, "audited"), Some(Some("jsonl".to_string())));
        assert!(!codes(&diagnostics).contains(&(DEPLOY_AUDIT_SINK_DEFAULTED, DeploySeverity::Info)));
    }

    /// Several stores and nothing named: no silent pick, the process is unresolved.
    #[test]
    fn several_stores_no_default_is_missing() {
        let (module, diagnostics) =
            resolve_audit_destinations(loaded(), &manifest(None), None, &stores(&["jsonl", "sql"]));
        assert_eq!(sink_of(&module, "audited"), Some(None));
        assert!(codes(&diagnostics).contains(&(DEPLOY_AUDIT_SINK_MISSING, DeploySeverity::Warn)));
        let missing = diagnostics
            .iter()
            .find(|d| d.code == DEPLOY_AUDIT_SINK_MISSING)
            .unwrap();
        assert!(missing.message.contains("<none>"), "{}", missing.message);
        assert!(
            missing.message.contains("jsonl, sql"),
            "{}",
            missing.message
        );
    }

    /// One INFO line per process that declares no `<q:audit>`.
    #[test]
    fn not_declared_info_per_process() {
        let (_, diagnostics) =
            resolve_audit_destinations(loaded(), &manifest(Some("sql")), None, &stores(&["sql"]));
        let not_declared: Vec<&DeployDiagnostic> = diagnostics
            .iter()
            .filter(|d| d.code == DEPLOY_AUDIT_NOT_DECLARED)
            .collect();
        assert_eq!(not_declared.len(), 1, "{diagnostics:?}");
        assert_eq!(not_declared[0].severity, DeploySeverity::Info);
        assert!(
            not_declared[0].message.contains("`plain`")
                && not_declared[0].message.contains("sutra lint --fix audit"),
            "{}",
            not_declared[0].message
        );
    }
}

#[cfg(test)]
mod codec_diagnostic_tests {
    //! What a deploy answers with when a package still uses a bundle's alias. The bundle kind is
    //! the one `assembly`'s codec identity tests register.
    use super::*;

    const PROCESS: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0" targetNamespace="urn:sutra:module:demo:1.0.0">
  <bpmn:process id="orders">
    <bpmn:startEvent id="S"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:serviceTask id="Parse">
      <bpmn:extensionElements><q:decode name="doc" expression="&quot;a;b&quot;" codec="urn:sutra:codec:old-orders"/></bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Parse"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Parse" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>
"#;

    #[test]
    fn a_deploy_answers_with_the_deprecated_reference() {
        let root = std::env::temp_dir().join(format!("sutra-codec-alias-{}", std::process::id()));
        let package = root.join("package");
        let out = root.join("out");
        for (file, content) in [
            (
                "package.yaml",
                "labels:\n  \"tenant\": \"t1\"\n  \"module\": \"demo\"\n  \
                 \"version\": \"1.0.0\"\nengine:\n  minContract: 1\n",
            ),
            (
                "schemas/orders/codec-manifest.yaml",
                "schemaKind: identity-probe\nurn: \"urn:acme:codec:orders\"\n\
                 aliases: [\"urn:sutra:codec:old-orders\"]\n",
            ),
            ("bpmn/orders.bpmn", PROCESS),
        ] {
            let path = package.join(file);
            std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
            std::fs::write(path, content).expect("write");
        }
        std::fs::create_dir_all(&out).expect("directory");
        let sealed = sutra_loader::assemble_dir(&package, &out, &Default::default())
            .map_err(|e| format!("{e:?}"))
            .expect("seals");
        let bytes = std::fs::read(&sealed.archives[0].file_path).expect("read");
        std::fs::remove_dir_all(&root).expect("clean up");

        let (_, _, diagnostics) =
            judge_candidate(&bytes, &AuditStores::default(), &Default::default())
                .expect("accepted");
        let found: Vec<&DeployDiagnostic> = diagnostics
            .iter()
            .filter(|d| d.code == "SUTRA.CONFIG.CODEC.DEPRECATED_REFERENCE")
            .collect();
        assert_eq!(found.len(), 1, "{diagnostics:?}");
        assert!(
            found[0].message.contains("bpmn/orders.bpmn"),
            "{}",
            found[0].message
        );
    }
}

#[cfg(test)]
mod audit_point_diagnostic_tests {
    //! What a deploy answers with when a point asks for the message text.
    use super::*;

    const PROCESS: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0" targetNamespace="urn:sutra:module:demo:1.0.0">
  <bpmn:process id="texts">
    <bpmn:extensionElements><q:audit/></bpmn:extensionElements>
    <bpmn:startEvent id="S"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:subProcess id="Inner">
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:startEvent id="IS"><bpmn:outgoing>i1</bpmn:outgoing></bpmn:startEvent>
      <bpmn:task id="Seen">
        <bpmn:extensionElements><q:audit point="seen"><q:field name="message" expression="body"/></q:audit></bpmn:extensionElements>
        <bpmn:incoming>i1</bpmn:incoming><bpmn:outgoing>i2</bpmn:outgoing>
      </bpmn:task>
      <bpmn:endEvent id="IE"><bpmn:incoming>i2</bpmn:incoming></bpmn:endEvent>
      <bpmn:sequenceFlow id="i1" sourceRef="IS" targetRef="Seen"/>
      <bpmn:sequenceFlow id="i2" sourceRef="Seen" targetRef="IE"/>
    </bpmn:subProcess>
    <bpmn:endEvent id="E"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Inner"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Inner" targetRef="E"/>
  </bpmn:process>
  <bpmn:process id="plain">
    <bpmn:extensionElements><q:audit/></bpmn:extensionElements>
    <bpmn:startEvent id="PS"><bpmn:outgoing>p1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:task id="Passed">
      <bpmn:extensionElements><q:audit point="passed"/></bpmn:extensionElements>
      <bpmn:incoming>p1</bpmn:incoming><bpmn:outgoing>p2</bpmn:outgoing>
    </bpmn:task>
    <bpmn:endEvent id="PE"><bpmn:incoming>p2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="p1" sourceRef="PS" targetRef="Passed"/>
    <bpmn:sequenceFlow id="p2" sourceRef="Passed" targetRef="PE"/>
  </bpmn:process>
</bpmn:definitions>
"#;

    #[test]
    fn a_deploy_says_that_message_text_is_not_recorded() {
        let root = std::env::temp_dir().join(format!("sutra-point-text-{}", std::process::id()));
        let package = root.join("package");
        let out = root.join("out");
        for (file, content) in [
            (
                "package.yaml",
                "labels:\n  \"tenant\": \"t1\"\n  \"module\": \"demo\"\n  \
                 \"version\": \"1.0.0\"\nengine:\n  minContract: 1\n",
            ),
            ("bpmn/texts.bpmn", PROCESS),
        ] {
            let path = package.join(file);
            std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
            std::fs::write(path, content).expect("write");
        }
        std::fs::create_dir_all(&out).expect("directory");
        let sealed = sutra_loader::assemble_dir(&package, &out, &Default::default())
            .map_err(|e| format!("{e:?}"))
            .expect("seals");
        let bytes = std::fs::read(&sealed.archives[0].file_path).expect("read");
        std::fs::remove_dir_all(&root).expect("clean up");

        let not_recorded = |audit: &crate::config::AuditConfig| {
            let (_, _, diagnostics) =
                judge_candidate(&bytes, &AuditStores::of_config(audit), &Default::default())
                    .expect("accepted");
            diagnostics
                .into_iter()
                .filter(|d| d.code == DEPLOY_AUDIT_MESSAGE_NOT_RECORDED)
                .collect::<Vec<DeployDiagnostic>>()
        };

        let mut audit = crate::config::AuditConfig::default();
        let found = not_recorded(&audit);
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!(found[0].severity, DeploySeverity::Info);
        assert!(found[0].message.contains("`texts`"), "{}", found[0].message);

        audit.message_text.keep = true;
        let kept = not_recorded(&audit);
        assert!(kept.is_empty(), "{kept:?}");
    }
}
