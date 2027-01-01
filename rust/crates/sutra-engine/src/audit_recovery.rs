//! Deciding audit attempts the engine could not mark itself.
//!
//! An attempt's records are shipped only once its step is known to have committed (a
//! `COMMITTED` marker in the spool). Two kinds of attempt lack an outcome marker:
//!
//! - at start, the attempts a previous run of this spool left unmarked (it stopped between a
//!   step's spool sync and its marker's);
//! - while running, the attempts whose `COMMIT` returned an error, which may have landed.
//!
//! Both are decided from the outcome of the step transactions themselves: every attempt is
//! `PREPARED` under its transaction id inside the transaction, before the barrier that precedes
//! `COMMIT`, and PostgreSQL reports how that transaction ended (`pg_xact_status`). The database
//! that is asked has to be the one that ran the step and still hold what it held then
//! ([`StepDatabase`]). Where it cannot say, the attempt is kept, marked with the reason, warned
//! and counted: audit is never dropped on doubt, and nothing waits for an answer that will not
//! come. Attempts are decided independently of each other. Deciding only reads the engine database
//! and writes nothing there. A pass that hands its records over is not an attempt to decide: its
//! step writes them into the engine database (`audit_hand_over`) in its own transaction, so they
//! are there exactly when it committed.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sutra_channels::audit_attempts::{PreparedStep, StepDatabaseMark, ADMIN_EVENT_BASE};
use sutra_channels::{AuditSpool, AuditSpoolSender, OpenAttempt};
use sutra_persistence::snapshot::{InstanceSnapshot, STATUS_TERMINATED};
use sutra_persistence::stores::{InstanceStore, PgInstanceStore};
use sutra_persistence::{DeploymentId, PersistenceError};
use tokio::runtime::Handle;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::step_database::StepDatabase;

/// Where the bridge sends attempts whose commit outcome is unknown.
pub(crate) type ResolverTx = tokio::sync::mpsc::UnboundedSender<Vec<OpenAttempt>>;

/// The pause between two rounds over the attempts still pending.
const RETRY: Duration = Duration::from_secs(1);

/// How long a database error nobody can read a meaning into is asked again.
const QUERY_FAILED_AFTER: Duration = Duration::from_secs(5 * 60);

/// An attempt kept on doubt is warned under this code.
const ATTEMPT_UNDECIDED: &str = "SUTRA.AUDIT.ATTEMPT_UNDECIDED";

/// The transaction id of a step that wrote nothing to the database: there is no transaction to
/// ask about, and its audit is kept.
pub(crate) const NO_TRANSACTION: &str = "none";

/// What became of a step, or of an attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepVerdict {
    Committed,
    Aborted,
    /// Ask again: the transaction is in progress, or the database does not answer.
    Pending,
    /// The database cannot say.
    Undecidable(UndecidedReason),
}

/// Why the database cannot say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UndecidedReason {
    OtherDatabase,
    OtherTimeline,
    Behind,
    NotReached,
    StatusGone,
    QueryFailed,
    NoDatabase,
}

impl UndecidedReason {
    /// The reason as records, logs and metrics spell it.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            UndecidedReason::OtherDatabase => "other-database",
            UndecidedReason::OtherTimeline => "other-timeline",
            UndecidedReason::Behind => "behind",
            UndecidedReason::NotReached => "not-reached",
            UndecidedReason::StatusGone => "status-gone",
            UndecidedReason::QueryFailed => "query-failed",
            UndecidedReason::NoDatabase => "no-database",
        }
    }
}

/// `now` is the server's mark, read once per round; `first_seen` is when the resolver took the
/// attempt, from which an unexplained error is given its time.
#[cfg(test)]
pub(crate) async fn decide_step(
    db: Option<&StepDatabase>,
    now: &StepDatabaseMark,
    step: &PreparedStep,
    first_seen: Instant,
) -> StepVerdict {
    ask(db, now, step, first_seen).await.0
}

/// [`decide_step`], and whether the database could not be reached.
async fn ask(
    db: Option<&StepDatabase>,
    now: &StepDatabaseMark,
    step: &PreparedStep,
    first_seen: Instant,
) -> (StepVerdict, bool) {
    let undecidable = |reason| (StepVerdict::Undecidable(reason), false);
    if step.xid == NO_TRANSACTION {
        return (StepVerdict::Committed, false);
    }
    let Some((db, pool)) = db.and_then(|db| db.pool().map(|pool| (db, pool))) else {
        return undecidable(UndecidedReason::NoDatabase);
    };
    // A member absent on either side is not compared.
    let differs = |then: &Option<String>, is: &Option<String>| matches!((then, is), (Some(a), Some(b)) if a != b);
    if differs(&step.mark.system, &now.system) {
        return undecidable(UndecidedReason::OtherDatabase);
    }
    if differs(&step.mark.timeline, &now.timeline) {
        return undecidable(UndecidedReason::OtherTimeline);
    }
    if db.fell_behind(step) {
        return undecidable(UndecidedReason::Behind);
    }
    let status: Result<Option<String>, sqlx::Error> =
        sqlx::query_scalar("SELECT pg_xact_status($1::xid8)::text")
            .bind(&step.xid)
            .fetch_one(pool)
            .await;
    match status {
        Ok(Some(s)) if s == "committed" => (StepVerdict::Committed, false),
        Ok(Some(s)) if s == "aborted" => (StepVerdict::Aborted, false),
        // In progress: the server has not ended the dead connection's transaction yet.
        Ok(Some(_)) => (StepVerdict::Pending, false),
        // Older than the server keeps status for.
        Ok(None) => undecidable(UndecidedReason::StatusGone),
        Err(e) => {
            let sqlstate = e
                .as_database_error()
                .and_then(|d| d.code())
                .map(|c| c.into_owned());
            warn!(error = %e, xid = %step.xid, "audit recovery: transaction status unavailable");
            let transient = PersistenceError::db("audit transaction status")(e).is_transient();
            (
                verdict_of_error(sqlstate.as_deref(), transient, first_seen),
                transient,
            )
        }
    }
}

/// The verdict of an attempt from those of its steps: any one committed decides it, else any one
/// still pending keeps it open, else any one the database cannot say keeps it, else (none, or all
/// rolled back) it is dropped.
pub(crate) fn decide_attempt(steps: &[StepVerdict]) -> StepVerdict {
    let first = |wanted: fn(&StepVerdict) -> bool| steps.iter().copied().find(wanted);
    first(|v| *v == StepVerdict::Committed)
        .or_else(|| first(|v| *v == StepVerdict::Pending))
        .or_else(|| first(|v| matches!(v, StepVerdict::Undecidable(_))))
        .unwrap_or(StepVerdict::Aborted)
}

/// What a database error means here.
fn verdict_of_error(sqlstate: Option<&str>, transient: bool, first_seen: Instant) -> StepVerdict {
    match sqlstate {
        // The server has not reached this id.
        Some("22023") => StepVerdict::Undecidable(UndecidedReason::NotReached),
        // A server that starts, stops or is in recovery answers later.
        Some("57P01" | "57P02" | "57P03" | "55000") => StepVerdict::Pending,
        _ if transient => StepVerdict::Pending,
        _ if first_seen.elapsed() >= QUERY_FAILED_AFTER => {
            StepVerdict::Undecidable(UndecidedReason::QueryFailed)
        }
        _ => StepVerdict::Pending,
    }
}

/// Read the attempts a previous run left unmarked, then start the task that decides them and
/// every attempt the bridge hands over later. Returns the bridge's handle on it, and the task,
/// which the engine's stop ends: it holds the engine database while it has anything undecided.
pub(crate) fn spawn(
    handle: &Handle,
    spool: &AuditSpool,
    database: Option<Arc<StepDatabase>>,
) -> Result<(ResolverTx, JoinHandle<()>), sutra_channels::audit_spool::SpoolError> {
    let unsettled = sutra_channels::audit_attempts::unsettled_attempts(spool)?;
    let sender = spool.sender();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Vec<OpenAttempt>>();
    if !unsettled.is_empty() {
        info!(
            attempts = unsettled.len(),
            "audit recovery: deciding the attempts the previous run left without a commit marker"
        );
        let _ = tx.send(unsettled);
    }
    let task = handle.spawn(resolve(sender, database, rx));
    Ok((tx, task))
}

/// An attempt the resolver has taken and not marked yet.
struct Pending {
    attempt: OpenAttempt,
    first_seen: Instant,
    /// An interruption record whose instance has an attempt that committed.
    superseded: bool,
}

/// What is to be written for one attempt.
enum Outcome {
    Kept,
    Dropped,
    Undecided(UndecidedReason),
}

/// The resolver: one list of attempts, taking new ones as they arrive and asking about each once
/// a round.
async fn resolve(
    spool: AuditSpoolSender,
    db: Option<Arc<StepDatabase>>,
    mut rx: UnboundedReceiver<Vec<OpenAttempt>>,
) {
    let mut list: Vec<Pending> = Vec::new();
    let mut open = true;
    let take = |list: &mut Vec<Pending>, attempts: Vec<OpenAttempt>| {
        list.extend(attempts.into_iter().map(|attempt| Pending {
            attempt,
            first_seen: Instant::now(),
            superseded: false,
        }));
    };
    loop {
        if list.is_empty() {
            match rx.recv().await {
                Some(attempts) => take(&mut list, attempts),
                None => return,
            }
        } else if open {
            tokio::select! {
                received = rx.recv() => match received {
                    Some(attempts) => take(&mut list, attempts),
                    None => open = false,
                },
                _ = tokio::time::sleep(RETRY) => {}
            }
        } else {
            tokio::time::sleep(RETRY).await;
        }
        while let Ok(attempts) = rx.try_recv() {
            take(&mut list, attempts);
        }
        round(&spool, db.as_deref(), &mut list).await;
    }
}

/// Ask about every attempt once and mark those that are decided. An interruption record is
/// judged after the other attempts of its instance: it is dropped if one of them committed.
async fn round(spool: &AuditSpoolSender, db: Option<&StepDatabase>, list: &mut Vec<Pending>) {
    let asks = |p: &Pending| p.attempt.prepared.iter().any(|s| s.xid != NO_TRANSACTION);
    let mut now = StepDatabaseMark::default();
    let mut reachable = true;
    if let Some(db) = db {
        if list.iter().any(asks) {
            match db.current_mark().await {
                Ok(mark) => now = mark,
                Err(e) => {
                    warn!(error = %e, "audit recovery: the database does not answer");
                    db.mark_failed();
                    reachable = false;
                }
            }
        }
    }
    let mut decided: Vec<Option<Outcome>> = list.iter().map(|_| None).collect();
    let mut waiting: HashSet<String> = HashSet::new();
    let mut committed: HashSet<String> = HashSet::new();
    for (index, pending) in list.iter().enumerate() {
        if pending.attempt.interruption {
            continue;
        }
        let instance = pending.attempt.instance_id.clone();
        // The first connection error ends the round: every attempt needs the same database.
        let verdict = if !reachable && asks(pending) {
            StepVerdict::Pending
        } else {
            let (verdict, lost) = attempt_verdict(db, &now, pending).await;
            reachable &= !lost;
            verdict
        };
        let outcome = match verdict {
            StepVerdict::Pending => None,
            StepVerdict::Committed => Some(Outcome::Kept),
            StepVerdict::Aborted => Some(Outcome::Dropped),
            StepVerdict::Undecidable(reason) => {
                undecided_outcome(db, &pending.attempt, reason).await
            }
        };
        match outcome {
            None => {
                waiting.insert(instance);
            }
            Some(outcome) => {
                if verdict == StepVerdict::Committed {
                    committed.insert(instance);
                }
                decided[index] = Some(outcome);
            }
        }
    }
    for (index, pending) in list.iter_mut().enumerate() {
        if !pending.attempt.interruption {
            continue;
        }
        pending.superseded |= committed.contains(&pending.attempt.instance_id);
        if waiting.contains(&pending.attempt.instance_id) {
            continue;
        }
        if pending.superseded {
            decided[index] = Some(Outcome::Dropped);
            continue;
        }
        if !reachable && asks(pending) {
            continue;
        }
        let (verdict, lost) = attempt_verdict(db, &now, pending).await;
        reachable &= !lost;
        decided[index] = match verdict {
            StepVerdict::Pending => None,
            StepVerdict::Committed => Some(Outcome::Kept),
            StepVerdict::Aborted => Some(Outcome::Dropped),
            StepVerdict::Undecidable(reason) => Some(Outcome::Undecided(reason)),
        };
    }
    let mut decided = decided.into_iter();
    list.retain(|pending| match decided.next().flatten() {
        None => true,
        Some(outcome) => {
            mark(spool, &pending.attempt, outcome);
            false
        }
    });
}

async fn attempt_verdict(
    db: Option<&StepDatabase>,
    now: &StepDatabaseMark,
    pending: &Pending,
) -> (StepVerdict, bool) {
    let mut steps = Vec::with_capacity(pending.attempt.prepared.len());
    let mut lost = false;
    for step in &pending.attempt.prepared {
        let (verdict, unreachable) = ask(db, now, step, pending.first_seen).await;
        steps.push(verdict);
        if unreachable {
            lost = true;
            break;
        }
    }
    // Never prepared (no steps): the process stopped before the step's barrier, and a commit
    // needs it.
    (decide_attempt(&steps), lost)
}

/// What to write for an attempt whose transactions the database cannot speak for; `None` to ask
/// again. A cancel leaves a state behind rather than a step that is run again, so its instance is
/// looked at first: the transaction is over, and the database that answers is the one that counts.
async fn undecided_outcome(
    db: Option<&StepDatabase>,
    attempt: &OpenAttempt,
    reason: UndecidedReason,
) -> Option<Outcome> {
    let kept = Some(Outcome::Undecided(reason));
    let looked_at = !matches!(
        reason,
        UndecidedReason::QueryFailed | UndecidedReason::NoDatabase
    );
    if attempt.attempt.base != ADMIN_EVENT_BASE || !looked_at {
        return kept;
    }
    let Some(pool) = db.and_then(StepDatabase::pool) else {
        return kept;
    };
    let (Ok(deployment), Ok(instance)) = (
        DeploymentId::new(&attempt.deployment_id),
        uuid::Uuid::parse_str(&attempt.instance_id),
    ) else {
        return kept;
    };
    let row = match PgInstanceStore::new(pool.clone())
        .load(&deployment, instance)
        .await
    {
        Ok(row) => row,
        Err(e) => {
            warn!(error = %e, instance = %instance, "audit recovery: the instance could not be read");
            return None;
        }
    };
    let Some(row) = row else {
        return kept;
    };
    match InstanceSnapshot::peek(&row.serialised) {
        Ok(keys) if keys.status == STATUS_TERMINATED => Some(Outcome::Kept),
        // The instance is there and was not cancelled.
        Ok(_) => Some(Outcome::Dropped),
        Err(e) => {
            warn!(error = %e, instance = %instance, "audit recovery: the instance could not be read");
            None
        }
    }
}

/// Append the marker that settles `attempt`.
fn mark(spool: &AuditSpoolSender, attempt: &OpenAttempt, outcome: Outcome) {
    match outcome {
        Outcome::Kept => spool.append(attempt.marker(true)),
        Outcome::Dropped => {
            info!(
                attempt = %attempt.attempt.id,
                instance = %attempt.instance_id,
                "audit attempt aborted: its step did not commit"
            );
            spool.append(attempt.marker(false));
        }
        Outcome::Undecided(reason) => {
            warn!(
                code = ATTEMPT_UNDECIDED,
                attempt = %attempt.attempt.id,
                instance = %attempt.instance_id,
                deployment = %attempt.deployment_id,
                reason = reason.as_str(),
                "audit attempt kept although the database cannot say whether its step committed"
            );
            spool.metrics().count_undecided(reason.as_str());
            spool.append(attempt.undecided_marker(reason.as_str()));
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::OnceLock;
    use std::time::{Duration, Instant};

    use sqlx::postgres::PgPoolOptions;
    use sqlx::PgPool;
    use sutra_channels::audit_attempts::MARKER_COMMITTED;
    use sutra_channels::{
        spawn_audit_shipper, AuditAttempt, AuditAttemptTracker, AuditEvent, AuditSink,
        AuditSpoolConfig, BoxFuture, Diagnostic, ShipperConfig, SpoolRecord,
    };
    use testcontainers::runners::SyncRunner;
    use testcontainers::ImageExt;

    use super::*;

    const DEP: &str = "dep-000000000000000000000091";

    type Server = testcontainers::Container<testcontainers_modules::postgres::Postgres>;

    pub(crate) fn start_server() -> (Server, u16) {
        std::thread::spawn(|| {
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
    }

    pub(crate) fn server_port() -> u16 {
        static SERVER: OnceLock<(Server, u16)> = OnceLock::new();
        SERVER.get_or_init(start_server).1
    }

    pub(crate) async fn connect(port: u16, user: &str, database: &str) -> PgPool {
        PgPoolOptions::new()
            .max_connections(4)
            .connect(&format!(
                "postgres://{user}:postgres@127.0.0.1:{port}/{database}"
            ))
            .await
            .expect("pool")
    }

    /// A new database on the shared server: its superuser pool and its name.
    pub(crate) async fn fresh_database() -> (PgPool, String) {
        static SEQ: AtomicU32 = AtomicU32::new(0);
        let port = server_port();
        let admin = connect(port, "postgres", "postgres").await;
        let name = format!("recovery_{}", SEQ.fetch_add(1, Ordering::SeqCst));
        sqlx::query(&format!("CREATE DATABASE {name}"))
            .execute(&admin)
            .await
            .expect("create database");
        (connect(port, "postgres", &name).await, name)
    }

    /// A step of which only the transaction id is known.
    fn unmarked(xid: &str) -> PreparedStep {
        PreparedStep {
            xid: xid.to_string(),
            mark: StepDatabaseMark::default(),
            since: Some(Instant::now()),
        }
    }

    fn temp_dir() -> PathBuf {
        std::env::temp_dir().join(format!("sutra-recovery-{}", uuid::Uuid::new_v4()))
    }

    fn open_spool(dir: &Path) -> AuditSpool {
        AuditSpool::open(AuditSpoolConfig {
            dir: dir.to_path_buf(),
            sync_linger: Duration::ZERO,
            sinks: ["jsonl".to_string()].into_iter().collect(),
            ..AuditSpoolConfig::default()
        })
        .expect("spool")
    }

    /// A tracker holding one attempt `id` of instance `id`.
    fn tracker_with(id: &str) -> AuditAttemptTracker {
        let tracker = AuditAttemptTracker::new();
        tracker.register(
            DEP,
            id,
            &AuditAttempt {
                id: id.to_string(),
                base: 0,
                at: "2026-12-31T10:00:00Z".to_string(),
            },
        );
        tracker
    }

    async fn transaction_id(pool: &PgPool) -> String {
        sqlx::query_scalar("SELECT pg_current_xact_id()::text")
            .fetch_one(pool)
            .await
            .expect("transaction id")
    }

    /// The attempts the spool holds a `COMMITTED` marker for.
    fn committed(spool: &AuditSpool) -> Vec<String> {
        spool
            .reader(0)
            .next_batch(10_000, spool.durable_through(), usize::MAX)
            .expect("read the spool")
            .into_iter()
            .filter(|r| r.event.event_type == MARKER_COMMITTED)
            .filter_map(|r| r.event.attempt.map(|a| a.id))
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "docker"]
    async fn an_attempt_of_a_future_transaction_is_kept_and_blocks_nobody() {
        let (pool, _) = fresh_database().await;
        let dir = temp_dir();
        let spool = open_spool(&dir);
        tracker_with("future").prepare_step(&spool.sender(), &unmarked("999999999999"));
        spool.sender().barrier().await.expect("sync");
        spool.crash();
        let spool = open_spool(&dir);
        let resolver = spawn(
            &Handle::current(),
            &spool,
            Some(StepDatabase::unobserved(pool.clone())),
        )
        .expect("resolver")
        .0;
        let tracker = tracker_with("normal");
        tracker.prepare_step(&spool.sender(), &unmarked(&transaction_id(&pool).await));
        resolver.send(tracker.take_unknown()).expect("hand over");

        let started = Instant::now();
        loop {
            let done = committed(&spool);
            if done.iter().any(|a| a == "future") && done.iter().any(|a| a == "normal") {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "within 2 s the first is kept and the second settles; committed: {done:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        drop(spool);
        let _ = std::fs::remove_dir_all(dir);
    }

    fn sqlstate(error: sqlx::Error) -> String {
        error
            .as_database_error()
            .and_then(|e| e.code())
            .map(|c| c.into_owned())
            .unwrap_or_else(|| error.to_string())
    }

    /// What the database does where the verdict on an attempt depends on it, on the server
    /// version the tests run against.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "docker"]
    async fn the_database_answers_what_recovery_assumes() {
        let (superuser, _) = fresh_database().await;
        sqlx::query("CREATE ROLE engine_role LOGIN PASSWORD 'postgres'")
            .execute(&superuser)
            .await
            .expect("role");
        let port = server_port();
        let pool = connect(port, "engine_role", "postgres").await;

        // The cluster's identity and the log position are readable by a plain role.
        let system: String =
            sqlx::query_scalar("SELECT system_identifier::text FROM pg_control_system()")
                .fetch_one(&pool)
                .await
                .expect("pg_control_system by a plain role");
        let (position, timeline): (String, String) = sqlx::query_as(
            "SELECT pg_current_wal_insert_lsn()::text, \
             substr(pg_walfile_name(pg_current_wal_insert_lsn()), 1, 8)",
        )
        .fetch_one(&pool)
        .await
        .expect("position and timeline by a plain role");
        assert!(position.contains('/'), "{position}");
        assert_eq!(timeline, "00000001");

        // A transaction id the server has not reached is an error of its own.
        let status = "SELECT pg_xact_status($1::xid8)::text";
        let future = sqlx::query_scalar::<_, Option<String>>(status)
            .bind("999999999999")
            .fetch_one(&pool)
            .await
            .expect_err("a future id");
        assert_eq!(sqlstate(future), "22023");

        // Another cluster knows nothing of this one's ids: it says so only where its own
        // counter is behind, which is why the identifier is compared first.
        let (other, other_port) = start_server();
        let other_pool = connect(other_port, "postgres", "postgres").await;
        let other_system: String =
            sqlx::query_scalar("SELECT system_identifier::text FROM pg_control_system()")
                .fetch_one(&other_pool)
                .await
                .expect("identifier of the second cluster");
        assert_ne!(system, other_system);
        for _ in 0..50 {
            transaction_id(&pool).await;
        }
        let ahead = transaction_id(&pool).await;
        let elsewhere = sqlx::query_scalar::<_, Option<String>>(status)
            .bind(&ahead)
            .fetch_one(&other_pool)
            .await
            .expect_err("an id the other cluster has not reached");
        assert_eq!(sqlstate(elsewhere), "22023");
        // A blocking container handle must be dropped off the runtime.
        other_pool.close().await;
        std::thread::spawn(move || drop(other))
            .join()
            .expect("drop");

        // A snapshot's upper bound follows the last COMPLETED transaction: while a
        // transaction is in progress and nothing later has ended, it is not above that id.
        let mut open = pool.begin().await.expect("begin");
        let open_xid: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
            .fetch_one(&mut *open)
            .await
            .expect("transaction id");
        let upper: String =
            sqlx::query_scalar("SELECT pg_snapshot_xmax(pg_current_snapshot())::text")
                .fetch_one(&pool)
                .await
                .expect("snapshot");
        open.rollback().await.expect("rollback");
        let (upper, open_xid): (u64, u64) =
            (upper.parse().expect("xmax"), open_xid.parse().expect("xid"));
        assert!(
            upper <= open_xid,
            "xmax {upper}, open transaction {open_xid}"
        );
    }

    /// The SQL audit store and the replay command name the replaceable reasons as text: each must
    /// be one this resolver writes.
    #[test]
    fn the_replaceable_reasons_are_the_resolvers() {
        let written = [
            UndecidedReason::OtherDatabase,
            UndecidedReason::OtherTimeline,
            UndecidedReason::Behind,
            UndecidedReason::NotReached,
            UndecidedReason::StatusGone,
            UndecidedReason::QueryFailed,
            UndecidedReason::NoDatabase,
        ]
        .map(UndecidedReason::as_str);
        for reason in sutra_persistence::stores::REPLACEABLE_UNDECIDED {
            assert!(written.contains(&reason), "{reason}");
        }
    }

    #[test]
    fn the_verdict_of_an_attempt() {
        use StepVerdict::{Aborted, Committed, Pending};
        let behind = StepVerdict::Undecidable(UndecidedReason::Behind);
        for (steps, verdict) in [
            (vec![], Aborted),
            (vec![Aborted, Aborted], Aborted),
            (vec![Committed], Committed),
            (vec![Aborted, Pending, behind, Committed], Committed),
            (vec![Aborted, behind, Pending], Pending),
            (vec![Aborted, behind], behind),
        ] {
            assert_eq!(decide_attempt(&steps), verdict, "{steps:?}");
        }
    }

    #[tokio::test]
    async fn without_a_database_only_a_step_that_wrote_nothing_is_decided() {
        let now = StepDatabaseMark::default();
        for (xid, verdict) in [
            (NO_TRANSACTION, StepVerdict::Committed),
            ("731", StepVerdict::Undecidable(UndecidedReason::NoDatabase)),
        ] {
            let decided = decide_step(None, &now, &step(xid, None, None), Instant::now()).await;
            assert_eq!(decided, verdict, "{xid}");
        }
    }

    #[test]
    fn the_verdict_of_a_database_error() {
        let fresh = Instant::now();
        let old = fresh
            .checked_sub(Duration::from_secs(301))
            .expect("a clock that has run");
        let failed = StepVerdict::Undecidable(UndecidedReason::QueryFailed);
        for code in ["57P01", "57P02", "57P03", "55000"] {
            assert_eq!(
                verdict_of_error(Some(code), false, old),
                StepVerdict::Pending
            );
        }
        assert_eq!(verdict_of_error(None, true, old), StepVerdict::Pending);
        assert_eq!(
            verdict_of_error(Some("22023"), false, fresh),
            StepVerdict::Undecidable(UndecidedReason::NotReached)
        );
        for code in [Some("22P02"), Some("42501"), None] {
            assert_eq!(verdict_of_error(code, false, fresh), StepVerdict::Pending);
            assert_eq!(verdict_of_error(code, false, old), failed);
        }
    }

    /// A store that keeps every event it is handed.
    #[derive(Default)]
    struct Shipped(std::sync::Mutex<Vec<AuditEvent>>);

    impl AuditSink for Shipped {
        fn name(&self) -> &str {
            "jsonl"
        }
        fn ship<'a>(
            &'a self,
            _spool_id: &'a str,
            records: &'a [SpoolRecord],
        ) -> BoxFuture<'a, Result<(), Diagnostic>> {
            self.0
                .lock()
                .unwrap()
                .extend(records.iter().map(|r| r.event.clone()));
            Box::pin(async { Ok(()) })
        }
    }

    /// Append one record of attempt `id` (base `base`) of `instance` and prepare it under
    /// `steps`; returns the tracker holding it.
    fn prepared(
        spool: &AuditSpool,
        instance: &str,
        id: &str,
        base: u32,
        event_type: &str,
        steps: &[PreparedStep],
    ) -> AuditAttemptTracker {
        let attempt = AuditAttempt {
            id: id.to_string(),
            base,
            at: "2026-12-31T10:00:00Z".to_string(),
        };
        let tracker = AuditAttemptTracker::new();
        tracker.register(DEP, instance, &attempt);
        spool.sender().append(AuditEvent {
            sink: "jsonl".to_string(),
            deployment_id: DEP.to_string(),
            instance_id: instance.to_string(),
            seq: 1,
            at: attempt.at.clone(),
            event_type: event_type.to_string(),
            payload_json: "{}".to_string(),
            attempt: Some(attempt),
            ..Default::default()
        });
        for step in steps {
            tracker.prepare_step(&spool.sender(), step);
        }
        tracker
    }

    fn step(xid: &str, system: Option<&str>, timeline: Option<&str>) -> PreparedStep {
        PreparedStep {
            xid: xid.to_string(),
            mark: StepDatabaseMark {
                system: system.map(str::to_string),
                timeline: timeline.map(str::to_string),
                position: None,
            },
            since: None,
        }
    }

    /// Wait until the store has shipped everything the spool holds, `count` events at least.
    async fn shipped(spool: &AuditSpool, count: usize) -> Vec<AuditEvent> {
        let store = Arc::new(Shipped::default());
        let shipper = spawn_audit_shipper(
            &Handle::current(),
            spool,
            store.clone(),
            ShipperConfig::default(),
        );
        let started = Instant::now();
        loop {
            spool.sender().barrier().await.expect("sync");
            let through = spool.durable_through();
            if store.0.lock().unwrap().len() >= count
                && shipper
                    .ship_through(through, Duration::from_millis(100))
                    .await
                    .is_ok()
            {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "shipped: {:?}",
                store.0.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        shipper.shutdown(Duration::from_secs(1)).await;
        let events = store.0.lock().unwrap().clone();
        events
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "docker"]
    async fn an_attempt_of_another_database_is_kept_with_its_mark() {
        let (pool, _) = fresh_database().await;
        let system: String =
            sqlx::query_scalar("SELECT system_identifier::text FROM pg_control_system()")
                .fetch_one(&pool)
                .await
                .expect("identifier");
        let xid = transaction_id(&pool).await;
        let dir = temp_dir();
        let spool = open_spool(&dir);
        prepared(
            &spool,
            "other",
            "other",
            0,
            "NODE_LEFT",
            &[step(&xid, Some("1"), None)],
        );
        prepared(
            &spool,
            "line",
            "line",
            0,
            "NODE_LEFT",
            &[step(&xid, Some(&system), Some("0000000F"))],
        );
        prepared(
            &spool,
            "here",
            "here",
            0,
            "NODE_LEFT",
            &[step(&xid, Some(&system), Some("00000001"))],
        );
        spool.sender().barrier().await.expect("sync");
        spool.crash();
        let spool = open_spool(&dir);
        let _resolver = spawn(
            &Handle::current(),
            &spool,
            Some(StepDatabase::unobserved(pool)),
        )
        .expect("resolver");
        let mut marks: Vec<(String, Option<String>)> = shipped(&spool, 3)
            .await
            .into_iter()
            .map(|e| (e.instance_id, e.undecided))
            .collect();
        marks.sort();
        assert_eq!(
            marks,
            vec![
                ("here".to_string(), None),
                ("line".to_string(), Some("other-timeline".to_string())),
                ("other".to_string(), Some("other-database".to_string())),
            ]
        );
        let counted = spool.metrics().attempts_undecided();
        assert_eq!(counted.get("other-database"), Some(&1));
        assert_eq!(counted.get("other-timeline"), Some(&1));
        drop(spool);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Apply the engine's core migrations to `database`.
    async fn migrate(database: &str) {
        use sqlx::ConnectOptions;
        let core = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../sutra-persistence/migrations/shipped/core");
        let scripts = sutra_persistence::migrate::collect_migrations(&[core.as_path()])
            .expect("collect migrations");
        let mut conn = sqlx::postgres::PgConnectOptions::new()
            .host("127.0.0.1")
            .port(server_port())
            .username("postgres")
            .password("postgres")
            .database(database)
            .connect()
            .await
            .expect("migration connection");
        sutra_persistence::migrate::apply_migrations(&mut conn, &scripts)
            .await
            .expect("apply migrations");
    }

    /// A cancel nobody can decide goes by what its instance's row says.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "docker"]
    async fn an_undecided_cancel_goes_by_the_instance() {
        let (pool, database) = fresh_database().await;
        migrate(&database).await;
        let store = PgInstanceStore::new(pool.clone());
        let deployment = DeploymentId::new(DEP).expect("deployment");
        let parked = InstanceSnapshot::of_suspended(
            "p",
            DEP,
            vec!["S".to_string()],
            Default::default(),
            vec!["W".to_string()],
            "S",
            1,
        )
        .write();
        let live = uuid::Uuid::new_v4();
        let failed = uuid::Uuid::new_v4();
        let completed = uuid::Uuid::new_v4();
        let cancelled = uuid::Uuid::new_v4();
        let gone = uuid::Uuid::new_v4();
        for (instance, serialised) in [
            (live, parked.clone()),
            (
                failed,
                InstanceSnapshot::mark_failed(&parked, "C", "d").expect("failed"),
            ),
            (
                completed,
                InstanceSnapshot::mark_terminal(&parked, "COMPLETED").expect("completed"),
            ),
            (
                cancelled,
                InstanceSnapshot::mark_terminal(&parked, STATUS_TERMINATED).expect("cancelled"),
            ),
        ] {
            let state = sutra_persistence::stores::InstanceState {
                instance_id: instance,
                serialised,
            };
            store.persist(&deployment, &state).await.expect("persist");
        }
        // Every cancel's transaction is one the server has not reached.
        let unreached = [step("999999999999", None, None)];
        let dir = temp_dir();
        let spool = open_spool(&dir);
        for instance in [live, failed, completed, cancelled, gone] {
            let id = instance.to_string();
            prepared(
                &spool,
                &id,
                &id,
                ADMIN_EVENT_BASE,
                "SUTRA.INSTANCE_CANCELLED",
                &unreached,
            );
        }
        spool.sender().barrier().await.expect("sync");
        spool.crash();
        let spool = open_spool(&dir);

        // While the row cannot be read the cancels stay open.
        sqlx::query("ALTER TABLE instance_state RENAME TO instance_state_away")
            .execute(&pool)
            .await
            .expect("rename");
        let resolver = spawn(
            &Handle::current(),
            &spool,
            Some(StepDatabase::unobserved(pool.clone())),
        )
        .expect("resolver")
        .0;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert!(committed(&spool).is_empty(), "{:?}", committed(&spool));
        sqlx::query("ALTER TABLE instance_state_away RENAME TO instance_state")
            .execute(&pool)
            .await
            .expect("rename back");

        // Then a cancel of the live one that commits.
        let xid = transaction_id(&pool).await;
        let again = prepared(
            &spool,
            &live.to_string(),
            "again",
            ADMIN_EVENT_BASE,
            "SUTRA.INSTANCE_CANCELLED",
            &[step(&xid, None, None)],
        );
        resolver.send(again.take_unknown()).expect("hand over");

        let mut events: Vec<(String, Option<String>)> = shipped(&spool, 3)
            .await
            .into_iter()
            .map(|e| (e.instance_id, e.undecided))
            .collect();
        events.sort();
        let mut expected = vec![
            (live.to_string(), None),
            (cancelled.to_string(), None),
            (gone.to_string(), Some("not-reached".to_string())),
        ];
        expected.sort();
        assert_eq!(events, expected);
        drop(spool);
        let _ = std::fs::remove_dir_all(dir);
    }
}
