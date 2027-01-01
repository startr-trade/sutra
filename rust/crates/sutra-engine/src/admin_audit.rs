//! The audit events of administrative acts, which no process pass writes: a cancel, a migration
//! and a subject erasure.
//!
//! A cancel's event exists exactly when the cancel does, so it takes the path of a step: an attempt
//! of its own, written as a hand-over row in the cancel's transaction or, where that way is closed,
//! prepared there, synced before `COMMIT` and settled after it ([`CancelAudit`]). A migration and an erasure have committed before their event is written:
//! they span several transactions in two databases, so there is no single commit to tie it to
//! ([`record_admin_event`]).

use std::pin::Pin;
use std::sync::{Mutex, MutexGuard};

use sutra_channels::audit_attempts::{PreparedStep, ADMIN_EVENT_BASE};
use sutra_channels::audit_spool::{AuditSpoolSender, AUDIT_SPOOL_SYNC_FAILED};
use sutra_channels::{AuditAttempt, AuditEvent, Diagnostic, OpenAttempt, SpoolRecord};
use sutra_persistence::step::{CancelGate, CancelledInstance};
use sutra_persistence::stores::{AuditEventRow, PgAuditEventStore};
use sutra_persistence::stores::{HandOverRow, PgAuditHandOverStore};
use sutra_persistence::PersistenceError;

use crate::audit_hand_over::{HandOverLink, AUDIT_HAND_OVER_UNAVAILABLE};
use crate::audit_recovery::ResolverTx;
use crate::migrate::SharedNodeIndex;
use crate::step_database::StepDatabase;

/// The event of a cancel.
const INSTANCE_CANCELLED: &str = "SUTRA.INSTANCE_CANCELLED";

/// Which audit store an event the engine writes itself goes to.
#[derive(Clone, Default)]
pub(crate) struct AuditRoutes {
    index: SharedNodeIndex,
    default_store: Option<String>,
}

impl AuditRoutes {
    pub(crate) fn new(index: SharedNodeIndex, default_store: Option<String>) -> AuditRoutes {
        AuditRoutes {
            index,
            default_store,
        }
    }

    fn deployment<T>(
        &self,
        deployment: &str,
        read: impl FnOnce(&crate::migrate::DeploymentNodeIndex) -> T,
    ) -> Option<T> {
        let index = self.index.read().unwrap_or_else(|e| e.into_inner());
        index.get(deployment).map(|facts| read(facts))
    }

    /// The store of an audited process (empty when the deploy resolved none); `None` when it is
    /// not audited.
    pub(crate) fn of_process(&self, deployment: &str, process_id: &str) -> Option<String> {
        self.deployment(deployment, |facts| {
            facts.audit_sink(process_id).map(str::to_owned)
        })
        .flatten()
    }

    /// For an event about an administrative act: the process's store, else the deployment's (its
    /// first audited process's, as transport events use), else the engine's default store.
    pub(crate) fn for_admin(&self, deployment: &str, process_id: Option<&str>) -> Option<String> {
        process_id
            .and_then(|process| self.of_process(deployment, process))
            .or_else(|| {
                self.deployment(deployment, |facts| {
                    facts.first_audit_sink().map(str::to_owned)
                })
                .flatten()
            })
            .or_else(|| self.default_store.clone())
    }

    /// The deployment's tenant label (empty when it is not known here).
    fn tenant(&self, deployment: &str) -> String {
        self.deployment(deployment, |facts| facts.tenant().to_owned())
            .unwrap_or_default()
    }
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Writes a cancel's audit event with the cancel's transaction.
pub(crate) struct CancelAudit<'a> {
    spool: Option<&'a AuditSpoolSender>,
    hand_over: Option<&'a HandOverLink>,
    resolver: Option<&'a ResolverTx>,
    routes: &'a AuditRoutes,
    database: Option<&'a StepDatabase>,
    by: Option<String>,
    route: &'static str,
    /// Set at the first try of an audited instance, kept over the others.
    attempt: Mutex<Option<OpenAttempt>>,
    /// Why the gate refused: tells a sick spool from any other error.
    failure: Mutex<Option<Diagnostic>>,
}

impl<'a> CancelAudit<'a> {
    pub(crate) fn new(
        spool: Option<&'a AuditSpoolSender>,
        resolver: Option<&'a ResolverTx>,
        hand_over: Option<&'a HandOverLink>,
        routes: &'a AuditRoutes,
        database: Option<&'a StepDatabase>,
        by: Option<String>,
        route: &'static str,
    ) -> CancelAudit<'a> {
        CancelAudit {
            spool,
            hand_over,
            resolver,
            routes,
            database,
            by,
            route,
            attempt: Mutex::new(None),
            failure: Mutex::new(None),
        }
    }

    /// The event of this cancel, under a new attempt.
    fn event(&self, sink: String, cancelled: &CancelledInstance) -> AuditEvent {
        let deployment = cancelled.deployment.as_str();
        let at = time::OffsetDateTime::now_utc()
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_default();
        AuditEvent {
            sink,
            deployment_id: deployment.to_string(),
            tenant: self.routes.tenant(deployment),
            instance_id: cancelled.instance_id.to_string(),
            seq: cancelled.audit_seq,
            at: at.clone(),
            event_type: INSTANCE_CANCELLED.to_string(),
            diagnostic_json: Some(
                serde_json::json!({
                    "by": self.by,
                    "previousStatus": cancelled.previous_status,
                    "retained": cancelled.retained,
                    "route": self.route,
                })
                .to_string(),
            ),
            payload_json: "{}".to_string(),
            attempt: Some(AuditAttempt {
                id: uuid::Uuid::new_v4().to_string(),
                base: ADMIN_EVENT_BASE,
                at,
            }),
            ..Default::default()
        }
    }

    /// Write the event as one row of the hand-over table in the cancel's transaction: it is
    /// there exactly when the cancel is, so nothing is settled afterwards.
    async fn hand_over_row(
        &self,
        link: &HandOverLink,
        spool: &AuditSpoolSender,
        conn: &mut sqlx::PgConnection,
        sink: String,
        cancelled: &CancelledInstance,
    ) -> sutra_persistence::Result<()> {
        // An earlier try that took the spool rolled back.
        if let Some(stale) = locked(&self.attempt).take() {
            spool.append(stale.marker(false));
        }
        let record = SpoolRecord {
            n: 1,
            reference: None,
            event: self.event(sink.clone(), cancelled),
        };
        let row = HandOverRow {
            sink: sink.clone(),
            deployment: cancelled.deployment.clone(),
            instance_id: cancelled.instance_id,
            record_count: 1,
            records: record.to_line("-"),
        };
        let Err(e) = PgAuditHandOverStore::insert_in(conn, &[row]).await else {
            return Ok(());
        };
        // A lost connection follows the cancel's own rules.
        if e.is_transient() {
            return Err(e);
        }
        link.refused(&[sink], &e);
        let message = format!(
            "the cancel's audit event could not be handed over, so nothing was cancelled: {e}"
        );
        *locked(&self.failure) = Some(Diagnostic::error(
            AUDIT_HAND_OVER_UNAVAILABLE,
            message.clone(),
        ));
        Err(PersistenceError::InvalidArgument(message))
    }

    /// Append the event (at the first try) and the `PREPARED` marker of the transaction `step`
    /// runs in.
    fn prepare(
        &self,
        spool: &AuditSpoolSender,
        sink: String,
        cancelled: &CancelledInstance,
        step: PreparedStep,
    ) {
        let deployment = cancelled.deployment.as_str();
        let mut attempt = locked(&self.attempt);
        // A try made again after a step or a move got in between ends another state: the event of
        // the earlier try, whose transaction rolled back, is dropped.
        if attempt.as_ref().is_some_and(|open| {
            open.deployment_id != deployment || open.last_seq != cancelled.audit_seq
        }) {
            if let Some(stale) = attempt.take() {
                spool.append(stale.marker(false));
            }
        }
        let open = attempt.get_or_insert_with(|| {
            let event = self.event(sink, cancelled);
            let attempt = event
                .attempt
                .clone()
                .expect("a cancel's event has an attempt");
            let instance_id = event.instance_id.clone();
            spool.append(event);
            OpenAttempt {
                attempt,
                deployment_id: deployment.to_string(),
                instance_id,
                last_seq: cancelled.audit_seq,
                terminal: false,
                prepared: Vec::new(),
                interruption: false,
                records: sutra_channels::AttemptRecords::Spooled,
            }
        });
        spool.append(open.prepared_marker(&step));
        open.prepared.push(step);
    }

    /// After the call: `cancelled` says whether it committed a cancel. The event's attempt is then
    /// committed; dropped when the gate stopped the transaction or nothing was cancelled; and
    /// handed to the resolver when the call failed otherwise, so its outcome is not known here.
    /// Returns the gate's failure.
    pub(crate) fn settle(self, cancelled: Result<bool, &PersistenceError>) -> Option<Diagnostic> {
        let failure = locked(&self.failure).take();
        let open = locked(&self.attempt).take();
        let (Some(spool), Some(open)) = (self.spool, open) else {
            return failure;
        };
        match cancelled {
            _ if failure.is_some() => spool.append(open.marker(false)),
            Ok(committed) => spool.append(open.marker(committed)),
            Err(_) => self.hand_over(spool, open),
        }
        failure
    }

    fn hand_over(&self, spool: &AuditSpoolSender, open: OpenAttempt) {
        match self.resolver {
            Some(resolver) => {
                let _ = resolver.send(vec![open]);
            }
            // No resolver (tests): audit is never dropped on doubt.
            None => spool.append(open.undecided_marker("no-database")),
        }
    }
}

/// A call dropped before it was settled, by a client that went away, leaves an attempt whose
/// outcome nobody here knows.
impl Drop for CancelAudit<'_> {
    fn drop(&mut self) {
        let open = locked(&self.attempt).take();
        if let (Some(spool), Some(open)) = (self.spool, open) {
            self.hand_over(spool, open);
        }
    }
}

impl CancelGate for CancelAudit<'_> {
    fn before_commit<'a>(
        &'a self,
        conn: &'a mut sqlx::PgConnection,
        cancelled: &'a CancelledInstance,
    ) -> Pin<Box<dyn std::future::Future<Output = sutra_persistence::Result<()>> + Send + 'a>> {
        Box::pin(async move {
            *locked(&self.failure) = None;
            let Some(spool) = self.spool else {
                return Ok(());
            };
            let Some(sink) = self
                .routes
                .of_process(cancelled.deployment.as_str(), &cancelled.process_id)
            else {
                return Ok(());
            };
            if let Some(link) = self.hand_over {
                // A record made while redaction is off does not enter the engine database.
                if link.switch.is_open(&sink)
                    && !spool.redaction_off_for(cancelled.deployment.as_str())
                {
                    return self.hand_over_row(link, spool, conn, sink, cancelled).await;
                }
            }
            let step = match crate::bridge::read_step(self.database, conn).await {
                Ok(step) => step,
                Err(e) => {
                    if let Some(database) = self.database {
                        database.mark_failed();
                    }
                    return Err(PersistenceError::db("audit step mark")(e));
                }
            };
            if let Some(database) = self.database {
                database.note_prepared(&step);
            }
            self.prepare(spool, sink, cancelled, step);
            let limit = crate::bridge::IN_STEP_SYNC_WAIT.min(spool.sync_timeout());
            if let Err(e) = spool.barrier_once(limit).await {
                let message = format!(
                    "the cancel's audit event could not be made durable, so nothing was \
                     cancelled: {e}"
                );
                *locked(&self.failure) =
                    Some(Diagnostic::error(AUDIT_SPOOL_SYNC_FAILED, message.clone()));
                return Err(PersistenceError::InvalidArgument(message));
            }
            Ok(())
        })
    }
}

/// Write an event of an administrative act that has committed: through the spool into `sink`, and
/// wait for its sync. `false` when this engine has no audit store at all, so nothing was written.
pub(crate) async fn record_admin_event(
    spool: Option<&AuditSpoolSender>,
    audit: Option<&PgAuditEventStore>,
    sink: Option<&str>,
    event: &AuditEventRow,
) -> Result<bool, String> {
    match (spool, audit) {
        // An empty sink is counted by the spool's writer as undeliverable.
        (Some(spool), _) => {
            crate::server::spool_engine_audit_event(spool, sink.unwrap_or_default(), event)
                .await
                .map(|()| true)
        }
        // A SQL pool with no spool is a test wiring only; record the event directly there.
        (None, Some(audit)) => audit
            .insert(event)
            .await
            .map(|_| true)
            .map_err(|e| e.to_string()),
        (None, None) => Ok(false),
    }
}
