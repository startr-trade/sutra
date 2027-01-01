//! What the audit trail of a synchronous call chain says when the chain does not end.
//!
//! A chain makes its calls before anything of it is stored: a process that stops, or a last
//! commit that fails, leaves a run that sent requests and wrote no state. The two kinds of chain
//! run again differently, so their trails differ.
//!
//! * A chain begun by a **start** is retried as another instance. Its turns ship as they finish,
//!   and a held end record, `SUTRA.INSTANCE_INTERRUPTED`, stands behind them until the chain
//!   ends: it is the only thing that would show that the calls were made.
//! * A chain over a **stored** instance runs again under its own id, from its stored number, and
//!   the trail must be the one a run without the fault writes. Its turns are held until its last
//!   commit and settled with it.
//!
//! The end record is an ordinary held record, so the shippers, their checkpoint and recovery
//! need no other format: it is prepared under no transaction, which recovery reads as "keep".
//!
//! Every pass of a start's chain takes the spool, its last one included: recovery drops the end
//! record because it finds the commit marker of the chain's last step there.

use crate::audit::{new_attempt_id, AuditAttempt, AuditEvent};
use crate::audit_attempts::{
    AttemptRecords, AuditAttemptTracker, OpenAttempt, PreparedStep, StepDatabaseMark,
    INTERRUPTION_BASE, NO_TRANSACTION,
};
use crate::audit_spool::AuditSpoolSender;

/// The end of a call chain that did not reach one.
pub(crate) const INSTANCE_INTERRUPTED: &str = "SUTRA.INSTANCE_INTERRUPTED";

/// The audit a synchronous call chain has not settled while its calls are out. Dropping it
/// settles what it holds as "the chain did not end".
pub(crate) struct ChainAudit {
    spool: AuditSpoolSender,
    /// Turns of a chain over a stored instance, waiting for its last commit.
    held: Vec<OpenAttempt>,
    /// The end a start's chain gets if it never reaches one.
    interruption: Option<OpenAttempt>,
    /// The lane's tracker, to lift the spool-only mark when the chain ends.
    tracker: Option<AuditAttemptTracker>,
}

/// What [`ChainAudit::turn_ended`] needs of the chain.
pub(crate) struct ChainFacts<'a> {
    pub deployment: &'a str,
    pub instance_id: &'a str,
    pub tenant: &'a str,
    pub sink: &'a str,
    pub audit_seq: u32,
    pub stored: bool,
}

impl ChainAudit {
    pub(crate) fn new(spool: AuditSpoolSender) -> ChainAudit {
        ChainAudit {
            spool,
            held: Vec::new(),
            interruption: None,
            tracker: None,
        }
    }

    /// A turn ended and calls are out: hold its attempts (stored), or settle them as they are
    /// and replace the interruption record (start).
    pub(crate) fn turn_ended(
        &mut self,
        tracker: &AuditAttemptTracker,
        chain: ChainFacts<'_>,
        at: String,
    ) {
        self.tracker = Some(tracker.clone());
        tracker.spool_only(None);
        let turn = tracker.detach(chain.deployment, chain.instance_id);
        if chain.stored {
            self.held.extend(turn);
            return;
        }
        for mut attempt in turn {
            attempt.spill(&self.spool);
            // A turn's commit does not close the chain: recovery keeps the end record.
            self.spool.append(AuditEvent {
                diagnostic_json: Some(serde_json::json!({ "chain": "open" }).to_string()),
                ..attempt.marker(true)
            });
        }
        let step = PreparedStep {
            xid: NO_TRANSACTION.to_string(),
            mark: StepDatabaseMark::default(),
            since: None,
        };
        let end = OpenAttempt {
            attempt: AuditAttempt {
                id: new_attempt_id(),
                base: INTERRUPTION_BASE,
                at: at.clone(),
            },
            deployment_id: chain.deployment.to_string(),
            instance_id: chain.instance_id.to_string(),
            last_seq: chain.audit_seq,
            terminal: false,
            prepared: vec![step.clone()],
            interruption: true,
            records: AttemptRecords::Spooled,
        };
        self.spool.append(AuditEvent {
            sink: chain.sink.to_string(),
            deployment_id: chain.deployment.to_string(),
            tenant: chain.tenant.to_string(),
            instance_id: chain.instance_id.to_string(),
            seq: chain.audit_seq,
            at,
            event_type: INSTANCE_INTERRUPTED.to_string(),
            diagnostic_json: Some(serde_json::json!({ "reason": "chain-not-ended" }).to_string()),
            payload_json: "{}".to_string(),
            attempt: Some(end.attempt.clone()),
            ..Default::default()
        });
        self.spool.append(end.prepared_marker(&step));
        // Only now: at every moment one end record is in the spool.
        if let Some(previous) = self.interruption.replace(end) {
            previous.settle_into(&self.spool, false);
        }
    }

    /// A turn begins: give the held attempts back to the lane, so the chain's last commit
    /// settles all of them, and a turn that fails drops them.
    pub(crate) fn turn_begins(&mut self, tracker: &AuditAttemptTracker) {
        if let Some(end) = &self.interruption {
            tracker.spool_only(Some(&end.instance_id));
        }
        tracker.attach(std::mem::take(&mut self.held));
    }

    /// The chain ended with a commit or a recorded failure: the interruption record is dropped.
    pub(crate) fn finish(mut self) {
        self.lift_spool_only();
        if let Some(end) = self.interruption.take() {
            end.settle_into(&self.spool, false);
        }
    }

    fn lift_spool_only(&self) {
        if let Some(tracker) = &self.tracker {
            tracker.spool_only(None);
        }
    }
}

impl Drop for ChainAudit {
    fn drop(&mut self) {
        self.lift_spool_only();
        for attempt in self.held.drain(..) {
            attempt.settle_into(&self.spool, false);
        }
        if let Some(end) = self.interruption.take() {
            end.settle_into(&self.spool, true);
        }
    }
}
