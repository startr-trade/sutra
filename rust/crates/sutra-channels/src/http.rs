//! The HTTP transport — the trigger source, request processor, route registrar, and
//! API-key auth handler on axum.
//!
//! - Per-channel `bind: "<METHOD> <path>"` routes plus the catch-all
//!   `POST /channels/{channel}` (the default path scheme).
//! - Every HTTP channel MUST declare an auth scheme (`SUTRA.CHANNEL.AUTH.MISSING_SCHEME`);
//!   the engine supports `apikey` (constant-time compare; `X-API-Key` or the configured header,
//!   with the `Authorization: ApiKey <key>` fallback).
//! - `ack-mode: on-complete` (the HTTP default) keeps the synchronous request/reply
//!   contract — the flow's `<q:reply mode="native">` rides the connection back with the
//!   reply's content type; `on-persist` answers `202 Accepted` carrying the flow's receipt if it
//!   produced one (respond-and-continue), and an empty body if it did not.
//! - Failures render RFC 7807 `application/problem+json` with the status mapping
//!   (auth → 401, `SUTRA.INBOUND.REJECTED.*` → 400, `SUTRA.RESOLVE.*` → 404, else 500).
//!
//! The engine (`Rc`-based, deliberately single-threaded) runs on a dedicated actor
//! thread as ONE async task on that thread's own current-thread runtime (execution
//! scale-out §3(a)); axum handlers talk to it through a channel — one delivery awaited to
//! completion at a time, which is also what the examples' singleton/serial channel
//! contracts declare.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use crate::shard_metrics::{ShardLaneMetrics, ShardRouterMetrics};
use crate::transport_audit::TransportAuditRegistry;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use sha2::{Digest, Sha256};

use crate::codes;
use crate::config::ChannelDefinition;
use crate::diag::Diagnostic;
use crate::dispatch::{ChannelEngine, DispatchOutcome, InboundMessage, TimerFireOutcome};
use crate::engine_scope::EngineScope;

// ---- messages in progress ------------------------------------------------------------------

/// A channel, by what stays the same across the versions of its owner. A channel name alone is
/// unique in its module only.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct IntakeKey {
    owner: String,
    channel: String,
}

impl IntakeKey {
    /// `module_key` is `"<tenant>/<module>/<version>"`; the owner is its first two parts. When one
    /// of the two is [`crate::config::UNLABELED_LABEL`] the owner is the whole key: packages
    /// without labels are not versions of one another.
    pub fn of(module_key: &str, channel: &str) -> IntakeKey {
        let mut parts = module_key.splitn(3, '/');
        let labelled = |part: &&str| !part.is_empty() && *part != crate::config::UNLABELED_LABEL;
        let owner = match (parts.next().filter(labelled), parts.next().filter(labelled)) {
            (Some(tenant), Some(module)) => format!("{tenant}/{module}"),
            _ => module_key.to_string(),
        };
        IntakeKey {
            owner,
            channel: channel.to_string(),
        }
    }
}

/// Messages taken in and not yet answered, by channel, on this replica.
#[derive(Default)]
pub struct IntakeGauge(std::sync::Mutex<BTreeMap<IntakeKey, u64>>);

impl IntakeGauge {
    fn counts(&self) -> std::sync::MutexGuard<'_, BTreeMap<IntakeKey, u64>> {
        // A count is changed in one step, so a poisoned lock holds a whole map.
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Count one message on `key` until the guard's last clone is dropped.
    pub fn enter(self: &Arc<Self>, key: IntakeKey) -> IntakeGuard {
        *self.counts().entry(key.clone()).or_insert(0) += 1;
        IntakeGuard(Arc::new(IntakeEntry {
            gauge: Arc::clone(self),
            key,
        }))
    }

    /// The messages in progress on `channels`, each channel counted once.
    pub fn on_channels<'a>(&self, channels: impl IntoIterator<Item = &'a IntakeKey>) -> u64 {
        let channels: std::collections::BTreeSet<&IntakeKey> = channels.into_iter().collect();
        let counts = self.counts();
        channels.iter().filter_map(|key| counts.get(*key)).sum()
    }

    /// The messages in progress on every channel.
    pub fn total(&self) -> u64 {
        self.counts().values().sum()
    }
}

/// Counts down once, when its last clone is dropped, also on a panic. An entry at zero is removed.
#[derive(Clone)]
pub struct IntakeGuard(
    // Held for its drop alone.
    #[allow(dead_code)] Arc<IntakeEntry>,
);

struct IntakeEntry {
    gauge: Arc<IntakeGauge>,
    key: IntakeKey,
}

impl Drop for IntakeEntry {
    fn drop(&mut self) {
        let mut counts = self.gauge.counts();
        if let Some(count) = counts.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&self.key);
            }
        }
    }
}

// ---- engine actor -------------------------------------------------------------------------

enum EngineRequest {
    Dispatch {
        message: InboundMessage,
        /// Counts the message until the lane has finished with the request.
        intake: IntakeGuard,
        respond: tokio::sync::oneshot::Sender<Result<DispatchOutcome, Diagnostic>>,
    },
    /// An `ack-mode: on-complete` broker delivery: the settle callbacks ride
    /// the request onto the actor thread, where the park arm registers them on the
    /// deferred-ack registry BEFORE the park commits (withdrawn on a failed commit —
    /// "transport told Deferred ⇒ registered ∧ committed").
    DispatchDeferred {
        message: InboundMessage,
        intake: IntakeGuard,
        settle: crate::source::DeferredSettle,
        respond:
            tokio::sync::oneshot::Sender<Result<crate::dispatch::DeferredDispatch, Diagnostic>>,
    },
    /// A claimed due timer driven through the resume path.
    FireTimer {
        fire: sutra_executor::TimerFire,
        respond: tokio::sync::oneshot::Sender<Result<TimerFireOutcome, Diagnostic>>,
    },
    /// The outbox dispatcher terminally POISONED a channel-call request delivery: the wake
    /// prompt that offers the failure to the parked task's `<q:retry>` policy. Best-effort —
    /// the engine re-derives everything from durable facts under the instance claim (a wake
    /// without the poisoned row is a no-op), and a LOST wake is recovered by the call's
    /// `<q:timeout>` boundary, which the loader guarantees exists.
    FailChannelCall {
        fire: crate::dispatch::ChannelCallPoisonFire,
        respond: tokio::sync::oneshot::Sender<
            Result<crate::dispatch::ChannelCallPoisonOutcome, Diagnostic>,
        >,
    },
    /// A claimed due timer-START schedule, minting a fresh instance. Rides the SAME actor queue
    /// as inbound dispatches and activation swaps, so a schedule can never fire against a
    /// half-flipped registry.
    StartScheduled {
        fire: crate::dispatch::ScheduledStartFire,
        respond: tokio::sync::oneshot::Sender<
            Result<crate::dispatch::ScheduledStartOutcome, Diagnostic>,
        >,
    },
    /// Apply a prepared mutation ON the actor thread (the two-phase activation swap). The
    /// actor serialises requests, so the swap is atomic with respect to dispatches: every
    /// dispatch that entered before this request completes on the pre-swap engine; every
    /// later one sees the post-swap engine. Nothing is ever observed half-flipped.
    Update {
        apply: Box<dyn FnOnce(&mut ChannelEngine) + Send>,
        respond: tokio::sync::oneshot::Sender<Result<(), Diagnostic>>,
    },
    /// A relay handoff's already-resolved resume, enqueued by the ROUTER side of
    /// [`EngineHandle`] on the instance's OWNER shard after the arrival shard answered
    /// [`DispatchOutcome::Handoff`]. Only router-side caller tasks send this — shard loops
    /// never send into other shards' queues. Never taken at `shard-count = 1` (the
    /// default): the resolution shard is always the owner shard, so no dispatch ever
    /// answers `Handoff`.
    ResumeResolved {
        resolved: Box<crate::dispatch::ResolvedResume>,
        respond: tokio::sync::oneshot::Sender<Result<DispatchOutcome, Diagnostic>>,
    },
    /// One answer of a synchronous-call chain, posted by the router-side task that made the
    /// call back to the lane that started the chain. Answers are posted one at a time, so a
    /// chain's resumes are serial however many of its calls are in flight.
    ResumeInMemory {
        chain: Box<crate::dispatch::InlineChain>,
        node_id: String,
        result: crate::inline_chain::InlineCallResult,
        respond: tokio::sync::oneshot::Sender<crate::inline_chain::InlineStep>,
    },
}

/// A shard's identity inside the engine's shard router, handed to the per-shard engine
/// build so shard-scoped salts (the claim owner, intake ids) and the relay handoff
/// decision know their lane. At the default `shard-count = 1` this is always
/// `{ index: 0, count: 1 }` and every id is owned by the one lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineShard {
    /// This lane's index, `0..count`.
    pub index: u32,
    /// The router's total lane count (`sutra.engine.shards`).
    pub count: u32,
}

impl EngineShard {
    /// The single-lane identity (`shard-count = 1`, the default).
    pub fn single() -> EngineShard {
        EngineShard { index: 0, count: 1 }
    }

    /// True when `instance_id` hashes onto this shard's lane.
    pub fn owns(&self, instance_id: &str) -> bool {
        shard_index_of(instance_id, self.count) == self.index
    }
}

/// The stable instance→shard routing hash: FNV-1a 64 over the id's bytes, mod `count`.
/// Routing is an AFFINITY optimization, never the correctness mechanism — the shard-scoped
/// claim owner makes a mis-route degrade to a visible `CLAIM_HELD` bounce, not to
/// interleaved execution. At `count = 1` every id maps to shard 0.
pub fn shard_index_of(instance_id: &str, count: u32) -> u32 {
    if count <= 1 {
        return 0;
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in instance_id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (hash % u64::from(count)) as u32
}

/// One shard's mailbox sender. Unbounded is the default (parity with the historic
/// unbounded queue); `sutra.engine.shard-queue-capacity` opts into a bound, in which case
/// a full mailbox makes `send` AWAIT on the caller's async task — backpressure propagates
/// to the transport (HTTP request in flight, broker prefetch window, poller tick), never
/// to another shard loop.
#[derive(Clone)]
struct ShardSender {
    queue: ShardQueueSender,
    /// The lane's CONTINUATION queue (0.6.5): work that finishes something already started —
    /// a local delivery handed over by the outbox, a resolved resume. The lane drains it
    /// before its intake queue, so new intake cannot starve the deliveries that complete the
    /// instances already admitted. Unbounded: its producers are bounded by the outbox claim.
    priority: tokio::sync::mpsc::UnboundedSender<EngineRequest>,
    /// The lane's counters: `send` moves the queue-depth gauge (+1 at a successful
    /// enqueue; the lane's actor loop takes the −1 at dequeue).
    metrics: Arc<ShardLaneMetrics>,
}

#[derive(Clone)]
enum ShardQueueSender {
    Unbounded(tokio::sync::mpsc::UnboundedSender<EngineRequest>),
    Bounded(tokio::sync::mpsc::Sender<EngineRequest>),
}

impl ShardSender {
    /// TRUE once the lane's actor task has dropped its receiver — the lane is dead and
    /// every send into it answers [`engine_gone`].
    fn is_dead(&self) -> bool {
        match &self.queue {
            ShardQueueSender::Unbounded(tx) => tx.is_closed(),
            ShardQueueSender::Bounded(tx) => tx.is_closed(),
        }
    }

    async fn send(&self, request: EngineRequest) -> Result<(), Diagnostic> {
        // Depth moves BEFORE the enqueue (rolled back on failure), so the actor's
        // dequeue-side decrement can never observe the gauge below zero.
        self.metrics.enqueued();
        let sent = match &self.queue {
            ShardQueueSender::Unbounded(tx) => tx.send(request).map_err(|_| engine_gone()),
            ShardQueueSender::Bounded(tx) => tx.send(request).await.map_err(|_| engine_gone()),
        };
        if sent.is_err() {
            self.metrics.dequeued();
        }
        sent
    }

    /// Enqueue on the continuation queue (drained ahead of intake).
    fn send_priority(&self, request: EngineRequest) -> Result<(), Diagnostic> {
        self.metrics.enqueued();
        let sent = self.priority.send(request).map_err(|_| engine_gone());
        if sent.is_err() {
            self.metrics.dequeued();
        }
        sent
    }
}

/// What the lanes and every handle of one router share about its stop.
struct LaneStop {
    /// New work is refused with `engine_gone()`.
    refusing: AtomicBool,
    /// The lanes finish what is queued and end.
    stop: tokio::sync::watch::Sender<bool>,
    /// Lane threads that have not ended.
    running: tokio::sync::watch::Sender<usize>,
}

impl Default for LaneStop {
    /// Nothing refused, no lane.
    fn default() -> LaneStop {
        LaneStop {
            refusing: AtomicBool::new(false),
            stop: tokio::sync::watch::Sender::new(false),
            running: tokio::sync::watch::Sender::new(0),
        }
    }
}

/// Counts one lane down when its thread ends, also on a panic.
struct RunningLane(Arc<LaneStop>);

impl RunningLane {
    /// Count one lane up; the returned value counts it down.
    fn start(stop: &Arc<LaneStop>) -> RunningLane {
        stop.running.send_modify(|running| *running += 1);
        RunningLane(Arc::clone(stop))
    }
}

impl Drop for RunningLane {
    fn drop(&mut self) {
        self.0.running.send_modify(|running| *running -= 1);
    }
}

/// Waits until the lanes are told to stop; never answers when nobody can tell them any more.
async fn stop_asked(stopped: &mut tokio::sync::watch::Receiver<bool>) {
    let nobody_left = stopped.wait_for(|stop| *stop).await.is_err();
    if nobody_left {
        std::future::pending::<()>().await;
    }
}

/// The receiving half of a shard mailbox, drained by that shard's single actor task.
struct ShardReceiver {
    queue: ShardQueueReceiver,
    priority: tokio::sync::mpsc::UnboundedReceiver<EngineRequest>,
    /// Set when the lane is to finish what is queued and end.
    stopped: tokio::sync::watch::Receiver<bool>,
}

enum ShardQueueReceiver {
    Unbounded(tokio::sync::mpsc::UnboundedReceiver<EngineRequest>),
    Bounded(tokio::sync::mpsc::Receiver<EngineRequest>),
}

impl ShardReceiver {
    /// Async dequeue, awaited by the lane's actor loop between requests (execution
    /// scale-out §3(a): the loop is `while let Some(req) = rx.recv().await { handle(req).await }`);
    /// `None` once every handle is dropped, or once the lane is told to stop and both queues are
    /// empty — the actor's exit condition. The continuation queue is served first; each queue is
    /// FIFO on its own.
    async fn recv(&mut self) -> Option<EngineRequest> {
        if *self.stopped.borrow() {
            return self.queued();
        }
        if let Ok(request) = self.priority.try_recv() {
            return Some(request);
        }
        let queue = &mut self.queue;
        let intake = async move {
            match queue {
                ShardQueueReceiver::Unbounded(rx) => rx.recv().await,
                ShardQueueReceiver::Bounded(rx) => rx.recv().await,
            }
        };
        // `None`: told to stop while waiting.
        let received = tokio::select! {
            biased;
            Some(request) = self.priority.recv() => Some(Some(request)),
            request = intake => Some(request),
            () = stop_asked(&mut self.stopped) => None,
        };
        match received {
            Some(request) => request,
            None => self.queued(),
        }
    }

    /// The next request that is queued already, the continuation queue first.
    fn queued(&mut self) -> Option<EngineRequest> {
        if let Ok(request) = self.priority.try_recv() {
            return Some(request);
        }
        match &mut self.queue {
            ShardQueueReceiver::Unbounded(rx) => rx.try_recv().ok(),
            ShardQueueReceiver::Bounded(rx) => rx.try_recv().ok(),
        }
    }
}

fn shard_queue(
    capacity: Option<usize>,
    metrics: Arc<ShardLaneMetrics>,
    stopped: tokio::sync::watch::Receiver<bool>,
) -> (ShardSender, ShardReceiver) {
    let (queue, rx) = match capacity {
        None => {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            (
                ShardQueueSender::Unbounded(tx),
                ShardQueueReceiver::Unbounded(rx),
            )
        }
        Some(capacity) => {
            let (tx, rx) = tokio::sync::mpsc::channel(capacity.max(1));
            (
                ShardQueueSender::Bounded(tx),
                ShardQueueReceiver::Bounded(rx),
            )
        }
    };
    let (priority, priority_rx) = tokio::sync::mpsc::unbounded_channel();
    (
        ShardSender {
            queue,
            priority,
            metrics,
        },
        ShardReceiver {
            queue: rx,
            priority: priority_rx,
            stopped,
        },
    )
}

/// Cloneable, Send+Sync handle to the engine's shard router: one mailbox per shard
/// (exactly one at the default `shard-count = 1`), each drained by its own actor thread.
/// Instance-addressed work (timer fires, resolved-resume handoffs) routes by the stable
/// instance-id hash; keyless work (inbound deliveries whose instance is not yet known,
/// scheduled starts) takes the round-robin arrival shard.
#[derive(Clone)]
pub struct EngineHandle {
    /// One mailbox per shard; the vector index IS the shard index.
    shards: Arc<[ShardSender]>,
    /// Round-robin arrival-shard counter for keyless work. Always shard 0 at
    /// `shard-count = 1`.
    arrival: Arc<AtomicUsize>,
    /// The router's per-shard counters (queue depth, dispatch/park/resume, handoffs,
    /// claim bounces — execution scale-out §6.1). Router-lifetime: it survives
    /// activation flips, so the exporter reads one stable registry.
    metrics: Arc<ShardRouterMetrics>,
    /// Where transports report broker connectivity changes: empty (a no-op) until the engine
    /// installs a sink, which every clone of the handle then shares.
    connectivity: crate::connectivity::ConnectivityReporter,
    /// Where this engine's transports append their audit events: empty unless the engine gives
    /// the handle its own registry, which every clone of the handle then shares.
    transport_audit: Arc<TransportAuditRegistry>,
    /// The messages taken in and not yet answered.
    intake: Arc<IntakeGauge>,
    /// The engine's own body ceiling; `None` answers the process's.
    http_max_body_bytes: Option<usize>,
    /// Which engine of the process this is, and the state kept for it.
    scope: EngineScope,
    /// The stop of the router, shared with its lanes.
    stop: Arc<LaneStop>,
}

impl EngineHandle {
    /// The messages this replica has taken in and not yet answered, by channel.
    pub fn intake(&self) -> Arc<IntakeGauge> {
        Arc::clone(&self.intake)
    }

    /// Refuses work that would begin after [`Self::stop_lanes`] was called. What goes on with
    /// work already taken in does not ask.
    fn admit(&self) -> Result<(), Diagnostic> {
        if self.stop.refusing.load(Ordering::SeqCst) {
            return Err(engine_gone());
        }
        Ok(())
    }

    /// Refuse new work, let what was taken in finish, end the lanes; at most `bound` in all.
    /// Returns how many lanes still run.
    pub async fn stop_lanes(&self, bound: Duration) -> usize {
        let started = tokio::time::Instant::now();
        self.stop.refusing.store(true, Ordering::SeqCst);
        while self.intake.total() > 0 && started.elapsed() < bound / 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.stop.stop.send_replace(true);
        let mut running = self.stop.running.subscribe();
        // The count says what happened, whether the wait ended or ran out.
        let _ = tokio::time::timeout(
            bound.saturating_sub(started.elapsed()),
            running.wait_for(|running| *running == 0),
        )
        .await;
        let left = *running.borrow();
        left
    }

    fn take_in(&self, message: &InboundMessage) -> IntakeGuard {
        self.intake
            .enter(IntakeKey::of(&message.module_key, &message.channel))
    }

    /// The reporter the transports wired to this engine report connectivity changes through.
    pub fn connectivity(&self) -> crate::connectivity::ConnectivityReporter {
        self.connectivity.clone()
    }

    /// Give the handle the body ceiling of its engine (clamped into the accepted range).
    pub fn with_http_max_body_bytes(mut self, bytes: usize) -> Self {
        self.http_max_body_bytes = Some(clamp_http_max_body_bytes(bytes as u64).0);
        self
    }

    /// The body ceiling every HTTP channel of this engine without its own override serves with:
    /// the handle's own, else the process's ([`http_max_body_bytes`]).
    pub fn http_max_body_bytes(&self) -> usize {
        self.http_max_body_bytes.unwrap_or_else(http_max_body_bytes)
    }

    /// Give the handle the scope of its engine.
    #[must_use]
    pub fn with_scope(mut self, scope: EngineScope) -> Self {
        self.scope = scope;
        self
    }

    /// The scope of the engine behind this handle; the process's default one for a handle that
    /// was given none.
    pub fn scope(&self) -> &EngineScope {
        &self.scope
    }

    /// Give the handle the registry the engine installs its transport audit journal into.
    pub fn with_transport_audit(mut self, registry: Arc<TransportAuditRegistry>) -> Self {
        self.transport_audit = registry;
        self
    }

    /// The registry the transports wired to this engine append their audit events through.
    pub fn transport_audit(&self) -> Arc<TransportAuditRegistry> {
        Arc::clone(&self.transport_audit)
    }

    fn arrival_shard(&self) -> &ShardSender {
        let count = self.shards.len();
        let index = if count == 1 {
            0
        } else {
            self.arrival.fetch_add(1, Ordering::Relaxed) % count
        };
        &self.shards[index]
    }

    fn shard_for_instance(&self, instance_id: &str) -> &ShardSender {
        &self.shards[shard_index_of(instance_id, self.shards.len() as u32) as usize]
    }

    /// The router's lane count (`sutra.engine.shards`) — the bound the timer poller's
    /// per-tick fire concurrency uses (S lanes can absorb S concurrent fires).
    pub fn shard_count(&self) -> u32 {
        self.shards.len() as u32
    }

    /// The router's per-shard observability registry (execution scale-out §6.1) —
    /// index-aligned with the shard indexes; the engine's telemetry module exports it as
    /// the `sutra.engine.shard.*` instruments.
    pub fn shard_metrics(&self) -> Arc<ShardRouterMetrics> {
        Arc::clone(&self.metrics)
    }

    /// The indexes of DEAD lanes — lanes whose actor task is gone (receiver dropped, e.g.
    /// a panic outside the per-dispatch containment). Instance-addressed work hashed to a
    /// dead lane can never run again in this process, so the health surface folds this
    /// into LIVENESS: a replica with a dead lane must be restarted, not routed around —
    /// the lane's key space has no other home here. Empty = healthy.
    pub fn dead_lanes(&self) -> Vec<u32> {
        self.shards
            .iter()
            .enumerate()
            .filter(|(_, shard)| shard.is_dead())
            .map(|(index, _)| index as u32)
            .collect()
    }

    /// [`Self::dispatch`] for a delivery that CONTINUES work already admitted — the outbox's
    /// in-process (`local://`) hand-over. It is queued on the lane's continuation queue, which
    /// the lane serves before new intake, so a burst of intake cannot starve the hops that
    /// finish the instances it already started. Semantics are otherwise those of `dispatch`.
    pub async fn dispatch_continuation(
        &self,
        message: InboundMessage,
    ) -> Result<DispatchOutcome, Diagnostic> {
        self.admit()?;
        let held = self.take_in(&message);
        let (respond, rx) = tokio::sync::oneshot::channel();
        self.arrival_shard()
            .send_priority(EngineRequest::Dispatch {
                message,
                intake: held.clone(),
                respond,
            })?;
        match rx.await.map_err(|_| engine_gone())?? {
            DispatchOutcome::Handoff { resolved, .. } => self.resume_resolved(*resolved).await,
            DispatchOutcome::InlineCalls(handoff) => {
                self.drive_inline_chain(handoff, None).await.outcome
            }
            outcome => Ok(outcome),
        }
    }

    /// Dispatch one delivery through the engine: resolution runs on the arrival shard; a
    /// relay whose correlated instance lives on another shard's lane comes back as
    /// [`DispatchOutcome::Handoff`] and is re-enqueued HERE, on the caller's async task,
    /// onto the owner shard (shard loops never send into other shards' queues). Transports
    /// therefore never observe `Handoff`.
    pub async fn dispatch(
        &self,
        mut message: InboundMessage,
    ) -> Result<DispatchOutcome, Diagnostic> {
        self.admit()?;
        drop_coverage_cycle(&mut message);
        let held = self.take_in(&message);
        let (respond, rx) = tokio::sync::oneshot::channel();
        self.arrival_shard()
            .send(EngineRequest::Dispatch {
                message,
                intake: held.clone(),
                respond,
            })
            .await?;
        match rx.await.map_err(|_| engine_gone())?? {
            DispatchOutcome::Handoff { resolved, .. } => self.resume_resolved(*resolved).await,
            DispatchOutcome::InlineCalls(handoff) => {
                self.drive_inline_chain(handoff, None).await.outcome
            }
            outcome => Ok(outcome),
        }
    }

    /// [`Self::dispatch`] for a delivery whose caller accepts a streamed reply (`reply-stream:
    /// sse`): a synchronous chain's `q:stream` calls forward their answer to `frames` as they
    /// run. The first frame is [`crate::inline_chain::StreamFrame::Started`] when — and only
    /// when — something streams; the chain's end then follows as a `Reply` or `Error` frame and
    /// the sender is dropped. When nothing streams, no frame is sent and the outcome is
    /// answered exactly as by [`Self::dispatch`].
    pub async fn dispatch_streaming(
        &self,
        mut message: InboundMessage,
        frames: tokio::sync::mpsc::UnboundedSender<crate::inline_chain::StreamFrame>,
    ) -> Result<DispatchOutcome, Diagnostic> {
        self.admit()?;
        drop_coverage_cycle(&mut message);
        let held = self.take_in(&message);
        let (respond, rx) = tokio::sync::oneshot::channel();
        self.arrival_shard()
            .send(EngineRequest::Dispatch {
                message,
                intake: held.clone(),
                respond,
            })
            .await?;
        let tap = std::sync::Arc::new(crate::inline_chain::StreamTap::new(frames));
        match rx.await.map_err(|_| engine_gone())?? {
            DispatchOutcome::Handoff { resolved, .. } => {
                self.resume_resolved_streaming(*resolved, Some(tap)).await
            }
            DispatchOutcome::InlineCalls(handoff) => {
                self.drive_inline_chain(handoff, Some(tap)).await.outcome
            }
            outcome => Ok(outcome),
        }
    }

    /// Dispatch one `ack-mode: on-complete` broker delivery, handing the engine
    /// the per-delivery settle callbacks. Answers [`crate::dispatch::DeferredDispatch`]:
    /// `Deferred` = the instance parked and the callbacks are registered (do NOT settle);
    /// `Settled(outcome)` = settle now, exactly like [`Self::dispatch`]. A relay handoff
    /// (never a park — only a spawn's park arm consumes the callbacks) is resolved on the
    /// owner shard before this returns, exactly like [`Self::dispatch`].
    pub async fn dispatch_deferred(
        &self,
        mut message: InboundMessage,
        settle: crate::source::DeferredSettle,
    ) -> Result<crate::dispatch::DeferredDispatch, Diagnostic> {
        self.admit()?;
        drop_coverage_cycle(&mut message);
        let held = self.take_in(&message);
        let (respond, rx) = tokio::sync::oneshot::channel();
        self.arrival_shard()
            .send(EngineRequest::DispatchDeferred {
                message,
                intake: held.clone(),
                settle,
                respond,
            })
            .await?;
        match rx.await.map_err(|_| engine_gone())?? {
            crate::dispatch::DeferredDispatch::Settled(DispatchOutcome::Handoff {
                resolved,
                ..
            }) => Ok(crate::dispatch::DeferredDispatch::Settled(
                self.resume_resolved(*resolved).await?,
            )),
            // A synchronous chain: the callbacks are deferred only if its final durable park
            // registered them; any other ending settles now.
            crate::dispatch::DeferredDispatch::Settled(DispatchOutcome::InlineCalls(handoff)) => {
                let ended = self.drive_inline_chain(handoff, None).await;
                let outcome = ended.outcome?;
                Ok(match (ended.settle_consumed, outcome) {
                    (true, DispatchOutcome::Completed { instance_id, .. }) => {
                        crate::dispatch::DeferredDispatch::Deferred { instance_id }
                    }
                    (_, outcome) => crate::dispatch::DeferredDispatch::Settled(outcome),
                })
            }
            outcome => Ok(outcome),
        }
    }

    /// Drive a synchronous-call chain to its end on the ROUTER side: make the calls
    /// concurrently and post each answer back to the chain's lane, one at a time, until the
    /// lane reports the chain ended. Runs as its own task so a caller that goes away (a closed
    /// connection drops the transport's future) cannot abandon a chain half-way — the lane's
    /// in-memory state it holds is always released. Answers `(outcome, settle_consumed)`.
    async fn drive_inline_chain(
        &self,
        handoff: crate::inline_chain::InlineHandoff,
        tap: Option<std::sync::Arc<crate::inline_chain::StreamTap>>,
    ) -> ChainEnded {
        let Some(continuation) = handoff.take() else {
            return ChainEnded::failed(Diagnostic::error(
                codes::RUNTIME_UNEXPECTED,
                "internal: a synchronous call chain was driven twice",
            ));
        };
        let handle = self.clone();
        match tokio::spawn(async move { handle.run_inline_chain(continuation, tap).await }).await {
            Ok(ended) => ended,
            Err(e) => ChainEnded::failed(Diagnostic::error(
                codes::RUNTIME_UNEXPECTED,
                format!("synchronous call chain task failed: {e}"),
            )),
        }
    }

    async fn run_inline_chain(
        &self,
        continuation: crate::inline_chain::InlineContinuation,
        tap: Option<std::sync::Arc<crate::inline_chain::StreamTap>>,
    ) -> ChainEnded {
        let ended = self.run_inline_chain_calls(continuation, tap.clone()).await;
        // A streamed response ends with the flow's reply, or the failure's code.
        if let Some(tap) = tap.filter(|tap| tap.started()) {
            use crate::inline_chain::StreamFrame;
            match &ended.outcome {
                Ok(DispatchOutcome::Completed {
                    reply: Some(reply), ..
                }) => tap.send(StreamFrame::Reply(reply.clone())),
                Ok(DispatchOutcome::DeadLettered { cause_code, .. }) => {
                    tap.send(StreamFrame::Error(cause_code.clone()))
                }
                Err(d) => tap.send(StreamFrame::Error(d.code.clone())),
                Ok(_) => {}
            }
        }
        ended
    }

    async fn run_inline_chain_calls(
        &self,
        continuation: crate::inline_chain::InlineContinuation,
        tap: Option<std::sync::Arc<crate::inline_chain::StreamTap>>,
    ) -> ChainEnded {
        use crate::inline_chain::{run_inline_call, InlineStep};
        let crate::inline_chain::InlineContinuation { mut chain, calls } = continuation;
        let lane = self
            .shards
            .get(chain.lane as usize)
            .unwrap_or_else(|| &self.shards[0])
            .clone();
        // Dropping the set when the chain ends aborts any call still in flight: its answer
        // could no longer be applied to anything.
        let mut in_flight = tokio::task::JoinSet::new();
        for call in calls {
            in_flight.spawn(run_inline_call(call, tap.clone()));
        }
        loop {
            let joined = in_flight.join_next().await;
            let (node_id, result) = match joined {
                Some(Ok(answered)) => answered,
                Some(Err(e)) => {
                    return ChainEnded::failed(Diagnostic::error(
                        codes::RUNTIME_UNEXPECTED,
                        format!("synchronous call task failed: {e}"),
                    ))
                }
                None => {
                    return ChainEnded::failed(Diagnostic::error(
                        codes::RUNTIME_UNEXPECTED,
                        "internal: a synchronous call chain has no call in flight",
                    ))
                }
            };
            let (respond, rx) = tokio::sync::oneshot::channel();
            if let Err(d) = lane
                .send(EngineRequest::ResumeInMemory {
                    chain,
                    node_id,
                    result,
                    respond,
                })
                .await
            {
                return ChainEnded::failed(d);
            }
            match rx.await {
                Ok(InlineStep::More { chain: next, calls }) => {
                    chain = next;
                    for call in calls {
                        in_flight.spawn(run_inline_call(call, tap.clone()));
                    }
                }
                Ok(InlineStep::Done {
                    outcome,
                    settle_consumed,
                    completed,
                }) => {
                    return ChainEnded {
                        outcome,
                        settle_consumed,
                        completed,
                    }
                }
                Err(_) => return ChainEnded::failed(engine_gone()),
            }
        }
    }

    /// Drive one claimed due timer through the engine (the poller's entry point) —
    /// routed by `fire.instance_id` onto the owner shard (arrival shape 1: the key is
    /// already known, no hop ever).
    pub async fn fire_timer(
        &self,
        fire: sutra_executor::TimerFire,
    ) -> Result<TimerFireOutcome, Diagnostic> {
        self.admit()?;
        let (respond, rx) = tokio::sync::oneshot::channel();
        self.shard_for_instance(&fire.instance_id)
            .send(EngineRequest::FireTimer { fire, respond })
            .await?;
        match rx.await.map_err(|_| engine_gone())?? {
            // The poller's task drives the chain the fire began, then reports its end.
            TimerFireOutcome::InlineCalls(handoff) => {
                let ended = self.drive_inline_chain(handoff, None).await;
                match ended.outcome? {
                    DispatchOutcome::Completed { instance_id, .. } => {
                        Ok(TimerFireOutcome::Resumed {
                            instance_id,
                            completed: ended.completed,
                        })
                    }
                    other => Err(Diagnostic::error(
                        codes::RUNTIME_UNEXPECTED,
                        format!("internal: a timer-driven chain ended as {other:?}"),
                    )),
                }
            }
            outcome => Ok(outcome),
        }
    }

    /// Offer a terminally-poisoned channel-call delivery to the parked task's `<q:retry>`
    /// policy (the outbox dispatcher's wake prompt) — routed by `fire.instance_id` onto the
    /// owner shard exactly like [`Self::fire_timer`].
    pub async fn fail_channel_call(
        &self,
        fire: crate::dispatch::ChannelCallPoisonFire,
    ) -> Result<crate::dispatch::ChannelCallPoisonOutcome, Diagnostic> {
        self.admit()?;
        let (respond, rx) = tokio::sync::oneshot::channel();
        self.shard_for_instance(&fire.instance_id)
            .send(EngineRequest::FailChannelCall { fire, respond })
            .await?;
        rx.await.map_err(|_| engine_gone())?
    }

    /// Mint an instance from one claimed due timer-start schedule (the schedule poller's
    /// entry point — the spawn counterpart of [`Self::fire_timer`]'s resume). The instance
    /// id does not exist yet, so any shard may run it: round-robin arrival, never a hop.
    pub async fn start_scheduled(
        &self,
        fire: crate::dispatch::ScheduledStartFire,
    ) -> Result<crate::dispatch::ScheduledStartOutcome, Diagnostic> {
        self.admit()?;
        let (respond, rx) = tokio::sync::oneshot::channel();
        let node_id = fire.node_id.clone();
        self.arrival_shard()
            .send(EngineRequest::StartScheduled { fire, respond })
            .await?;
        match rx.await.map_err(|_| engine_gone())?? {
            crate::dispatch::ScheduledStartOutcome::InlineCalls(handoff) => {
                let ended = self.drive_inline_chain(handoff, None).await;
                ChannelEngine::scheduled_outcome_of(ended.outcome?, &node_id)
            }
            outcome => Ok(outcome),
        }
    }

    /// Execute a relay handoff's resolved resume on the instance's owner shard and await
    /// that shard's oneshot. The owner shard re-runs only the race-safe tail (claim → load
    /// → guards → pin → resume) and can never answer `Handoff` again — the at-most-one-hop
    /// rule holds by construction. DEAD at `shard-count = 1` (nothing produces a handoff).
    pub async fn resume_resolved(
        &self,
        resolved: crate::dispatch::ResolvedResume,
    ) -> Result<DispatchOutcome, Diagnostic> {
        self.resume_resolved_streaming(resolved, None).await
    }

    async fn resume_resolved_streaming(
        &self,
        resolved: crate::dispatch::ResolvedResume,
        tap: Option<std::sync::Arc<crate::inline_chain::StreamTap>>,
    ) -> Result<DispatchOutcome, Diagnostic> {
        let (respond, rx) = tokio::sync::oneshot::channel();
        // A resolved resume continues an instance already admitted: continuation queue.
        self.shard_for_instance(&resolved.instance_id)
            .send_priority(EngineRequest::ResumeResolved {
                resolved: Box::new(resolved),
                respond,
            })?;
        match rx.await.map_err(|_| engine_gone())?? {
            DispatchOutcome::InlineCalls(handoff) => {
                self.drive_inline_chain(handoff, tap).await.outcome
            }
            outcome => Ok(outcome),
        }
    }

    /// Apply a prepared mutation on EVERY shard's actor thread — the control-plane
    /// fan-out of the activation swap (execution scale-out §5.1). `lane_apply` is called
    /// once per lane, ON THIS caller task, to mint that lane's closure (a whole-engine
    /// rebuild clones the shared plan set per lane); each closure then runs BETWEEN that
    /// lane's dispatches — never during one — so per-lane the swap stays atomic: traffic
    /// in flight finishes on the old engine, later intake sees the new one, and nothing
    /// is ever observed half-flipped. An instance's steps all run on its one shard, whose
    /// flip is a single point in its queue — so cross-shard skew during the window is
    /// indistinguishable from two dispatches ordered around a single swap point.
    ///
    /// AWAIT-ALL BARRIER: this returns only after every lane has applied (or failed) its
    /// swap — the caller replaces the live-deployment set and rewires transports strictly
    /// after that, so those later stages never race a lane that still serves the old
    /// engine. A panic inside a lane's closure is caught (the actor survives) and
    /// surfaces here as the first error; every other lane is still awaited first.
    ///
    /// At `shard-count = 1` this is exactly the historic single-swap: one closure, one
    /// `Update`, one await.
    pub async fn update(
        &self,
        mut lane_apply: impl FnMut() -> Box<dyn FnOnce(&mut ChannelEngine) + Send>,
    ) -> Result<(), Diagnostic> {
        self.admit()?;
        // Enqueue on ALL lanes first (lanes flip concurrently), then await all. A send
        // failure (engine gone — shutdown) is recorded, never an early return, so no
        // lane's swap is left in flight unobserved behind an error path.
        let mut pending = Vec::with_capacity(self.shards.len());
        let mut first_error: Option<Diagnostic> = None;
        for shard in self.shards.iter() {
            let (respond, rx) = tokio::sync::oneshot::channel();
            match shard
                .send(EngineRequest::Update {
                    apply: lane_apply(),
                    respond,
                })
                .await
            {
                Ok(()) => pending.push(rx),
                Err(d) => {
                    first_error.get_or_insert(d);
                }
            }
        }
        for rx in pending {
            match rx.await.map_err(|_| engine_gone()) {
                Ok(Ok(())) => {}
                Ok(Err(d)) | Err(d) => {
                    first_error.get_or_insert(d);
                }
            }
        }
        match first_error {
            None => Ok(()),
            Some(d) => Err(d),
        }
    }
}

/// How a synchronous chain ended, as the router side reports it.
struct ChainEnded {
    outcome: Result<DispatchOutcome, Diagnostic>,
    /// The deferred settle callbacks were registered with the final durable park.
    settle_consumed: bool,
    /// The instance finished rather than parked.
    completed: bool,
}

impl ChainEnded {
    fn failed(d: Diagnostic) -> ChainEnded {
        ChainEnded {
            outcome: Err(d),
            settle_consumed: false,
            completed: false,
        }
    }
}

fn engine_gone() -> Diagnostic {
    Diagnostic::error(codes::RUNTIME_UNEXPECTED, "engine actor is not running")
}

/// Drive a request future to completion, converting a panic in any poll into a structured
/// diagnostic — a panic anywhere in a dispatch must not kill the actor (every later
/// request would see "engine actor is not running"). The async form of the old
/// closure-based wrapper: same guarantee (the request is contained, the lane survives),
/// same diagnostic shape.
async fn catch_actor_panic<T>(
    f: impl std::future::Future<Output = Result<T, Diagnostic>>,
) -> Result<T, Diagnostic> {
    crate::dispatch::catch_unwind_completion(f)
        .await
        .unwrap_or_else(|panic| {
            let detail = panic
                .downcast_ref::<String>()
                .map(|s| s.as_str())
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("(non-string panic payload)");
            Err(Diagnostic::error(
                codes::RUNTIME_UNEXPECTED,
                format!("dispatch panicked: {detail}"),
            ))
        })
}

/// Spawn the engine actor: `build` runs ON the actor thread (the engine is `Rc`-based
/// and never crosses threads). The actor drains requests until every handle is dropped, or
/// until [`EngineHandle::stop_lanes`].
/// `runtime` is the process runtime whose I/O driver the lane's awaits register with
/// (see [`spawn_engine_sharded`]). The single-lane form of [`spawn_engine_sharded`] —
/// same one actor thread, same unbounded queue, same drain order.
pub fn spawn_engine<F>(runtime: tokio::runtime::Handle, build: F) -> EngineHandle
where
    F: FnOnce() -> ChannelEngine + Send + 'static,
{
    // One lane ⇒ the build runs exactly once; the `Mutex<Option<…>>` adapter turns the
    // caller's `FnOnce` into the router's per-lane-cloneable `Fn` bound without asking
    // callers for `Clone` state.
    let build = Arc::new(std::sync::Mutex::new(Some(build)));
    spawn_engine_sharded(1, None, runtime, move |_shard, _metrics| {
        let build = build
            .lock()
            .expect("single-lane build slot")
            .take()
            .expect("the single-lane build runs exactly once");
        build()
    })
}

/// Spawn the engine's shard router: `shard_count` actor lanes (each an [`EngineShard`]-
/// identified dedicated thread driving ONE async task), `queue_capacity` the opt-in
/// PER-LANE mailbox bound (`None` = unbounded, the parity default). `runtime` is the
/// PROCESS runtime (the one serving transports): each lane's loop is driven on its own
/// thread via `Handle::block_on`, so every I/O resource a lane's awaits create — pool
/// connections above all — registers with that always-alive shared driver, exactly
/// where the pre-Phase-3 `block_on` seams put them. Lanes deliberately do NOT own
/// reactors: a per-lane runtime dies with its lane, and a pooled connection bound to a
/// dead lane reactor hangs whoever draws it from the shared pool next (observed as the
/// engine-restart conformance flake: the shutdown lease release drew one and the
/// successor engine waited out the full lease TTL). The caller must keep `runtime`
/// alive for as long as any handle can dispatch — the same lifetime the old
/// `block_on`-driving handle already required.
///
/// `build` runs ON each shard's actor thread — outside any runtime context, so
/// build-time seams may still `block_on` the process runtime's handle — and receives
/// the shard identity plus that lane's [`ShardLaneMetrics`] handle; it is `Fn + Clone`
/// because every lane builds its own engine from the same captured raw parts (the
/// `Send` plan set is cloned per lane — the engine itself is `Rc`-based and never
/// crosses threads).
///
/// Correctness never rides on the lane count: instance-addressed work routes by the
/// stable id hash, a mis-route degrades to a `CLAIM_HELD` bounce via the shard-scoped
/// claim owner, and shard loops never send into other shards' queues (only router-side
/// caller tasks do — the §1.1 no-inter-shard-deadlock rule).
pub fn spawn_engine_sharded<F>(
    shard_count: u32,
    queue_capacity: Option<usize>,
    runtime: tokio::runtime::Handle,
    build: F,
) -> EngineHandle
where
    F: Fn(EngineShard, Arc<ShardLaneMetrics>) -> ChannelEngine + Clone + Send + 'static,
{
    assert!(
        shard_count >= 1,
        "shard-count {shard_count} is invalid: the router needs at least one lane \
         (config validation refuses 0 before this)"
    );
    let metrics = Arc::new(ShardRouterMetrics::new(shard_count));
    let stop = Arc::new(LaneStop::default());
    let mut lanes: Vec<ShardSender> = Vec::with_capacity(shard_count as usize);
    for index in 0..shard_count {
        let shard = EngineShard {
            index,
            count: shard_count,
        };
        let lane_metrics = metrics.lane(index);
        let (tx, mut rx) = shard_queue(
            queue_capacity,
            Arc::clone(&lane_metrics),
            stop.stop.subscribe(),
        );
        let running = RunningLane::start(&stop);
        let build = build.clone();
        let runtime = runtime.clone();
        std::thread::Builder::new()
            .name(format!("sutra-channel-engine-{index}"))
            .spawn(move || {
                // First local of the thread, so dropped after the engine and its stores.
                let _running = running;
                // The engine BUILD runs on the plain thread, BEFORE the runtime context is
                // entered: build-time seams may drive the process runtime's `Handle` with
                // `block_on`, which panics from inside a runtime context. (The activation
                // flip's rebuild runs inside the loop below and is therefore `block_on`-free
                // by construction — the coverage read it used to block on is hoisted to the
                // controller.)
                let mut engine = build(shard, Arc::clone(&lane_metrics));
                // Phase 3 lane shape (execution scale-out §3(a)): ONE task — this loop —
                // driven to completion on THIS thread via `Handle::block_on` over a
                // `LocalSet` (the engine state stays `Rc`/`RefCell`, `!Send`; the future
                // never leaves this thread). Every request is awaited to completion before
                // the next `recv`, so per lane the §0 ordering properties hold verbatim:
                // commit happens-before the oneshot reply happens-before the next dequeue.
                // Nothing here (or below it) may `spawn_local`/`spawn` request handling —
                // that would re-introduce intra-lane interleaving, the design's rejected
                // option (b). Lanes never run on the process runtime's worker threads (the
                // loop is polled HERE, so a lane's long execution cannot starve transport
                // I/O) — only the lane's I/O/timer REGISTRATIONS live on that shared,
                // always-alive driver; see `spawn_engine_sharded`'s doc for why lanes must
                // not own reactors.
                let local = tokio::task::LocalSet::new();
                runtime.block_on(local.run_until(async move {
                    while let Some(request) = rx.recv().await {
                        // Whether the request succeeded: settles the audit attempts it left open.
                        let audit_ok;
                        lane_metrics.dequeued();
                        match request {
                            EngineRequest::Dispatch {
                                message,
                                intake: _intake,
                                respond,
                            } => {
                                lane_metrics.dispatched();
                                let outcome = catch_actor_panic(engine.dispatch(&message)).await;
                                audit_ok = outcome.is_ok();
                                let _ = respond.send(outcome);
                            }
                            EngineRequest::DispatchDeferred {
                                message,
                                intake: _intake,
                                settle,
                                respond,
                            } => {
                                lane_metrics.dispatched();
                                let outcome =
                                    catch_actor_panic(engine.dispatch_deferred(&message, settle))
                                        .await;
                                audit_ok = outcome.is_ok();
                                let _ = respond.send(outcome);
                            }
                            EngineRequest::FireTimer { fire, respond } => {
                                lane_metrics.dispatched();
                                let outcome = catch_actor_panic(engine.fire_timer(&fire)).await;
                                audit_ok = outcome.is_ok();
                                let _ = respond.send(outcome);
                            }
                            EngineRequest::StartScheduled { fire, respond } => {
                                lane_metrics.dispatched();
                                let outcome =
                                    catch_actor_panic(engine.fire_scheduled_start(&fire)).await;
                                audit_ok = outcome.is_ok();
                                let _ = respond.send(outcome);
                            }
                            EngineRequest::FailChannelCall { fire, respond } => {
                                lane_metrics.dispatched();
                                let outcome =
                                    catch_actor_panic(engine.fail_channel_call(&fire)).await;
                                audit_ok = outcome.is_ok();
                                let _ = respond.send(outcome);
                            }
                            EngineRequest::Update { apply, respond } => {
                                let outcome = catch_actor_panic(async {
                                    apply(&mut engine);
                                    Ok(())
                                })
                                .await;
                                audit_ok = outcome.is_ok();
                                let _ = respond.send(outcome);
                            }
                            EngineRequest::ResumeResolved { resolved, respond } => {
                                lane_metrics.dispatched();
                                let outcome =
                                    catch_actor_panic(engine.resume_resolved(&resolved)).await;
                                audit_ok = outcome.is_ok();
                                let _ = respond.send(outcome);
                            }
                            EngineRequest::ResumeInMemory {
                                chain,
                                node_id,
                                result,
                                respond,
                            } => {
                                lane_metrics.dispatched();
                                let step = catch_actor_panic(async {
                                    Ok(engine.resume_in_memory(chain, node_id, result).await)
                                })
                                .await
                                .unwrap_or_else(|d| {
                                    crate::inline_chain::InlineStep::Done {
                                        outcome: Err(d),
                                        settle_consumed: false,
                                        completed: false,
                                    }
                                });
                                // A chain going on has not finished its pass: its attempts stay open
                                // only within this request, so they settle as this request did.
                                audit_ok = match &step {
                                    crate::inline_chain::InlineStep::More { .. } => true,
                                    crate::inline_chain::InlineStep::Done { outcome, .. } => {
                                        outcome.is_ok()
                                    }
                                };
                                let _ = respond.send(step);
                            }
                        }
                        // An attempt still open never reached a commit: the request needed no
                        // database write. It happened if the request succeeded (its records
                        // ship), and did not if it failed (they are dropped).
                        engine.settle_unfinished_audit_attempts(audit_ok);
                    }
                }));
            })
            .expect("spawn engine actor thread");
        lanes.push(tx);
    }
    EngineHandle {
        shards: Arc::from(lanes),
        arrival: Arc::new(AtomicUsize::new(0)),
        metrics,
        connectivity: Default::default(),
        transport_audit: Default::default(),
        scope: Default::default(),
        intake: Default::default(),
        http_max_body_bytes: None,
        stop,
    }
}

/// No sender outside the engine names a compliance cycle: the header is dropped before such a
/// message is queued. Only [`EngineHandle::dispatch_continuation`], the in-process hand-over, lets
/// it through.
fn drop_coverage_cycle(message: &mut InboundMessage) {
    message
        .headers
        .retain(|name, _| !name.eq_ignore_ascii_case(sutra_executor::COVERAGE_CYCLE_HEADER));
}

// ---- channel routing ------------------------------------------------------------------------

/// Auth configuration resolved at server build (the `defaultAuthHandlerFor` moment).
#[derive(Debug, Clone)]
enum AuthConfig {
    ApiKey {
        expected: String,
        header: String,
    },
    /// Inbound bearer: one or more ref-resolved static tokens, presented as
    /// `Authorization: Bearer <token>` and constant-time-compared.
    Bearer {
        tokens: Vec<String>,
    },
}

/// One servable HTTP channel — plain Send data derived from its [`ChannelDefinition`].
#[derive(Debug, Clone)]
struct HttpChannel {
    channel_name: String,
    module_key: String,
    tenant: String,
    ack_mode: String,
    auth: AuthConfig,
    idempotency_key_header: Option<String>,
    /// Inbound CloudEvents mode (`cloudevents.mode`, default `auto`).
    ce_mode: crate::cloudevents::CeMode,
    /// Wrap-mode `source` default (`ce.source` property).
    ce_source_default: Option<String>,
    /// Wrap-mode `type` default (`ce.type` property).
    ce_type_default: Option<String>,
    /// `reply-stream: sse` — a streamed synchronous call answers as server-sent events.
    reply_stream_sse: bool,
    /// The serving deployment, as a receipt names it.
    deployment_id: String,
    labels: std::collections::BTreeMap<String, String>,
    /// The channel's own request-body ceiling (`max-body-bytes`), already clamped; `None`
    /// takes the engine's ([`EngineHandle::http_max_body_bytes`]).
    max_body_bytes: Option<usize>,
}

/// The default inbound HTTP request-body ceiling: 2 MiB, the size axum applies by default.
pub const DEFAULT_HTTP_MAX_BODY_BYTES: usize = 2 * 1024 * 1024;
/// The smallest body ceiling the engine accepts (1 KiB); a smaller value is raised to it.
pub const MIN_HTTP_MAX_BODY_BYTES: usize = 1024;
/// The largest body ceiling the engine accepts (1 GiB); a larger value is lowered to it.
pub const MAX_HTTP_MAX_BODY_BYTES: usize = 1024 * 1024 * 1024;

/// The process's body ceiling, for a router whose handle has none of its own (one built outside
/// the engine). An engine gives its handle [`EngineHandle::with_http_max_body_bytes`].
static ENGINE_HTTP_MAX_BODY_BYTES: AtomicUsize = AtomicUsize::new(DEFAULT_HTTP_MAX_BODY_BYTES);

/// Clamp a requested body ceiling into `MIN_HTTP_MAX_BODY_BYTES..=MAX_HTTP_MAX_BODY_BYTES`.
/// Returns the value to use and whether it had to change, so the caller can warn.
pub fn clamp_http_max_body_bytes(requested: u64) -> (usize, bool) {
    let clamped = requested.clamp(
        MIN_HTTP_MAX_BODY_BYTES as u64,
        MAX_HTTP_MAX_BODY_BYTES as u64,
    );
    (clamped as usize, clamped != requested)
}

/// Install the engine-wide HTTP request-body ceiling (clamped into the accepted range).
pub fn install_http_max_body_bytes(bytes: usize) {
    let (bytes, _) = clamp_http_max_body_bytes(bytes as u64);
    ENGINE_HTTP_MAX_BODY_BYTES.store(bytes, Ordering::Relaxed);
}

/// The engine-wide HTTP request-body ceiling currently installed.
pub fn http_max_body_bytes() -> usize {
    ENGINE_HTTP_MAX_BODY_BYTES.load(Ordering::Relaxed)
}

/// The channel's `max-body-bytes` override, clamped (with a WARN when it had to be). A value
/// that is not a byte count refuses the channel, like any other malformed binding option.
fn channel_max_body_bytes(def: &ChannelDefinition) -> Result<Option<usize>, Diagnostic> {
    let Some(raw) = def.properties.get(CHANNEL_MAX_BODY_BYTES_KEY) else {
        return Ok(None);
    };
    let requested = raw.trim().parse::<u64>().map_err(|_| {
        Diagnostic::error(
            codes::CONFIG_PROPERTY_INVALID,
            format!(
                "Channel '{}': {CHANNEL_MAX_BODY_BYTES_KEY} '{raw}' is not a byte count",
                def.binding.channel_name
            ),
        )
    })?;
    let (bytes, clamped) = clamp_http_max_body_bytes(requested);
    if clamped {
        tracing::warn!(
            channel = %def.binding.channel_name,
            requested,
            used = bytes,
            "{CHANNEL_MAX_BODY_BYTES_KEY} is outside {MIN_HTTP_MAX_BODY_BYTES}..={MAX_HTTP_MAX_BODY_BYTES} bytes; clamped"
        );
    }
    Ok(Some(bytes))
}

/// The inbound HTTP channel binding option that overrides the engine-wide body ceiling.
pub const CHANNEL_MAX_BODY_BYTES_KEY: &str = "max-body-bytes";

/// The swappable `(METHOD, path)` → channel table the HTTP transport serves from — the
/// route side of the binding pointer flip. Handlers read the CURRENT snapshot per
/// request; [`ChannelRouteTable::swap`] replaces the whole snapshot atomically (a request
/// resolves entirely against one snapshot, never a mix).
/// A published route snapshot: `(METHOD, path)` → channel.
type RouteSnapshot = Arc<HashMap<(String, String), HttpChannel>>;

#[derive(Clone, Default)]
pub struct ChannelRouteTable {
    routes: Arc<RwLock<RouteSnapshot>>,
}

impl ChannelRouteTable {
    pub fn new() -> ChannelRouteTable {
        ChannelRouteTable::default()
    }

    /// Atomically replace the served route set (built by [`http_routes_of`]).
    pub fn swap(&self, routes: HttpRouteSet) {
        *self.routes.write().expect("route table lock") = Arc::new(routes.0);
    }

    fn current(&self) -> RouteSnapshot {
        Arc::clone(&self.routes.read().expect("route table lock"))
    }
}

/// A validated, servable HTTP route set (opaque — build via [`http_routes_of`]).
pub struct HttpRouteSet(HashMap<(String, String), HttpChannel>);

/// Resolve every `transport: http` channel of `definitions` to its served
/// `(METHOD, path)` route with a literal auth-value resolver (no ref indirection) — the
/// pure form used by the channel-side [`channel_router`] and unit tests.
pub fn http_routes_of(definitions: &[ChannelDefinition]) -> Result<HttpRouteSet, Diagnostic> {
    http_routes_of_resolved(definitions, &|value| Ok(value.to_string()))
}

/// [`http_routes_of`] with an injected auth-value resolver — the engine passes the envref
/// registry so `apikey.value` / `bearer.token` may be `env:`/`secret:`/`vault:` refs
/// (inbound bearer tokens are static-token-via-ref). Fail-closed on missing/unsupported auth
/// schemes, unresolvable refs, and route collisions (the checks the boot path has always run).
pub fn http_routes_of_resolved(
    definitions: &[ChannelDefinition],
    resolve: &dyn Fn(&str) -> Result<String, Diagnostic>,
) -> Result<HttpRouteSet, Diagnostic> {
    let mut by_route: HashMap<(String, String), HttpChannel> = HashMap::new();
    for def in definitions {
        if def.transport.as_deref() != Some("http") {
            continue;
        }
        if def.is_outbound() {
            // `direction: outbound` — a <q:send> target, not a served route; the outbox
            // dispatcher resolves it by destination scheme.
            continue;
        }
        let scheme = def.auth_scheme.as_deref().ok_or_else(|| {
            Diagnostic::error(
                codes::CHANNEL_AUTH_MISSING_SCHEME,
                format!(
                    "Channel '{}' has no auth scheme declared. HTTP channels MUST declare \
                     one of apikey, bearer.",
                    def.binding.channel_name
                ),
            )
        })?;
        let auth = match scheme {
            "apikey" => AuthConfig::ApiKey {
                expected: match def.properties.get("apikey.value") {
                    Some(raw) => resolve(raw)?,
                    None => String::new(),
                },
                header: def
                    .properties
                    .get("apikey.header")
                    .cloned()
                    .unwrap_or_else(|| "X-API-Key".to_string()),
            },
            "bearer" => AuthConfig::Bearer {
                tokens: resolve_bearer_tokens(def, resolve)?,
            },
            "jwt" => {
                // jwt REMAINS fail-closed at boot (a deliberate decision, with no timeline).
                return Err(Diagnostic::error(
                    codes::CHANNEL_AUTH_SCHEME_INVALID,
                    format!(
                        "Channel '{}' declares auth scheme 'jwt'; jwt is unsupported; use \
                         bearer or apikey.",
                        def.binding.channel_name
                    ),
                ));
            }
            other => {
                return Err(Diagnostic::error(
                    codes::CHANNEL_AUTH_SCHEME_INVALID,
                    format!(
                        "Channel '{}' declares auth scheme '{other}'; the HTTP transport \
                         supports: apikey, bearer.",
                        def.binding.channel_name
                    ),
                ));
            }
        };
        let (method, path) = def.bind_method_and_path();
        let channel = HttpChannel {
            channel_name: def.binding.channel_name.clone(),
            module_key: def.binding.namespace.module_key(),
            tenant: def.binding.namespace.tenant.clone(),
            ack_mode: def.effective_ack_mode().to_string(),
            auth,
            idempotency_key_header: def.idempotency_key_header.clone(),
            ce_mode: crate::cloudevents::CeMode::parse(def.cloud_events_mode.as_deref()),
            ce_source_default: def.properties.get("ce.source").cloned(),
            ce_type_default: def.properties.get("ce.type").cloned(),
            reply_stream_sse: def.wants_reply_stream_sse(),
            deployment_id: def.binding.deployment_id().value().to_string(),
            labels: def.binding.labels(),
            max_body_bytes: channel_max_body_bytes(def)?,
        };
        if by_route
            .insert((method.clone(), path.clone()), channel)
            .is_some()
        {
            return Err(Diagnostic::error(
                codes::CHANNEL_NAME_COLLISION,
                format!(
                    "HTTP route '{method} {path}' is already bound; refusing to bind a \
                     second channel ('{}') to it.",
                    def.binding.channel_name
                ),
            ));
        }
    }
    Ok(HttpRouteSet(by_route))
}

struct AppState {
    handle: EngineHandle,
    /// The live route table — swapped whole on a deployment activation flip.
    routes: ChannelRouteTable,
}

/// Build the axum [`Router`] serving every `transport: http` channel of `definitions` —
/// the static (boot-once) form of [`channel_router_dynamic`].
pub fn channel_router(
    definitions: &[ChannelDefinition],
    handle: EngineHandle,
) -> Result<Router, Diagnostic> {
    let table = ChannelRouteTable::new();
    table.swap(http_routes_of(definitions)?);
    Ok(channel_router_dynamic(&table, handle))
}

/// Build the axum [`Router`] serving whatever `table` currently holds. Routes resolve by
/// exact `(METHOD, path)` lookup per request (channel binds are literal paths — including
/// the `/channels/<name>` default scheme), so activating/retiring deployments is a table
/// swap with no router rebuild; unknown routes render the 404 problem shape.
pub fn channel_router_dynamic(table: &ChannelRouteTable, handle: EngineHandle) -> Router {
    let state = Arc::new(AppState {
        handle,
        routes: table.clone(),
    });
    Router::new()
        .fallback(
            |state: State<Arc<AppState>>,
             method: axum::http::Method,
             uri: axum::http::Uri,
             headers: HeaderMap,
             body: axum::body::Body| async move {
                let route_key = (method.as_str().to_uppercase(), uri.path().to_string());
                serve_route(state, route_key, headers, body).await
            },
        )
        .with_state(state)
}

async fn serve_route(
    State(state): State<Arc<AppState>>,
    route_key: (String, String),
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let routes = state.routes.current();
    // Read once, up front: every failure below renders its RFC 7807 problem document in the
    // format the caller speaks (design R4), so the content-type must be in hand before the first
    // possible rejection — including the 404 and the 401.
    let request_content_type = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let problem_ct = request_content_type.as_deref();
    let Some(channel) = routes.get(&route_key) else {
        return problem_response(
            404,
            &Diagnostic::error(
                codes::RESOLVE_CHANNEL_UNKNOWN,
                format!("No channel bound at '{} {}'", route_key.0, route_key.1),
            ),
            problem_ct,
        );
    };

    // 1. Authenticate (constant-time compare; never before reading config).
    if let Err(diagnostic) = authenticate(channel, &headers) {
        return problem_response(401, &diagnostic, problem_ct);
    }

    // 1b. Read the body under the channel's ceiling (its own `max-body-bytes`, else the
    //     engine-wide `sutra.http.max-body-bytes`). The body is read here, after the route
    //     and the caller are known, so an override can raise the ceiling for one channel.
    let max_body_bytes = state.handle.http_max_body_bytes();
    let body = match read_body(channel, &headers, body, max_body_bytes).await {
        Ok(bytes) => bytes,
        Err((status, diagnostic)) => return problem_response(status, &diagnostic, problem_ct),
    };

    // 2. Extract the inbound CloudEvent per `cloudevents.mode`. A failed extraction
    //    (missing required attribute, malformed envelope) is a 400 reject.
    let copied_headers = copy_headers(&headers);
    let extraction = match crate::cloudevents::extract(
        channel.ce_mode,
        &channel.channel_name,
        &copied_headers,
        request_content_type.as_deref(),
        &body,
        crate::cloudevents::WrapDefaults {
            source: channel.ce_source_default.as_deref(),
            event_type: channel.ce_type_default.as_deref(),
        },
    ) {
        Ok(x) => x,
        Err(diagnostic) => {
            return problem_response(status_for_code(&diagnostic.code), &diagnostic, problem_ct)
        }
    };
    // The effective body/content-type ride from the extraction (binary/native keep the
    // request body; structured lifts the envelope's data + inner content type).
    let content_type = extraction.content_type.clone();

    // 3. Resolve the idempotency key: explicit header → CE id (explicit) → sha256(body).
    let (idempotency_key, explicit) =
        resolve_idempotency_key(channel, &headers, extraction.explicit_id.as_deref(), &body);

    // 4. Build the InboundMessage — tenant comes from the channel binding, never the client.
    let message = InboundMessage {
        tenant: channel.tenant.clone(),
        module_key: channel.module_key.clone(),
        channel: channel.channel_name.clone(),
        headers: copied_headers,
        body: extraction.body,
        content_type: content_type.clone(),
        idempotency_key,
        explicit_event_id: explicit,
        received_at: now_rfc3339(),
        cloud_event: extraction.cloud_event.map(Box::new),
    };

    // 5. Dispatch + 6. ack per ack-mode.
    let async_ack = channel.ack_mode.eq_ignore_ascii_case("on-persist");
    let dispatched = if channel.reply_stream_sse && !async_ack {
        // A streamed reply: the dispatch runs on its own task, and the response becomes an
        // event stream the moment a streamed call starts. When nothing streams, the frame
        // sender is simply dropped and the outcome is answered as usual.
        let (frames, mut frames_rx) = tokio::sync::mpsc::unbounded_channel();
        let handle = state.handle.clone();
        let job = tokio::spawn(async move { handle.dispatch_streaming(message, frames).await });
        match frames_rx.recv().await {
            Some(_started) => return sse_response(frames_rx),
            None => job.await.unwrap_or_else(|e| {
                Err(Diagnostic::error(
                    codes::RUNTIME_UNEXPECTED,
                    format!("dispatch task failed: {e}"),
                ))
            }),
        }
    } else {
        state.handle.dispatch(message).await
    };
    match dispatched {
        // Whatever the ack mode: the work is already accepted, and the caller is told by which
        // instance.
        Ok(DispatchOutcome::Duplicate {
            original_instance_id,
            dedup_key,
        }) => accepted_response(
            channel,
            original_instance_id,
            true,
            crate::receipt::AcceptanceFacts {
                idempotency_key: Some(dedup_key),
                ..Default::default()
            },
            None,
        ),
        Ok(DispatchOutcome::Completed {
            instance_id,
            reply,
            acceptance,
            ..
        }) => {
            if async_ack {
                // on-persist ⇒ asynchronous channel: the answer does not wait for the work to
                // finish. That settles WHEN we respond, not WHETHER the flow had something to
                // say. A flow that ran `<q:reply continue="true">` produced its receipt
                // deliberately, before parking, precisely so a long-running load could hand the
                // caller a batch id and then detach — so that receipt IS the 202's body. A 202
                // carrying a representation of the accepted work is exactly what the status is
                // for. A flow that replied nothing gets the engine's own receipt as the body.
                //
                // It used to be dropped unconditionally, which made the two declarations
                // silently exclusive: the asynchronous ack mode a long load wants and the
                // receipt it wants to send could not coexist, and nothing said so — the caller
                // just got an empty body.
                return accepted_response(
                    channel,
                    Some(instance_id).filter(|id| !id.is_empty()),
                    false,
                    acceptance.map(|facts| *facts).unwrap_or_default(),
                    reply,
                );
            }
            render_ok(reply, content_type.as_deref())
        }
        // A non-idempotent process failed and was dead-lettered (consumed + recorded as a
        // durable incident). HTTP is synchronous with no engine-managed redelivery, so surface the
        // failure to the caller as a problem+json naming its CAUSE, with the at-most-once
        // incident code alongside.
        Ok(DispatchOutcome::DeadLettered {
            code,
            cause_code,
            detail,
            ..
        }) => {
            let (status, diagnostic) = dead_letter_problem(&code, &cause_code, detail);
            problem_response(status, &diagnostic, problem_ct)
        }
        // Unreachable: `EngineHandle::dispatch` consumes every handoff on the router side.
        Ok(DispatchOutcome::Handoff { .. } | DispatchOutcome::InlineCalls(_)) => problem_response(
            500,
            &Diagnostic::error(
                codes::RUNTIME_UNEXPECTED,
                "internal: a shard handoff escaped the engine router",
            ),
            problem_ct,
        ),
        Err(diagnostic) => {
            problem_response(status_for_code(&diagnostic.code), &diagnostic, problem_ct)
        }
    }
}

/// The 202: the engine's receipt in its headers, always, over the flow's own reply verbatim or,
/// when the flow replied nothing, the receipt again as a JSON body.
fn accepted_response(
    channel: &HttpChannel,
    instance_id: Option<String>,
    duplicate: bool,
    facts: crate::receipt::AcceptanceFacts,
    reply: Option<crate::dispatch::SyncReply>,
) -> Response {
    let receipt = crate::receipt::AcceptanceReceipt {
        instance_id,
        deployment_id: channel.deployment_id.clone(),
        labels: channel.labels.clone(),
        duplicate,
        facts,
    };
    // The status stays 202 whatever the reply declares: on an asynchronous channel it is the
    // acceptance the caller relies on, not the outcome of the work. The reply's headers ride along.
    let (body, reply_headers) = match reply {
        Some(r) if r.has_body => (Some((r.content_type, r.body.into_inner())), r.headers),
        Some(r) => (None, r.headers),
        None => (None, Vec::new()),
    };
    let mut response = match body {
        Some((content_type, bytes)) => response_with(StatusCode::ACCEPTED, &content_type, bytes),
        None => response_with(
            StatusCode::ACCEPTED,
            "application/json",
            receipt.to_json().to_string().into_bytes(),
        ),
    };
    append_reply_headers(&mut response, reply_headers);
    let headers = response.headers_mut();
    if let Some(value) = receipt
        .instance_id
        .as_deref()
        .and_then(|id| axum::http::HeaderValue::from_str(id).ok())
    {
        headers.insert(crate::receipt::INSTANCE_ID_HEADER, value);
    }
    if let Ok(value) = axum::http::HeaderValue::from_str(&receipt.header_value()) {
        headers.insert(crate::receipt::RECEIPT_HEADER, value);
    }
    response
}

/// Render the sync response: the reply the flow declared with `<q:reply>`, verbatim, else a 200
/// with an empty body. A flow that wants to return data says so with `<q:reply>`. The instance's
/// variables never answer the caller: they hold the whole inbound event, its headers and any
/// credential the caller sent included.
fn render_ok(
    reply: Option<crate::dispatch::SyncReply>,
    inbound_content_type: Option<&str>,
) -> Response {
    let symmetric = match inbound_content_type {
        Some(ct) if !ct.trim().is_empty() => ct.to_string(),
        _ => "application/octet-stream".to_string(),
    };
    if let Some(reply) = reply {
        // Range-checked when the reply rendered, so it is a valid status; OK is a fallback that
        // cannot be reached.
        let status = reply
            .status
            .and_then(|s| StatusCode::from_u16(s).ok())
            .unwrap_or(StatusCode::OK);
        // A 204 or 304 carries no content, so neither a body nor its type is sent.
        let mut response = if status == StatusCode::NO_CONTENT || status == StatusCode::NOT_MODIFIED
        {
            status.into_response()
        } else {
            response_with(status, &reply.content_type, reply.body.into_inner())
        };
        append_reply_headers(&mut response, reply.headers);
        return response;
    }
    response_with(StatusCode::OK, &symmetric, Vec::new())
}

/// Add the reply's declared headers to `response`, in order, a repeated name as another field
/// line. Names and values were checked when the reply rendered; one that still does not convert
/// is skipped rather than answered malformed.
fn append_reply_headers(
    response: &mut Response,
    headers: Vec<(String, sutra_executor::Sensitive<String>)>,
) {
    let map = response.headers_mut();
    for (name, value) in headers {
        let (Ok(name), Ok(value)) = (
            axum::http::HeaderName::from_bytes(name.as_bytes()),
            axum::http::HeaderValue::from_bytes(value.get().as_bytes()),
        ) else {
            continue;
        };
        map.append(name, value);
    }
}

/// A `text/event-stream` response over the remaining frames of a streamed chain: `chunk`
/// events while the call runs (with a `reset` when the call starts its answer over), then
/// `reply` (the flow's reply body) or `error` (the code only); the stream closes when the
/// chain ends.
fn sse_response(
    frames: tokio::sync::mpsc::UnboundedReceiver<crate::inline_chain::StreamFrame>,
) -> Response {
    (
        StatusCode::OK,
        [
            (axum::http::header::CONTENT_TYPE, "text/event-stream"),
            (axum::http::header::CACHE_CONTROL, "no-cache"),
        ],
        axum::body::Body::from_stream(SseFrames(frames)),
    )
        .into_response()
}

/// The frame receiver as a byte stream of server-sent events.
struct SseFrames(tokio::sync::mpsc::UnboundedReceiver<crate::inline_chain::StreamFrame>);

impl futures_core::Stream for SseFrames {
    type Item = Result<Bytes, std::convert::Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use crate::inline_chain::StreamFrame;
        loop {
            let frame = match self.0.poll_recv(cx) {
                std::task::Poll::Ready(Some(frame)) => frame,
                std::task::Poll::Ready(None) => return std::task::Poll::Ready(None),
                std::task::Poll::Pending => return std::task::Poll::Pending,
            };
            let event = match frame {
                StreamFrame::Started => continue,
                StreamFrame::Chunk(text) => sse_event("chunk", &text),
                // The client discards what it has; the next chunks start the answer over.
                StreamFrame::Reset => sse_event("reset", ""),
                StreamFrame::Reply(reply) => {
                    sse_event("reply", &String::from_utf8_lossy(reply.body.get()))
                }
                StreamFrame::Error(code) => sse_event("error", &code),
            };
            return std::task::Poll::Ready(Some(Ok(Bytes::from(event))));
        }
    }
}

/// One server-sent event: every line of `data` gets its own `data:` field, so a multi-line
/// payload survives the framing.
fn sse_event(event: &str, data: &str) -> String {
    let mut out = format!("event: {event}\n");
    for line in data.split('\n') {
        out.push_str("data: ");
        out.push_str(line.strip_suffix('\r').unwrap_or(line));
        out.push('\n');
    }
    out.push('\n');
    out
}

fn response_with(status: StatusCode, content_type: &str, body: Vec<u8>) -> Response {
    (
        status,
        [(axum::http::header::CONTENT_TYPE, content_type.to_string())],
        body,
    )
        .into_response()
}

// ---- auth ------------------------------------------------------------------------------------

/// Resolve the `bearer.token` property into one or more expected tokens. The property is a
/// comma-separated list of refs (`env:`/`secret:`/`vault:` or a literal) — "static token(s)
/// via ref". Fail-closed when no non-empty token is configured.
fn resolve_bearer_tokens(
    def: &ChannelDefinition,
    resolve: &dyn Fn(&str) -> Result<String, Diagnostic>,
) -> Result<Vec<String>, Diagnostic> {
    let raw = def.properties.get("bearer.token").map(String::as_str);
    let mut tokens = Vec::new();
    if let Some(raw) = raw {
        for reference in raw.split(',').map(str::trim).filter(|r| !r.is_empty()) {
            let resolved = resolve(reference)?;
            if !resolved.trim().is_empty() {
                tokens.push(resolved.trim().to_string());
            }
        }
    }
    if tokens.is_empty() {
        return Err(Diagnostic::error(
            codes::CHANNEL_AUTH_SCHEME_INVALID,
            format!(
                "Channel '{}' declares auth scheme 'bearer' but no non-empty \
                 'bearer.token' is configured.",
                def.binding.channel_name
            ),
        ));
    }
    Ok(tokens)
}

/// The inbound auth check: `apikey` (the configured header, default `X-API-Key`, or
/// `Authorization: ApiKey <key>`) or `bearer` (`Authorization: Bearer <token>`), both
/// constant-time byte-wise (the shared [`crate::auth::constant_time_equals`]).
fn authenticate(channel: &HttpChannel, headers: &HeaderMap) -> Result<(), Diagnostic> {
    match &channel.auth {
        AuthConfig::ApiKey { expected, header } => {
            if expected.trim().is_empty() {
                return Err(Diagnostic::error(
                    codes::INBOUND_REJECTED_AUTH,
                    format!(
                        "Channel '{}' has authScheme=apikey but no 'apikey.value' configured.",
                        channel.channel_name
                    ),
                ));
            }
            let Some(presented) = extract_presented_key(headers, header) else {
                return Err(Diagnostic::error(
                    codes::INBOUND_REJECTED_AUTH,
                    format!(
                        "Channel '{}' requires an API key in '{header}' or 'Authorization: \
                         ApiKey <key>'.",
                        channel.channel_name
                    ),
                ));
            };
            if !crate::auth::constant_time_equals(expected.as_bytes(), presented.as_bytes()) {
                return Err(Diagnostic::error(
                    codes::INBOUND_REJECTED_AUTH,
                    format!("Channel '{}' rejected API key.", channel.channel_name),
                ));
            }
            Ok(())
        }
        AuthConfig::Bearer { tokens } => {
            let Some(presented) = extract_bearer_token(headers) else {
                return Err(Diagnostic::error(
                    codes::INBOUND_REJECTED_AUTH,
                    format!(
                        "Channel '{}' requires a token in 'Authorization: Bearer <token>'.",
                        channel.channel_name
                    ),
                ));
            };
            // Constant-time compare against EVERY configured token (accept on any match) —
            // the loop never short-circuits on a mismatch.
            let mut matched = false;
            for token in tokens {
                matched |=
                    crate::auth::constant_time_equals(token.as_bytes(), presented.as_bytes());
            }
            if !matched {
                return Err(Diagnostic::error(
                    codes::INBOUND_REJECTED_AUTH,
                    format!("Channel '{}' rejected bearer token.", channel.channel_name),
                ));
            }
            Ok(())
        }
    }
}

fn extract_presented_key(headers: &HeaderMap, header_name: &str) -> Option<String> {
    if let Some(custom) = headers.get(header_name).and_then(|v| v.to_str().ok()) {
        let trimmed = custom.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    let authz = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())?
        .trim();
    let prefix = "ApiKey ";
    if authz.len() > prefix.len() && authz[..prefix.len()].eq_ignore_ascii_case(prefix) {
        return Some(authz[prefix.len()..].trim().to_string());
    }
    None
}

/// Extract the token from `Authorization: Bearer <token>` (case-insensitive scheme).
fn extract_bearer_token(headers: &HeaderMap) -> Option<String> {
    let authz = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())?
        .trim();
    let prefix = "Bearer ";
    if authz.len() > prefix.len() && authz[..prefix.len()].eq_ignore_ascii_case(prefix) {
        let token = authz[prefix.len()..].trim();
        if !token.is_empty() {
            return Some(token.to_string());
        }
    }
    None
}

// ---- idempotency key ---------------------------------------------------------------------------

/// `IdempotencyKeyExtractor` port: the channel's configured header (explicit) → the
/// extracted CloudEvent `id` (explicit) → SHA-256(body) truncated to 32 hex chars
/// (the transport fallback; NOT an explicit event id, so it never drives inbox dedup).
fn resolve_idempotency_key(
    channel: &HttpChannel,
    headers: &HeaderMap,
    ce_id: Option<&str>,
    body: &[u8],
) -> (String, bool) {
    if let Some(header) = &channel.idempotency_key_header {
        if let Some(v) = headers.get(header.as_str()).and_then(|v| v.to_str().ok()) {
            if !v.trim().is_empty() {
                return (v.trim().to_string(), true);
            }
        }
    }
    if let Some(id) = ce_id {
        if !id.trim().is_empty() {
            return (id.trim().to_string(), true);
        }
    }
    (sha256_truncated(body), false)
}

/// SHA-256 of the body, truncated to 32 hex characters (the hashing rule).
pub fn sha256_truncated(body: &[u8]) -> String {
    let digest = Sha256::digest(body);
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    hex[..32.min(hex.len())].to_string()
}

// ---- problem rendering ----------------------------------------------------------------------

/// The diagnostic-code → HTTP status mapping.
/// Map a diagnostic code to its HTTP status.
///
/// The `SUTRA.INBOUND.*` prefix is NOT one status class — it mixes the caller's fault (a document
/// that fails its schema), load shedding (quota, capacity) and the deployment's own fault (a codec
/// that is not there, a handler that is ambiguous). Only the last of those is a 5xx, so the codes
/// are mapped deliberately and anything unlisted keeps the fail-safe 500: a wrong 4xx tells a
/// caller not to retry something that would have succeeded, which is worse than an honest 500.
/// A diagnostic code an extension declares as the CALLER's fault: the request named something
/// that cannot be honoured (a refused reference, a malformed request body), so retrying the same
/// request cannot succeed. An extension registers each such code next to its definition with
/// `inventory::submit!`; the core names none of them. The HTTP transport answers a failure
/// caused by one of these codes `422 Unprocessable Content` instead of `500`, carrying the code
/// itself so the caller sees the real cause.
pub struct CallerFaultCode {
    /// The stable `SUTRA.*` code.
    pub code: &'static str,
}

inventory::collect!(CallerFaultCode);

/// Whether `code` is registered as a [`CallerFaultCode`].
pub fn is_caller_fault(code: &str) -> bool {
    inventory::iter::<CallerFaultCode>
        .into_iter()
        .any(|registered| registered.code == code)
}

/// The problem a dead-lettered inbound answers: the cause's code and message (the message names
/// the failing reference or step, never payload content), the status that cause deserves, and
/// the at-most-once incident code under `incident` — the caller learns both why it failed and
/// that the message was consumed rather than queued for redelivery.
fn dead_letter_problem(incident: &str, cause_code: &str, detail: String) -> (u16, Diagnostic) {
    let code = if cause_code.trim().is_empty() {
        incident
    } else {
        cause_code
    };
    let diagnostic = Diagnostic::error(code, detail).with_attribute("incident", incident);
    (status_for_code(code), diagnostic)
}

/// Read a request body, refusing it with 413 (`SUTRA.INBOUND.BODY_TOO_LARGE`) once it passes
/// the channel's ceiling: at once when `Content-Length` already says so, otherwise as soon as
/// the streamed bytes cross it. A body that breaks off mid-read is a 400.
async fn read_body(
    channel: &HttpChannel,
    headers: &HeaderMap,
    body: axum::body::Body,
    engine_max_body_bytes: usize,
) -> Result<Bytes, (u16, Diagnostic)> {
    let limit = channel.max_body_bytes.unwrap_or(engine_max_body_bytes);
    let too_large = || {
        (
            413,
            Diagnostic::error(
                codes::INBOUND_BODY_TOO_LARGE,
                format!(
                    "Request body exceeds the {limit}-byte limit of channel '{}' \
                     (sutra.http.max-body-bytes, or the channel's {CHANNEL_MAX_BODY_BYTES_KEY})",
                    channel.channel_name
                ),
            )
            .with_attribute("limitBytes", limit.to_string()),
        )
    };
    let declared = headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    if declared.is_some_and(|len| len > limit as u64) {
        return Err(too_large());
    }
    match axum::body::to_bytes(body, limit).await {
        Ok(bytes) => Ok(bytes),
        Err(e) => {
            let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&e);
            while let Some(err) = source {
                if err.is::<http_body_util::LengthLimitError>() {
                    return Err(too_large());
                }
                source = err.source();
            }
            Err((
                400,
                Diagnostic::error(
                    codes::INBOUND_BODY_UNREADABLE,
                    format!("Request body could not be read: {e}"),
                ),
            ))
        }
    }
}

fn status_for_code(code: &str) -> u16 {
    match code {
        codes::INBOUND_REJECTED_AUTH => return 401,
        // The caller's document failed its contract — `reject` at intake, or an unhandled
        // `error` posture. Their file, their fix; a retry of the same bytes cannot succeed.
        codes::INBOUND_VALIDATION_REJECT | codes::INBOUND_VALIDATION_ERROR => return 400,
        codes::INBOUND_PAYLOAD_TOO_LARGE | codes::INBOUND_BODY_TOO_LARGE => return 413,
        // A correlation alias this message would bind is already held by another instance.
        codes::INBOUND_ALIAS_CONFLICT_REJECT => return 409,
        // Load shedding, not failure: the request was well formed and may succeed later.
        codes::INBOUND_QUOTA_EXCEEDED_RATE | codes::INBOUND_QUOTA_EXCEEDED_CONCURRENT => {
            return 429
        }
        codes::INBOUND_CHANNEL_AT_CAPACITY | codes::INBOUND_POOL_EXHAUSTED => return 503,
        // Nothing ran: the delivery could not be checked for a duplicate, so it is refused until
        // it can be. The sender retries with the same id.
        codes::INBOUND_DEDUP_CHECK_UNAVAILABLE | codes::INBOUND_DEDUP_IN_DOUBT => return 503,
        // A data task's database was unreachable: nothing was committed, and the same request
        // succeeds once it is back.
        sutra_executor::codes::RUNTIME_DATASTORE_UNAVAILABLE => return 503,
        // The audit of a step could not be made durable: no pass starts, and a step that was
        // refused at its commit changed nothing.
        crate::audit_spool::AUDIT_SPOOL_SYNC_FAILED => return 503,
        _ => {}
    }
    if code.starts_with("SUTRA.INBOUND.REJECTED.") {
        return 400;
    }
    if code.starts_with("SUTRA.RESOLVE.") {
        return 404;
    }
    // An extension's code for a request that cannot be honoured as sent.
    if is_caller_fault(code) {
        return 422;
    }
    500
}

/// The RFC 7807 problem document, rendered in the format the CALLER speaks.
///
/// The document's *model* is unchanged and remains the contract — `type`, `title`, `status`,
/// `detail`, `code`, `attributes`. What varies is the syntax it is serialised in, chosen from the
/// inbound content-type exactly as a reply is: a client
/// that posted `text/csv` should not get JSON back mid-conversation, and for a batch of per-cell
/// violations a table is the more usable answer — the sender can diff it against the file they
/// posted. `application/problem+json` stays the default and the fallback for any inbound whose
/// format cannot render one.
fn problem_response(status: u16, diagnostic: &Diagnostic, inbound: Option<&str>) -> Response {
    let (content_type, bytes) = render_problem(status, diagnostic, inbound);
    response_with(
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        &content_type,
        bytes,
    )
}

/// The problem document's fields, as an ordered name→text map — the one model every rendering
/// serialises. `attributes` are flattened in (a csv row and an xml element have nowhere to nest a
/// sub-object, and the flattened form loses nothing: the keys are already unique).
fn problem_fields(status: u16, diagnostic: &Diagnostic) -> Vec<(String, String)> {
    let mut fields = vec![
        (
            "type".to_string(),
            format!("urn:bpm:diag:{}", diagnostic.code),
        ),
        ("title".to_string(), diagnostic.code.clone()),
        ("status".to_string(), status.to_string()),
        ("detail".to_string(), diagnostic.message.clone()),
        ("code".to_string(), diagnostic.code.clone()),
    ];
    for (k, v) in &diagnostic.attributes {
        fields.push((k.clone(), v.clone()));
    }
    fields
}

/// Serialise the problem document in the caller's format, returning `(content-type, bytes)`.
fn render_problem(
    status: u16,
    diagnostic: &Diagnostic,
    inbound: Option<&str>,
) -> (String, Vec<u8>) {
    let fields = problem_fields(status, diagnostic);
    let is = |patterns: &[&str]| {
        let patterns: Vec<String> = patterns.iter().map(|s| s.to_string()).collect();
        inbound
            .map(str::trim)
            .filter(|c| !c.is_empty())
            .is_some_and(|ct| crate::content_type::accepts(&patterns, Some(ct)))
    };

    if is(&["text/csv", "application/csv"]) {
        // One row per field: a `name,value` table. For a batch rejection the caller gets the
        // issue list in the same shape as the file they sent.
        let rows: Vec<serde_json::Value> = fields
            .iter()
            .map(|(k, v)| serde_json::json!({ "field": k.clone(), "value": v.clone() }))
            .collect();
        // Reached through the SPI's built-in format registry, not by depending on the concrete
        // format crate: `sutra-channels` resolves formats by name through the pull registry, and
        // that layering is deliberate. A binary that did not link the csv format simply falls
        // through to the JSON rendering below — the fail-safe, not a failure.
        if let Some(csv) = sutra_codec_spi::builtin_formats()
            .into_iter()
            .find(|f| f.name == "csv")
        {
            if let Ok(bytes) = csv.codec.encode(
                &sutra_codec_spi::CodecValue::Json(serde_json::Value::Array(rows)),
                Some("text/csv"),
            ) {
                return ("text/csv".to_string(), bytes);
            }
        }
    } else if is(&["application/xml", "text/xml", "application/*+xml"]) {
        let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?><problem>");
        for (k, v) in &fields {
            xml.push_str(&format!("<{k}>{}</{k}>", xml_escape(v)));
        }
        xml.push_str("</problem>");
        return ("application/problem+xml".to_string(), xml.into_bytes());
    } else if is(&["application/yaml", "application/x-yaml", "text/yaml"]) {
        let mut yaml = String::new();
        for (k, v) in &fields {
            yaml.push_str(&format!("{k}: {}\n", yaml_scalar(v)));
        }
        return ("application/problem+yaml".to_string(), yaml.into_bytes());
    }
    (
        "application/problem+json".to_string(),
        problem_json(status, diagnostic),
    )
}

/// Minimal XML text escaping for the problem rendering (the values are diagnostic text, never
/// markup, so the five predefined entities are the whole job).
fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

/// A YAML scalar: always double-quoted, so a value carrying `:`/`#`/a newline stays one scalar.
fn yaml_scalar(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// RFC 7807 `application/problem+json` — the small, stable shape, and the default rendering.
fn problem_json(status: u16, diagnostic: &Diagnostic) -> Vec<u8> {
    let mut body = serde_json::Map::new();
    body.insert(
        "type".to_string(),
        serde_json::Value::String(format!("urn:bpm:diag:{}", diagnostic.code)),
    );
    body.insert(
        "title".to_string(),
        serde_json::Value::String(diagnostic.code.clone()),
    );
    body.insert("status".to_string(), serde_json::Value::from(status));
    body.insert(
        "detail".to_string(),
        serde_json::Value::String(diagnostic.message.clone()),
    );
    body.insert(
        "code".to_string(),
        serde_json::Value::String(diagnostic.code.clone()),
    );
    if !diagnostic.attributes.is_empty() {
        body.insert(
            "attributes".to_string(),
            serde_json::Value::Object(
                diagnostic
                    .attributes
                    .iter()
                    .map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone())))
                    .collect(),
            ),
        );
    }
    serde_json::to_vec(&serde_json::Value::Object(body)).unwrap_or_default()
}

fn copy_headers(headers: &HeaderMap) -> std::collections::BTreeMap<String, String> {
    let mut out = std::collections::BTreeMap::new();
    for (name, value) in headers {
        if let Ok(v) = value.to_str() {
            out.entry(name.as_str().to_string())
                .and_modify(|existing: &mut String| {
                    existing.push(',');
                    existing.push_str(v);
                })
                .or_insert_with(|| v.to_string());
        }
    }
    out
}

fn now_rfc3339() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

#[cfg(test)]
mod local_channel_tests {

    // ---- a dead-lettered inbound names its cause ------------------------------------------

    inventory::submit! { super::CallerFaultCode { code: "SUTRA.TEST.REFERENCE.REFUSED" } }

    #[test]
    fn a_delivery_refused_by_the_dedup_check_answers_a_retryable_status() {
        assert_eq!(status_for_code(codes::INBOUND_DEDUP_CHECK_UNAVAILABLE), 503);
        assert_eq!(status_for_code(codes::INBOUND_DEDUP_IN_DOUBT), 503);
        assert_eq!(
            status_for_code(crate::audit_spool::AUDIT_SPOOL_SYNC_FAILED),
            503
        );
        assert_eq!(
            status_for_code(sutra_executor::codes::RUNTIME_DATASTORE_UNAVAILABLE),
            503
        );
    }

    /// A failure the caller caused answers 422 with that cause's code; the at-most-once incident
    /// code rides along. An unclassified cause stays a 500, still naming the cause.
    #[test]
    fn a_dead_lettered_inbound_answers_with_its_cause_and_a_fitting_status() {
        let (status, d) = dead_letter_problem(
            codes::INBOUND_NON_IDEMPOTENT_FAILURE,
            "SUTRA.TEST.REFERENCE.REFUSED",
            "'s3://bucket/missing.wav' does not exist".to_string(),
        );
        assert_eq!(status, 422);
        assert_eq!(d.code, "SUTRA.TEST.REFERENCE.REFUSED");
        assert_eq!(d.message, "'s3://bucket/missing.wav' does not exist");
        assert_eq!(
            d.attributes.get("incident").map(String::as_str),
            Some(codes::INBOUND_NON_IDEMPOTENT_FAILURE)
        );

        let (status, d) = dead_letter_problem(
            codes::INBOUND_NON_IDEMPOTENT_FAILURE,
            "SUTRA.RUNTIME.TASK.UNCAUGHT",
            "task failed".to_string(),
        );
        assert_eq!(status, 500);
        assert_eq!(d.code, "SUTRA.RUNTIME.TASK.UNCAUGHT");
    }

    // ---- R4: the problem document is rendered in the caller's format ------------------------

    fn diag() -> Diagnostic {
        Diagnostic::error(codes::INBOUND_VALIDATION_REJECT, "row 3 is malformed")
            .with_attribute("issueCount", "1")
    }

    #[test]
    fn problem_defaults_to_json_and_stays_rfc_7807() {
        for inbound in [
            None,
            Some("application/json"),
            Some("application/vnd.x+json"),
        ] {
            let (ct, bytes) = render_problem(400, &diag(), inbound);
            assert_eq!(ct, "application/problem+json", "inbound {inbound:?}");
            let v: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
            assert_eq!(v["status"], 400);
            assert_eq!(v["code"], codes::INBOUND_VALIDATION_REJECT);
            assert_eq!(v["detail"], "row 3 is malformed");
            // The MODEL is unchanged: attributes stay nested on the JSON rendering.
            assert_eq!(v["attributes"]["issueCount"], "1");
        }
    }

    /// Regression: every intake reject fell through to 500 unless its code carried the literal
    /// `REJECTED.` segment. `SUTRA.INBOUND.VALIDATION_REJECT` does not, so a CSV batch refused for
    /// three bad cells answered `500 Internal Server Error` — the engine claiming its own fault
    /// for the caller's malformed file, and telling every well-behaved client that the identical
    /// bytes were worth retrying.
    #[test]
    fn a_caller_fault_is_a_4xx_and_only_an_engine_fault_is_a_500() {
        assert_eq!(status_for_code(codes::INBOUND_VALIDATION_REJECT), 400);
        assert_eq!(status_for_code(codes::INBOUND_VALIDATION_ERROR), 400);
        assert_eq!(status_for_code(codes::INBOUND_REJECTED_AUTH), 401);
        assert_eq!(status_for_code(codes::INBOUND_ALIAS_CONFLICT_REJECT), 409);
        assert_eq!(status_for_code(codes::INBOUND_PAYLOAD_TOO_LARGE), 413);
        assert_eq!(status_for_code(codes::INBOUND_QUOTA_EXCEEDED_RATE), 429);
        assert_eq!(status_for_code(codes::INBOUND_CHANNEL_AT_CAPACITY), 503);
        assert_eq!(status_for_code(codes::INBOUND_POOL_EXHAUSTED), 503);
        // The deployment's own fault stays a 500 — the caller can do nothing about either.
        assert_eq!(status_for_code(codes::INBOUND_CODEC_NOT_FOUND), 500);
        assert_eq!(status_for_code(codes::INBOUND_AMBIGUOUS_HANDLER), 500);
        assert_eq!(status_for_code("SUTRA.SOMETHING.UNMAPPED"), 500);
    }

    #[test]
    fn a_csv_caller_gets_the_problem_as_a_table() {
        let (ct, bytes) = render_problem(400, &diag(), Some("text/csv; charset=utf-8"));
        assert_eq!(ct, "text/csv");
        let text = String::from_utf8(bytes).expect("utf-8");
        // A `field,value` table: one row per problem field, diffable against what was posted.
        assert!(text.starts_with("field,value\n"), "got: {text}");
        assert!(text.contains("detail,row 3 is malformed"), "got: {text}");
        assert!(text.contains(&format!("code,{}", codes::INBOUND_VALIDATION_REJECT)));
        // Attributes flatten in — a csv row has nowhere to nest a sub-object.
        assert!(text.contains("issueCount,1"), "got: {text}");
    }

    #[test]
    fn an_xml_caller_gets_problem_xml_with_escaped_text() {
        let diagnostic = Diagnostic::error(codes::INBOUND_VALIDATION_REJECT, "a < b & c");
        let (ct, bytes) = render_problem(400, &diagnostic, Some("application/xml"));
        assert_eq!(ct, "application/problem+xml");
        let text = String::from_utf8(bytes).expect("utf-8");
        assert!(text.contains("<problem>"), "got: {text}");
        assert!(text.contains("<status>400</status>"), "got: {text}");
        assert!(
            text.contains("<detail>a &lt; b &amp; c</detail>"),
            "diagnostic text must be escaped, not injected as markup: {text}"
        );
    }

    #[test]
    fn a_yaml_caller_gets_problem_yaml_with_quoted_scalars() {
        let (ct, bytes) = render_problem(400, &diag(), Some("application/yaml"));
        assert_eq!(ct, "application/problem+yaml");
        let text = String::from_utf8(bytes).expect("utf-8");
        assert!(text.contains("status: \"400\""), "got: {text}");
        // Quoted, so a value carrying ':' or '#' cannot break the document.
        assert!(
            text.contains("detail: \"row 3 is malformed\""),
            "got: {text}"
        );
    }

    #[test]
    fn an_unrenderable_inbound_format_falls_back_to_problem_json() {
        // raw bytes / an unknown media type: there is no sensible rendering, so the default holds.
        let (ct, _) = render_problem(500, &diag(), Some("application/octet-stream"));
        assert_eq!(ct, "application/problem+json");
    }
    use super::*;
    use crate::config::{ChannelBinding, ChannelDefinition, Namespace};
    use sutra_executor::DeploymentId;

    fn channel(name: &str, transport: &str, auth_scheme: Option<&str>) -> ChannelDefinition {
        ChannelDefinition {
            binding: ChannelBinding::new(
                name,
                Namespace::new("acme", "pay", "v1"),
                DeploymentId::unresolved(),
                "opaque",
            ),
            transport: Some(transport.to_string()),
            bind_spec: None,
            codec: None,
            cloud_events_mode: None,
            auth_scheme: auth_scheme.map(str::to_string),
            idempotency_key_header: None,
            payload_cap_bytes: None,
            properties: std::collections::BTreeMap::new(),
        }
    }

    #[test]
    fn a_local_inbound_channel_mounts_no_http_route_and_bypasses_the_auth_mandate() {
        // A `transport: local` inbound channel declares NO auth scheme; the HTTP transport
        // skips it entirely (it is not `transport: http`), so no route is mounted (no
        // external listener) AND the HTTP auth mandate never fires.
        let local = channel("demoflow-in", "local", None);
        let routes =
            http_routes_of(&[local]).expect("transport: local bypasses the HTTP auth mandate");
        assert!(
            routes.0.is_empty(),
            "no HTTP route is mounted for a transport: local channel"
        );

        // Contrast: an HTTP inbound channel with no auth scheme fails the auth mandate closed.
        let http_no_auth = channel("sender-in", "http", None);
        assert!(http_routes_of(&[http_no_auth]).is_err());
    }
}

/// The lane mailbox's continuation queue (0.6.5).
#[cfg(test)]
mod lane_queue_tests {
    use super::*;

    fn request(instance: &str) -> EngineRequest {
        let (respond, _) = tokio::sync::oneshot::channel();
        EngineRequest::FailChannelCall {
            fire: crate::dispatch::ChannelCallPoisonFire {
                deployment: crate::DeploymentId::of("dep-0000000000000000000000d1").expect("id"),
                instance_id: instance.to_string(),
                node_id: "Call".to_string(),
            },
            respond,
        }
    }

    fn fake_handle() -> (EngineHandle, ShardReceiver) {
        let router = Arc::new(ShardRouterMetrics::new(1));
        let (tx, rx) = shard_queue(None, router.lane(0), LaneStop::default().stop.subscribe());
        let handle = EngineHandle {
            shards: Arc::from(vec![tx]),
            arrival: Arc::new(AtomicUsize::new(0)),
            metrics: router,
            connectivity: Default::default(),
            transport_audit: Default::default(),
            scope: Default::default(),
            intake: Default::default(),
            http_max_body_bytes: None,
            stop: Default::default(),
        };
        (handle, rx)
    }

    fn inbound(module_key: &str, channel: &str) -> InboundMessage {
        InboundMessage {
            tenant: "acme".to_string(),
            module_key: module_key.to_string(),
            channel: channel.to_string(),
            headers: Default::default(),
            body: Vec::new().into(),
            content_type: None,
            idempotency_key: String::new(),
            explicit_event_id: false,
            received_at: "2026-12-01T00:00:00Z".to_string(),
            cloud_event: None,
        }
    }

    #[test]
    fn an_intake_key_leaves_the_version_out() {
        assert_eq!(
            IntakeKey::of("acme/pay/v1", "in"),
            IntakeKey::of("acme/pay/v2", "in")
        );
        assert_ne!(
            IntakeKey::of("acme/pay/v1", "in"),
            IntakeKey::of("other/pay/v1", "in")
        );
        assert_ne!(
            IntakeKey::of("acme/pay/v1", "in"),
            IntakeKey::of("acme/pay/v1", "out")
        );
        for module_key in ["unlabeled/pay", "acme/unlabeled"] {
            assert_ne!(
                IntakeKey::of(&format!("{module_key}/v1"), "in"),
                IntakeKey::of(&format!("{module_key}/v2"), "in"),
                "{module_key}"
            );
        }
    }

    #[tokio::test]
    async fn a_message_in_a_lane_is_counted() {
        let (handle, mut rx) = fake_handle();
        let gauge = handle.intake();
        let key = IntakeKey::of("acme/pay/v2", "in");
        let lane = async {
            let request = rx.recv().await.expect("queued");
            assert_eq!(gauge.on_channels([&key, &key]), 1, "each channel once");
            // Dropping the request answers the caller with an error.
            drop(request);
        };
        let (answer, ()) = tokio::join!(handle.dispatch(inbound("acme/pay/v1", "in")), lane);
        assert!(answer.is_err());
        assert_eq!(gauge.on_channels([&key]), 0);
        assert!(gauge.counts().is_empty(), "an entry at zero is removed");
    }

    #[tokio::test]
    async fn a_message_whose_caller_went_away_is_still_counted() {
        let (handle, mut rx) = fake_handle();
        let gauge = handle.intake();
        let key = IntakeKey::of("acme/pay/v1", "in");
        let caller = tokio::spawn({
            let handle = handle.clone();
            async move { handle.dispatch(inbound("acme/pay/v1", "in")).await }
        });
        let request = rx.recv().await.expect("queued");
        caller.abort();
        assert!(caller.await.expect_err("aborted").is_cancelled());
        assert_eq!(gauge.on_channels([&key]), 1, "the lane still works on it");
        drop(request);
        assert_eq!(gauge.on_channels([&key]), 0);
    }

    #[test]
    fn the_gauge_counts_down_on_a_panic() {
        let gauge = Arc::new(IntakeGauge::default());
        let key = IntakeKey::of("acme/pay/v1", "in");
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let guard = gauge.enter(key.clone());
            let _clone = guard.clone();
            assert_eq!(gauge.on_channels([&key]), 1);
            panic!("the lane's work fails");
        }));
        assert!(unwound.is_err());
        assert_eq!(gauge.on_channels([&key]), 0);
    }

    fn instance_of(request: EngineRequest) -> String {
        match request {
            EngineRequest::FailChannelCall { fire, .. } => fire.instance_id,
            _ => panic!("unexpected request"),
        }
    }

    #[tokio::test]
    async fn a_cycle_named_from_outside_is_not_taken() {
        let router = Arc::new(ShardRouterMetrics::new(1));
        let (tx, mut rx) = shard_queue(None, router.lane(0), LaneStop::default().stop.subscribe());
        let handle = EngineHandle {
            shards: Arc::from(vec![tx]),
            arrival: Arc::new(AtomicUsize::new(0)),
            metrics: router,
            connectivity: Default::default(),
            transport_audit: Default::default(),
            scope: Default::default(),
            intake: Default::default(),
            http_max_body_bytes: None,
            stop: Default::default(),
        };
        let message = || InboundMessage {
            tenant: "acme".to_string(),
            module_key: "acme/pay/v1".to_string(),
            channel: "in".to_string(),
            headers: std::collections::BTreeMap::from([
                ("X-Sutra-Coverage-CYCLE".to_string(), "2026-12".to_string()),
                ("x-other".to_string(), "kept".to_string()),
            ]),
            body: Vec::new().into(),
            content_type: None,
            idempotency_key: String::new(),
            explicit_event_id: false,
            received_at: "2026-12-01T00:00:00Z".to_string(),
            cloud_event: None,
        };
        // What the lane receives: whether it names a cycle. The request is then dropped, which
        // answers the caller with an error.
        async fn received(rx: &mut ShardReceiver) -> bool {
            let message = match rx.recv().await.expect("queued") {
                EngineRequest::Dispatch { message, .. }
                | EngineRequest::DispatchDeferred { message, .. } => message,
                _ => panic!("unexpected request"),
            };
            assert!(message.headers.contains_key("x-other"));
            message
                .headers
                .keys()
                .any(|n| n.eq_ignore_ascii_case(sutra_executor::COVERAGE_CYCLE_HEADER))
        }

        let (_, named) = tokio::join!(handle.dispatch(message()), received(&mut rx));
        assert!(!named, "dispatch");
        let (frames, _keep) = tokio::sync::mpsc::unbounded_channel();
        let (_, named) = tokio::join!(
            handle.dispatch_streaming(message(), frames),
            received(&mut rx)
        );
        assert!(!named, "dispatch_streaming");
        let settle = crate::source::DeferredSettle {
            ack: Box::new(|| {}),
            nack: Box::new(|| {}),
        };
        let (_, named) = tokio::join!(
            handle.dispatch_deferred(message(), settle),
            received(&mut rx)
        );
        assert!(!named, "dispatch_deferred");
        let (_, named) = tokio::join!(handle.dispatch_continuation(message()), received(&mut rx));
        assert!(named, "dispatch_continuation");
    }

    /// Continuations are served before queued intake; each queue stays FIFO; both drain.
    #[tokio::test]
    async fn continuations_are_served_before_intake_and_each_queue_stays_fifo() {
        let metrics = ShardRouterMetrics::new(1).lane(0);
        for capacity in [None, Some(8)] {
            let (tx, mut rx) = shard_queue(
                capacity,
                Arc::clone(&metrics),
                LaneStop::default().stop.subscribe(),
            );
            tx.send(request("intake-1")).await.unwrap();
            tx.send(request("intake-2")).await.unwrap();
            tx.send_priority(request("cont-1")).unwrap();
            tx.send_priority(request("cont-2")).unwrap();
            let mut order = Vec::new();
            for _ in 0..4 {
                order.push(instance_of(rx.recv().await.unwrap()));
            }
            assert_eq!(order, ["cont-1", "cont-2", "intake-1", "intake-2"]);
            drop(tx);
            assert!(
                rx.recv().await.is_none(),
                "the lane exits once every sender is gone"
            );
        }
    }
}

#[cfg(test)]
mod body_ceiling_tests {
    use super::*;

    fn handle() -> EngineHandle {
        EngineHandle {
            shards: Arc::from(Vec::new()),
            arrival: Arc::new(AtomicUsize::new(0)),
            metrics: Arc::new(ShardRouterMetrics::new(1)),
            connectivity: Default::default(),
            transport_audit: Default::default(),
            scope: Default::default(),
            intake: Default::default(),
            http_max_body_bytes: None,
            stop: Default::default(),
        }
    }

    #[test]
    fn two_handles_keep_their_own_body_ceiling() {
        let small = handle().with_http_max_body_bytes(4096);
        let large = handle().with_http_max_body_bytes(8 * 1024 * 1024);
        assert_eq!(small.http_max_body_bytes(), 4096);
        assert_eq!(large.http_max_body_bytes(), 8 * 1024 * 1024);
        assert_eq!(handle().http_max_body_bytes(), http_max_body_bytes());
    }
}
