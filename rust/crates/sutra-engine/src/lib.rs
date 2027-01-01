//! The Rust engine binary, fully assembled. One boot wires: config (`sutra.*` keys
//! from env/file, canonical `SUTRA_*` env names), the legacy directory-tree resource
//! loader, the engine-internal persistence layer (the engine's own tables + the vendored
//! migration SQL), the module-owned `sql` data stores, the executor registries, the channel
//! intake (HTTP transport + structural codecs + DMN validators), the durable suspend→resume
//! bridge (snapshot v2 + the transactional step primitive), `/sutra/health/live` +
//! `/sutra/health/ready`, and structured JSON logging to stdout.
#![forbid(unsafe_code)]

pub mod admin;
pub(crate) mod admin_audit;
pub mod assembly;
pub(crate) mod audit_clear;
mod audit_engines;
pub(crate) mod audit_hand_over;
pub(crate) mod audit_otel;
pub mod audit_owner;
pub(crate) mod audit_recovery;
pub(crate) mod audit_redaction;
pub mod audit_sinks;
pub mod bridge;
pub mod capacity;
pub mod claim_keeper;
pub mod concurrency;
pub mod config;
pub mod deploy;
pub mod deployment_facts;
pub mod envref;
pub mod external_task;
pub mod media;
pub mod migrate;
pub mod otel;
pub mod outbox;
pub mod rls_check;
pub mod running_lease;
pub mod server;
pub mod snapshot_values;
pub(crate) mod step_database;
mod step_outcome;
pub mod stores;
pub mod sweeper;
pub mod test_clock;
pub mod timer;
pub mod transport_audit;
pub mod xslt;

/// The DB-lease leader election + intake adapter moved DOWN to `sutra-transport-spi`
/// (domain-neutrality refactor). Re-exported at the historical `sutra_engine::leadership`
/// path so callers (the timer election in `server`, the broker leadership IT) are unchanged.
pub use sutra_transport_spi::leadership;

/// Install ring as the process-wide rustls crypto provider. Idempotent; called by
/// [`otel::init`] and [`serve`] so every TLS client the engine builds — its own and any
/// library's that asks rustls for the default — uses ring. The build links rustls with two
/// providers (the SQL Server driver enables aws-lc-rs), and with two compiled in rustls has no
/// implicit default, so without this a library calling `ClientConfig::builder()` would panic.
/// A distribution with its own `main` gets this through those two entry points.
pub fn install_tls_provider() {
    // Err = a provider is already installed (ours or the embedding binary's): keep it.
    let _ = rustls::crypto::ring::default_provider().install_default();
}

pub use config::{DeploymentSourceKind, EngineConfig, EngineShardConfig, OutboxTuning};
pub use otel::{Telemetry, TelemetryConfig};
pub use server::{serve, RunningEngine};
pub use sweeper::{StuckInstanceScanner, StuckInstanceScannerConfig, INSTANCE_SWEEPER_ROLE};
pub use test_clock::{fast_forward_until, TestClock};
pub use timer::{
    spawn_timer_poller, TimerPollerConfig, TimerWorkCounters, TimerWorkSnapshot, TIMER_LEADER_ROLE,
};

/// The engine's work counts, both background loops at once: the outbox dispatcher's claims,
/// sends and deliveries, and the timer poller's claims and fires. Read it with
/// [`RunningEngine::work_counters`]; subtract two for the work done in between. A loop the
/// engine did not start (no persistence) reads all zeros.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EngineWorkSnapshot {
    /// The outbox dispatcher's counts.
    pub outbox: sutra_channels::OutboxWorkSnapshot,
    /// The timer poller's counts.
    pub timer: TimerWorkSnapshot,
}

impl std::ops::Sub for EngineWorkSnapshot {
    type Output = EngineWorkSnapshot;

    /// The work done between `rhs` (earlier) and `self` (later).
    fn sub(self, rhs: EngineWorkSnapshot) -> EngineWorkSnapshot {
        EngineWorkSnapshot {
            outbox: self.outbox - rhs.outbox,
            timer: self.timer - rhs.timer,
        }
    }
}
