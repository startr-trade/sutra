//! Keeps fresh the claims of the instances this process is working on.
//!
//! A step commits only while its claim stands, so a task that runs longer than
//! `sutra.instance.claim-timeout` must not lose its instance to the sweep. The keeper stamps the
//! heartbeat of every claim held for a while, up to `sutra.instance.max-pass-duration`; past that
//! the sweep frees the instance, another replica may advance it, and the late step is refused.
//!
//! It runs on the server's runtime, not on a lane: a task may block its lane's thread. A pass
//! shorter than a quarter of the claim timeout causes no statement at all. It never takes a claim
//! back: the heartbeat is owner-scoped.

use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::PgPool;
use sutra_channels::{HeldClaims, HoldState};
use sutra_persistence::stores::{HeldRefresh, PgInstanceStore};
use sutra_persistence::{DeploymentId, PersistenceError};
use tokio::task::JoinHandle;
use tracing::{error, warn};
use uuid::Uuid;

/// One round: stamp the claims that are due. Answers how many rows were stamped. A claim that
/// cannot be refreshed does not keep the others from being refreshed; the first error is
/// answered.
pub async fn refresh_held_claims(
    claims: &HeldClaims,
    pool: &PgPool,
    older_than: Duration,
    limit: Option<Duration>,
) -> Result<u64, PersistenceError> {
    let due = claims.due(Instant::now(), older_than, limit);
    for claim in &due.over_limit {
        error!(
            instance = %claim.key.instance_id,
            deployment = %claim.key.deployment.value(),
            node = %claim.node,
            held_s = claim.held_for.as_secs(),
            "a pass has held its instance for longer than sutra.instance.max-pass-duration; the \
             claim is no longer kept, so another replica may take the instance and this pass's \
             step is then discarded"
        );
    }
    let store = PgInstanceStore::new(pool.clone());
    let mut stamped = 0;
    let mut failed = None;
    for claim in due.refresh {
        warn!(
            instance = %claim.key.instance_id,
            deployment = %claim.key.deployment.value(),
            node = %claim.node,
            held_s = claim.held_for.as_secs(),
            "a pass is still running; keeping its instance claim"
        );
        // Both came out of an engine that wrote them; a claim on anything else has no row.
        let (Ok(deployment), Ok(instance)) = (
            DeploymentId::new(claim.key.deployment.value()),
            Uuid::parse_str(&claim.key.instance_id),
        ) else {
            continue;
        };
        match store
            .heartbeat_held(&deployment, instance, &claim.key.owner, claim.read_at)
            .await
        {
            Ok(HeldRefresh::Stamped) => {
                claims.stamped(&claim.key, Instant::now());
                stamped += 1;
            }
            Ok(HeldRefresh::Lost) => claims.set_state(&claim.key, HoldState::Lost),
            Ok(HeldRefresh::Ended) => claims.set_state(&claim.key, HoldState::Ended),
            Ok(HeldRefresh::Unowned | HeldRefresh::Busy) => {}
            Err(e) => {
                failed.get_or_insert(e);
            }
        }
    }
    match failed {
        Some(e) => Err(e),
        None => Ok(stamped),
    }
}

/// Runs [`refresh_held_claims`] every quarter of the claim timeout, on the server's runtime.
pub fn spawn_claim_keeper(
    claims: Arc<HeldClaims>,
    pool: PgPool,
    claim_timeout: Duration,
    limit: Option<Duration>,
) -> JoinHandle<()> {
    let every = (claim_timeout / 4).max(Duration::from_millis(1));
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if let Err(e) = refresh_held_claims(&claims, &pool, every, limit).await {
                warn!(error = %e, "an instance claim could not be refreshed; trying again");
            }
        }
    })
}
