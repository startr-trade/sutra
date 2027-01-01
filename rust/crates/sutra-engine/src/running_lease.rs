//! The lease by which a running engine says in its database that it runs.
//!
//! An engine's in-flight markers and pool slots name it by its replica id, and a replica id
//! begins with the host's name, which two engines can share: two processes on one host,
//! containers on the host's network, containers given one host name. So a holder of the same
//! host is not thereby an earlier process that is dead. Each engine holds the lease
//! `engine:<replica id>` for as long as it runs, and the sweeps spare whoever holds one.

use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use sutra_persistence::stores::{LeaseStore, PgLeaseStore};
use tokio::runtime::Handle;
use tracing::warn;

/// How long one take of the lease lasts, and how long the lease must have been held without a
/// gap before its holder judges the others.
const TERM: Duration = Duration::from_secs(30);

/// How often the lease is taken again.
const RENEW_EVERY: Duration = Duration::from_secs(10);

/// Since when the lease has been held without a gap, and when it was last taken.
#[derive(Debug, Clone, Copy)]
struct LeaseTenure {
    since: Instant,
    renewed: Instant,
}

impl LeaseTenure {
    /// A take sent at `sent` succeeded at `answered`. Where the lease may have run out in
    /// between, the term starts anew.
    fn renew(&mut self, sent: Instant, answered: Instant, term: Duration) {
        if answered.duration_since(self.renewed) > term {
            self.since = answered;
        }
        self.renewed = sent;
    }

    fn judges(&self, now: Instant, term: Duration) -> bool {
        now.duration_since(self.renewed) <= term && now.duration_since(self.since) >= term
    }
}

/// The tenure is two instants that a panic cannot break half way.
fn locked(tenure: &Mutex<LeaseTenure>) -> MutexGuard<'_, LeaseTenure> {
    tenure.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A running engine's own lease, taken again until this value is dropped. It is not released
/// then but runs out, because a chain may still be ending.
#[derive(Debug)]
pub struct RunningLease {
    tenure: Arc<Mutex<LeaseTenure>>,
    term: Duration,
    task: tokio::task::AbortHandle,
}

impl RunningLease {
    /// Take the lease of the engine `replica_id` for 30 s, and start a task on `runtime` that
    /// takes it again every 10 s.
    pub async fn take(
        store: PgLeaseStore,
        replica_id: &str,
        runtime: &Handle,
    ) -> Result<RunningLease, String> {
        let name = format!("engine:{replica_id}");
        let holder = replica_id.to_owned();
        let take = move || {
            let (store, name, holder) = (store.clone(), name.clone(), holder.clone());
            async move {
                match store.try_acquire(&name, &holder, TERM).await {
                    Ok(Some(_)) => Ok(()),
                    Ok(None) => Err(format!("the lease {name} has another holder")),
                    Err(e) => Err(e.to_string()),
                }
            }
        };
        RunningLease::keep(take, TERM, RENEW_EVERY, runtime).await
    }

    async fn keep<T, F>(
        take: T,
        term: Duration,
        every: Duration,
        runtime: &Handle,
    ) -> Result<RunningLease, String>
    where
        T: Fn() -> F + Send + Sync + 'static,
        F: Future<Output = Result<(), String>> + Send + 'static,
    {
        let sent = Instant::now();
        take().await?;
        let tenure = Arc::new(Mutex::new(LeaseTenure {
            since: Instant::now(),
            renewed: sent,
        }));
        let kept = Arc::clone(&tenure);
        let task = runtime
            .spawn(async move {
                loop {
                    tokio::time::sleep(every).await;
                    let sent = Instant::now();
                    // A statement that never answers must not end the renewals.
                    let taken = tokio::time::timeout(every, take())
                        .await
                        .unwrap_or_else(|_| Err("no answer in time".to_owned()));
                    match taken {
                        Ok(()) => locked(&kept).renew(sent, Instant::now(), term),
                        Err(e) => warn!(
                            error = %e,
                            "the engine's running lease was not renewed; once it ends, another \
                             engine of this host takes what this one holds for left behind"
                        ),
                    }
                }
            })
            .abort_handle();
        Ok(RunningLease { tenure, term, task })
    }

    /// Whether the lease has been held without a gap for a whole term. Until then another
    /// engine may not have had the time to take its own again, so its holder must not be
    /// judged dead.
    pub fn judges(&self) -> bool {
        locked(&self.tenure).judges(Instant::now(), self.term)
    }
}

impl Drop for RunningLease {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    const TERM: Duration = Duration::from_millis(500);
    const EVERY: Duration = Duration::from_millis(50);

    /// A store that takes the lease unless told to fail, and counts the takes that worked.
    #[derive(Clone, Default)]
    struct FailingStore {
        failing: Arc<AtomicBool>,
        taken: Arc<AtomicUsize>,
    }

    impl FailingStore {
        async fn lease(&self) -> RunningLease {
            let store = self.clone();
            let take = move || {
                let store = store.clone();
                async move {
                    if store.failing.load(Ordering::SeqCst) {
                        return Err("the database is away".to_owned());
                    }
                    store.taken.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            };
            RunningLease::keep(take, TERM, EVERY, &Handle::current())
                .await
                .expect("the lease")
        }
    }

    async fn until(what: &str, done: impl Fn() -> bool) {
        let since = Instant::now();
        while !done() {
            assert!(since.elapsed() < Duration::from_secs(10), "never: {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn a_lease_judges_after_one_term() {
        let lease = FailingStore::default().lease().await;
        let taken = Instant::now();
        assert!(!lease.judges(), "just taken");
        until("the lease judges", || lease.judges()).await;
        assert!(taken.elapsed() >= TERM - EVERY);
    }

    #[tokio::test]
    async fn a_gap_starts_the_term_anew() {
        let store = FailingStore::default();
        let lease = store.lease().await;
        until("the lease judges", || lease.judges()).await;

        store.failing.store(true, Ordering::SeqCst);
        tokio::time::sleep(TERM + EVERY * 2).await;
        assert!(!lease.judges(), "the lease has run out");

        let before = store.taken.load(Ordering::SeqCst);
        store.failing.store(false, Ordering::SeqCst);
        until("the lease is taken again", || {
            store.taken.load(Ordering::SeqCst) > before
        })
        .await;
        // The count rises inside the take, a moment before the take is noted.
        tokio::time::sleep(EVERY).await;
        assert!(!lease.judges(), "held again, but only just");
        until("the lease judges again", || lease.judges()).await;
    }
}
