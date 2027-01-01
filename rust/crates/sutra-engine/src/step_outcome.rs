//! How an earlier attempt of a step commit ended, when its answer was lost.
//!
//! The row the step wrote cannot always tell: with zero retention the instance may have ended
//! since, and its row be gone. So each attempt's transaction id is kept, and the database is asked
//! how those transactions ended.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use sqlx::PgPool;
use tracing::warn;

/// The pause between two questions.
const PAUSE: Duration = Duration::from_secs(1);

/// SQLSTATE of an id the server has not reached: the transaction was lost in a crash.
const ID_NOT_REACHED: &str = "22023";

/// The transactions a step's attempts wrote the instance row in, oldest first.
#[derive(Default)]
pub(crate) struct StepAttempts(Mutex<Vec<String>>);

impl StepAttempts {
    pub(crate) fn push(&self, xid: &str) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(xid.to_string());
    }

    pub(crate) fn ids(&self) -> Vec<String> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EarlierAttempt {
    Committed,
    NotCommitted,
}

/// The verdict of the statuses `pg_xact_status` gave, one per id: any `committed` is
/// `Committed`; else any `in progress` is `None` (ask again); else `NotCommitted`. `None` in the
/// list is an id not reached.
fn verdict(statuses: &[Option<&str>]) -> Option<EarlierAttempt> {
    if statuses.contains(&Some("committed")) {
        Some(EarlierAttempt::Committed)
    } else if statuses.contains(&Some("in progress")) {
        None
    } else {
        Some(EarlierAttempt::NotCommitted)
    }
}

/// The status of each transaction of `ids`.
async fn statuses(pool: &PgPool, ids: &[String]) -> Result<Vec<Option<String>>, sqlx::Error> {
    let mut statuses = Vec::with_capacity(ids.len());
    for id in ids {
        let status: Result<Option<String>, sqlx::Error> =
            sqlx::query_scalar("SELECT pg_xact_status($1::xid8)::text")
                .bind(id)
                .fetch_one(pool)
                .await;
        statuses.push(match status {
            Ok(status) => status,
            Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some(ID_NOT_REACHED) => None,
            Err(e) => return Err(e),
        });
    }
    Ok(statuses)
}

/// Ask until there is a verdict or `deadline` passes (then `None`). A pause of 1 s lies between
/// two questions; an unreachable database is asked again.
pub(crate) async fn earlier_attempt(
    pool: &PgPool,
    ids: &[String],
    deadline: Instant,
) -> Option<EarlierAttempt> {
    loop {
        match statuses(pool, ids).await {
            Ok(found) => {
                let found: Vec<Option<&str>> = found.iter().map(Option::as_deref).collect();
                if let Some(verdict) = verdict(&found) {
                    return Some(verdict);
                }
            }
            Err(e) => warn!(error = %e, "the status of a step commit is unavailable"),
        }
        if Instant::now() + PAUSE >= deadline {
            return None;
        }
        tokio::time::sleep(PAUSE).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_verdict_over_earlier_attempts() {
        use EarlierAttempt::{Committed, NotCommitted};
        assert_eq!(verdict(&[]), Some(NotCommitted));
        assert_eq!(
            verdict(&[Some("aborted"), Some("aborted")]),
            Some(NotCommitted)
        );
        assert_eq!(verdict(&[None]), Some(NotCommitted), "not reached");
        assert_eq!(
            verdict(&[Some("aborted"), Some("committed"), Some("in progress")]),
            Some(Committed)
        );
        assert_eq!(verdict(&[Some("aborted"), Some("in progress")]), None);
    }
}
