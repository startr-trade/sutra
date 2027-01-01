//! The claims of the instances this process is working on.
//!
//! A step commits only while its own claim stands, so a claim has to stay fresh while a pass runs:
//! a task may take longer than `sutra.instance.claim-timeout`, and a synchronous chain waits for
//! its calls between turns. This registry says which claims to keep and since when; it makes no
//! database call. Whoever owns the database stamps the claims [`HeldClaims::due`] names.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use sutra_executor::DeploymentId;
use time::OffsetDateTime;

/// One claim: its owner and the instance it is on.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClaimKey {
    pub owner: String,
    pub deployment: DeploymentId,
    pub instance_id: String,
}

/// What is known of a held claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldState {
    Held,
    /// Another replica holds the claim or has advanced the instance.
    Lost,
    /// The instance has ended or is gone.
    Ended,
}

#[derive(Debug)]
struct Held {
    holds: u32,
    node: String,
    since: Instant,
    stamped: Instant,
    read_at: Option<OffsetDateTime>,
    state: HoldState,
    over_limit: bool,
}

/// The claims of the instances this process is working on: one for each running pass and one for
/// each synchronous chain, also while the chain waits for its calls.
#[derive(Debug, Default)]
pub struct HeldClaims {
    held: Mutex<HashMap<ClaimKey, Held>>,
}

/// The claims one round of refreshing is about.
#[derive(Debug, Default)]
pub struct DueClaims {
    /// To be stamped now.
    pub refresh: Vec<HeldClaim>,
    /// Passed the limit since the last call: no longer refreshed.
    pub over_limit: Vec<HeldClaim>,
}

/// One held claim as [`HeldClaims::due`] reports it.
#[derive(Debug, Clone)]
pub struct HeldClaim {
    pub key: ClaimKey,
    /// The node the pass started at.
    pub node: String,
    pub held_for: Duration,
    /// The row's `updated_at` as the pass read it.
    pub read_at: Option<OffsetDateTime>,
}

impl HeldClaims {
    fn lock(&self) -> MutexGuard<'_, HashMap<ClaimKey, Held>> {
        self.held.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Work on the instance begins. A second hold of the same key counts up and keeps when the
    /// first began and what it read.
    pub fn hold(self: &Arc<Self>, key: ClaimKey, node: &str) -> ClaimHold {
        let now = Instant::now();
        self.lock()
            .entry(key.clone())
            .and_modify(|held| held.holds += 1)
            .or_insert_with(|| Held {
                holds: 1,
                node: node.to_string(),
                since: now,
                stamped: now,
                read_at: None,
                state: HoldState::Held,
                over_limit: false,
            });
        ClaimHold {
            claims: Arc::clone(self),
            key,
        }
    }

    /// Keep the row's `updated_at`; only the first call after the hold began counts.
    pub fn note_read(&self, key: &ClaimKey, updated_at: OffsetDateTime) {
        if let Some(held) = self.lock().get_mut(key) {
            held.read_at.get_or_insert(updated_at);
        }
    }

    /// The row's `updated_at` as the pass first read it.
    pub fn read_at(&self, key: &ClaimKey) -> Option<OffsetDateTime> {
        self.lock().get(key).and_then(|held| held.read_at)
    }

    /// The claims to stamp at `now`: last stamped `older_than` ago or earlier, still held, and
    /// held for less than `limit`. Also the ones that passed `limit` since the last call.
    pub fn due(&self, now: Instant, older_than: Duration, limit: Option<Duration>) -> DueClaims {
        let mut due = DueClaims::default();
        for (key, held) in self.lock().iter_mut() {
            let held_for = now.saturating_duration_since(held.since);
            let claim = || HeldClaim {
                key: key.clone(),
                node: held.node.clone(),
                held_for,
                read_at: held.read_at,
            };
            if limit.is_some_and(|limit| held_for >= limit) {
                if !held.over_limit {
                    due.over_limit.push(claim());
                    held.over_limit = true;
                }
            } else if held.state == HoldState::Held
                && now.saturating_duration_since(held.stamped) >= older_than
            {
                due.refresh.push(claim());
            }
        }
        due
    }

    /// The claim was stamped at `at`.
    pub fn stamped(&self, key: &ClaimKey, at: Instant) {
        if let Some(held) = self.lock().get_mut(key) {
            held.stamped = at;
        }
    }

    pub fn set_state(&self, key: &ClaimKey, state: HoldState) {
        if let Some(held) = self.lock().get_mut(key) {
            held.state = state;
        }
    }

    /// How many claims have been held for longer than `age`.
    pub fn held_longer_than(&self, now: Instant, age: Duration) -> usize {
        self.lock()
            .values()
            .filter(|held| now.saturating_duration_since(held.since) > age)
            .count()
    }

    fn release(&self, key: &ClaimKey) {
        let mut held = self.lock();
        if let Some(entry) = held.get_mut(key) {
            entry.holds -= 1;
            if entry.holds == 0 {
                held.remove(key);
            }
        }
    }

    fn state(&self, key: &ClaimKey) -> HoldState {
        self.lock()
            .get(key)
            .map_or(HoldState::Held, |held| held.state)
    }
}

/// One hold of a claim. Dropping the last hold of a key removes its entry, after a panic too.
#[derive(Debug)]
pub struct ClaimHold {
    claims: Arc<HeldClaims>,
    key: ClaimKey,
}

impl ClaimHold {
    pub fn state(&self) -> HoldState {
        self.claims.state(&self.key)
    }
}

impl Drop for ClaimHold {
    fn drop(&mut self) {
        self.claims.release(&self.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(instance: &str) -> ClaimKey {
        ClaimKey {
            owner: "host-s0".to_string(),
            deployment: DeploymentId::of("dep-0000000000000000000000a1").expect("valid"),
            instance_id: instance.to_string(),
        }
    }

    #[test]
    fn a_hold_lasts_until_its_last_holder_is_gone() {
        let claims = Arc::new(HeldClaims::default());
        let second = Duration::from_secs(1);

        let first = claims.hold(key("i1"), "W");
        let read_at = OffsetDateTime::UNIX_EPOCH;
        claims.note_read(&key("i1"), read_at);
        let again = claims.hold(key("i1"), "Other");
        claims.note_read(&key("i1"), read_at + Duration::from_secs(9));
        assert_eq!(claims.read_at(&key("i1")), Some(read_at), "the first read");

        // A young claim is not due.
        let now = Instant::now();
        assert!(claims.due(now, second * 10, None).refresh.is_empty());
        let due = claims.due(now + second * 20, second * 10, None);
        assert_eq!(due.refresh.len(), 1);
        assert_eq!(due.refresh[0].node, "W", "the first hold's node");
        assert!(
            due.refresh[0].held_for >= second * 20,
            "since the first hold"
        );
        claims.stamped(&key("i1"), now + second * 20);
        assert!(claims
            .due(now + second * 21, second * 10, None)
            .refresh
            .is_empty());

        // A lost claim is not refreshed.
        claims.set_state(&key("i1"), HoldState::Lost);
        assert_eq!(first.state(), HoldState::Lost);
        assert!(claims
            .due(now + second * 40, second * 10, None)
            .refresh
            .is_empty());
        claims.set_state(&key("i1"), HoldState::Held);

        // Past the limit: named once, never refreshed.
        let past = claims.due(now + second * 120, second * 10, Some(second * 60));
        assert!(past.refresh.is_empty());
        assert_eq!(past.over_limit.len(), 1);
        let later = claims.due(now + second * 180, second * 10, Some(second * 60));
        assert!(later.refresh.is_empty() && later.over_limit.is_empty());
        assert_eq!(claims.held_longer_than(now + second * 120, second * 60), 1);
        assert_eq!(claims.held_longer_than(now, second * 60), 0);

        drop(first);
        assert_eq!(
            claims.read_at(&key("i1")),
            Some(read_at),
            "one hold is left"
        );
        drop(again);
        assert_eq!(claims.read_at(&key("i1")), None);
        assert_eq!(claims.held_longer_than(now + second * 120, second), 0);

        // A panic drops the hold.
        let held = Arc::clone(&claims);
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _hold = held.hold(key("i2"), "W");
            panic!("the pass failed");
        }));
        assert!(panicked.is_err());
        assert_eq!(claims.held_longer_than(now + second * 120, second), 0);
    }
}
