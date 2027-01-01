//! What stands for one engine among those a process runs.
//!
//! A program may run several engines. State that belongs to one of them hangs off its
//! [`EngineScope`], which every clone of the engine's [`crate::http::EngineHandle`] carries.

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

/// The running engines of the process: number to replica id.
type RunningEngines = Mutex<BTreeMap<u32, String>>;

static RUNNING: LazyLock<Arc<RunningEngines>> = LazyLock::new(Arc::default);

type Part = Arc<dyn Any + Send + Sync>;

/// One engine of the process: its replica id, its number and the state kept for it. Clones
/// share all of it, and the number is free again when the last clone is gone.
#[derive(Clone)]
pub struct EngineScope(Arc<Inner>);

struct Inner {
    replica_id: String,
    number: u32,
    /// The table this engine is entered in; `None` for the default scope.
    running: Option<Arc<RunningEngines>>,
    /// A part must not hold the scope or an [`crate::http::EngineHandle`], or the engine's
    /// number is never free again.
    parts: Mutex<HashMap<TypeId, Part>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(running) = &self.running {
            locked(running).remove(&self.number);
        }
    }
}

/// The guarded maps hold no invariant that a panic could break half way.
fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl EngineScope {
    /// A starting engine: a replica id of its own and the lowest free number of the process.
    pub fn start() -> EngineScope {
        EngineScope::start_in(&RUNNING)
    }

    fn start_in(running: &Arc<RunningEngines>) -> EngineScope {
        let replica_id = crate::bridge::new_replica_id();
        let mut table = locked(running);
        let mut number = 0;
        while table.contains_key(&number) {
            number += 1;
        }
        table.insert(number, replica_id.clone());
        drop(table);
        EngineScope(Arc::new(Inner {
            replica_id,
            number,
            running: Some(Arc::clone(running)),
            parts: Mutex::default(),
        }))
    }

    /// The owner id of what this engine holds in its database.
    pub fn replica_id(&self) -> &str {
        &self.0.replica_id
    }

    /// The engine's number among those running in the process; the first is 0.
    pub fn number(&self) -> u32 {
        self.0.number
    }

    /// This engine's `T`, made at the first call.
    pub fn part<T: Default + Send + Sync + 'static>(&self) -> Arc<T> {
        let part = Arc::clone(
            locked(&self.0.parts)
                .entry(TypeId::of::<T>())
                .or_insert_with(|| Arc::new(T::default())),
        );
        part.downcast().expect("a part is filed under its type")
    }

    /// Set this engine's `T`, replacing the one it had. It must not hold the scope or an
    /// [`crate::http::EngineHandle`].
    pub fn set_part<T: Send + Sync + 'static>(&self, part: T) {
        let replaced = locked(&self.0.parts).insert(TypeId::of::<T>(), Arc::new(part));
        // Dropped outside the lock: a part's own drop may read the scope of another engine.
        drop(replaced);
    }

    /// This engine's `T`, if it has one.
    pub fn find_part<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        let part = locked(&self.0.parts).get(&TypeId::of::<T>()).cloned()?;
        part.downcast().ok()
    }
}

/// The scope of an engine that was not started through [`EngineScope::start`]: the process's
/// [`crate::replica_id`], number 0, and no entry among the running engines.
impl Default for EngineScope {
    fn default() -> EngineScope {
        EngineScope(Arc::new(Inner {
            replica_id: crate::bridge::replica_id().to_string(),
            number: 0,
            running: None,
            parts: Mutex::default(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_number_is_the_lowest_free_one() {
        let running = Arc::<RunningEngines>::default();
        let first = EngineScope::start_in(&running);
        let second = EngineScope::start_in(&running);
        assert_eq!((first.number(), second.number()), (0, 1));

        let clone = first.clone();
        drop(first);
        // A clone keeps the number.
        assert_eq!(EngineScope::start_in(&running).number(), 2);
        drop(clone);
        assert_eq!(EngineScope::start_in(&running).number(), 0);
    }

    #[test]
    fn two_scopes_share_no_part() {
        #[derive(Default)]
        struct Counted(Mutex<u32>);

        let running = Arc::<RunningEngines>::default();
        let first = EngineScope::start_in(&running);
        let second = EngineScope::start_in(&running);
        assert!(first.find_part::<Counted>().is_none());

        *first.part::<Counted>().0.lock().unwrap() = 7;
        assert_eq!(*first.clone().part::<Counted>().0.lock().unwrap(), 7);
        assert_eq!(*second.part::<Counted>().0.lock().unwrap(), 0);

        second.set_part(String::from("second"));
        assert_eq!(
            second.find_part::<String>().as_deref().map(String::as_str),
            Some("second")
        );
        assert!(first.find_part::<String>().is_none());
    }

    #[test]
    fn two_engines_have_two_replica_ids() {
        let running = Arc::<RunningEngines>::default();
        let first = EngineScope::start_in(&running);
        let second = EngineScope::start_in(&running);
        assert_ne!(first.replica_id(), second.replica_id());
        assert_eq!(
            locked(&running).values().collect::<Vec<_>>(),
            [first.replica_id(), second.replica_id()]
        );
    }
}
