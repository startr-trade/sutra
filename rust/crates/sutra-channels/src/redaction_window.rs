//! The redaction-off window: a time-boxed switch under which what the engine emits about content
//! (audit records, log lines, the marks on spans) is written in clear.
//!
//! The window is fixed at start from the engine's configuration and ends at an absolute instant,
//! so restarting the engine cannot extend it. Answers of the API and encryption at rest never
//! change with it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::RwLock;
use std::time::Instant;

use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// The longest a window may still have to run when it is opened.
pub const REDACTION_WINDOW_MAX: time::Duration = time::Duration::days(7);

/// The redaction-off window of this process. Fixed at start; one shared value.
#[derive(Debug, Default)]
pub struct RedactionWindow {
    open: Option<OpenRedactionWindow>,
}

#[derive(Debug)]
struct OpenRedactionWindow {
    until: OffsetDateTime,
    /// `until` as it is written on records, lines and spans.
    until_text: String,
    /// The same end on the monotonic clock.
    deadline: Instant,
    /// Deployment ids and module keys (`tenant/module/version`); empty = every deployment.
    scope: BTreeSet<String>,
    /// The deployment ids known to be in scope by their module key: what is asked about by id
    /// alone is answered from here.
    by_module: RwLock<BTreeSet<String>>,
    /// Set once either clock has been seen at the end: a clock set back afterwards opens
    /// nothing.
    ended: AtomicBool,
}

impl RedactionWindow {
    /// Redaction is on.
    pub fn closed() -> RedactionWindow {
        RedactionWindow { open: None }
    }

    /// A window that ends at `until`, counted from the wall clock's `now`. An end further out
    /// than [`REDACTION_WINDOW_MAX`] is brought in to it.
    pub fn open(
        until: OffsetDateTime,
        scope: BTreeSet<String>,
        now: OffsetDateTime,
    ) -> RedactionWindow {
        let until = until.min(now + REDACTION_WINDOW_MAX);
        let left = std::time::Duration::try_from(until - now).unwrap_or_default();
        RedactionWindow {
            open: Some(OpenRedactionWindow {
                until,
                until_text: until.format(&Rfc3339).unwrap_or_default(),
                deadline: Instant::now() + left,
                scope,
                by_module: RwLock::new(BTreeSet::new()),
                ended: AtomicBool::new(left.is_zero()),
            }),
        }
    }

    /// The window's end when content of this deployment is written in clear now. `None` once the
    /// wall clock or the monotonic clock has reached the end, so setting the clock back does not
    /// extend the window.
    pub fn clear_until(&self, deployment_id: &str, module_key: &str) -> Option<&str> {
        self.clear_until_at(
            deployment_id,
            module_key,
            OffsetDateTime::now_utc(),
            Instant::now(),
        )
    }

    fn clear_until_at(
        &self,
        deployment_id: &str,
        module_key: &str,
        wall: OffsetDateTime,
        monotonic: Instant,
    ) -> Option<&str> {
        let window = self.running(wall, monotonic)?;
        let in_scope = window.scope.contains(module_key) || window.has_deployment(deployment_id);
        in_scope.then_some(window.until_text.as_str())
    }

    /// [`Self::clear_until`] for an instance's labels: its module key is
    /// `tenant/module/version`.
    pub fn clear_until_for(
        &self,
        deployment_id: &str,
        labels: &BTreeMap<String, String>,
    ) -> Option<&str> {
        self.open.as_ref()?;
        let label = |key: &str| labels.get(key).map(String::as_str).unwrap_or("");
        let module_key = format!(
            "{}/{}/{}",
            label("tenant"),
            label("module"),
            label("version")
        );
        self.clear_until(deployment_id, &module_key)
    }

    /// [`Self::clear_until`] for a caller that knows the deployment's id alone. A scope entry
    /// that is a module key counts once [`Self::note_deployment`] named the id.
    pub fn clear_until_of_deployment(&self, deployment_id: &str) -> Option<&str> {
        let window = self.running(OffsetDateTime::now_utc(), Instant::now())?;
        window
            .has_deployment(deployment_id)
            .then_some(window.until_text.as_str())
    }

    /// Say which module key a deployment has.
    pub fn note_deployment(&self, deployment_id: &str, module_key: &str) {
        if let Some(window) = &self.open {
            if window.scope.contains(module_key) {
                window
                    .by_module
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(deployment_id.to_string());
            }
        }
    }

    /// The window's end while it is open, whatever its scope.
    pub fn open_until(&self) -> Option<&str> {
        self.running(OffsetDateTime::now_utc(), Instant::now())
            .map(|window| window.until_text.as_str())
    }

    /// The configured end, open or not. `None` for a process started with redaction on.
    pub fn until(&self) -> Option<OffsetDateTime> {
        self.open.as_ref().map(|window| window.until)
    }

    fn running(&self, wall: OffsetDateTime, monotonic: Instant) -> Option<&OpenRedactionWindow> {
        let window = self.open.as_ref()?;
        if window.ended.load(Ordering::Acquire) {
            return None;
        }
        if wall >= window.until || monotonic >= window.deadline {
            window.ended.store(true, Ordering::Release);
            return None;
        }
        Some(window)
    }
}

impl OpenRedactionWindow {
    fn has_deployment(&self, deployment_id: &str) -> bool {
        self.scope.is_empty()
            || self.scope.contains(deployment_id)
            || self
                .by_module
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .contains(deployment_id)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    const DEP: &str = "dep-000000000000000000000001";
    const MODULE: &str = "acme/orders/1.0.0";

    fn hour_window(scope: &[&str]) -> (RedactionWindow, OffsetDateTime) {
        let now = OffsetDateTime::now_utc();
        let window = RedactionWindow::open(
            now + time::Duration::hours(1),
            scope.iter().map(|s| s.to_string()).collect(),
            now,
        );
        (window, now)
    }

    #[test]
    fn the_window_ends_by_either_clock() {
        let (window, now) = hour_window(&[]);
        let start = Instant::now();
        assert!(window.clear_until_at(DEP, MODULE, now, start).is_some());

        // The wall clock set back: the monotonic deadline still ends the window.
        let (window, now) = hour_window(&[]);
        let earlier = now - time::Duration::days(1);
        let later = Instant::now() + Duration::from_secs(3601);
        assert_eq!(window.clear_until_at(DEP, MODULE, earlier, later), None);
        assert_eq!(window.clear_until(DEP, MODULE), None, "stays ended");

        // The wall clock at the end, and set back again afterwards.
        let (window, now) = hour_window(&[]);
        let end = now + time::Duration::hours(1);
        assert_eq!(
            window.clear_until_at(DEP, MODULE, end, Instant::now()),
            None
        );
        assert_eq!(
            window.clear_until_at(DEP, MODULE, now, Instant::now()),
            None
        );
    }

    #[test]
    fn the_scope_names_deployment_ids_or_module_keys() {
        assert!(RedactionWindow::closed().clear_until(DEP, MODULE).is_none());

        let (by_id, _) = hour_window(&[DEP]);
        assert!(by_id.clear_until(DEP, MODULE).is_some());
        assert!(by_id.clear_until("dep-other", MODULE).is_none());

        let (by_module, _) = hour_window(&[MODULE]);
        assert!(by_module.clear_until(DEP, MODULE).is_some());
        assert!(by_module.clear_until(DEP, "acme/other/1.0.0").is_none());
        assert!(by_module.clear_until_of_deployment(DEP).is_none());
        by_module.note_deployment(DEP, MODULE);
        assert!(by_module.clear_until_of_deployment(DEP).is_some());
    }

    #[test]
    fn a_window_cannot_be_opened_for_longer_than_seven_days() {
        let now = OffsetDateTime::now_utc();
        let window = RedactionWindow::open(now + time::Duration::days(30), BTreeSet::new(), now);
        assert_eq!(window.until(), Some(now + REDACTION_WINDOW_MAX));
    }
}
