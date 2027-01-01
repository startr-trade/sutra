//! The log subscriber of the `all` test binary. A subscriber is a setting of the whole process,
//! so one is installed for the binary, once, and every test that reads the log takes a
//! [`LogCapture`]: it keeps only the lines and closed spans that hold one of its marks in a field
//! value, so each test reads its own lines and no other test's.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;

/// The fields of one log line or span.
pub(crate) type FieldMap = BTreeMap<String, String>;

/// The captures that are alive now. The layer copies the list under this lock and calls nothing
/// that logs while it is held.
static LIVE: Mutex<Vec<Arc<Shared>>> = Mutex::new(Vec::new());

#[derive(Default)]
struct Shared {
    marks: Mutex<Vec<String>>,
    lines: Mutex<Vec<FieldMap>>,
    spans: Mutex<Vec<(String, FieldMap)>>,
}

impl Shared {
    /// True when a field value of `fields` holds one of the marks.
    fn takes(&self, fields: &FieldMap) -> bool {
        let marks = self.marks.lock().expect("marks");
        marks
            .iter()
            .any(|mark| fields.values().any(|value| value.contains(mark.as_str())))
    }
}

/// Installs the subscriber of this test binary, once: the capture layer below and, when
/// `RUST_LOG` is set, a `fmt` layer with the test writer and its own `EnvFilter`, so a failure's
/// engine side shows in the test output.
pub(crate) fn install() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        let fmt_layer = std::env::var_os("RUST_LOG").map(|_| {
            tracing_subscriber::fmt::layer()
                .with_test_writer()
                .with_filter(tracing_subscriber::EnvFilter::from_default_env())
        });
        let subscriber = tracing_subscriber::registry().with(Capture).with(fmt_layer);
        tracing::subscriber::set_global_default(subscriber).unwrap_or_else(|_| {
            panic!(
                "another log subscriber was installed before the log capture of this test binary; \
                 install the log capture first"
            )
        });
    });
}

/// The log lines and closed spans that hold one of its marks in a field value, from every thread.
/// Dropping it stops the capture.
pub(crate) struct LogCapture {
    shared: Arc<Shared>,
}

impl LogCapture {
    /// Calls [`install`], then registers the capture with `marks`.
    pub(crate) fn of(marks: &[&str]) -> LogCapture {
        install();
        let shared = Arc::new(Shared::default());
        *shared.marks.lock().expect("marks") = marks.iter().map(|m| m.to_string()).collect();
        LIVE.lock().expect("captures").push(shared.clone());
        LogCapture { shared }
    }

    /// Takes one more mark, for what is logged from now on.
    pub(crate) fn also(&self, mark: &str) {
        self.shared
            .marks
            .lock()
            .expect("marks")
            .push(mark.to_string());
    }

    /// The captured log lines, in order.
    pub(crate) fn lines(&self) -> Vec<FieldMap> {
        self.shared.lines.lock().expect("lines").clone()
    }

    /// The first captured line with the field `sutra.redaction_off` and a field value that holds
    /// `text`; waits up to 20 seconds for it.
    pub(crate) async fn line_with(&self, text: &str) -> FieldMap {
        for _ in 0..200 {
            let found = self.lines().into_iter().find(|line| {
                line.contains_key("sutra.redaction_off") && line.values().any(|v| v.contains(text))
            });
            if let Some(line) = found {
                return line;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("no marked log line with {text}");
    }

    /// True when a captured closed span named `name` carries the mark `sutra.redaction_off`.
    pub(crate) fn marked_span(&self, name: &str) -> bool {
        self.shared
            .spans
            .lock()
            .expect("spans")
            .iter()
            .any(|(span, fields)| span == name && fields.contains_key("sutra.redaction_off"))
    }
}

impl Drop for LogCapture {
    fn drop(&mut self) {
        LIVE.lock()
            .expect("captures")
            .retain(|live| !Arc::ptr_eq(live, &self.shared));
    }
}

struct Fields<'a>(&'a mut FieldMap);

impl Visit for Fields<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
}

struct SpanFields(FieldMap);

/// The layer of the binary's subscriber. It collects the fields first and logs nothing itself.
struct Capture;

fn copy_of_live() -> Vec<Arc<Shared>> {
    LIVE.lock().expect("captures").clone()
}

impl<S> Layer<S> for Capture
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let mut fields = BTreeMap::new();
        attrs.record(&mut Fields(&mut fields));
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(SpanFields(fields));
        }
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            if let Some(fields) = span.extensions_mut().get_mut::<SpanFields>() {
                values.record(&mut Fields(&mut fields.0));
            }
        }
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else { return };
        let fields = match span.extensions().get::<SpanFields>() {
            Some(fields) => fields.0.clone(),
            None => return,
        };
        let name = span.name().to_string();
        for live in copy_of_live() {
            if live.takes(&fields) {
                live.spans
                    .lock()
                    .expect("spans")
                    .push((name.clone(), fields.clone()));
            }
        }
    }

    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = BTreeMap::new();
        event.record(&mut Fields(&mut fields));
        for live in copy_of_live() {
            if live.takes(&fields) {
                live.lines.lock().expect("lines").push(fields.clone());
            }
        }
    }
}
