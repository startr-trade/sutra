//! Conformance: both export paths of the engine against the single-image observability stack of
//! `deploy/observability`, the audit endpoint (`SUTRA_AUDIT_OTEL_ENDPOINT`) and the telemetry
//! endpoint (`SUTRA_TELEMETRY_OTLP_ENDPOINT`). Every assertion asks the stack's query APIs.
//!
//! Stacks and engines are started by the first test that asks for them: a run of other suites
//! starts none, and only the isolation test starts the second stack. The engines, one for each
//! configuration of the two endpoints, serve the package of `fixtures/audit-sinks`, process
//! `audited-otel`. The audit-only engine, whose one audit store is the stack, serves the package of
//! `fixtures/audit-points` beside it: the named audit points are read back from the stack.
//!
//! An assertion that something is absent is made only after the other side of the same instance
//! has been found, so it cannot pass because nothing has arrived yet.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use crate::support::engine::{self, EngineBuilder, EngineHandle, PgFixture};
use crate::support::observability::{self, ObservabilityStack, StackLogRecord};
use crate::support::{audit_sinks_archives, run_one, util, AUDITED_API_KEY, AUDITED_HOLDER};

/// How long a signal may take from the engine to an answered query.
const ARRIVAL: Duration = Duration::from_secs(60);
/// The events of an instance that parks at its receive task and then completes.
const EVENTS: [&str; 5] = [
    "INSTANCE_STARTED",
    "NODE_ENTERED",
    "INSTANCE_SUSPENDED",
    "INSTANCE_RESUMED",
    "INSTANCE_COMPLETED",
];
/// The spans of a delivery that starts an instance.
const START_SPANS: [&str; 5] = [
    "sutra.dispatch",
    "sutra.resolve",
    "sutra.decode",
    "sutra.validate",
    "sutra.execute",
];
/// The two named points of `fixtures/audit-points`, in the order an instance records them.
const ACCEPTED_POINT: &str = "points.request.accepted";
const STATUS_POINT: &str = "points.status.received";
/// How many instances have their points queried after one settled position.
const SETTLED_INSTANCES: usize = 20;
/// How long the records of a settled position may take to be in a query's answer.
const SETTLED_VISIBLE: Duration = Duration::from_secs(5);

/// Held by every test that runs an instance on the audit-only engine: while one holds it, the
/// records of the engine's spool are that test's own.
static AUDIT_ONLY_RUNS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn shared() -> &'static ObservabilityStack {
    static SHARED: OnceLock<ObservabilityStack> = OnceLock::new();
    SHARED.get_or_init(|| {
        std::thread::spawn(|| observability::start_stack("obstack-shared"))
            .join()
            .expect("the shared stack")
    })
}

fn isolated() -> &'static ObservabilityStack {
    static ISOLATED: OnceLock<ObservabilityStack> = OnceLock::new();
    ISOLATED.get_or_init(|| {
        std::thread::spawn(|| observability::start_stack("obstack-isolated"))
            .join()
            .expect("the isolated stack")
    })
}

struct Engine {
    _pg: PgFixture,
    handle: EngineHandle,
}

impl Engine {
    /// An engine whose telemetry goes to `regular` and whose audit records go to `audit`; an
    /// endpoint that is `None` is left out with its service name and settings.
    fn start(
        name: &'static str,
        regular: Option<&'static ObservabilityStack>,
        audit: Option<&'static ObservabilityStack>,
    ) -> Engine {
        Engine::start_with(name, regular, audit, false)
    }

    /// As [`Engine::start`]. With `points` the engine also serves `fixtures/audit-points`, keeps
    /// message text and answers `/admin/*` without authentication.
    fn start_with(
        name: &'static str,
        regular: Option<&'static ObservabilityStack>,
        audit: Option<&'static ObservabilityStack>,
        points: bool,
    ) -> Engine {
        std::thread::spawn(move || {
            let pg = engine::start_postgres(name);
            let mut builder = EngineBuilder::new(name, &pg)
                .env("AUDITED_API_KEY", AUDITED_API_KEY)
                .env(
                    "OTEL_RESOURCE_ATTRIBUTES",
                    format!("deployment.environment=conformance,example.run_id={name}"),
                )
                .env(
                    "SUTRA_TELEMETRY_RESOURCE_ATTRIBUTES",
                    "example.from_config=yes",
                )
                .env("OTEL_METRIC_EXPORT_INTERVAL", "1000")
                .expected_deployments(1);
            if let Some(stack) = regular {
                builder = builder
                    .env("SUTRA_TELEMETRY_OTLP_ENDPOINT", stack.otlp_endpoint())
                    .env("SUTRA_TELEMETRY_SERVICE_NAME", name);
            }
            if let Some(stack) = audit {
                builder = builder
                    .env("SUTRA_AUDIT_OTEL_ENDPOINT", stack.otlp_endpoint())
                    .env("SUTRA_AUDIT_OTEL_SERVICE_NAME", format!("{name}-audit"));
            }
            let archives = audit_sinks_archives();
            if points {
                add_points_archive(&archives);
                builder = builder
                    .env("SUTRA_AUDIT_MESSAGE_TEXT", "on")
                    .env("SUTRA_ADMIN_OIDC_DEV_DISABLED", "true")
                    .expected_deployments(2);
            }
            let handle = builder.start(&archives);
            Engine { _pg: pg, handle }
        })
        .join()
        .unwrap_or_else(|_| panic!("the engine {name}"))
    }

    /// One instance, started, resumed and completed.
    async fn run(&self, reference: &str) {
        run_one(
            &reqwest::Client::new(),
            self.handle.http_port,
            "otel",
            reference,
        )
        .await;
    }

    /// One instance of the process with named points, started, resumed and completed.
    async fn run_points(&self, reference: &str) {
        run_one(
            &reqwest::Client::new(),
            self.handle.http_port,
            "points",
            reference,
        )
        .await;
    }

    /// `GET /admin/audit/position`, waiting until every store has what the spool holds.
    async fn settled_position(&self) -> serde_json::Value {
        let url = format!(
            "http://127.0.0.1:{}/admin/audit/position?settle=PT30S",
            self.handle.http_port
        );
        let response = reqwest::get(&url)
            .await
            .unwrap_or_else(|e| panic!("GET {url}: {e}"));
        let status = response.status().as_u16();
        let body = response.text().await.unwrap_or_default();
        assert_eq!(status, 200, "{url}: {body}");
        serde_json::from_str(&body).unwrap_or_else(|e| panic!("{url}: not JSON ({e}): {body}"))
    }
}

/// Seal the package of `fixtures/audit-points` into `archives`.
fn add_points_archive(archives: &std::path::Path) {
    let package = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/audit-points/default--points--1.0.0");
    sutra_loader::package::assemble_dir(
        &package,
        archives,
        &sutra_loader::PackageOptions::default(),
    )
    .unwrap_or_else(|e| panic!("assemble {}: {e}", package.display()));
    util::make_world_readable(archives);
}

fn both() -> &'static Engine {
    static ENGINE: OnceLock<Engine> = OnceLock::new();
    ENGINE.get_or_init(|| Engine::start("obstack-both", Some(shared()), Some(shared())))
}

fn audit_only() -> &'static Engine {
    static ENGINE: OnceLock<Engine> = OnceLock::new();
    ENGINE.get_or_init(|| Engine::start_with("obstack-auditonly", None, Some(shared()), true))
}

fn regular_only() -> &'static Engine {
    static ENGINE: OnceLock<Engine> = OnceLock::new();
    ENGINE.get_or_init(|| Engine::start("obstack-regular", Some(shared()), None))
}

fn split() -> &'static Engine {
    static ENGINE: OnceLock<Engine> = OnceLock::new();
    ENGINE.get_or_init(|| Engine::start("obstack-split", Some(shared()), Some(isolated())))
}

/// The LogQL selector of one service.
fn service(name: &str) -> String {
    format!("{{service_name=\"{name}\"}}")
}

/// The audit records of one instance, found by its `orderRef` alias.
fn audit_of(service_name: &str, reference: &str) -> String {
    format!(
        "{} | scope_name=\"sutra.audit\" | correlation_orderRef=\"{reference}\"",
        service(service_name)
    )
}

fn event_types(records: &[StackLogRecord]) -> BTreeSet<&str> {
    records
        .iter()
        .filter_map(|r| r.attributes.get("event_type").map(String::as_str))
        .collect()
}

/// The audit records of one instance, once every event it emits is there.
async fn audit_records(
    stack: &ObservabilityStack,
    service_name: &str,
    reference: &str,
) -> Vec<StackLogRecord> {
    let logql = audit_of(service_name, reference);
    let deadline = Instant::now() + ARRIVAL;
    loop {
        let records = stack.log_records(&logql).await;
        let found = event_types(&records);
        if EVENTS.iter().all(|e| found.contains(e)) {
            return records;
        }
        assert!(
            Instant::now() < deadline,
            "{logql} never held every event of the instance: {found:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// The application records of a service, once there is one.
async fn application_records(
    stack: &ObservabilityStack,
    service_name: &str,
) -> Vec<StackLogRecord> {
    let logql = service(service_name);
    let deadline = Instant::now() + ARRIVAL;
    loop {
        let records = stack.log_records(&logql).await;
        if !records.is_empty() {
            return records;
        }
        assert!(Instant::now() < deadline, "{logql} never held a record");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// The trace of a start of `service_name`: one that an application record of the service names, and
/// that holds every span of a start. Returns its (service, span) pairs.
async fn start_trace(stack: &ObservabilityStack, service_name: &str) -> Vec<(String, String)> {
    let deadline = Instant::now() + ARRIVAL;
    loop {
        let records = stack.log_records(&service(service_name)).await;
        let ids: BTreeSet<&String> = records
            .iter()
            .filter_map(|r| r.attributes.get("trace_id"))
            .filter(|id| !id.is_empty())
            .collect();
        let mut seen = Vec::new();
        for id in &ids {
            let spans = stack.trace(id).await;
            let names: BTreeSet<&str> = spans.iter().map(|(_, span)| span.as_str()).collect();
            if START_SPANS.iter().all(|s| names.contains(s)) {
                return spans;
            }
            seen.push((*id, spans));
        }
        assert!(
            Instant::now() < deadline,
            "no application record of {service_name} names a trace with every span of a start; \
             {} records, traces seen: {seen:?}",
            records.len()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Wait until a counter of `service_name` is at least 1.
async fn counted(stack: &ObservabilityStack, metric: &str, service_name: &str) {
    let promql = format!("{metric}{{service_name=\"{service_name}\"}}");
    let deadline = Instant::now() + ARRIVAL;
    loop {
        let series = stack.metric(&promql).await;
        if series.iter().map(|(_, value)| value).sum::<f64>() >= 1.0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{promql} never reached 1: {series:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Wait until the stack's trace search knows a trace of `service_name`. It learns of a trace well
/// after the trace can be asked for by its id, so "no such trace" says nothing before this.
async fn searchable(stack: &ObservabilityStack, service_name: &str) {
    let traceql = format!("{{resource.service.name=\"{service_name}\"}}");
    let deadline = Instant::now() + ARRIVAL;
    while stack.trace_ids(&traceql).await.is_empty() {
        assert!(
            Instant::now() < deadline,
            "the trace search never found {traceql}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn attribute<'a>(attributes: &'a BTreeMap<String, String>, name: &str) -> &'a str {
    attributes.get(name).map_or("", String::as_str)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn tc_observability_audit_records_are_found_by_query() {
    let _suite = sutra_testkit::hold_suite!("obstack");
    let reference = "OBS-AUDIT-1";
    both().run(reference).await;
    let records = audit_records(shared(), "obstack-both-audit", reference).await;

    let refs: BTreeSet<&str> = records
        .iter()
        .map(|r| attribute(&r.attributes, "sutra_audit_spool_ref"))
        .collect();
    assert!(
        !refs.contains(""),
        "every record has a spool ref: {records:?}"
    );
    assert_eq!(refs.len(), records.len(), "each record once: {records:?}");

    for record in &records {
        assert_eq!(
            attribute(&record.attributes, "correlation_holder"),
            "***REDACTED***",
            "{record:?}"
        );
        for (name, value) in [
            ("deployment_environment", "conformance"),
            ("example_run_id", "obstack-both"),
            ("example_from_config", "yes"),
        ] {
            assert_eq!(
                attribute(&record.attributes, name),
                value,
                "{name}: {record:?}"
            );
        }
    }
    let everything = shared().log_records(&service("obstack-both-audit")).await;
    assert!(
        !format!("{everything:?}").contains(AUDITED_HOLDER),
        "the raw sensitive value is in no record: {everything:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn tc_observability_regular_signals_reach_the_stack() {
    let _suite = sutra_testkit::hold_suite!("obstack");
    both().run("OBS-REGULAR-1").await;

    let spans = start_trace(shared(), "obstack-both").await;
    assert!(
        spans.iter().all(|(service, _)| service == "obstack-both"),
        "every span is the engine's: {spans:?}"
    );
    counted(shared(), "sutra_instance_started_total", "obstack-both").await;
    counted(shared(), "sutra_instance_completed_total", "obstack-both").await;
    application_records(shared(), "obstack-both").await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn tc_observability_both_endpoints_on_one_stack_are_told_apart() {
    let _suite = sutra_testkit::hold_suite!("obstack");
    let reference = "OBS-APART-1";
    both().run(reference).await;
    audit_records(shared(), "obstack-both-audit", reference).await;
    start_trace(shared(), "obstack-both").await;
    searchable(shared(), "obstack-both").await;
    counted(shared(), "sutra_instance_started_total", "obstack-both").await;

    let regular = shared().log_records(&service("obstack-both")).await;
    assert!(!regular.is_empty());
    assert!(
        regular
            .iter()
            .all(|r| attribute(&r.attributes, "scope_name") != "sutra.audit"),
        "no audit record among the application records: {regular:?}"
    );
    let audit = shared().log_records(&service("obstack-both-audit")).await;
    assert!(
        audit
            .iter()
            .all(|r| attribute(&r.attributes, "scope_name") == "sutra.audit"),
        "the audit service holds audit records only: {audit:?}"
    );
    assert_eq!(
        shared()
            .trace_ids("{resource.service.name=\"obstack-both-audit\"}")
            .await,
        Vec::<String>::new()
    );
    assert_eq!(
        shared()
            .metric("{service_name=\"obstack-both-audit\"}")
            .await,
        Vec::new()
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn tc_observability_audit_only_engine_works() {
    let _suite = sutra_testkit::hold_suite!("obstack");
    let reference = "OBS-AUDITONLY-1";
    let _runs = AUDIT_ONLY_RUNS.lock().await;
    // Starting waits for readiness, and the run for both of the instance's replies.
    audit_only().run(reference).await;
    audit_records(shared(), "obstack-auditonly-audit", reference).await;

    assert_eq!(
        shared().log_records(&service("obstack-auditonly")).await,
        Vec::new()
    );
    assert_eq!(
        shared()
            .trace_ids("{resource.service.name=\"obstack-auditonly\"}")
            .await,
        Vec::<String>::new()
    );
    assert_eq!(
        shared()
            .metric("{service_name=\"obstack-auditonly\"}")
            .await,
        Vec::new()
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn tc_observability_regular_only_engine_works() {
    let _suite = sutra_testkit::hold_suite!("obstack");
    regular_only().run("OBS-REGULARONLY-1").await;
    start_trace(shared(), "obstack-regular").await;

    assert_eq!(
        shared()
            .log_records(&service("obstack-regular-audit"))
            .await,
        Vec::new()
    );
    assert_eq!(
        shared()
            .log_records(
                "{service_name=~\".+\"} | scope_name=\"sutra.audit\" \
                 | example_run_id=\"obstack-regular\""
            )
            .await,
        Vec::new()
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn tc_observability_two_stacks_stay_apart() {
    let _suite = sutra_testkit::hold_suite!("obstack");
    let reference = "OBS-SPLIT-1";
    split().run(reference).await;

    // Both sides have the instance first.
    audit_records(isolated(), "obstack-split-audit", reference).await;
    start_trace(shared(), "obstack-split").await;
    searchable(shared(), "obstack-split").await;
    counted(shared(), "sutra_instance_completed_total", "obstack-split").await;
    application_records(shared(), "obstack-split").await;

    let everything = isolated().log_records("{service_name=~\".+\"}").await;
    assert!(
        everything
            .iter()
            .all(|r| attribute(&r.attributes, "service_name") == "obstack-split-audit"),
        "the audit stack holds no other service: {everything:?}"
    );
    assert_eq!(
        isolated()
            .trace_ids("{resource.service.name=\"obstack-split\"}")
            .await,
        Vec::<String>::new()
    );
    assert_eq!(
        isolated().metric("{__name__=~\"sutra_.*\"}").await,
        Vec::new()
    );
    assert_eq!(
        shared()
            .log_records(
                "{service_name=~\".+\"} | scope_name=\"sutra.audit\" \
                 | example_run_id=\"obstack-split\""
            )
            .await,
        Vec::new()
    );
}

/// The records of a query, once there are at least `at_least` of them.
async fn records_within(
    stack: &ObservabilityStack,
    logql: &str,
    at_least: usize,
    wait: Duration,
) -> Vec<StackLogRecord> {
    let deadline = Instant::now() + wait;
    loop {
        let records = stack.log_records(logql).await;
        if records.len() >= at_least {
            return records;
        }
        assert!(
            Instant::now() < deadline,
            "{logql} held {} of {at_least} records after {wait:?}: {records:?}",
            records.len()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn tc_observability_named_points_are_read_back() {
    let _suite = sutra_testkit::hold_suite!("obstack");
    let reference = "OBS-POINTS-1";
    let _runs = AUDIT_ONLY_RUNS.lock().await;
    audit_only().run_points(reference).await;

    // What `run_one` sends: the start and the status.
    let start = format!("{{\"ref\":\"{reference}\",\"holder\":\"{AUDITED_HOLDER}\"}}");
    let status = format!("{{\"ref\":\"{reference}\"}}");
    let audit = service("obstack-auditonly-audit");
    for (point, suffix, round, message) in [
        (ACCEPTED_POINT, "accepted", 1, &start),
        (STATUS_POINT, "status", 2, &status),
    ] {
        let key = format!("{reference}|{suffix}");
        let by_name = format!(
            "{audit} | sutra_audit_point=\"{point}\" | correlation_orderRef=\"{reference}\""
        );
        let by_key = format!("{audit} | sutra_audit_key=\"{key}\"");
        let named = records_within(shared(), &by_name, 1, ARRIVAL).await;
        let keyed = records_within(shared(), &by_key, 1, ARRIVAL).await;
        assert_eq!(named, keyed, "the name and the key find the same record");
        assert_eq!(named.len(), 1, "the point once: {named:?}");

        let record = &named[0];
        for (name, value) in [
            ("event_type", "POINT".to_string()),
            ("scope_name", "sutra.audit".to_string()),
            ("sutra_audit_point", point.to_string()),
            ("sutra_audit_key", key.clone()),
            ("sutra_audit_field_orderRef", reference.to_string()),
            ("sutra_audit_field_round", round.to_string()),
        ] {
            assert_eq!(
                attribute(&record.attributes, name),
                value,
                "{name}: {record:?}"
            );
        }

        let line: serde_json::Value = serde_json::from_str(&record.body)
            .unwrap_or_else(|e| panic!("the body is the audit line ({e}): {record:?}"));
        assert_eq!(line["eventType"], "POINT", "{line}");
        assert_eq!(line["point"], point, "{line}");
        assert_eq!(line["key"], key.as_str(), "{line}");
        assert_eq!(
            line["fields"],
            serde_json::json!({"orderRef": reference, "round": round, "message": message}),
            "{line}"
        );
        let spool_ref = line["spoolRef"].as_str().expect("the line's spoolRef");
        assert_eq!(
            attribute(&record.attributes, "sutra_audit_spool_ref"),
            spool_ref
        );
        // The record names the stream it came by: the spool, or the table of the hand-over.
        let position = audit_only().settled_position().await;
        let source = attribute(&record.attributes, "service_instance_id");
        if position["spoolId"] == source {
            assert!(spool_ref.starts_with(&format!("{source}:")), "{record:?}");
        } else {
            assert_eq!(position["handOver"][0]["source"], source, "{position}");
            assert_eq!(
                spool_ref,
                format!(
                    "{}:{}",
                    line["attemptId"].as_str().expect("the line's attemptId"),
                    line["seq"]
                ),
                "{line}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn tc_observability_settled_points_can_be_queried() {
    let _suite = sutra_testkit::hold_suite!("obstack");
    let _runs = AUDIT_ONLY_RUNS.lock().await;
    let engine = audit_only();
    for i in 0..SETTLED_INSTANCES {
        engine.run_points(&format!("OBS-SETTLED-{i}")).await;
    }
    let position = engine.settled_position().await;
    assert_eq!(position["settled"], true, "{position}");
    // One reference for each source the store gets records from.
    let last_refs: Vec<String> = position["stores"][0]["lastRefs"]
        .as_array()
        .unwrap_or_else(|| panic!("the references to wait for: {position}"))
        .iter()
        .map(|r| r.as_str().expect("a reference").to_string())
        .collect();
    assert!(
        !last_refs.is_empty(),
        "the store accepted a record: {position}"
    );

    // Every record of these instances, the points among them.
    let logql = format!(
        "{} | scope_name=\"sutra.audit\" | correlation_orderRef=~\"OBS-SETTLED-.*\"",
        service("obstack-auditonly-audit")
    );
    let deadline = Instant::now() + SETTLED_VISIBLE;
    let (records, points) = loop {
        let records = shared().log_records(&logql).await;
        let points: BTreeSet<(String, String)> = records
            .iter()
            .filter(|r| attribute(&r.attributes, "event_type") == "POINT")
            .map(|r| {
                (
                    attribute(&r.attributes, "sutra_audit_point").to_string(),
                    attribute(&r.attributes, "sutra_audit_key").to_string(),
                )
            })
            .collect();
        // Each is looked up by itself: a source's last record need not be of these instances.
        let mut missing = Vec::new();
        for last in &last_refs {
            let logql = format!(
                "{} | sutra_audit_spool_ref=\"{last}\"",
                service("obstack-auditonly-audit")
            );
            if shared().log_records(&logql).await.is_empty() {
                missing.push(last.as_str());
            }
        }
        if points.len() >= 2 * SETTLED_INSTANCES && missing.is_empty() {
            break (records, points);
        }
        assert!(
            Instant::now() < deadline,
            "{logql} after {SETTLED_VISIBLE:?}: {} points, not found: {missing:?}",
            points.len()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    };

    let expected: BTreeSet<(String, String)> = (0..SETTLED_INSTANCES)
        .flat_map(|i| {
            [(ACCEPTED_POINT, "accepted"), (STATUS_POINT, "status")]
                .map(|(point, suffix)| (point.to_string(), format!("OBS-SETTLED-{i}|{suffix}")))
        })
        .collect();
    assert_eq!(points, expected);
    let refs: BTreeSet<&str> = records
        .iter()
        .map(|r| attribute(&r.attributes, "sutra_audit_spool_ref"))
        .collect();
    assert_eq!(refs.len(), records.len(), "each spoolRef once: {records:?}");
}
