//! Conformance: the engine's audit file store against the engine image.
//!
//! - **Correlation keys.** Every audit event of an instance carries the instance's `<q:alias>`
//!   keys, in the JSONL line as a `correlation` object, across a park and resume, with a
//!   `sensitive` alias masked.
//! - **Whole JSONL lines.** Every line of the JSONL file is exactly one JSON event.
//!
//! The package's `audited-jsonl` process routes to the JSONL file; it lives in
//! `fixtures/audit-sinks/`. The OTLP audit endpoint is proven in `tc_observability`.

use std::process::Command;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::support::engine::{self, EngineBuilder, PgFixture};
use crate::support::util;
use crate::support::{audit_sinks_archives, run_one, AUDITED_API_KEY, AUDITED_HOLDER};

/// Where the JSONL sink writes inside the engine container.
const JSONL_PATH: &str = "/tmp/sutra-audit/audit.jsonl";

struct Fixture {
    _pg: PgFixture,
    engine: engine::EngineHandle,
}

fn fixture() -> &'static Fixture {
    static FIXTURE: OnceLock<Fixture> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        std::thread::spawn(|| {
            let pg = engine::start_postgres("auditsinks");
            let engine = EngineBuilder::new("auditsinks", &pg)
                .env("AUDITED_API_KEY", AUDITED_API_KEY)
                .env("SUTRA_AUDIT_JSONL", JSONL_PATH)
                .expected_deployments(1)
                .start(&audit_sinks_archives());
            Fixture { _pg: pg, engine }
        })
        .join()
        .expect("audit-sinks topology")
    })
}

/// Every JSONL event of an instance carries its correlation keys across the park and resume,
/// the sensitive one masked, and every line of the file is exactly one JSON event.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn tc_audit_jsonl_events_carry_the_instance_correlation_keys() {
    let _suite = sutra_testkit::hold_suite!("auditsinks");
    let client = reqwest::Client::new();
    let reference = "AUD-JSONL-1";
    run_one(&client, fixture().engine.http_port, "jsonl", reference).await;

    let deadline = Instant::now() + Duration::from_secs(30);
    let (body, events) = loop {
        let body = jsonl_file();
        let events: Vec<Value> = body
            .lines()
            .map(|line| {
                serde_json::from_str(line)
                    .unwrap_or_else(|e| panic!("not exactly one JSON event ({e}): {line}"))
            })
            .filter(|v: &Value| v["correlation"]["orderRef"] == reference)
            .collect();
        if events
            .iter()
            .any(|v| v["eventType"] == "INSTANCE_COMPLETED")
        {
            break (body, events);
        }
        assert!(
            Instant::now() < deadline,
            "the instance never completed in the JSONL file:\n{body}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    let instance = events[0]["instanceId"]
        .as_str()
        .expect("instanceId")
        .to_string();
    assert_eq!(
        body.lines().filter(|l| l.contains(&instance)).count(),
        events.len(),
        "every event of the instance carries the key"
    );
    for event in ["INSTANCE_STARTED", "INSTANCE_SUSPENDED", "INSTANCE_RESUMED"] {
        assert!(
            events.iter().any(|v| v["eventType"] == event),
            "{event} journaled with the key: {events:?}"
        );
    }
    for v in &events {
        assert_eq!(v["correlation"]["holder"], "***REDACTED***", "{v}");
    }
    assert!(
        !body.contains(AUDITED_HOLDER),
        "the raw sensitive value never reaches the file"
    );
}

/// The JSONL file as it stands, copied out of the engine container (the image has no shell).
fn jsonl_file() -> String {
    let dir = util::world_readable_temp_dir("sutra-audit-jsonl");
    let target = dir.join("audit.jsonl");
    let out = Command::new("docker")
        .args([
            "cp",
            &format!("{}:{JSONL_PATH}", fixture().engine.container.id()),
            &target.to_string_lossy(),
        ])
        .output()
        .expect("docker cp");
    let body = if out.status.success() {
        std::fs::read_to_string(&target).unwrap_or_default()
    } else {
        String::new()
    };
    let _ = std::fs::remove_dir_all(&dir);
    body
}
