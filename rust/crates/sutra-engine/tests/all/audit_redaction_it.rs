//! The redaction-off window, through `serve()` over real PostgreSQL: what is written in clear
//! while it is open, what stays masked, how it ends and how its clear records are removed.

use std::path::{Path, PathBuf};
use std::time::Duration;

use sutra_engine::config::{AuditRedactionConfig, AuditRedactionOff};

use crate::audit_admin_support::{self as admin, Engine, Options, Stores};
use crate::log_capture::LogCapture;

/// The value the fixture's redactor masks.
pub(crate) const CARD: &str = "4111-RAW";

/// The module key of the fixture package.
const MODULE: &str = "t1/kept/1.0.0";

/// A window that ends `ahead` from now, over `deployments` (empty = every deployment).
fn window(ahead: time::Duration, deployments: &[&str]) -> AuditRedactionConfig {
    AuditRedactionConfig {
        off: Some(AuditRedactionOff {
            until: time::OffsetDateTime::now_utc() + ahead,
            reason: "tracing a fault".to_string(),
            deployments: deployments.iter().map(|d| d.to_string()).collect(),
        }),
        ..AuditRedactionConfig::default()
    }
}

fn open_window() -> AuditRedactionConfig {
    window(time::Duration::hours(1), &[])
}

/// A process audited with its payload that masks `/card` of its start message by the redactor
/// `redactor` (the content of its template). It parks at a message wait and ends when `more`
/// arrives.
fn package(redactor: &str) -> Vec<u8> {
    let body = r#"<bpmn:serviceTask id="Arm">
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:dataInputAssociation><bpmn:assignment>
        <bpmn:from>{ref: payload.ref}</bpmn:from><bpmn:to>answer</bpmn:to>
      </bpmn:assignment></bpmn:dataInputAssociation>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="Arm" targetRef="Wait"/>
    <bpmn:receiveTask id="Wait">
      <bpmn:extensionElements>
        <q:source channel="more" name="answer"/>
        <q:alias name="key" expression="answer.ref" unique="true"/>
      </bpmn:extensionElements>
      <bpmn:incoming>f2</bpmn:incoming><bpmn:outgoing>f3</bpmn:outgoing>
    </bpmn:receiveTask>
    <bpmn:sequenceFlow id="f3" sourceRef="Wait" targetRef="End"/>
    <bpmn:endEvent id="End"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>"#;
    admin::package(&admin::Fixture {
        extension: r#"<q:audit events="all" capture="payload"/>
      <q:variables><q:variable name="answer" type="object"/></q:variables>"#,
        start: r#"<q:source channel="go" name="payload">
          <q:redactors><q:redactor ref="ids"/></q:redactors>
        </q:source>"#,
        first: "Arm",
        body,
        channels: &["more"],
        files: &[("redactors/ids.hbs", redactor)],
        pool: None,
    })
}

fn masking() -> Vec<u8> {
    package("/card\n")
}

/// Run one instance to its end: its id.
async fn run_one(engine: &Engine) -> String {
    let instance = engine
        .park(&format!(r#"{{"ref":"K-1","card":"{CARD}"}}"#))
        .await;
    let (status, answer) = engine
        .call("POST", "/channels/more", r#"{"ref":"K-1"}"#)
        .await;
    assert!(status == 200 || status == 202, "{status} {answer}");
    instance
}

/// One stored row: the payload, the list of what was masked and the mark.
struct Row {
    payload_json: String,
    masked_json: Option<String>,
    redaction_off: bool,
}

async fn rows(engine: &Engine, instance: &str) -> Vec<Row> {
    engine.events_with(instance, "INSTANCE_COMPLETED").await;
    let rows: Vec<(String, Option<String>, bool)> = sqlx::query_as(
        "SELECT payload_json, masked_json, redaction_off FROM audit_event \
         WHERE instance_id = $1::uuid ORDER BY ordinal",
    )
    .bind(instance)
    .fetch_all(engine.audit.as_ref().expect("audit database"))
    .await
    .expect("rows");
    rows.into_iter()
        .map(|(payload_json, masked_json, redaction_off)| Row {
            payload_json,
            masked_json,
            redaction_off,
        })
        .collect()
}

fn with_window(redaction: AuditRedactionConfig) -> Options {
    Options {
        redaction,
        ..Options::default()
    }
}

/// Every store gets the same clear record, marked, with the list of what would have been masked;
/// a deployment out of scope stays masked.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn redaction_off_marks_rows() {
    // SQL, scoped by module key.
    let engine = Engine::boot(
        &masking(),
        with_window(window(time::Duration::hours(1), &[MODULE])),
    )
    .await;
    let instance = run_one(&engine).await;
    let stored = rows(&engine, &instance).await;
    assert!(
        stored.iter().all(|r| r.redaction_off),
        "every row is marked"
    );
    assert!(stored.iter().any(|r| r.payload_json.contains(CARD)));
    assert!(stored.iter().any(|r| r
        .masked_json
        .as_deref()
        .is_some_and(|m| m.contains("/card"))));
    let (status, history) = engine
        .call("GET", &format!("/admin/instances/{instance}/history"), "")
        .await;
    assert_eq!(status, 200, "{history}");
    assert!(history["events"]
        .as_array()
        .expect("events")
        .iter()
        .all(|e| e["redactionOff"] == true));
    assert!(history.to_string().contains(CARD), "the store as stored");
    engine.running.shutdown().await;

    // The file store.
    let engine = Engine::boot(
        &masking(),
        Options {
            stores: Stores::Files,
            ..with_window(open_window())
        },
    )
    .await;
    run_one(&engine).await;
    assert!(!engine.file_events("INSTANCE_COMPLETED").await.is_empty());
    let entered = engine.file_events("NODE_ENTERED").await;
    assert!(entered.iter().all(|line| line["redactionOff"] == true));
    assert!(entered.iter().any(
        |line| line.to_string().contains(CARD) && line["masked"].to_string().contains("/card")
    ));
    engine.running.shutdown().await;

    // The telemetry store.
    let (endpoint, collector) = crate::otel_it::otlp_receiver().await;
    let engine = Engine::boot(
        &masking(),
        Options {
            stores: Stores::Telemetry,
            telemetry_endpoint: Some(format!("http://{endpoint}")),
            ..with_window(open_window())
        },
    )
    .await;
    run_one(&engine).await;
    let exported = || format!("{:?}", collector.logs.lock().expect("logs"));
    for _ in 0..100 {
        if exported().contains("INSTANCE_COMPLETED") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let exported = exported();
    assert!(exported.contains("INSTANCE_COMPLETED"), "{exported}");
    assert!(exported.contains("sutra.audit.redaction_off"));
    assert!(exported.contains(CARD));
    engine.running.shutdown().await;

    // Out of scope: nothing changes.
    let engine = Engine::boot(
        &masking(),
        with_window(window(time::Duration::hours(1), &["t1/other/1.0.0"])),
    )
    .await;
    let instance = run_one(&engine).await;
    let stored = rows(&engine, &instance).await;
    assert!(stored
        .iter()
        .all(|r| !r.redaction_off && !r.payload_json.contains(CARD)));
    engine.running.shutdown().await;
}

/// A redactor that failed has masked the whole value. In a window the raw value is written, and
/// its list holds one entry for the whole of it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_redactor_that_fails_in_a_window_is_listed() {
    // Strict rendering fails on a name the model does not have.
    let engine = Engine::boot(&package("{{nope}}\n"), with_window(open_window())).await;
    let instance = engine
        .park(&format!(r#"{{"ref":"K-1","card":"{CARD}"}}"#))
        .await;
    let events = engine.events_with(&instance, "INSTANCE_SUSPENDED").await;
    assert!(!events.is_empty());
    let entered: (String, Option<String>) = sqlx::query_as(
        "SELECT payload_json, masked_json FROM audit_event \
         WHERE instance_id = $1::uuid AND event_type = 'NODE_ENTERED' AND node_id = 'Arm'",
    )
    .bind(&instance)
    .fetch_one(engine.audit.as_ref().expect("audit database"))
    .await
    .expect("the entry of Arm");
    assert!(entered.0.contains(CARD), "{}", entered.0);
    let masked: serde_json::Value =
        serde_json::from_str(entered.1.as_deref().expect("a list")).expect("json");
    let of_the_payload: Vec<&serde_json::Value> = masked
        .as_array()
        .expect("list")
        .iter()
        .filter(|item| item["name"] == "payload")
        .collect();
    assert_eq!(of_the_payload.len(), 1, "{masked}");
    assert_eq!(of_the_payload[0]["path"], "");
    assert_eq!(of_the_payload[0]["code"], "SUTRA.REDACT.FAILED");
    let (status, answer) = engine
        .call("GET", &format!("/sutra/instances/{instance}"), "")
        .await;
    assert_eq!(status, 200, "{answer}");
    assert!(!answer.to_string().contains(CARD), "{answer}");
    engine.running.shutdown().await;
}

// ---- log lines, spans and answers ---------------------------------------------------------------

/// The key a failing store write is made with, and the key no instance carries.
const STORE_CARD: &str = "7001-RAW";
const UNKNOWN_KEY: &str = "9901-NOBODY";

const STORE_TABLE: &str = "CREATE TABLE IF NOT EXISTS data_store (\n\
   tenant_id VARCHAR(64) NOT NULL, module_id VARCHAR(256) NOT NULL,\n\
   module_version VARCHAR(64) NOT NULL, store_name VARCHAR(128) NOT NULL,\n\
   store_key VARCHAR(512) NOT NULL, store_value TEXT NOT NULL,\n\
   rev BIGINT NOT NULL DEFAULT 1,\n\
   updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,\n\
   PRIMARY KEY (tenant_id, module_id, module_version, store_name, store_key),\n\
   CONSTRAINT refuse_every_write CHECK (length(store_key) < 1));\n";

/// The variable that names the store database of `tenant`. Each tenant has its own, so tests of
/// different tenants do not set one process-wide value for each other.
fn store_url_variable(tenant: &str) -> String {
    format!("REDACTION_STORE_URL_{}", tenant.to_uppercase())
}

/// A process that writes its sensitive `customer` under a key read from it, into a store that
/// refuses every write, for the tenant `tenant`; with `waits` it first waits one second on a
/// timer, so it fails on the poller and not in the caller's request.
fn failing(tenant: &str, waits: bool) -> Vec<u8> {
    let (first, wait) = if waits {
        (
            "Wait",
            r#"<bpmn:intermediateCatchEvent id="Wait">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT1S</bpmn:timeDuration></bpmn:timerEventDefinition>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f2" sourceRef="Wait" targetRef="Write"/>"#,
        )
    } else {
        ("Write", "")
    };
    let body = format!(
        r#"<bpmn:dataStore id="notes" name="notes"/>
    <bpmn:dataObject id="doCustomer" name="customer"/>
    <bpmn:dataStoreReference id="row" dataStoreRef="notes">
      <bpmn:extensionElements><q:store key="customer.card"/></bpmn:extensionElements>
    </bpmn:dataStoreReference>
    {wait}
    <bpmn:serviceTask id="Write">
      <bpmn:dataOutputAssociation>
        <bpmn:sourceRef>doCustomer</bpmn:sourceRef><bpmn:targetRef>row</bpmn:targetRef>
      </bpmn:dataOutputAssociation>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow id="f3" sourceRef="Write" targetRef="End"/>
    <bpmn:endEvent id="End"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>"#
    );
    let datastores = format!(
        "datastores:\n  - name: notes\n    type: sql\n    sql:\n      \
         url-ref: env:{}\n      migrations: migrations/notes\n",
        store_url_variable(tenant)
    );
    admin::package_for(
        tenant,
        "",
        &admin::Fixture {
            extension: r#"<q:audit events="all" capture="payload"/>
      <q:variables><q:variable name="customer" type="object" sensitive="true"/></q:variables>"#,
            start: r#"<q:source channel="go" name="customer"/>"#,
            first,
            body: &body,
            channels: &[],
            files: &[
                ("datastores.yaml", &datastores),
                ("migrations/notes/V001__notes.sql", STORE_TABLE),
            ],
            pool: None,
        },
    )
}

/// A process that waits for an answer keyed on a sensitive variable, for the tenant `tenant`.
fn keyed_wait(tenant: &str) -> Vec<u8> {
    let body = r#"<bpmn:receiveTask id="Wait">
      <bpmn:extensionElements>
        <q:source channel="more" name="answer"/>
        <q:alias name="key" expression="answer.ref" unique="true"/>
      </bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f3</bpmn:outgoing>
    </bpmn:receiveTask>
    <bpmn:sequenceFlow id="f3" sourceRef="Wait" targetRef="End"/>
    <bpmn:endEvent id="End"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>"#;
    admin::package_for(
        tenant,
        "",
        &admin::Fixture {
            extension: r#"<q:audit events="all" capture="payload"/>
      <q:variables><q:variable name="answer" type="object" sensitive="true"/></q:variables>"#,
            start: r#"<q:source channel="go" name="payload"/>"#,
            first: "Wait",
            body,
            channels: &["more"],
            files: &[],
            pool: None,
        },
    )
}

/// Creates the store database of `tenant` and names it in the variable of that tenant.
async fn store_database(tenant: &str) {
    let (_, url) = admin::database(&[]).await;
    std::env::set_var(store_url_variable(tenant), url);
}

/// Start the failing process behind its timer with `card` and wait until it failed: its id.
async fn fail_behind_a_timer(engine: &Engine, card: &str) -> String {
    let (status, answer) = engine
        .call("POST", "/channels/go", &format!(r#"{{"card":"{card}"}}"#))
        .await;
    assert!(status == 200 || status == 202, "{status} {answer}");
    for _ in 0..200 {
        if let Some(id) = engine.instances("FAILED").await.first() {
            return id.clone();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the instance did not fail");
}

/// The card, and the unknown key, that only this test uses, and its tenant.
const LOGS_CARD: &str = "7002-LOGS";
const LOGS_KEY: &str = "9902-LOGS";
const LOGS_TENANT: &str = "logs";

/// A failure's text and a key nothing carries are in the log lines as they are, each line with
/// both fields, and the spans of the pass and of the delivery carry the mark.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_window_unmasks_logs_and_marks_them() {
    let capture = LogCapture::of(&[LOGS_CARD, LOGS_KEY, LOGS_TENANT]);
    store_database(LOGS_TENANT).await;
    let engine = Engine::boot(&failing(LOGS_TENANT, true), with_window(open_window())).await;
    // Both spans carry the deployment of this engine, so the mark separates it from the others.
    capture.also(&engine.active_deployment().await);
    let instance = fail_behind_a_timer(&engine, LOGS_CARD).await;

    let line = capture.line_with(LOGS_CARD).await;
    assert!(
        line["sutra.redaction_off.codes"].contains("SUTRA.REDACT.FAILURE_TEXT"),
        "{line:?}"
    );
    let events = engine.events_with(&instance, "INSTANCE_FAILED").await;
    assert!(events
        .iter()
        .any(|e| e.diagnostic.to_string().contains(LOGS_CARD)));
    assert!(capture.marked_span("sutra.execute"));
    assert!(capture.marked_span("sutra.dispatch"));
    engine.running.shutdown().await;

    let engine = Engine::boot(&keyed_wait(LOGS_TENANT), with_window(open_window())).await;
    let (status, answer) = engine
        .call(
            "POST",
            "/channels/more",
            &format!(r#"{{"ref":"{LOGS_KEY}"}}"#),
        )
        .await;
    assert!(status >= 400, "{status} {answer}");
    assert!(!answer.to_string().contains(LOGS_KEY), "{answer}");
    let line = capture.line_with(LOGS_KEY).await;
    assert_eq!(
        line["sutra.redaction_off.codes"], "SUTRA.REDACT.ALIAS_VALUE",
        "{line:?}"
    );
    engine.running.shutdown().await;
}

/// Neither an answer, nor a dead letter, nor the stored state changes in a window.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_window_changes_no_answer_and_no_stored_value() {
    store_database("answers").await;
    let options = || Options {
        master_key: Some("window-master".to_string()),
        incidents: true,
        ..with_window(open_window())
    };

    let engine = Engine::boot(&failing("answers", true), options()).await;
    let instance = fail_behind_a_timer(&engine, STORE_CARD).await;
    let (status, answer) = engine
        .call("GET", &format!("/sutra/instances/{instance}"), "")
        .await;
    assert_eq!(status, 200, "{answer}");
    assert!(!answer.to_string().contains(STORE_CARD), "{answer}");
    let stored: Vec<u8> =
        sqlx::query_scalar("SELECT serialised FROM instance_state WHERE instance_id = $1::uuid")
            .bind(&instance)
            .fetch_one(&engine.pool)
            .await
            .expect("stored row");
    assert!(
        !stored
            .windows(STORE_CARD.len())
            .any(|w| w == STORE_CARD.as_bytes()),
        "the raw value is in the row"
    );
    engine.running.shutdown().await;

    // In the caller's request: the problem document and the dead letter.
    let engine = Engine::boot(&failing("answers", false), options()).await;
    let (status, answer) = engine
        .call(
            "POST",
            "/channels/go",
            &format!(r#"{{"card":"{STORE_CARD}"}}"#),
        )
        .await;
    assert!(
        !answer.to_string().contains(STORE_CARD),
        "{status} {answer}"
    );
    let detail: String = sqlx::query_scalar("SELECT detail FROM dead_letter")
        .fetch_one(&engine.pool)
        .await
        .expect("a dead letter");
    assert!(!detail.contains(STORE_CARD), "{detail}");
    assert!(detail.contains("***REDACTED***"), "{detail}");
    engine.running.shutdown().await;
}

// ---- how a window ends ---------------------------------------------------------------------------

/// The events the window records about itself, as `(event type, change or cause)`, in order.
async fn window_events(audit: &sqlx::PgPool) -> Vec<(String, String)> {
    let rows: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT event_type, diagnostic_json FROM audit_event \
         WHERE event_type LIKE 'AUDIT_REDACTION_%' ORDER BY ordinal",
    )
    .fetch_all(audit)
    .await
    .expect("rows");
    rows.into_iter()
        .map(|(event, detail)| {
            let detail: serde_json::Value =
                serde_json::from_str(&detail.expect("a detail")).expect("json");
            let what = detail["change"]
                .as_str()
                .or(detail["cause"].as_str())
                .expect("change or cause")
                .to_string();
            (event, what)
        })
        .collect()
}

async fn wait_for_window_events(audit: &sqlx::PgPool, count: usize) -> Vec<(String, String)> {
    for _ in 0..200 {
        let events = window_events(audit).await;
        if events.len() >= count {
            return events;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{:?}", window_events(audit).await);
}

fn pairs(events: &[(&str, &str)]) -> Vec<(String, String)> {
    events
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect()
}

/// A window ends at its instant without a restart, in audit and in the log, and says so once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn redaction_off_expires() {
    // The digest of the exact body sent for AFTER-9922: the relay's dedup key is not masked, so
    // it finds the one line of that request.
    let after = sutra_channels::http::sha256_truncated(br#"{"ref":"AFTER-9922"}"#);
    let capture = LogCapture::of(&["BEFORE-9911", "AFTER-9922", &after]);
    // The database server is up before the window starts to run.
    admin::database(&[]).await;
    let engine = Engine::boot(
        &keyed_wait("t1"),
        with_window(window(time::Duration::seconds(10), &[])),
    )
    .await;
    let audit = engine.audit.clone().expect("audit database");
    let refused = |key: &'static str| {
        let body = format!(r#"{{"ref":"{key}"}}"#);
        let engine = &engine;
        async move { engine.call("POST", "/channels/more", &body).await }
    };
    refused("BEFORE-9911").await;
    capture.line_with("BEFORE-9911").await;

    let events = wait_for_window_events(&audit, 2).await;
    assert_eq!(
        events,
        pairs(&[
            ("AUDIT_REDACTION_OFF", "opened"),
            ("AUDIT_REDACTION_RESTORED", "expired"),
        ])
    );

    refused("AFTER-9922").await;
    let instance = engine.park(&format!(r#"{{"card":"{CARD}"}}"#)).await;
    let stored: Vec<(String, bool)> = {
        engine.events_with(&instance, "INSTANCE_SUSPENDED").await;
        sqlx::query_as(
            "SELECT payload_json, redaction_off FROM audit_event WHERE instance_id = $1::uuid",
        )
        .bind(&instance)
        .fetch_all(&audit)
        .await
        .expect("rows")
    };
    assert!(stored.iter().all(|(_, off)| !off), "{stored:?}");
    // The relay after the end is logged once, masked and without the mark of the window.
    let lines = capture.lines();
    let relayed: Vec<_> = lines
        .iter()
        .filter(|line| {
            line.get("code").map(String::as_str) == Some("SUTRA.INBOUND.RELAY_UNCORRELATED")
                && line.get("dedup_key") == Some(&after)
        })
        .collect();
    assert_eq!(relayed.len(), 1, "{lines:?}");
    assert_eq!(relayed[0]["keys"], "key=***REDACTED***", "{:?}", relayed[0]);
    assert!(
        !relayed[0].contains_key("sutra.redaction_off"),
        "{:?}",
        relayed[0]
    );
    assert!(
        !relayed[0].contains_key("sutra.redaction_off.codes"),
        "{:?}",
        relayed[0]
    );
    // The value stays a mark, so a line that held it would have been captured.
    assert!(
        lines
            .iter()
            .all(|line| !line.values().any(|v| v.contains("AFTER-9922"))),
        "{lines:?}"
    );
    assert_eq!(window_events(&audit).await.len(), 2, "one RESTORED event");
    engine.running.shutdown().await;
}

/// A restart in an unchanged window writes no second event; a window that ended while the engine
/// was down is recorded at the next start, and does not open again.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_restart_does_not_reopen_or_repeat_a_window() {
    let (audit, audit_url) = admin::database(&["shipped/audit"]).await;
    let (pool, url) = admin::database(&["shipped/core", "shipped/deploy", "native"]).await;
    let spool = admin::temp_dir("spool");
    let redaction = window(time::Duration::seconds(8), &[]);
    let options = |redaction: AuditRedactionConfig| Options {
        audit_url: Some(audit_url.clone()),
        spool_dir: Some(spool.clone()),
        ..with_window(redaction)
    };
    let start = |redaction| Engine::boot_over(&[], options(redaction), pool.clone(), url.clone());

    let first = start(redaction.clone()).await;
    wait_for_window_events(&audit, 1).await;
    first.running.shutdown().await;
    let second = start(redaction.clone()).await;
    second.running.shutdown().await;
    assert_eq!(
        window_events(&audit).await,
        pairs(&[("AUDIT_REDACTION_OFF", "opened")])
    );

    // The instant passes while the engine is down; the same configuration starts redacted.
    tokio::time::sleep(Duration::from_secs(9)).await;
    let passed = AuditRedactionConfig {
        off: None,
        passed_until: Some("passed".to_string()),
        ignored_keys: Vec::new(),
    };
    let third = start(passed).await;
    let events = wait_for_window_events(&audit, 2).await;
    assert_eq!(
        events,
        pairs(&[
            ("AUDIT_REDACTION_OFF", "opened"),
            ("AUDIT_REDACTION_RESTORED", "found-expired"),
        ])
    );
    third.running.shutdown().await;
}

/// A window recorded as ended does not open again for its instant, whatever the clock says at
/// the next start.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_window_recorded_as_ended_stays_closed_after_a_restart() {
    let (audit, audit_url) = admin::database(&["shipped/audit"]).await;
    let replica = Replica::over_sql(&audit_url).await;
    let settings = open_window();
    let engine = replica.start(&masking(), settings.clone()).await;
    engine.running.shutdown().await;

    // What the recorder writes at the end of the window.
    let path = replica.spool.join("redaction.json");
    let mut state: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("state file")).expect("json");
    state["state"] = "restored".into();
    state["endedThrough"] = state["until"].clone();
    std::fs::write(&path, state.to_string()).expect("state file");

    let engine = Engine {
        audit: Some(audit.clone()),
        ..replica.start(&masking(), settings).await
    };
    let instance = run_one(&engine).await;
    let stored = rows(&engine, &instance).await;
    assert!(!stored.is_empty());
    assert!(stored
        .iter()
        .all(|r| !r.redaction_off && !r.payload_json.contains(CARD)));
    engine.running.shutdown().await;
    assert_eq!(
        window_events(&audit).await,
        pairs(&[("AUDIT_REDACTION_OFF", "opened")])
    );
}

// ---- removing what a window wrote ----------------------------------------------------------------

/// Whether any file under `dir` holds `text`, read as bytes.
fn holds(dir: &Path, text: &str) -> bool {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .any(|entry| {
            let path = entry.path();
            if path.is_dir() {
                return holds(&path, text);
            }
            std::fs::read(path)
                .is_ok_and(|body| body.windows(text.len()).any(|w| w == text.as_bytes()))
        })
}

/// The engine database, the spool and the store of engines started one after another.
struct Replica {
    pool: sqlx::PgPool,
    url: String,
    audit_url: Option<String>,
    spool: PathBuf,
    files: Option<PathBuf>,
}

impl Replica {
    async fn over_sql(audit_url: &str) -> Replica {
        let (pool, url) = admin::database(&["shipped/core", "shipped/deploy", "native"]).await;
        Replica {
            pool,
            url,
            audit_url: Some(audit_url.to_string()),
            spool: admin::temp_dir("spool"),
            files: None,
        }
    }

    /// Another replica of this engine: the same databases and a spool of its own.
    fn another(&self) -> Replica {
        Replica {
            pool: self.pool.clone(),
            url: self.url.clone(),
            audit_url: self.audit_url.clone(),
            spool: admin::temp_dir("spool"),
            files: None,
        }
    }

    async fn over_files() -> Replica {
        let (pool, url) = admin::database(&["shipped/core", "shipped/deploy", "native"]).await;
        Replica {
            pool,
            url,
            audit_url: None,
            spool: admin::temp_dir("spool"),
            files: Some(admin::temp_dir("files")),
        }
    }

    async fn start(&self, archive: &[u8], redaction: AuditRedactionConfig) -> Engine {
        let options = Options {
            stores: if self.files.is_some() {
                Stores::Files
            } else {
                Stores::Sql
            },
            audit_url: self.audit_url.clone(),
            spool_dir: Some(self.spool.clone()),
            files_dir: self.files.clone(),
            ..with_window(redaction)
        };
        Engine::boot_over(archive, options, self.pool.clone(), self.url.clone()).await
    }
}

async fn erase(engine: &Engine, body: &str) -> (u16, serde_json::Value) {
    engine
        .call("POST", "/admin/audit/clear-records/erase", body)
        .await
}

/// The rows of the audit database that hold `text`.
async fn rows_holding(audit: &sqlx::PgPool, text: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM audit_event a WHERE strpos(a::text, $1) > 0")
        .bind(text)
        .fetch_one(audit)
        .await
        .expect("count")
}

/// The event types of the trail of the instances, in order.
async fn trail(audit: &sqlx::PgPool) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT event_type FROM audit_event WHERE instance_id IS NOT NULL ORDER BY ordinal",
    )
    .fetch_all(audit)
    .await
    .expect("trail")
}

/// Run an instance that records a payload and a relay for a key nothing carries, both in clear.
async fn write_clear_records(replica: &Replica) {
    let engine = replica.start(&masking(), open_window()).await;
    run_one(&engine).await;
    // Shutdown ships what the spool holds.
    engine.running.shutdown().await;

    let engine = replica.start(&keyed_wait("t1"), open_window()).await;
    let (status, answer) = engine
        .call(
            "POST",
            "/channels/more",
            &format!(r#"{{"ref":"{UNKNOWN_KEY}"}}"#),
        )
        .await;
    assert!(status >= 400, "{status} {answer}");
    // Shutdown ships what the spool holds.
    engine.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn clear_records_are_erased_from_every_store_the_engine_owns() {
    // The audit database.
    let (audit, audit_url) = admin::database(&["shipped/audit"]).await;
    let replica = Replica::over_sql(&audit_url).await;
    write_clear_records(&replica).await;
    assert!(rows_holding(&audit, CARD).await > 0);
    assert!(rows_holding(&audit, UNKNOWN_KEY).await > 0);
    let before = trail(&audit).await;

    let engine = replica.start(&[], AuditRedactionConfig::default()).await;
    let (status, counted) = erase(&engine, r#"{"dryRun":true}"#).await;
    assert_eq!(status, 200, "{counted}");
    assert!(counted["sql"]["records"].as_u64() > Some(0), "{counted}");
    assert!(rows_holding(&audit, CARD).await > 0, "a dry run");
    let (status, answer) = erase(&engine, "{}").await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["sql"]["records"], counted["sql"]["records"]);
    assert_eq!(answer["complete"], true, "{answer}");
    assert_eq!(answer["notRemovable"].as_array().map(Vec::len), Some(3));
    assert_eq!(rows_holding(&audit, CARD).await, 0);
    assert_eq!(rows_holding(&audit, UNKNOWN_KEY).await, 0);
    assert!(!holds(&replica.spool, CARD));
    assert!(!holds(&replica.spool, UNKNOWN_KEY));
    assert_eq!(trail(&audit).await, before, "the trail has the same events");
    let (status, again) = erase(&engine, "{}").await;
    assert_eq!(status, 200, "{again}");
    assert_eq!(again["sql"]["records"], 0, "{again}");
    engine.running.shutdown().await;

    // The file store.
    let replica = Replica::over_files().await;
    write_clear_records(&replica).await;
    let files = replica.files.clone().expect("files");
    assert!(holds(&files, CARD));
    assert!(holds(&files, UNKNOWN_KEY));
    let engine = replica.start(&[], AuditRedactionConfig::default()).await;
    let (status, answer) = erase(&engine, "{}").await;
    assert_eq!(status, 200, "{answer}");
    assert!(answer["files"]["records"].as_u64() > Some(0), "{answer}");
    assert_eq!(answer["complete"], true, "{answer}");
    assert!(!holds(&files, CARD));
    assert!(!holds(&files, UNKNOWN_KEY));
    assert!(!holds(&replica.spool, CARD));
    assert!(holds(&files, "\"clearErased\":true"));
    assert!(!engine
        .file_events("SUTRA.AUDIT.CLEAR_RECORDS_ERASED")
        .await
        .is_empty());
    let (status, again) = erase(&engine, "{}").await;
    assert_eq!(status, 200, "{again}");
    assert_eq!(again["files"]["records"], 0, "{again}");
    engine.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_replica_whose_window_is_open_adds_records_after_a_removal() {
    let (audit, audit_url) = admin::database(&["shipped/audit"]).await;
    let first = Replica::over_sql(&audit_url).await;
    let second = first.another();
    write_clear_records(&first).await;
    let open = second.start(&masking(), open_window()).await;

    let closed = first.start(&[], AuditRedactionConfig::default()).await;
    let (status, answer) = erase(&closed, "{}").await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(rows_holding(&audit, CARD).await, 0);

    // The other replica still writes clear records into the shared database.
    run_one(&open).await;
    open.running.shutdown().await;
    assert!(rows_holding(&audit, CARD).await > 0);

    // Its window over, a second call removes what came late.
    let ended = second.start(&[], AuditRedactionConfig::default()).await;
    ended.running.shutdown().await;
    let (status, answer) = erase(&closed, "{}").await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(rows_holding(&audit, CARD).await, 0);
    closed.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_subject_erasure_reaches_clear_file_records() {
    use sutra_crypto::KeyProvider;
    use sutra_persistence::stores::{PgSubjectIndexStore, SubjectIndexStore};

    let engine = Engine::boot(
        &masking(),
        Options {
            stores: Stores::Files,
            master_key: Some("erasure-master".to_string()),
            ..with_window(open_window())
        },
    )
    .await;
    let instance = engine
        .park(&format!(r#"{{"ref":"K-1","card":"{CARD}"}}"#))
        .await;
    assert!(!engine.file_events("INSTANCE_SUSPENDED").await.is_empty());
    let files = engine.files.clone().expect("files");
    assert!(holds(&files, CARD));
    let deployment = engine.active_deployment().await;
    let blind = sutra_crypto::HkdfKeyProvider::new(b"erasure-master")
        .blind_index_key("t1")
        .expect("index key")
        .blind("caller-7");
    PgSubjectIndexStore::new(engine.pool.clone())
        .record(
            &sutra_persistence::DeploymentId::new(&deployment).expect("deployment id"),
            uuid::Uuid::parse_str(&instance).expect("uuid"),
            "caller",
            &blind,
        )
        .await
        .expect("subject row");
    // During the window too.
    let (status, answer) = engine
        .call(
            "POST",
            "/admin/subjects/erase",
            r#"{"keyId":"t1","subjectName":"caller","value":"caller-7"}"#,
        )
        .await;
    assert_eq!(status, 200, "{answer}");
    assert!(
        answer["clearFileRecordsErased"].as_u64() > Some(0),
        "{answer}"
    );
    assert!(!holds(&files, CARD));
    engine.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn an_open_window_refuses_the_removal() {
    let engine = Engine::boot(&masking(), with_window(open_window())).await;
    let (status, answer) = erase(&engine, "{}").await;
    assert_eq!(status, 409, "{answer}");
    assert_eq!(
        answer["code"], "SUTRA.ADMIN.AUDIT.REDACTION_STILL_OFF",
        "{answer}"
    );
    engine.running.shutdown().await;
}
