//! The compliance cycle travels with a delivery inside the engine: an instance that a `local://`
//! message starts counts for the cycle of the instance that sent it, also when that cycle was
//! closed before the delivery. PostgreSQL only.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use sutra_engine::{serve, DeploymentSourceKind, EngineConfig};

// ---- PG container (the sutra-persistence pg-suite pattern) ---------------------------------

static CONTAINER: OnceLock<(
    testcontainers::Container<testcontainers_modules::postgres::Postgres>,
    u16,
)> = OnceLock::new();

fn container_port() -> u16 {
    let (_, port) = CONTAINER.get_or_init(|| {
        std::thread::spawn(|| {
            use testcontainers::runners::SyncRunner;
            use testcontainers::ImageExt;
            let container = testcontainers_modules::postgres::Postgres::default()
                .with_tag("16-alpine")
                .start()
                .expect("start postgres:16-alpine (docker required)");
            sutra_testkit::reap_on_exit(container.id());
            let port = container.get_host_port_ipv4(5432).expect("mapped 5432");
            (container, port)
        })
        .join()
        .expect("container bootstrap thread")
    });
    *port
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .expect("repo root")
        .to_path_buf()
}

/// The shipped families and the engine's own, which the timer the flow holds at needs.
fn migration_roots() -> Vec<PathBuf> {
    let migrations = repo_root().join("rust/crates/sutra-persistence/migrations");
    ["shipped/core", "shipped/audit", "shipped/deploy", "native"]
        .iter()
        .map(|family| migrations.join(family))
        .collect()
}

// ---- the deployment ------------------------------------------------------------------------

/// `first` holds at a timer, long enough to close the cycle, then sends to `second` over a
/// `local://` channel. `second` declares the one coverage path.
const BPMN: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0"
                  targetNamespace="urn:sutra:module:cycle-demo:1.0.0">
  <bpmn:process id="first">
    <bpmn:startEvent id="S1">
      <bpmn:extensionElements><q:source channel="first-in" name="payload"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:intermediateCatchEvent id="Hold">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT5S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:serviceTask id="Hop" implementation="hop.hbs">
      <bpmn:extensionElements>
        <q:send channel="to-second" mode="native" contentType="application/json"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="E1"/>
    <bpmn:sequenceFlow id="a1" sourceRef="S1" targetRef="Hold"/>
    <bpmn:sequenceFlow id="a2" sourceRef="Hold" targetRef="Hop"/>
    <bpmn:sequenceFlow id="a3" sourceRef="Hop" targetRef="E1"/>
  </bpmn:process>
  <bpmn:process id="second">
    <bpmn:extensionElements><q:coverage path="hop" flows="g1"/></bpmn:extensionElements>
    <bpmn:startEvent id="S2">
      <bpmn:extensionElements><q:source channel="second-in" name="payload"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:endEvent id="E2"/>
    <bpmn:sequenceFlow id="g1" sourceRef="S2" targetRef="E2"/>
  </bpmn:process>
</bpmn:definitions>
"#;

const CHANNELS_YAML: &str = r#"channels:
  - name: first-in
    transport: http
    bind: "POST /channels/first-in"
    codec: json
    ack-mode: on-persist
    cloudevents-mode: none
    auth:
      scheme: apikey
      apikey:
        value: cycle-demo-key
        header: X-Api-Key
  - name: second-in
    transport: local
    codec: json
    cloudevents-mode: none
  - name: to-second
    direction: outbound
    transport: local
    bind: local://second-in
    cloudevents-mode: none
"#;

const DATASTORES_YAML: &str = r#"datastores:
  - name: coverage
    type: sql
    sql:
      url-ref: env:CYCLE_E2E_DB_URL
      username-ref: env:CYCLE_E2E_DB_USER
      password-ref: env:CYCLE_E2E_DB_PASSWORD
    dataClass: operational
"#;

fn write(path: PathBuf, content: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

fn synthesize_deployments_dir() -> PathBuf {
    let base = std::env::temp_dir().join(format!("cycle-e2e-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let pkg = base.join("default--cycle-demo--1.0.0");
    write(pkg.join("bpmn/cycle-demo.bpmn"), BPMN);
    write(
        pkg.join("templates/hop.hbs"),
        "{\"ref\":\"{{payload.ref}}\"}",
    );
    write(pkg.join("channels.yaml"), CHANNELS_YAML);
    write(pkg.join("datastores.yaml"), DATASTORES_YAML);
    write(
        pkg.join("package.yaml"),
        "labels:\n  \"tenant\": \"default\"\n  \"module\": \"cycle-demo\"\n  \"version\": \"1.0.0\"\nengine:\n  minContract: 1\n",
    );
    let out = base.join("archives");
    std::fs::create_dir_all(&out).expect("archives dir");
    sutra_loader::assemble_dir(&pkg, &out, &sutra_loader::PackageOptions::default())
        .expect("synthetic package seals into one .sutra archive");
    out
}

// ---- minimal blocking HTTP POST (dependency-free, the smoke.rs style) ----------------------

/// POST `body` as JSON and answer `(status, response body)`. `api_key` is the channel intake's
/// header; the worker routes are operate-posture and take none.
fn http_post(addr: SocketAddr, path: &str, body: &str, api_key: Option<&str>) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect");
    let key_header = api_key
        .map(|k| format!("X-Api-Key: {k}\r\n"))
        .unwrap_or_default();
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\n{key_header}\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .expect("request");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("response");
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .expect("status code");
    // Chunked or not, the JSON object we care about starts at the first '{' after the headers.
    let payload = response
        .split_once("\r\n\r\n")
        .map(|(_, rest)| rest.to_string())
        .unwrap_or_default();
    let json = match (payload.find('{'), payload.rfind('}')) {
        (Some(start), Some(end)) if end >= start => payload[start..=end].to_string(),
        _ => payload,
    };
    (status, json)
}

// ---- the slice ------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_message_hands_its_cycle_to_the_instance_it_starts() {
    let pg_port = container_port();
    let admin = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!(
            "postgres://postgres:postgres@127.0.0.1:{pg_port}/postgres"
        ))
        .await
        .expect("admin pool");
    sqlx::query("CREATE DATABASE cycle_e2e")
        .execute(&admin)
        .await
        .expect("create database");
    let datasource_url = format!("postgres://postgres:postgres@127.0.0.1:{pg_port}/cycle_e2e");
    std::env::set_var(
        "CYCLE_E2E_DB_URL",
        format!("postgres://127.0.0.1:{pg_port}/cycle_e2e"),
    );
    std::env::set_var("CYCLE_E2E_DB_USER", "postgres");
    std::env::set_var("CYCLE_E2E_DB_PASSWORD", "postgres");

    let engine = serve(EngineConfig {
        deployment_source: DeploymentSourceKind::Dir,
        crypto_master_key: None,
        crypto_envelope: Default::default(),
        incident_sql: false,
        deployments_dir: Some(synthesize_deployments_dir()),
        deployments_poll_interval: std::time::Duration::from_secs(2),
        http_port: 0,
        http_max_body_bytes: 2 * 1024 * 1024,
        datasource_url: Some(datasource_url.clone()),
        datasource_username: None,
        datasource_password: None,
        outbox_tick_interval: std::time::Duration::from_millis(200),
        outbox_tuning: Default::default(),
        datasource_pools: Default::default(),
        outbox_retry: Default::default(),
        deferred_ack: Default::default(),
        external_task: Default::default(),
        instance_sweep: Default::default(),
        engine_shards: crate::shard_support::engine_shards_from_env(),
        instance_retention: Default::default(),
        audit: Default::default(),
        payload_cap_bytes: 10 * 1024 * 1024,
        // The fixture role (testcontainers postgres superuser) has BYPASSRLS; relax the boot
        // check in tests only. rls_bypass_it proves the enforcement itself.
        rls_bypass_check_enabled: false,
        telemetry: sutra_engine::TelemetryConfig::default(),
        admin_auth: Default::default(),
        capacity_pools: Vec::new(),
        object_stores: Vec::new(),
        now_override: None,
        connectivity_events_channel: None,
        boot: sutra_engine::config::BootSettings {
            migration_roots: Some(migration_roots()),
            ..Default::default()
        },
    })
    .await
    .expect("engine boots");
    let addr = engine.local_addr;

    let rows = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&datasource_url)
        .await
        .expect("assertion pool");
    // The deployment seeds its declared path when it is activated.
    let deployment: String =
        sqlx::query_scalar("SELECT DISTINCT deployment_id FROM coverage_metric")
            .fetch_one(&rows)
            .await
            .expect("seeded coverage row");

    let store =
        sutra_datastore::CoverageStore::from_definition(&sutra_datastore::StoreDefinition {
            name: sutra_datastore::COVERAGE_STORE_NAME.to_string(),
            store_type: "sql".to_string(),
            properties: BTreeMap::from([("sql.url".to_string(), datasource_url.clone())]),
            structure: None,
        })
        .expect("coverage store");
    store
        .declare_cycle(&deployment, "2026-11")
        .await
        .expect("declare");
    store
        .activate_cycle(&deployment, "2026-11")
        .await
        .expect("activate");

    let (status, body) = tokio::task::spawn_blocking(move || {
        http_post(
            addr,
            "/channels/first-in",
            "{\"ref\":\"R-1\"}",
            Some("cycle-demo-key"),
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 202, "ack-mode on-persist answers 202: {body}");
    // Closed while the first instance still holds: nothing is delivered yet.
    store
        .deactivate_cycle(&deployment, "2026-11")
        .await
        .expect("deactivate");

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let in_cycle: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM coverage_cycle_metric \
             WHERE deployment_id = $1 AND cycle_label = '2026-11' AND covered",
        )
        .bind(&deployment)
        .fetch_one(&rows)
        .await
        .expect("cycle rows");
        if in_cycle == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the second instance did not mark the cycle of the first"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let plain: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM coverage_metric WHERE deployment_id = $1 AND covered",
    )
    .bind(&deployment)
    .fetch_one(&rows)
    .await
    .expect("plain rows");
    assert_eq!(plain, 0, "no cycle was active at the delivery");

    // The read a start makes, timed against a database on the same host.
    let mut reads = Vec::with_capacity(500);
    for _ in 0..500 {
        let started = Instant::now();
        store.active_cycle(&deployment).await.expect("active cycle");
        reads.push(started.elapsed());
    }
    reads.sort_unstable();
    println!(
        "active-cycle read at a start: median {:?}, p99 {:?}",
        reads[250], reads[494]
    );

    engine.shutdown().await;
}
