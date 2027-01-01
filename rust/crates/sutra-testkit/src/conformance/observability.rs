//! The single-image observability stack as a test container: the collector, Loki, Tempo and
//! Prometheus an engine exports to, asked over their query APIs.
//!
//! The container mounts the configuration files of `deploy/observability`, so what a suite proves is
//! what an operator runs. Nothing starts it but [`start_stack`], which a suite calls from the first
//! test that needs a stack.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant, SystemTime};

use testcontainers::core::{AccessMode, IntoContainerPort, Mount};
use testcontainers::runners::SyncRunner;
use testcontainers::{Container, GenericImage, ImageExt};

use super::util;

/// The stack's image.
pub const STACK_IMAGE: &str = "grafana/otel-lgtm";
/// Tag and digest together: a tag that moves changes nothing.
pub const STACK_TAG: &str =
    "0.36.0@sha256:57c04cbd8e7022f32bb84c4ac005d79baf8b08e2c5be44facf11f5f1f9944ba2";

const LOKI_PORT: u16 = 3100;
const TEMPO_PORT: u16 = 3200;
const PROMETHEUS_PORT: u16 = 9090;
const COLLECTOR_HEALTH_PORT: u16 = 13133;
/// The collector's configuration files a stack mounts, from `deploy/observability`.
const CONFIG_FILES: [&str; 2] = ["otelcol-config.yaml", "loki-config.yaml"];
const READY_TIMEOUT: Duration = Duration::from_secs(120);
/// How many records or traces one query returns at most.
const LOG_LIMIT: usize = 20_000;
const TRACE_LIMIT: usize = 1_000;

/// One running stack. Park it in a `static`, like [`super::engine::EngineHandle`].
pub struct ObservabilityStack {
    /// The live testcontainers handle; the same drop rules as an engine's.
    pub container: Container<GenericImage>,
    /// The stack's address on the suite network.
    pub container_name: String,
    loki_port: u16,
    tempo_port: u16,
    prometheus_port: u16,
}

/// Starts a stack on the network of `suite_of(name_hint)`, named `<name_hint>-stack-<short_id()>`,
/// and waits up to 120 s until the collector, Loki, Tempo and Prometheus answer that they are ready.
/// It does not wait for Grafana, which no suite asks.
pub fn start_stack(name_hint: &str) -> ObservabilityStack {
    let container_name = format!("{name_hint}-stack-{}", util::short_id());
    let dir = util::world_readable_temp_dir("sutra-observability");
    for file in CONFIG_FILES {
        let source = util::repo_root().join("deploy/observability").join(file);
        std::fs::copy(&source, dir.join(file))
            .unwrap_or_else(|e| panic!("copy {}: {e}", source.display()));
    }
    util::make_world_readable(&dir);

    let mut image = GenericImage::new(STACK_IMAGE, STACK_TAG)
        .with_exposed_port(LOKI_PORT.tcp())
        .with_exposed_port(TEMPO_PORT.tcp())
        .with_exposed_port(PROMETHEUS_PORT.tcp())
        .with_exposed_port(COLLECTOR_HEALTH_PORT.tcp())
        .with_startup_timeout(Duration::from_secs(180))
        .with_network(util::network_for(util::suite_of(name_hint)))
        .with_container_name(&container_name);
    for file in CONFIG_FILES {
        image = image.with_mount(
            Mount::bind_mount(
                dir.join(file).to_string_lossy().to_string(),
                format!("/otel-lgtm/{file}"),
            )
            .with_access_mode(AccessMode::ReadOnly),
        );
    }
    let container = image
        .start()
        .expect("start the observability stack (docker required)");
    crate::reap_on_exit(container.id());

    let mapped = |port: u16| {
        container
            .get_host_port_ipv4(port)
            .unwrap_or_else(|e| panic!("mapped {port}: {e}"))
    };
    let loki_port = mapped(LOKI_PORT);
    let tempo_port = mapped(TEMPO_PORT);
    let prometheus_port = mapped(PROMETHEUS_PORT);
    let health_port = mapped(COLLECTOR_HEALTH_PORT);

    let waiting = Instant::now();
    let deadline = waiting + READY_TIMEOUT;
    for (port, path) in [
        (loki_port, "/ready"),
        (tempo_port, "/ready"),
        (prometheus_port, "/-/ready"),
        (health_port, "/ready"),
    ] {
        while status_of(port, path) != Some(200) {
            if Instant::now() >= deadline {
                let logs = std::process::Command::new("docker")
                    .args(["logs", "--tail", "100", container.id()])
                    .output()
                    .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                    .unwrap_or_else(|e| format!("<docker logs failed: {e}>"));
                panic!("the observability stack never answered {path} on {port}:\n{logs}");
            }
            std::thread::sleep(Duration::from_millis(200));
        }
    }
    eprintln!(
        "observability stack {container_name} ready {} ms after its start",
        waiting.elapsed().as_millis()
    );

    ObservabilityStack {
        container,
        container_name,
        loki_port,
        tempo_port,
        prometheus_port,
    }
}

/// The status of a blocking GET on `127.0.0.1:<port>`; `None` while nothing answers.
fn status_of(port: u16, path: &str) -> Option<u16> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .ok()?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).ok()?;
    String::from_utf8_lossy(&response)
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

/// One log record as Loki answers it.
#[derive(Debug, Clone, PartialEq)]
pub struct StackLogRecord {
    /// The record's own time.
    pub at_ns: i64,
    pub body: String,
    /// Stream labels and attributes together, names as Loki writes them (dots as underscores).
    pub attributes: BTreeMap<String, String>,
}

impl ObservabilityStack {
    /// `http://<container name>:4317`: what an engine on the same network is given.
    pub fn otlp_endpoint(&self) -> String {
        format!("http://{}:4317", self.container_name)
    }

    /// Loki `query_range` over the last hour and the next minute, oldest first, up to 20,000
    /// records.
    pub async fn log_records(&self, logql: &str) -> Vec<StackLogRecord> {
        let (start, end) = window();
        let answer = query(
            self.loki_port,
            "/loki/api/v1/query_range",
            &[
                ("query", logql.to_string()),
                ("start", start.as_nanos().to_string()),
                ("end", end.as_nanos().to_string()),
                ("limit", LOG_LIMIT.to_string()),
                ("direction", "forward".to_string()),
            ],
        )
        .await;
        let mut records = Vec::new();
        for stream in items(&answer["data"]["result"]) {
            let attributes = labels(&stream["stream"]);
            for value in items(&stream["values"]) {
                records.push(StackLogRecord {
                    at_ns: text(&value[0]).parse().expect("a record's time"),
                    body: text(&value[1]),
                    attributes: attributes.clone(),
                });
            }
        }
        records.sort_by_key(|r| r.at_ns);
        records
    }

    /// Tempo `/api/v2/traces/<id>`: the (service name, span name) pairs; empty while the trace is
    /// not known.
    pub async fn trace(&self, trace_id: &str) -> Vec<(String, String)> {
        let url = format!(
            "http://127.0.0.1:{}/api/v2/traces/{trace_id}",
            self.tempo_port
        );
        let response = reqwest::Client::new()
            .get(&url)
            .header("Accept", "application/json")
            .send()
            .await
            .unwrap_or_else(|e| panic!("GET {url}: {e}"));
        if response.status().as_u16() == 404 {
            return Vec::new();
        }
        let answer = answer_of(&url, response).await;
        let trace = &answer["trace"];
        let batches = if trace["resourceSpans"].is_array() {
            &trace["resourceSpans"]
        } else {
            &trace["batches"]
        };
        let mut spans = Vec::new();
        for batch in items(batches) {
            let service = items(&batch["resource"]["attributes"])
                .iter()
                .find(|a| a["key"] == "service.name")
                .map(|a| text(&a["value"]["stringValue"]))
                .unwrap_or_default();
            for scope in items(&batch["scopeSpans"]) {
                for span in items(&scope["spans"]) {
                    spans.push((service.clone(), text(&span["name"])));
                }
            }
        }
        spans
    }

    /// Tempo `/api/search` over the same time: the ids of the traces that match.
    pub async fn trace_ids(&self, traceql: &str) -> Vec<String> {
        let (start, end) = window();
        let answer = query(
            self.tempo_port,
            "/api/search",
            &[
                ("q", traceql.to_string()),
                ("start", start.as_secs().to_string()),
                ("end", end.as_secs().to_string()),
                ("limit", TRACE_LIMIT.to_string()),
            ],
        )
        .await;
        items(&answer["traces"])
            .iter()
            .map(|t| text(&t["traceID"]))
            .collect()
    }

    /// Prometheus `/api/v1/query`: labels and value of each series.
    pub async fn metric(&self, promql: &str) -> Vec<(BTreeMap<String, String>, f64)> {
        let answer = query(
            self.prometheus_port,
            "/api/v1/query",
            &[("query", promql.to_string())],
        )
        .await;
        items(&answer["data"]["result"])
            .iter()
            .map(|series| {
                (
                    labels(&series["metric"]),
                    text(&series["value"][1]).parse().expect("a sample's value"),
                )
            })
            .collect()
    }
}

/// The time a query looks at, as offsets from the epoch: the last hour and the next minute.
fn window() -> (Duration, Duration) {
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("a clock after 1970");
    (
        now - Duration::from_secs(3600),
        now + Duration::from_secs(60),
    )
}

/// One query. A refusal panics with the answer.
async fn query(port: u16, path: &str, params: &[(&str, String)]) -> serde_json::Value {
    let url = format!("http://127.0.0.1:{port}{path}");
    let response = reqwest::Client::new()
        .get(&url)
        .query(params)
        .send()
        .await
        .unwrap_or_else(|e| panic!("GET {url}: {e}"));
    answer_of(&format!("{url} {params:?}"), response).await
}

async fn answer_of(what: &str, response: reqwest::Response) -> serde_json::Value {
    let status = response.status();
    let body = response
        .text()
        .await
        .unwrap_or_else(|e| panic!("{what}: read the answer: {e}"));
    assert_eq!(status.as_u16(), 200, "{what} was refused: {body}");
    serde_json::from_str(&body).unwrap_or_else(|e| panic!("{what}: not JSON ({e}): {body}"))
}

/// The elements of an array; none for anything else (an empty answer may leave a member out).
fn items(value: &serde_json::Value) -> &[serde_json::Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}

fn text(value: &serde_json::Value) -> String {
    value.as_str().unwrap_or_default().to_string()
}

fn labels(value: &serde_json::Value) -> BTreeMap<String, String> {
    value
        .as_object()
        .map(|members| {
            members
                .iter()
                .map(|(name, value)| (name.clone(), text(value)))
                .collect()
        })
        .unwrap_or_default()
}
