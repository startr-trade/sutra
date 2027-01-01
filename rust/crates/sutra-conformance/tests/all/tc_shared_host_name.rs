//! Conformance: two engine containers with one host name over one database.
//!
//! A host name is not an identity: two containers can be started with the same one. The leader
//! lease of a role must still belong to exactly one of the two engines, and the other must take
//! it over once that one is gone. And neither may take the other for a process that is dead: what
//! an engine holds for a synchronous call stays its own while it runs.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::support::engine::{self, EngineBuilder, EngineHandle, PgFixture};
use crate::support::util;
use crate::support::{audit_sinks_archives, AUDITED_API_KEY};

const HOST_NAME: &str = "shared";
const ROLE: &str = "timer-leader";
const ACQUIRED: &str = "SUTRA.LEADERSHIP.DB.ACQUIRED";

struct Topology {
    pg: PgFixture,
    engines: [EngineHandle; 2],
}

fn topology() -> Topology {
    let pg = engine::start_postgres("shn");
    let archives = audit_sinks_archives();
    // One after the other: the first runs the engine's migrations alone.
    let engines = ["shn-a", "shn-b"].map(|name| {
        EngineBuilder::new(name, &pg)
            .env("AUDITED_API_KEY", AUDITED_API_KEY)
            .env("HOSTNAME", HOST_NAME)
            .expected_deployments(1)
            .start(&archives)
    });
    Topology { pg, engines }
}

fn docker(args: &[&str]) -> String {
    let out = Command::new("docker").args(args).output().expect("docker");
    assert!(out.status.success(), "docker {args:?}: {out:?}");
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

/// Whether the engine's log says that it has acquired the role.
fn has_acquired(engine: &EngineHandle) -> bool {
    docker(&["logs", engine.container.id()])
        .lines()
        .any(|line| line.contains(ACQUIRED) && line.contains(ROLE))
}

#[test]
#[ignore = "docker"]
fn tc_two_engines_with_one_host_name_have_one_leader() {
    let _suite = sutra_testkit::hold_suite!("shn");
    let topology = topology();

    std::thread::sleep(Duration::from_secs(15));
    let leading = topology.engines.each_ref().map(has_acquired);
    assert_eq!(
        leading.iter().filter(|leads| **leads).count(),
        1,
        "exactly one engine acquires {ROLE}: {leading:?}"
    );

    let leader = usize::from(leading[1]);
    let (killed, survivor) = (&topology.engines[leader], &topology.engines[1 - leader]);
    docker(&["kill", "--signal", "KILL", killed.container.id()]);
    let since = Instant::now();
    while !has_acquired(survivor) {
        assert!(
            since.elapsed() < Duration::from_secs(35),
            "the other engine never acquired {ROLE}"
        );
        std::thread::sleep(Duration::from_millis(250));
    }

    let holder = docker(&[
        "exec",
        topology.pg.container.id(),
        "psql",
        "-U",
        "postgres",
        "-d",
        "postgres",
        "-tAc",
        &format!("SELECT holder FROM lease WHERE name = '{ROLE}'"),
    ]);
    assert!(
        holder.trim().starts_with(&format!("{HOST_NAME}-")),
        "the row names a replica of the host: {holder:?}"
    );
}

const CALL_API_KEY: &str = "shared-host-call-test-key";
/// How long the called side takes to answer: several sweep intervals, and inside the 30 s an
/// HTTP call is given before it counts as failed and its delivery may run again.
const ANSWER_AFTER: Duration = Duration::from_secs(25);
/// When the message is sent again, counted from its first sending.
const SEND_AGAIN_AFTER: Duration = Duration::from_secs(15);

const CALL_CHANNELS: &str = r#"channels:
  - name: call-in
    transport: http
    bind: "POST /channels/call"
    codec: json
    cloudevents-mode: none
    idempotency-key-header: X-Event-Id
    auth:
      scheme: apikey
      apikey:
        value: env:SHARED_CALL_API_KEY
        header: X-Api-Key

  - name: svc
    direction: outbound
    transport: http
    bind: "${SHARED_CALL_URL}"
    cloudevents-mode: none
    ack-mode: on-complete
"#;

const CALL_PACKAGE: &str = r#"labels:
  "tenant": "default"
  "module": "sharedcall"
  "version": "1.0.0"
engine:
  minContract: 1
"#;

/// One start, one synchronous call, the end.
const CALL_PROCESS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0"
                  id="Definitions_call"
                  targetNamespace="urn:sutra:module:sharedcall:1.0.0">
  <bpmn:process id="call" name="Call and end" isExecutable="true">
    <bpmn:extensionElements>
      <q:variables>
        <q:variable name="requestBody" type="object"/>
      </q:variables>
    </bpmn:extensionElements>
    <bpmn:startEvent id="Start">
      <bpmn:extensionElements>
        <q:source channel="call-in"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="Build">
      <bpmn:dataInputAssociation>
        <bpmn:assignment>
          <bpmn:from>{ref: payload.ref}</bpmn:from>
          <bpmn:to>requestBody</bpmn:to>
        </bpmn:assignment>
      </bpmn:dataInputAssociation>
    </bpmn:serviceTask>
    <bpmn:serviceTask id="Call" implementation="channel:svc">
      <bpmn:extensionElements>
        <q:timeout duration="PT90S"/>
      </bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="End"/>
    <bpmn:sequenceFlow id="F1" sourceRef="Start" targetRef="Build"/>
    <bpmn:sequenceFlow id="F2" sourceRef="Build" targetRef="Call"/>
    <bpmn:sequenceFlow id="F3" sourceRef="Call" targetRef="End"/>
  </bpmn:process>
</bpmn:definitions>
"#;

/// Seal the package of the calling process into a directory of archives.
fn call_archives() -> PathBuf {
    let package = util::world_readable_temp_dir("sutra-shared-call").join("package");
    std::fs::create_dir_all(package.join("bpmn")).expect("package directory");
    for (file, content) in [
        ("channels.yaml", CALL_CHANNELS),
        ("package.yaml", CALL_PACKAGE),
        ("bpmn/call.bpmn", CALL_PROCESS),
    ] {
        std::fs::write(package.join(file), content).expect("package file");
    }
    let out = util::world_readable_temp_dir("sutra-archives");
    sutra_loader::package::assemble_dir(&package, &out, &sutra_loader::PackageOptions::default())
        .unwrap_or_else(|e| panic!("assemble {}: {e}", package.display()));
    util::make_world_readable(&out);
    out
}

/// The called side: counts the calls as they arrive and answers each after [`ANSWER_AFTER`].
fn start_slow_side() -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("0.0.0.0:0").expect("bind the called side");
    let port = listener.local_addr().expect("its address").port();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let counter = Arc::clone(&counter);
            std::thread::spawn(move || answer_slowly(stream, &counter));
        }
    });
    (port, calls)
}

fn answer_slowly(mut stream: TcpStream, calls: &AtomicUsize) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone the connection"));
    let mut length = 0;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap_or(0);
        }
    }
    if reader.read_exact(&mut vec![0; length]).is_err() {
        return;
    }
    calls.fetch_add(1, Ordering::SeqCst);
    std::thread::sleep(ANSWER_AFTER);
    let _ = stream.write_all(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\
          Connection: close\r\n\r\n{}",
    );
}

/// Send the one message, with its deduplication key, without waiting for the answer.
fn send_call(port: u16) -> std::thread::JoinHandle<String> {
    std::thread::spawn(move || {
        let body = r#"{"ref":"SHC-1"}"#;
        let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect to the engine");
        write!(
            stream,
            "POST /channels/call HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n\
             X-Api-Key: {CALL_API_KEY}\r\nX-Event-Id: evt-shared-call\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n{body}",
            body.len()
        )
        .expect("send to the engine");
        let mut answer = String::new();
        let _ = stream.read_to_string(&mut answer);
        answer
    })
}

/// The holders of the in-flight markers.
fn marker_holders(pg: &PgFixture) -> Vec<String> {
    docker(&[
        "exec",
        pg.container.id(),
        "psql",
        "-U",
        "postgres",
        "-d",
        "postgres",
        "-tAc",
        "SELECT holder FROM inflight_sync_chain",
    ])
    .split_whitespace()
    .map(str::to_owned)
    .collect()
}

#[test]
#[ignore = "docker"]
fn tc_two_engines_with_one_host_name_keep_their_chains() {
    let _suite = sutra_testkit::hold_suite!("shc");
    let pg = engine::start_postgres("shc");
    let archives = call_archives();
    let (called_port, calls) = start_slow_side();
    let start = |name: &str| {
        EngineBuilder::new(name, &pg)
            .env("SHARED_CALL_API_KEY", CALL_API_KEY)
            .env(
                "SHARED_CALL_URL",
                format!("http://host.docker.internal:{called_port}/call"),
            )
            .env("HOSTNAME", HOST_NAME)
            .env("SUTRA_INSTANCE_SWEEP_INTERVAL", "PT5S")
            .host_gateway()
            .expected_deployments(1)
            .start(&archives)
    };

    let first = start("shc-a");
    let sent = Instant::now();
    let _first_answer = send_call(first.http_port);
    while calls.load(Ordering::SeqCst) == 0 {
        assert!(
            sent.elapsed() < Duration::from_secs(20),
            "the first engine never made the call"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    let held = marker_holders(&pg);
    assert_eq!(
        held.len(),
        1,
        "the chain under way has its marker: {held:?}"
    );

    // The second engine sweeps as it starts and then every 5 s.
    let second = start("shc-b");
    std::thread::sleep(SEND_AGAIN_AFTER.saturating_sub(sent.elapsed()));
    assert!(
        sent.elapsed() < ANSWER_AFTER,
        "the first call is still under way"
    );
    let again = send_call(second.http_port);
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        sent.elapsed() < ANSWER_AFTER,
        "what follows is read while the first call is under way"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the message sent again to the second engine makes no second call"
    );
    assert_eq!(
        marker_holders(&pg),
        held,
        "the first engine keeps its marker"
    );
    drop(again);
}
