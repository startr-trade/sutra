//! A wait inside a scope that finishes within one step, and a loop marker the engine cannot run,
//! are refused when a package is linted.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::Path;

use sutra_loader::{
    assemble_dir, deployment_send_faults, lint_dir, read_archive, write_archive, ArchiveManifest,
    LintReport, LintSeverity, PackageOptions,
};

const WAIT_SCOPE: &str = "SUTRA.CONFIG.BPMN.WAIT_UNSUPPORTED_SCOPE";
const UNKNOWN_CALLED: &str = "SUTRA.CONFIG.CALL_ACTIVITY.UNKNOWN_CALLED_ELEMENT";
const INERT: &str = "SUTRA.CONFIG.CHANNEL.INERT";
const LOOP: &str = "SUTRA.CONFIG.BPMN.LOOP_NOT_APPLICABLE";

const PACKAGE_YAML: &str =
    "labels:\n  \"tenant\": \"t1\"\n  \"module\": \"demo\"\n  \"version\": \"1.0.0\"\nengine:\n  minContract: 1\n";

const CHANNELS: &str = "channels:\n  - name: go\n    transport: local\n    codec: json\n    cloudevents-mode: none\n  - name: reply-in\n    transport: local\n    codec: json\n    cloudevents-mode: none\n  - name: out\n    transport: http\n    direction: outbound\n    bind: http://127.0.0.1:9/x\n    codec: json\n    cloudevents-mode: none\n";

const RECEIVE: &str = r#"<bpmn:receiveTask id="W">
  <bpmn:extensionElements><q:source channel="reply-in" name="reply"/></bpmn:extensionElements>
</bpmn:receiveTask>"#;
const USER_TASK: &str = r#"<bpmn:userTask id="W"/>"#;

fn write(root: &Path, rel: &str, content: &str) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

/// A package whose `main` process starts on `go` and runs the element `Step`; `others` are further
/// processes of the same package.
fn report(step: &str, others: &str) -> LintReport {
    let dir = tempfile::tempdir().unwrap();
    write_package(dir.path(), step, others);
    lint_dir(dir.path())
}

fn write_package(root: &Path, step: &str, others: &str) {
    write(root, "package.yaml", PACKAGE_YAML);
    write(root, "channels.yaml", CHANNELS);
    write(root, "bpmn/flow.bpmn", &flow(step, others));
}

fn flow(step: &str, others: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0" targetNamespace="urn:sutra:module:demo:1.0.0">
  <bpmn:process id="main" isExecutable="true">
    <bpmn:extensionElements><q:variables>
      <q:variable name="kind" type="string"/>
      <q:variable name="id" type="string"/>
    </q:variables></bpmn:extensionElements>
    <bpmn:startEvent id="S">
      <bpmn:extensionElements><q:source channel="go"/></bpmn:extensionElements>
    </bpmn:startEvent>
{step}
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="Step"/>
    <bpmn:sequenceFlow id="f2" sourceRef="Step" targetRef="E"/>
  </bpmn:process>
{others}
</bpmn:definitions>"#
    )
}

/// `InS -> wait -> InE`, where `wait` is the element with id `W`.
fn scope_body(wait: &str) -> String {
    format!(
        r#"<bpmn:startEvent id="InS"/>
{wait}
<bpmn:endEvent id="InE"/>
<bpmn:sequenceFlow id="i1" sourceRef="InS" targetRef="W"/>
<bpmn:sequenceFlow id="i2" sourceRef="W" targetRef="InE"/>"#
    )
}

fn process(id: &str, body: &str) -> String {
    format!(r#"<bpmn:process id="{id}" isExecutable="true">{body}</bpmn:process>"#)
}

fn sub_process(id: &str, body: &str) -> String {
    format!(r#"<bpmn:subProcess id="{id}">{body}</bpmn:subProcess>"#)
}

fn call(called: &str, extension: &str) -> String {
    format!(
        r#"<bpmn:callActivity id="Step" calledElement="{called}">
  <bpmn:extensionElements>{extension}</bpmn:extensionElements>
</bpmn:callActivity>"#
    )
}

fn errors_of(report: &LintReport, code: &str) -> Vec<String> {
    report
        .errors()
        .filter(|d| d.code == code)
        .map(|d| d.message.clone())
        .collect()
}

fn codes_of(report: &LintReport) -> Vec<String> {
    report.diagnostics.iter().map(|d| d.code.clone()).collect()
}

#[test]
fn a_wait_in_a_sub_process_is_refused() {
    let report = report(&sub_process("Step", &scope_body(RECEIVE)), "");
    let found = errors_of(&report, WAIT_SCOPE);
    assert_eq!(found.len(), 1, "{:?}", codes_of(&report));
    assert!(found[0].contains("sub-process 'Step'"), "{}", found[0]);
    assert!(found[0].contains("'W'"), "{}", found[0]);
    assert!(
        !codes_of(&report).iter().any(|c| c == INERT),
        "{:?}",
        codes_of(&report)
    );
}

#[test]
fn every_parking_construct_is_refused_in_a_called_process() {
    let constructs = [
        ("a userTask", USER_TASK),
        ("a receiveTask", RECEIVE),
        (
            "a message catch event",
            r#"<bpmn:intermediateCatchEvent id="W">
  <bpmn:extensionElements><q:source channel="reply-in" name="reply"/></bpmn:extensionElements>
  <bpmn:messageEventDefinition/>
</bpmn:intermediateCatchEvent>"#,
        ),
        (
            "a timer catch event",
            r#"<bpmn:intermediateCatchEvent id="W">
  <bpmn:timerEventDefinition><bpmn:timeDuration>PT1H</bpmn:timeDuration></bpmn:timerEventDefinition>
</bpmn:intermediateCatchEvent>"#,
        ),
        (
            "a channel call",
            r#"<bpmn:serviceTask id="W" implementation="channel:out">
  <bpmn:extensionElements><q:alias name="callKey" expression="id"/><q:timeout duration="PT1M"/></bpmn:extensionElements>
</bpmn:serviceTask>"#,
        ),
        (
            "a serviceTask with <q:retry>",
            r#"<bpmn:serviceTask id="W" implementation="${work}">
  <bpmn:extensionElements><q:retry maxAttempts="3"/></bpmn:extensionElements>
</bpmn:serviceTask>"#,
        ),
        (
            "a serviceTask with <q:reply continue=\"true\">",
            r#"<bpmn:serviceTask id="W" implementation="${work}">
  <bpmn:extensionElements><q:reply continue="true"/></bpmn:extensionElements>
</bpmn:serviceTask>"#,
        ),
    ];
    for (construct, wait) in constructs {
        let report = report(&call("callee", ""), &process("callee", &scope_body(wait)));
        let found = errors_of(&report, WAIT_SCOPE);
        assert_eq!(found.len(), 1, "{construct}: {:?}", codes_of(&report));
        assert!(found[0].contains("'Step'"), "{}", found[0]);
        assert!(found[0].contains("calls 'callee'"), "{}", found[0]);
        assert!(found[0].contains("'W'"), "{}", found[0]);
    }

    // A `<q:dispatch>` is judged for its default and for each case, not for `calledElement`.
    let callee = process("callee", &scope_body(USER_TASK));
    let plain = process("plain", &scope_body(r#"<bpmn:manualTask id="W"/>"#));
    let others = format!("{callee}{plain}");
    for dispatch in [
        r#"<q:dispatch default="callee"><q:case when="kind = &quot;a&quot;" calledElement="plain"/></q:dispatch>"#,
        r#"<q:dispatch default="plain"><q:case when="kind = &quot;a&quot;" calledElement="callee"/></q:dispatch>"#,
    ] {
        let report = report(&call("ignored", dispatch), &others);
        assert_eq!(
            errors_of(&report, WAIT_SCOPE).len(),
            1,
            "{:?}",
            codes_of(&report)
        );
    }
}

#[test]
fn a_nested_scope_and_a_looped_scope_are_searched() {
    let nested = sub_process(
        "Step",
        &scope_body(&sub_process(
            "W",
            &scope_body(USER_TASK)
                .replace("In", "Deep")
                .replace("\"W\"", "\"Inner\""),
        )),
    );
    let report_nested = report(&nested, "");
    let found = errors_of(&report_nested, WAIT_SCOPE);
    assert_eq!(found.len(), 1, "{:?}", codes_of(&report_nested));
    assert!(found[0].contains("'Inner'"), "{}", found[0]);

    let looped = sub_process(
        "Step",
        &format!(
            "<bpmn:multiInstanceLoopCharacteristics><bpmn:loopCardinality>2</bpmn:loopCardinality></bpmn:multiInstanceLoopCharacteristics>{}",
            scope_body(USER_TASK)
        ),
    );
    let report_looped = report(&looped, "");
    assert_eq!(
        errors_of(&report_looped, WAIT_SCOPE).len(),
        1,
        "{:?}",
        codes_of(&report_looped)
    );
}

#[test]
fn a_process_that_waits_and_is_not_called_is_accepted() {
    let report = report(
        r#"<bpmn:manualTask id="Step"/>"#,
        &process("parks", &scope_body(USER_TASK)),
    );
    assert!(
        errors_of(&report, WAIT_SCOPE).is_empty(),
        "{:?}",
        codes_of(&report)
    );
}

#[test]
fn an_unknown_called_element_is_reported_once_as_before() {
    let report = report(&call("no-such-process", ""), "");
    assert_eq!(errors_of(&report, UNKNOWN_CALLED).len(), 1);
    assert!(errors_of(&report, WAIT_SCOPE).is_empty());
}

const LOOP_MARKER: &str = "<bpmn:multiInstanceLoopCharacteristics>\
    <bpmn:loopCardinality>3</bpmn:loopCardinality></bpmn:multiInstanceLoopCharacteristics>";

#[test]
fn a_loop_marker_on_a_wait_is_refused() {
    let waits = [
        (
            "userTask",
            format!(r#"<bpmn:userTask id="Step">{LOOP_MARKER}</bpmn:userTask>"#),
        ),
        (
            "receiveTask",
            format!(
                r#"<bpmn:receiveTask id="Step">
  <bpmn:extensionElements><q:source channel="reply-in" name="reply"/></bpmn:extensionElements>
  {LOOP_MARKER}
</bpmn:receiveTask>"#
            ),
        ),
        (
            "message catch",
            format!(
                r#"<bpmn:intermediateCatchEvent id="Step">
  <bpmn:extensionElements><q:source channel="reply-in" name="reply"/></bpmn:extensionElements>
  <bpmn:messageEventDefinition/>
  {LOOP_MARKER}
</bpmn:intermediateCatchEvent>"#
            ),
        ),
    ];
    for (case, step) in waits {
        let report = report(&step, "");
        let found = errors_of(&report, LOOP);
        assert_eq!(found.len(), 1, "{case}: {:?}", codes_of(&report));
        assert!(found[0].contains("node 'Step'"), "{}", found[0]);
        assert!(found[0].contains("gateway"), "{}", found[0]);
    }
}

#[test]
fn a_loop_marker_on_a_transaction_or_an_event_sub_process_is_refused() {
    let inner = scope_body(r#"<bpmn:manualTask id="W"/>"#);
    let transaction =
        format!(r#"<bpmn:transaction id="Step">{LOOP_MARKER}{inner}</bpmn:transaction>"#);
    let event = format!(
        r#"<bpmn:manualTask id="Step"/>
<bpmn:subProcess id="Handler" triggeredByEvent="true">{LOOP_MARKER}
  <bpmn:startEvent id="HS"><bpmn:errorEventDefinition/></bpmn:startEvent>
  <bpmn:endEvent id="HE"/>
  <bpmn:sequenceFlow id="h1" sourceRef="HS" targetRef="HE"/>
</bpmn:subProcess>"#
    );
    for (node, step) in [("Step", transaction), ("Handler", event)] {
        let report = report(&step, "");
        let found = errors_of(&report, LOOP);
        assert_eq!(found.len(), 1, "{node}: {:?}", codes_of(&report));
        assert!(found[0].contains(&format!("node '{node}'")), "{}", found[0]);
    }
    // A looped sub-process and a looped ad-hoc sub-process run.
    for step in [
        format!(r#"<bpmn:subProcess id="Step">{LOOP_MARKER}{inner}</bpmn:subProcess>"#),
        format!(
            r#"<bpmn:adHocSubProcess id="Step">{LOOP_MARKER}<bpmn:manualTask id="W"/></bpmn:adHocSubProcess>"#
        ),
    ] {
        let report = report(&step, "");
        assert!(
            errors_of(&report, LOOP).is_empty(),
            "{:?}",
            codes_of(&report)
        );
    }
}

#[test]
fn a_loop_marker_inside_an_ad_hoc_sub_process_is_accepted() {
    let step = format!(
        r#"<bpmn:adHocSubProcess id="Step">
  <bpmn:manualTask id="W">{LOOP_MARKER}</bpmn:manualTask>
</bpmn:adHocSubProcess>"#
    );
    let report = report(&step, "");
    assert!(
        errors_of(&report, LOOP).is_empty(),
        "{:?}",
        codes_of(&report)
    );
}

fn entries_of(bytes: &[u8]) -> BTreeMap<String, Vec<u8>> {
    let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
    (0..archive.len())
        .map(|i| {
            let mut file = archive.by_index(i).unwrap();
            let mut content = Vec::new();
            file.read_to_end(&mut content).unwrap();
            (file.name().expect("utf-8 name").to_string(), content)
        })
        .collect()
}

/// The package an earlier engine would have sealed around `faulty`: sealing refuses the shapes
/// now, so the archive is put back together by hand.
fn stored_package(faulty: String) -> sutra_loader::archive::LoadedArchive {
    let dir = tempfile::tempdir().unwrap();
    write_package(dir.path(), r#"<bpmn:manualTask id="Step"/>"#, "");
    let out = tempfile::tempdir().unwrap();
    let sealed =
        assemble_dir(dir.path(), out.path(), &PackageOptions::default()).expect("packages");
    let mut entries = entries_of(&std::fs::read(&sealed.archives[0].file_path).unwrap());

    let faulty = faulty.into_bytes();
    let manifest_name = sutra_loader::archive::MANIFEST_FILE_NAME;
    let mut manifest =
        ArchiveManifest::parse(std::str::from_utf8(&entries[manifest_name]).unwrap()).unwrap();
    let artifact = manifest
        .artifacts
        .iter_mut()
        .find(|artifact| artifact.path == "bpmn/flow.bpmn")
        .expect("listed");
    artifact.sha256 = sutra_loader::archive::sha256_hex(&faulty);
    entries.insert("bpmn/flow.bpmn".to_string(), faulty);
    entries.insert(manifest_name.to_string(), manifest.to_yaml().into_bytes());

    read_archive(&write_archive(&entries).expect("re-zip")).expect("still loads")
}

/// A package an earlier engine sealed with these shapes must keep loading; only a new deploy
/// refuses it.
#[test]
fn a_stored_package_with_these_faults_still_loads() {
    let stored = stored_package(flow(
        &format!(r#"<bpmn:userTask id="Step">{LOOP_MARKER}</bpmn:userTask>"#),
        &process("parks", &sub_process("Sub", &scope_body(USER_TASK))),
    ));
    let codes: Vec<String> = deployment_send_faults(&stored.deployment)
        .into_iter()
        .map(|d| d.code)
        .collect();
    assert!(codes.iter().any(|c| c == WAIT_SCOPE), "{codes:?}");
    assert!(codes.iter().any(|c| c == LOOP), "{codes:?}");
}

// ---- compensation handlers ---------------------------------------------------------------------

const BOUNDARY: &str = "SUTRA.PARSE.BOUNDARY_EVENT.INVALID_REF";

/// The task `id` with the compensation boundary `boundary` and the elements behind it.
fn compensated(id: &str, boundary: &str, handler: &str) -> String {
    format!(
        r#"<bpmn:manualTask id="{id}"/>
<bpmn:boundaryEvent id="{boundary}" attachedToRef="{id}"><bpmn:compensateEventDefinition/></bpmn:boundaryEvent>
{handler}"#
    )
}

fn sequence(from: &str, to: &str) -> String {
    format!(r#"<bpmn:sequenceFlow id="h_{from}_{to}" sourceRef="{from}" targetRef="{to}"/>"#)
}

#[test]
fn a_compensation_boundary_without_a_handler_is_refused_at_deploy() {
    let top = compensated("Step", "BC", "");
    let nested = sub_process(
        "Step",
        &format!(
            r#"<bpmn:startEvent id="InS"/>{}<bpmn:endEvent id="InE"/>{}{}"#,
            compensated("Inner", "BC", ""),
            sequence("InS", "Inner"),
            sequence("Inner", "InE")
        ),
    );
    for (case, step) in [("top level", &top), ("in a sub-process", &nested)] {
        let report = report(step, "");
        let found = errors_of(&report, BOUNDARY);
        assert_eq!(found.len(), 1, "{case}: {:?}", codes_of(&report));
        assert!(found[0].contains("'BC'"), "{case}: {}", found[0]);
        assert!(found[0].contains("has no handler"), "{case}: {}", found[0]);
    }
    let stored = stored_package(flow(&top, ""));
    let codes: Vec<String> = deployment_send_faults(&stored.deployment)
        .into_iter()
        .map(|d| d.code)
        .collect();
    assert!(codes.iter().any(|c| c == BOUNDARY), "{codes:?}");
}

#[test]
fn a_wait_in_a_compensation_handler_is_refused_at_deploy() {
    let message = r#"<bpmn:extensionElements><q:source channel="reply-in" name="reply"/></bpmn:extensionElements><bpmn:messageEventDefinition/>"#;
    let constructs = [
        ("a userTask", USER_TASK.to_string()),
        ("a receiveTask", RECEIVE.to_string()),
        (
            "a message catch event",
            format!(r#"<bpmn:intermediateCatchEvent id="W">{message}</bpmn:intermediateCatchEvent>"#),
        ),
        (
            "a timer catch event",
            r#"<bpmn:intermediateCatchEvent id="W">
  <bpmn:timerEventDefinition><bpmn:timeDuration>PT1H</bpmn:timeDuration></bpmn:timerEventDefinition>
</bpmn:intermediateCatchEvent>"#
                .to_string(),
        ),
        (
            "a channel call",
            r#"<bpmn:serviceTask id="W" implementation="channel:out">
  <bpmn:extensionElements><q:alias name="callKey" expression="id"/><q:timeout duration="PT1M"/></bpmn:extensionElements>
</bpmn:serviceTask>"#
                .to_string(),
        ),
        (
            "a serviceTask with <q:retry>",
            r#"<bpmn:serviceTask id="W" implementation="${work}">
  <bpmn:extensionElements><q:retry maxAttempts="3"/></bpmn:extensionElements>
</bpmn:serviceTask>"#
                .to_string(),
        ),
        (
            "a serviceTask with <q:reply continue=\"true\">",
            r#"<bpmn:serviceTask id="W" implementation="${work}">
  <bpmn:extensionElements><q:reply continue="true"/></bpmn:extensionElements>
</bpmn:serviceTask>"#
                .to_string(),
        ),
    ];
    let refused = |handler: String, case: &str| {
        let report = report(&compensated("Step", "BC", &handler), "");
        let found = errors_of(&report, WAIT_SCOPE);
        assert_eq!(found.len(), 1, "{case}: {:?}", codes_of(&report));
        assert!(found[0].contains("'W'"), "{case}: {}", found[0]);
        assert!(found[0].contains("'BC'"), "{case}: {}", found[0]);
    };
    for (construct, wait) in &constructs {
        refused(format!("{wait}{}", sequence("BC", "W")), construct);
    }
    refused(
        format!(
            r#"<bpmn:exclusiveGateway id="G" default="h_G_H"/><bpmn:manualTask id="H"/>{USER_TASK}{}{}
<bpmn:sequenceFlow id="h_G_W" sourceRef="G" targetRef="W"><bpmn:conditionExpression>kind = "a"</bpmn:conditionExpression></bpmn:sequenceFlow>"#,
            sequence("BC", "G"),
            sequence("G", "H")
        ),
        "behind a gateway",
    );
    refused(
        format!(
            r#"<bpmn:manualTask id="H"/>
<bpmn:boundaryEvent id="HB" attachedToRef="H"><bpmn:errorEventDefinition/></bpmn:boundaryEvent>
{USER_TASK}{}{}"#,
            sequence("BC", "H"),
            sequence("HB", "W")
        ),
        "behind a boundary of the path",
    );

    // A wait on the main path is not the handler's.
    let handler = format!(r#"<bpmn:manualTask id="Undo"/>{}"#, sequence("BC", "Undo"));
    let step = format!(
        r#"<bpmn:userTask id="Step"/>
<bpmn:boundaryEvent id="BC" attachedToRef="Step"><bpmn:compensateEventDefinition/></bpmn:boundaryEvent>
{handler}"#
    );
    let report = report(&step, "");
    assert!(
        errors_of(&report, WAIT_SCOPE).is_empty(),
        "{:?}",
        codes_of(&report)
    );
}

#[test]
fn an_escalation_boundary_on_a_task_is_warned_about() {
    let boundary = |on: &str| {
        format!(
            r#"<bpmn:boundaryEvent id="B" attachedToRef="{on}" cancelActivity="false"><bpmn:escalationEventDefinition/></bpmn:boundaryEvent>"#
        )
    };
    let warned = |report: &LintReport| {
        report
            .diagnostics
            .iter()
            .filter(|d| d.code == BOUNDARY)
            .map(|d| (d.severity, d.message.clone()))
            .collect::<Vec<_>>()
    };
    let on_task = report(
        &format!(r#"<bpmn:manualTask id="Step"/>{}"#, boundary("Step")),
        "",
    );
    let found = warned(&on_task);
    assert_eq!(found.len(), 1, "{:?}", codes_of(&on_task));
    assert_eq!(found[0].0, LintSeverity::Warning);
    assert!(found[0].1.contains("'B'"), "{}", found[0].1);

    let inner = scope_body(r#"<bpmn:manualTask id="W"/>"#);
    for (step, others) in [
        (sub_process("Step", &inner), String::new()),
        (call("callee", ""), process("callee", &inner)),
    ] {
        let report = report(&format!("{step}{}", boundary("Step")), &others);
        assert!(warned(&report).is_empty(), "{:?}", codes_of(&report));
    }
}

// ---- end events that throw ----------------------------------------------------------------------

#[test]
fn a_message_end_event_without_a_send_is_refused_at_deploy_only() {
    const SEND_REQUIRED: &str = "SUTRA.PARSE.THROW.SEND_REQUIRED";
    let quiet = |extension: &str| {
        flow(
            r#"<bpmn:manualTask id="Step"/>"#,
            &process(
                "quiet",
                &format!(
                    r#"<bpmn:startEvent id="QS"/><bpmn:endEvent id="QE">{extension}<bpmn:messageEventDefinition/></bpmn:endEvent>{}"#,
                    sequence("QS", "QE")
                ),
            ),
        )
    };
    let dir = tempfile::tempdir().unwrap();
    write_package(dir.path(), "", "");
    write(dir.path(), "bpmn/flow.bpmn", &quiet(""));
    let report = lint_dir(dir.path());
    let found = errors_of(&report, SEND_REQUIRED);
    assert_eq!(found.len(), 1, "{:?}", codes_of(&report));
    assert!(found[0].contains("'QE'"), "{}", found[0]);

    let stored = stored_package(quiet(""));
    let codes: Vec<String> = deployment_send_faults(&stored.deployment)
        .into_iter()
        .map(|d| d.code)
        .collect();
    assert!(codes.iter().any(|c| c == SEND_REQUIRED), "{codes:?}");

    write(
        dir.path(),
        "bpmn/flow.bpmn",
        &quiet(r#"<bpmn:extensionElements><q:send channel="out"/></bpmn:extensionElements>"#),
    );
    let sends = lint_dir(dir.path());
    assert!(
        errors_of(&sends, SEND_REQUIRED).is_empty(),
        "{:?}",
        codes_of(&sends)
    );
}
