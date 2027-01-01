//! A flow node's declared audit point: `<q:audit point key>` with `<q:field>` children. What
//! loads, what is refused, what the XSD accepts and which nodes the audit plan then records.

use std::path::{Path, PathBuf};
use std::process::Command;

use sutra_bpmn::qbindings::{AuditFieldBinding, AuditPointBinding};
use sutra_bpmn::{codes, BpmnModelLoader, ElementAuditDisposition, ProcessModule, SutraError};

fn load(bpmn: &str) -> Result<ProcessModule, SutraError> {
    BpmnModelLoader::new().load(bpmn.as_bytes())
}

/// Start, a service task `T` (no audit point by its type), a user task `W` (a wait), end.
fn process(process_ext: &str, task_ext: &str, wait_ext: &str) -> String {
    format!(
        r#"<?xml version="1.0"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:q="urn:sutra:q:1.0">
          <bpmn:process id="p1">
            <bpmn:extensionElements>{process_ext}</bpmn:extensionElements>
            <bpmn:startEvent id="S"/>
            <bpmn:serviceTask id="T" implementation="${{t}}">
              <bpmn:extensionElements>{task_ext}</bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:userTask id="W">
              <bpmn:extensionElements>{wait_ext}</bpmn:extensionElements>
            </bpmn:userTask>
            <bpmn:endEvent id="E"/>
            <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="T"/>
            <bpmn:sequenceFlow id="f2" sourceRef="T" targetRef="W"/>
            <bpmn:sequenceFlow id="f3" sourceRef="W" targetRef="E"/>
          </bpmn:process>
        </bpmn:definitions>"#
    )
}

fn fields(count: usize) -> String {
    (0..count)
        .map(|i| format!(r#"<q:field name="f{i}" expression="v{i}"/>"#))
        .collect()
}

const FULL_POINT: &str = r#"<q:audit point="in.partner.reply" key="order.ref + &quot;|&quot; + clock.at">
      <q:field name="orderRef" expression="order.ref"/>
      <q:field name="status"   expression="reply.status"/>
    </q:audit>"#;

#[test]
fn audit_point_binding_loads() {
    let module = load(&process(
        "<q:audit/>",
        FULL_POINT,
        r#"<q:audit point="p"/>"#,
    ))
    .unwrap();
    let p1 = module.process("p1").unwrap();
    let field = |name: &str, expression: &str| AuditFieldBinding {
        name: name.to_string(),
        expression: expression.to_string(),
    };
    assert_eq!(
        p1.bindings_for("T").audit.as_ref().unwrap().point,
        Some(AuditPointBinding {
            name: "in.partner.reply".to_string(),
            key: Some(r#"order.ref + "|" + clock.at"#.to_string()),
            fields: vec![
                field("orderRef", "order.ref"),
                field("status", "reply.status")
            ],
        })
    );
    assert_eq!(
        p1.bindings_for("W").audit.as_ref().unwrap().point,
        Some(AuditPointBinding {
            name: "p".to_string(),
            key: None,
            fields: vec![],
        })
    );

    // The limits themselves load.
    let longest = format!("a{}", "-".repeat(127));
    let widest = format!(
        r#"<q:audit point="{longest}">{}<q:field name="a{}" expression="x"/></q:audit>"#,
        fields(63),
        "_".repeat(63)
    );
    let module = load(&process("<q:audit/>", &widest, "")).unwrap();
    let audit = module
        .process("p1")
        .unwrap()
        .bindings_for("T")
        .audit
        .clone();
    assert_eq!(audit.unwrap().point.unwrap().fields.len(), 64);
}

#[test]
fn point_invalid_names_the_node_and_field() {
    let node = |ext: &str| process("<q:audit/>", ext, "");
    let pointed = |body: &str| node(&format!(r#"<q:audit point="p">{body}</q:audit>"#));
    let too_long = format!("a{}", "b".repeat(128));
    let long_field = format!("a{}", "b".repeat(64));
    let mut cases: Vec<(String, Vec<&str>)> = Vec::new();

    for name in ["", " p", "1p", "a b", "a/b", too_long.as_str()] {
        cases.push((
            node(&format!(r#"<q:audit point="{name}"/>"#)),
            vec!["'T'", "point="],
        ));
    }
    for name in ["", "1f", "a.b", "a-b", long_field.as_str()] {
        cases.push((
            pointed(&format!(r#"<q:field name="{name}" expression="x"/>"#)),
            vec!["'T'", "field name"],
        ));
    }
    cases.push((node(r#"<q:audit key="x"/>"#), vec!["'T'", "key"]));
    cases.push((
        node(r#"<q:audit><q:field name="orderRef" expression="x"/></q:audit>"#),
        vec!["'T'", "'orderRef'"],
    ));
    for (ext, what) in [
        (r#"<q:audit point="p"/>"#, "point="),
        (r#"<q:audit key="x"/>"#, "key="),
        (
            r#"<q:audit><q:field name="orderRef" expression="x"/></q:audit>"#,
            "'orderRef'",
        ),
    ] {
        cases.push((process(ext, "", ""), vec!["'p1'", what]));
        // A later process-level element is checked too.
        cases.push((
            process(&format!("<q:audit/>{ext}"), "", ""),
            vec!["'p1'", what],
        ));
    }
    cases.push((
        pointed(
            r#"<q:field name="orderRef" expression="x"/><q:field name="orderRef" expression="y"/>"#,
        ),
        vec!["'T'", "'orderRef'", "twice"],
    ));
    for blank in ["", "  "] {
        cases.push((
            pointed(&format!(
                r#"<q:field name="orderRef" expression="{blank}"/>"#
            )),
            vec!["'T'", "'orderRef'", "blank"],
        ));
        cases.push((
            node(&format!(r#"<q:audit point="p" key="{blank}"/>"#)),
            vec!["'T'", "key", "blank"],
        ));
    }
    cases.push((
        pointed(r#"<q:field name="orderRef"/>"#),
        vec!["'T'", "'orderRef'", "blank"],
    ));
    cases.push((pointed(&fields(65)), vec!["'T'", "'f64'"]));
    for two in [
        r#"<q:audit point="p"/><q:audit/>"#,
        r#"<q:audit/><q:audit point="p"/>"#,
        r#"<q:audit point="p"/><q:audit point="q"/>"#,
    ] {
        cases.push((node(two), vec!["'T'", "exactly one"]));
    }

    for (bpmn, named) in cases {
        let e = load(&bpmn).expect_err(&bpmn);
        assert_eq!(e.code, codes::BPMN_AUDIT_POINT_INVALID, "{e}");
        for text in named {
            assert!(e.to_string().contains(text), "{text} not in: {e}");
        }
    }

    // Two elements with no point between them load, as they did before.
    load(&node(r#"<q:audit capture="none"/><q:audit/>"#)).unwrap();
}

fn xsd_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../xsd/q.xsd")
}

/// Whether `xmllint` accepts `element` (one `q:audit`) against `xsd/q.xsd`; `None` when the
/// machine has no `xmllint`.
fn xsd_accepts(element: &str, file: &Path) -> Option<bool> {
    let document = element.replacen("<q:audit", r#"<q:audit xmlns:q="urn:sutra:q:1.0""#, 1);
    std::fs::write(file, document).expect("write the instance document");
    let output = Command::new("xmllint")
        .arg("--noout")
        .arg("--schema")
        .arg(xsd_path())
        .arg(file)
        .output()
        .ok()?;
    match output.status.code() {
        Some(0) => Some(true),
        // 3 and 4 are validation errors; anything else means the check itself did not run.
        Some(3 | 4) => Some(false),
        other => panic!(
            "xmllint ended with {other:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        ),
    }
}

#[test]
fn xsd_accepts_points_and_every_earlier_audit_form() {
    let earlier_process = [
        "<q:audit/>",
        r#"<q:audit events="all"/>"#,
        r#"<q:audit events="points" capture="payload"/>"#,
        r#"<q:audit events="instance" capture="metadata"/>"#,
        r#"<q:audit capture="media"/>"#,
        r#"<q:audit capture="none"/>"#,
        r#"<q:audit version="3.2.1"/>"#,
    ];
    for form in earlier_process {
        let module = load(&process(form, "", "")).unwrap();
        assert!(module.process("p1").unwrap().audit.is_some(), "{form}");
    }
    let module = load(&process("", r#"<q:audit capture="none"/>"#, "")).unwrap();
    let audit = module
        .process("p1")
        .unwrap()
        .bindings_for("T")
        .audit
        .clone();
    assert_eq!(audit.unwrap().point, None);

    let at_the_limit = format!(r#"<q:audit point="p">{}</q:audit>"#, fields(64));
    let past_the_limit = format!(r#"<q:audit point="p">{}</q:audit>"#, fields(65));
    let accepted = [
        r#"<q:audit point="p"/>"#,
        r#"<q:audit point="p" capture="none"/>"#,
        FULL_POINT,
        at_the_limit.as_str(),
    ];
    let refused = [
        r#"<q:audit sink="sql"/>"#,
        r#"<q:audit point="1p"/>"#,
        r#"<q:audit point="p"><q:field name="a.b" expression="x"/></q:audit>"#,
        r#"<q:audit point="p"><q:field name="a"/></q:audit>"#,
        past_the_limit.as_str(),
    ];

    let file = std::env::temp_dir().join(format!("sutra-q-audit-{}.xml", std::process::id()));
    if xsd_accepts("<q:audit/>", &file).is_none() {
        eprintln!("skipped: xmllint is not installed, so xsd/q.xsd was not exercised");
        return;
    }
    for form in earlier_process.into_iter().chain(accepted) {
        assert_eq!(xsd_accepts(form, &file), Some(true), "{form}");
    }
    for form in refused {
        assert_eq!(xsd_accepts(form, &file), Some(false), "{form}");
    }
    let _ = std::fs::remove_file(&file);
}

#[test]
fn explicit_point_by_scope() {
    let task = r#"<q:audit point="task.done"/>"#;
    let wait = r#"<q:audit point="wait.done"/>"#;
    let out_task = r#"<q:audit point="task.done" capture="none"/>"#;
    let out_wait = r#"<q:audit point="wait.done" capture="none"/>"#;
    let plan = |scope: &str, t: &str, w: &str| {
        let module = load(&process(scope, t, w)).unwrap();
        module.process("p1").unwrap().audit_plan().clone()
    };
    let explicit = |point: &str, entered: bool| ElementAuditDisposition::Explicit {
        point: point.to_string(),
        entered,
    };

    // `points` (the default), with and without the attribute: any element type.
    for scope in ["<q:audit/>", r#"<q:audit events="points"/>"#] {
        let p = plan(scope, task, wait);
        assert_eq!(p.disposition("T"), Some(&explicit("task.done", false)));
        assert_eq!(p.disposition("W"), Some(&explicit("wait.done", true)));
    }
    let all = plan(r#"<q:audit events="all"/>"#, task, wait);
    assert_eq!(all.disposition("T"), Some(&explicit("task.done", true)));
    assert_eq!(all.disposition("W"), Some(&explicit("wait.done", true)));

    for scope in ["<q:audit/>", r#"<q:audit events="all"/>"#] {
        let p = plan(scope, out_task, out_wait);
        assert_eq!(p.disposition("T"), Some(&ElementAuditDisposition::OptedOut));
        assert_eq!(p.disposition("W"), Some(&ElementAuditDisposition::OptedOut));
    }

    // Where a point is not recorded, the plan is that of the same nodes without one.
    for scope in [
        r#"<q:audit events="instance"/>"#,
        r#"<q:audit capture="none"/>"#,
        "",
    ] {
        let without = plan(scope, "", "");
        let with = plan(scope, task, wait);
        assert_eq!(with.elements, without.elements, "{scope}");
        for node in ["T", "W"] {
            assert!(
                matches!(
                    with.disposition(node),
                    Some(ElementAuditDisposition::NotAudited { .. })
                ),
                "{scope} {node}"
            );
        }
        let opted = plan(scope, out_task, out_wait);
        let as_before = plan(
            scope,
            r#"<q:audit capture="none"/>"#,
            r#"<q:audit capture="none"/>"#,
        );
        assert_eq!(opted.elements, as_before.elements, "{scope}");
    }

    let json = plan("<q:audit/>", task, "").to_json();
    let element = json["elements"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["id"] == "T")
        .unwrap();
    assert_eq!(
        element,
        &serde_json::json!({
            "id": "T",
            "disposition": "explicit",
            "point": "task.done",
            "entered": false,
        })
    );
}
