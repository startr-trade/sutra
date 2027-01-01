//! What evaluating one point costs. A measurement: run it optimised,
//! `cargo test --profile release-it -p sutra-executor --test all point_evaluation_budget -- --ignored --nocapture`.

use std::time::{Duration, Instant};

use crate::common::*;
use sutra_bpmn::qbindings::{AuditFieldBinding, AuditPointBinding};
use sutra_executor::audit_point::audit_point_record;
use sutra_executor::{MessageTextPolicy, Variables};

const BUDGET: Duration = Duration::from_micros(100);

#[test]
#[ignore = "measurement"]
fn point_evaluation_budget() {
    let process = proc(
        &definitions(&process_xml(
            "p1",
            &format!("{}{}{}", start("S"), end("E"), seq(&["S", "E"])),
        )),
        "p1",
    );
    let binding = AuditPointBinding {
        name: "a.point".into(),
        key: Some(r#"order.ref + "|" + clock.at"#.into()),
        fields: (0..26)
            .map(|i| AuditFieldBinding {
                name: format!("f{i}"),
                expression: format!("order.f{i}"),
            })
            .collect(),
    };
    let order: Vec<(String, _)> = (0..26)
        .map(|i| (format!("f{i}"), string("a value of some length")))
        .chain([("ref".to_string(), string("A-17"))])
        .collect();
    let order: Vec<(&str, _)> = order.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
    let variables = vars(&[
        ("order", fmap(&order)),
        ("clock", fmap(&[("at", string("2026-12-31T09:15:02Z"))])),
    ]);
    let evaluate = |expression: &str, vars: &Variables| {
        sutra_feel::expressions::eval(expression, vars.as_feel_context()).ok()
    };
    let mut times: Vec<Duration> = (0..2_000)
        .map(|_| {
            let started = Instant::now();
            let record = audit_point_record(
                &process,
                &binding,
                &variables,
                &evaluate,
                MessageTextPolicy::default(),
                false,
            );
            let took = started.elapsed();
            assert_eq!(record.fields.len(), 26);
            assert!(record.faults.is_empty());
            took
        })
        .collect();
    times.sort();
    let median = times[times.len() / 2];
    println!(
        "point of 26 fields: median {median:?}, p99 {:?}",
        times[1_980]
    );
    assert!(median <= BUDGET, "median {median:?} over {BUDGET:?}");
}
