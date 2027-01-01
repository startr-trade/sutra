//! `sutra audit-replay <instance-id>` — walk an instance's audit events from a JSONL
//! stream (one JSON object per line: `instanceId`, `tenant`, `eventType`, `at`, `nodeId`)
//! so an operator can retrace a production run locally. Reads a file or a directory of
//! `.jsonl` files; database-backed sources ride the later admin surface.
//!
//! Unknown keys are ignored. An event appears once even if the files hold it twice (a record
//! shipped twice): lines are deduplicated on `(deploymentId, instanceId, seq, attemptId)`, the
//! first occurrence winning. A step re-run after a failed or lost commit re-emits its seqs under
//! a new attempt. A line without a positive `seq` (a transport event) is never deduplicated or
//! superseded.
//!
//! A line kept although nobody can say whether its step committed carries `undecided`, and is shown
//! with the reason. Only such a line is ever hidden. It is hidden when its reason shows that the
//! database holds no record of the step or never answered, and a later attempt from the same
//! `(deploymentId, attemptBase)` exists (`attemptAt`, then `attemptId`). An undecided cancel is
//! also hidden when a decided pass of the same instance began after it: the instance ran on. Lines
//! of two decided attempts from one base are both shown: they exist after an engine database was
//! restored.
//!
//! The line of a named audit point is shown as `POINT <name> <key>`.

use std::path::{Path, PathBuf};

use crate::exit;
use crate::output::{report_format, Io, ReportFormat};
use crate::GlobalArgs;

#[derive(Debug, clap::Args)]
pub struct AuditReplayArgs {
    /// Process instance id to replay.
    pub instance_id: String,

    /// Path to the audit JSONL file or a directory of .jsonl files.
    #[arg(long = "from-jsonl", value_name = "PATH")]
    pub from_jsonl: Option<PathBuf>,

    /// Optional tenant id filter.
    #[arg(long, value_name = "TENANT")]
    pub tenant: Option<String>,

    /// Stop after this event type (e.g. INSTANCE_COMPLETED).
    #[arg(long, value_name = "EVENT_TYPE")]
    pub until: Option<String>,
}

#[derive(Debug, Clone)]
struct AuditEvent {
    at: String,
    event_type: String,
    node_id: Option<String>,
    undecided: Option<String>,
    /// `<name> <key>` of a named audit point's line (the name alone without a key).
    point: Option<String>,
}

/// The event an administrator's cancel writes.
const INSTANCE_CANCELLED: &str = "SUTRA.INSTANCE_CANCELLED";

pub fn execute(args: AuditReplayArgs, global: &GlobalArgs, io: &mut Io<'_>) -> i32 {
    let format = match report_format(global.format.as_deref()) {
        Ok(f) => f,
        Err(msg) => {
            let _ = writeln!(io.err, "audit-replay: {msg}");
            return exit::USAGE;
        }
    };
    let Some(source) = &args.from_jsonl else {
        let _ = writeln!(io.err, "audit-replay: --from-jsonl <path> is required");
        return exit::USAGE;
    };
    if !source.exists() {
        let _ = writeln!(
            io.err,
            "audit-replay: audit source not found: {}",
            source.display()
        );
        return exit::USAGE;
    }
    let files = match collect_files(source) {
        Ok(f) => f,
        Err(e) => {
            let _ = writeln!(io.err, "audit-replay: failed to read audit source: {e}");
            return exit::USAGE;
        }
    };

    // Every matching line first: which attempt wins is known only once all files are read.
    struct Line {
        deployment: String,
        attempt: Option<sutra_channels::AuditAttempt>,
        event: AuditEvent,
    }
    let mut lines: Vec<Line> = Vec::new();
    let mut seen: std::collections::HashSet<(String, u64, String)> = Default::default();
    for file in &files {
        let body = match std::fs::read_to_string(file) {
            Ok(b) => b,
            Err(e) => {
                let _ = writeln!(
                    io.err,
                    "audit-replay: failed to read {}: {e}",
                    file.display()
                );
                return exit::USAGE;
            }
        };
        for line in body.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
                tracing::debug!("skipping unparseable audit line in {}", file.display());
                continue;
            };
            if value.get("instanceId").and_then(|v| v.as_str()) != Some(&args.instance_id) {
                continue;
            }
            if let Some(tenant) = &args.tenant {
                if value.get("tenant").and_then(|v| v.as_str()) != Some(tenant.as_str()) {
                    continue;
                }
            }
            let text = |key: &str| value.get(key).and_then(|v| v.as_str()).map(str::to_owned);
            let deployment = text("deploymentId").unwrap_or_default();
            let seq = value.get("seq").and_then(|v| v.as_u64()).filter(|s| *s > 0);
            let attempt = match (text("attemptId"), seq) {
                (Some(id), Some(_)) => Some(sutra_channels::AuditAttempt {
                    id,
                    base: value
                        .get("attemptBase")
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0) as u32,
                    at: text("attemptAt").unwrap_or_default(),
                }),
                _ => None,
            };
            if let Some(seq) = seq {
                let attempt_id = attempt.as_ref().map(|a| a.id.clone()).unwrap_or_default();
                if !seen.insert((deployment.clone(), seq, attempt_id)) {
                    continue;
                }
            }
            lines.push(Line {
                deployment,
                attempt,
                event: AuditEvent {
                    at: text("at").unwrap_or_else(|| "-".to_owned()),
                    event_type: text("eventType").unwrap_or_else(|| "-".to_owned()),
                    node_id: text("nodeId"),
                    undecided: text("undecided"),
                    point: text("point").map(|name| match text("key") {
                        Some(key) => format!("{name} {key}"),
                        None => name,
                    }),
                },
            });
        }
    }
    // The latest attempt per (deployment, base), which replaces a doubtful earlier one.
    let mut latest: std::collections::HashMap<(String, u32), sutra_channels::AuditAttempt> =
        Default::default();
    for line in &lines {
        if let Some(a) = &line.attempt {
            let key = (line.deployment.clone(), a.base);
            match latest.get(&key) {
                Some(current) if !a.is_later_than(current) => {}
                _ => {
                    latest.insert(key, a.clone());
                }
            }
        }
    }
    // The decided passes, for the cancels nobody could decide.
    let passes: Vec<sutra_channels::AuditAttempt> = lines
        .iter()
        .filter(|line| line.event.undecided.is_none())
        .filter_map(|line| line.attempt.clone())
        .filter(|a| a.base < sutra_channels::audit_attempts::ADMIN_EVENT_BASE)
        .collect();
    let mut events: Vec<AuditEvent> = Vec::new();
    let mut stopped = false;
    for line in lines {
        let replaced = line.attempt.as_ref().is_some_and(|a| {
            a.base < sutra_channels::audit_attempts::ADMIN_EVENT_BASE
                && line.event.undecided.as_deref().is_some_and(|reason| {
                    sutra_persistence::stores::REPLACEABLE_UNDECIDED.contains(&reason)
                })
                && latest
                    .get(&(line.deployment.clone(), a.base))
                    .is_some_and(|w| w.id != a.id)
        });
        if replaced {
            continue;
        }
        let overtaken = line.event.event_type == INSTANCE_CANCELLED
            && line.event.undecided.is_some()
            && line
                .attempt
                .as_ref()
                .is_some_and(|cancel| passes.iter().any(|pass| pass.is_later_than(cancel)));
        if overtaken {
            continue;
        }
        let hit_until = args.until.as_deref() == Some(line.event.event_type.as_str());
        events.push(line.event);
        if hit_until {
            stopped = true;
            break;
        }
    }

    if events.is_empty() {
        let _ = writeln!(
            io.err,
            "audit-replay: no audit events found for instance {}{}",
            args.instance_id,
            args.tenant
                .as_deref()
                .map(|t| format!(" in tenant {t}"))
                .unwrap_or_default()
        );
        return exit::FINDINGS;
    }

    match format {
        ReportFormat::Text => {
            for event in &events {
                let _ = writeln!(
                    io.out,
                    "{}  {:<28} node={}{}",
                    event.at,
                    match &event.point {
                        Some(point) => format!("{} {point}", event.event_type),
                        None => event.event_type.clone(),
                    },
                    event.node_id.as_deref().unwrap_or("-"),
                    event
                        .undecided
                        .as_deref()
                        .map(|reason| format!("  (undecided: {reason})"))
                        .unwrap_or_default()
                );
            }
            if stopped {
                let _ = writeln!(
                    io.out,
                    "(stopped at --until={})",
                    args.until.as_deref().unwrap_or_default()
                );
            } else {
                let _ = writeln!(io.out, "({} events shown)", events.len());
            }
        }
        ReportFormat::Json => {
            let stopped_at = if stopped { args.until.clone() } else { None };
            let payload = serde_json::json!({
                "instanceId": args.instance_id,
                "tenant": args.tenant,
                "stoppedAt": stopped_at,
                "events": events.iter().map(|e| {
                    let mut event = serde_json::json!({
                        "at": e.at,
                        "eventType": e.event_type,
                        "nodeId": e.node_id,
                    });
                    if let Some(reason) = &e.undecided {
                        event["undecided"] = serde_json::json!(reason);
                    }
                    event
                }).collect::<Vec<_>>(),
            });
            let _ = writeln!(io.out, "{payload}");
        }
    }
    exit::OK
}

fn collect_files(source: &Path) -> Result<Vec<PathBuf>, String> {
    if !source.is_dir() {
        return Ok(vec![source.to_owned()]);
    }
    let mut files = Vec::new();
    walk(source, &mut files)?;
    files.sort();
    Ok(files)
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    let entries =
        std::fs::read_dir(dir).map_err(|e| format!("cannot read {}: {e}", dir.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("cannot read entry in {}: {e}", dir.display()))?;
        let path = entry.path();
        if path.is_dir() {
            walk(&path, out)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("jsonl") {
            out.push(path);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    //! Behavior carried over from the reference baseline's test suite.

    use super::*;
    use crate::output::run_captured;

    fn scratch_file(name: &str, content: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("sutra-audit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        std::fs::write(&path, content).unwrap();
        path
    }

    fn run(args: AuditReplayArgs) -> (i32, String, String) {
        run_captured("", |io| execute(args, &GlobalArgs::default(), io))
    }

    #[test]
    fn happy_path_walks_two_events_for_one_instance() {
        let jsonl = scratch_file(
            "happy.jsonl",
            concat!(
                "{\"instanceId\":\"inst-1\",\"tenant\":\"acme\",\"eventType\":\"INSTANCE_STARTED\",\"at\":\"2026-05-20T10:00:00Z\",\"nodeId\":\"start\"}\n",
                "{\"instanceId\":\"inst-1\",\"tenant\":\"acme\",\"eventType\":\"INSTANCE_COMPLETED\",\"at\":\"2026-05-20T10:00:01Z\",\"nodeId\":\"end\"}\n",
            ),
        );
        let (code, out, _) = run(AuditReplayArgs {
            instance_id: "inst-1".into(),
            from_jsonl: Some(jsonl),
            tenant: None,
            until: None,
        });
        assert_eq!(code, crate::exit::OK);
        assert!(out.contains("INSTANCE_STARTED"), "{out}");
        assert!(out.contains("INSTANCE_COMPLETED"), "{out}");
        assert!(out.contains("(2 events shown)"), "{out}");
    }

    #[test]
    fn replay_prints_a_point() {
        let jsonl = scratch_file(
            "point.jsonl",
            concat!(
                "{\"instanceId\":\"inst-9\",\"seq\":1,\"eventType\":\"POINT\",\"at\":\"t1\",\"nodeId\":\"LogReply\",\"point\":\"in.partner.reply\",\"key\":\"A-17\",\"fields\":{}}\n",
                "{\"instanceId\":\"inst-9\",\"seq\":2,\"eventType\":\"POINT\",\"at\":\"t2\",\"nodeId\":\"LogSent\",\"point\":\"out.partner.sent\",\"fields\":{}}\n",
                "{\"instanceId\":\"inst-9\",\"seq\":3,\"eventType\":\"NODE_LEFT\",\"at\":\"t3\",\"nodeId\":\"End\"}\n",
            ),
        );
        let (code, out, _) = run(AuditReplayArgs {
            instance_id: "inst-9".into(),
            from_jsonl: Some(jsonl),
            tenant: None,
            until: None,
        });
        assert_eq!(code, crate::exit::OK);
        assert!(
            out.contains("t1  POINT in.partner.reply A-17  node=LogReply\n"),
            "{out}"
        );
        assert!(
            out.contains("t2  POINT out.partner.sent       node=LogSent\n"),
            "{out}"
        );
        assert!(
            out.contains("t3  NODE_LEFT                    node=End\n"),
            "{out}"
        );
    }

    #[test]
    fn missing_source_is_a_usage_error() {
        let (code, _, err) = run(AuditReplayArgs {
            instance_id: "inst-1".into(),
            from_jsonl: Some(PathBuf::from("/does/not/exist.jsonl")),
            tenant: None,
            until: None,
        });
        assert_eq!(code, crate::exit::USAGE);
        assert!(err.contains("audit source not found"), "{err}");
    }

    #[test]
    fn no_matching_events_is_a_finding() {
        let jsonl = scratch_file(
            "nomatch.jsonl",
            "{\"instanceId\":\"other-inst\",\"tenant\":\"acme\",\"eventType\":\"INSTANCE_STARTED\",\"at\":\"now\"}\n",
        );
        let (code, _, err) = run(AuditReplayArgs {
            instance_id: "inst-1".into(),
            from_jsonl: Some(jsonl),
            tenant: None,
            until: None,
        });
        assert_eq!(code, crate::exit::FINDINGS);
        assert!(
            err.contains("no audit events found for instance inst-1"),
            "{err}"
        );
    }

    #[test]
    fn until_stops_at_the_named_event_type() {
        let jsonl = scratch_file(
            "until.jsonl",
            concat!(
                "{\"instanceId\":\"inst-2\",\"eventType\":\"INSTANCE_STARTED\",\"at\":\"t1\",\"nodeId\":\"start\"}\n",
                "{\"instanceId\":\"inst-2\",\"eventType\":\"TASK_INVOKED\",\"at\":\"t2\",\"nodeId\":\"task-a\"}\n",
                "{\"instanceId\":\"inst-2\",\"eventType\":\"INSTANCE_COMPLETED\",\"at\":\"t3\",\"nodeId\":\"end\"}\n",
            ),
        );
        let (code, out, _) = run(AuditReplayArgs {
            instance_id: "inst-2".into(),
            from_jsonl: Some(jsonl),
            tenant: None,
            until: Some("TASK_INVOKED".into()),
        });
        assert_eq!(code, crate::exit::OK);
        assert!(out.contains("INSTANCE_STARTED"), "{out}");
        assert!(out.contains("TASK_INVOKED"), "{out}");
        assert!(!out.contains("INSTANCE_COMPLETED"), "{out}");
        assert!(out.contains("(stopped at --until=TASK_INVOKED)"), "{out}");
    }

    #[test]
    fn tenant_filter_excludes_other_tenants() {
        let jsonl = scratch_file(
            "tenant.jsonl",
            concat!(
                "{\"instanceId\":\"inst-3\",\"tenant\":\"acme\",\"eventType\":\"INSTANCE_STARTED\",\"at\":\"t1\"}\n",
                "{\"instanceId\":\"inst-3\",\"tenant\":\"umbrella\",\"eventType\":\"INSTANCE_STARTED\",\"at\":\"t1\"}\n",
            ),
        );
        let (code, out, _) = run(AuditReplayArgs {
            instance_id: "inst-3".into(),
            from_jsonl: Some(jsonl),
            tenant: Some("acme".into()),
            until: None,
        });
        assert_eq!(code, crate::exit::OK);
        assert!(out.contains("(1 events shown)"), "{out}");
    }

    #[test]
    fn audit_replay_ignores_unknown_keys() {
        let jsonl = scratch_file(
            "unknown-keys.jsonl",
            concat!(
                "{\"instanceId\":\"inst-4\",\"deploymentId\":\"dep-1\",\"seq\":1,\"eventType\":\"INSTANCE_STARTED\",\"at\":\"t1\",\"spoolRef\":\"s:1\",\"diagnosticJson\":null,\"future\":{\"x\":1}}\n",
                "{\"instanceId\":\"inst-4\",\"deploymentId\":\"dep-1\",\"seq\":2,\"eventType\":\"INSTANCE_COMPLETED\",\"at\":\"t2\",\"spoolRef\":\"s:2\"}\n",
            ),
        );
        let (code, out, _) = run(AuditReplayArgs {
            instance_id: "inst-4".into(),
            from_jsonl: Some(jsonl),
            tenant: None,
            until: None,
        });
        assert_eq!(code, crate::exit::OK);
        assert!(out.contains("(2 events shown)"), "{out}");
    }

    #[test]
    fn audit_replay_dedups_seq() {
        let jsonl = scratch_file(
            "dedup.jsonl",
            concat!(
                "{\"instanceId\":\"inst-5\",\"deploymentId\":\"dep-1\",\"seq\":1,\"eventType\":\"INSTANCE_STARTED\",\"at\":\"first\"}\n",
                "{\"instanceId\":\"inst-5\",\"deploymentId\":\"dep-1\",\"seq\":1,\"eventType\":\"INSTANCE_STARTED\",\"at\":\"replayed\"}\n",
                "{\"instanceId\":\"inst-5\",\"deploymentId\":\"dep-2\",\"seq\":1,\"eventType\":\"INSTANCE_STARTED\",\"at\":\"other-deployment\"}\n",
                "{\"instanceId\":\"inst-5\",\"deploymentId\":\"dep-1\",\"seq\":0,\"eventType\":\"media.CALL\",\"at\":\"transport-a\"}\n",
                "{\"instanceId\":\"inst-5\",\"deploymentId\":\"dep-1\",\"seq\":0,\"eventType\":\"media.CALL\",\"at\":\"transport-b\"}\n",
            ),
        );
        let (code, out, _) = run(AuditReplayArgs {
            instance_id: "inst-5".into(),
            from_jsonl: Some(jsonl),
            tenant: None,
            until: None,
        });
        assert_eq!(code, crate::exit::OK);
        assert!(out.contains("first"), "{out}");
        assert!(
            !out.contains("replayed"),
            "the first occurrence wins: {out}"
        );
        assert!(out.contains("other-deployment"), "{out}");
        assert!(
            out.contains("transport-a") && out.contains("transport-b"),
            "{out}"
        );
        assert!(out.contains("(4 events shown)"), "{out}");
    }

    /// A step re-run after a lost commit took another path, and nobody could ask the database how
    /// the first attempt ended. The files hold both; the replay shows only the later one, and a
    /// record shipped twice once.
    #[test]
    fn replayed_step_with_different_path_keeps_committed_audit() {
        let jsonl = scratch_file(
            "attempts.jsonl",
            concat!(
                "{\"instanceId\":\"inst-7\",\"deploymentId\":\"dep-1\",\"seq\":1,\"eventType\":\"INSTANCE_STARTED\",\"at\":\"start\",\"attemptId\":\"a0\",\"attemptBase\":0,\"attemptAt\":\"2026-11-24T10:00:00Z\"}\n",
                "{\"instanceId\":\"inst-7\",\"deploymentId\":\"dep-1\",\"seq\":2,\"eventType\":\"INSTANCE_SUSPENDED\",\"at\":\"park\",\"attemptId\":\"a0\",\"attemptBase\":0,\"attemptAt\":\"2026-11-24T10:00:00Z\"}\n",
                "{\"instanceId\":\"inst-7\",\"deploymentId\":\"dep-1\",\"seq\":3,\"eventType\":\"NODE_LEFT\",\"nodeId\":\"TimerPath\",\"at\":\"lost-1\",\"undecided\":\"query-failed\",\"attemptId\":\"a1\",\"attemptBase\":2,\"attemptAt\":\"2026-11-24T10:01:00Z\"}\n",
                "{\"instanceId\":\"inst-7\",\"deploymentId\":\"dep-1\",\"seq\":4,\"eventType\":\"NODE_LEFT\",\"nodeId\":\"TimerPath2\",\"at\":\"lost-2\",\"undecided\":\"query-failed\",\"attemptId\":\"a1\",\"attemptBase\":2,\"attemptAt\":\"2026-11-24T10:01:00Z\"}\n",
                "{\"instanceId\":\"inst-7\",\"deploymentId\":\"dep-1\",\"seq\":3,\"eventType\":\"NODE_LEFT\",\"nodeId\":\"ReplyPath\",\"at\":\"kept\",\"attemptId\":\"a2\",\"attemptBase\":2,\"attemptAt\":\"2026-11-24T10:02:00.5Z\"}\n",
                "{\"instanceId\":\"inst-7\",\"deploymentId\":\"dep-1\",\"seq\":3,\"eventType\":\"NODE_LEFT\",\"nodeId\":\"ReplyPath\",\"at\":\"kept-twice\",\"attemptId\":\"a2\",\"attemptBase\":2,\"attemptAt\":\"2026-11-24T10:02:00.5Z\"}\n",
                "{\"instanceId\":\"inst-7\",\"deploymentId\":\"dep-1\",\"seq\":0,\"eventType\":\"media.CALL\",\"at\":\"transport\"}\n",
            ),
        );
        let (code, out, _) = run(AuditReplayArgs {
            instance_id: "inst-7".into(),
            from_jsonl: Some(jsonl),
            tenant: None,
            until: None,
        });
        assert_eq!(code, crate::exit::OK);
        assert!(out.contains("start") && out.contains("park"), "{out}");
        assert!(out.contains("kept"), "{out}");
        assert!(!out.contains("lost-1") && !out.contains("lost-2"), "{out}");
        assert!(!out.contains("kept-twice"), "{out}");
        assert!(out.contains("transport"), "{out}");
        assert!(out.contains("(4 events shown)"), "{out}");
    }

    #[test]
    fn replay_shows_the_mark_and_drops_an_overtaken_cancel() {
        let cancel_base = sutra_channels::audit_attempts::ADMIN_EVENT_BASE;
        let line =
            |instance: &str, seq: u32, event: &str, id: &str, base: u32, at: &str, extra: &str| {
                format!(
                    "{{\"instanceId\":\"{instance}\",\"deploymentId\":\"dep-1\",\"seq\":{seq},\
                 \"eventType\":\"{event}\",\"at\":\"{event}-{id}\",\"attemptId\":\"{id}\",\
                 \"attemptBase\":{base},\"attemptAt\":\"{at}\"{extra}}}\n"
                )
            };
        let (early, late) = ("2026-12-31T10:00:00Z", "2026-12-31T11:00:00Z");
        let doubt = ",\"undecided\":\"behind\"";
        let ran_on = [
            line("inst-6", 1, "INSTANCE_STARTED", "a", 0, early, doubt),
            line(
                "inst-6",
                1,
                "SUTRA.INSTANCE_CANCELLED",
                "c",
                cancel_base,
                early,
                doubt,
            ),
            line("inst-6", 2, "INSTANCE_RESUMED", "b", 1, late, ""),
        ]
        .concat();
        let (code, out, _) = run(AuditReplayArgs {
            instance_id: "inst-6".into(),
            from_jsonl: Some(scratch_file("overtaken.jsonl", &ran_on)),
            tenant: None,
            until: None,
        });
        assert_eq!(code, crate::exit::OK);
        assert!(out.contains("(undecided: behind)"), "{out}");
        assert!(!out.contains("SUTRA.INSTANCE_CANCELLED"), "{out}");
        assert!(out.contains("(2 events shown)"), "{out}");

        // No later decided pass: the cancel stays, with its mark.
        let stayed = [
            line("inst-7", 1, "INSTANCE_STARTED", "a", 0, early, ""),
            line(
                "inst-7",
                1,
                "SUTRA.INSTANCE_CANCELLED",
                "c",
                cancel_base,
                late,
                doubt,
            ),
        ]
        .concat();
        let (_, out, _) = run(AuditReplayArgs {
            instance_id: "inst-7".into(),
            from_jsonl: Some(scratch_file("stayed.jsonl", &stayed)),
            tenant: None,
            until: None,
        });
        assert!(out.contains("SUTRA.INSTANCE_CANCELLED"), "{out}");
        assert!(out.contains("(2 events shown)"), "{out}");
    }

    /// After an engine database was restored, an instance runs again from a number it had passed.
    /// Both attempts committed, so both histories are shown; only a doubtful attempt whose reason
    /// shows that its step did not commit gives way to the later one.
    #[test]
    fn replay_shows_both_histories_after_a_restore() {
        let line = |node: &str, id: &str, at: &str, extra: &str| {
            format!(
                "{{\"instanceId\":\"inst-8\",\"deploymentId\":\"dep-1\",\"seq\":3,\
                 \"eventType\":\"NODE_LEFT\",\"nodeId\":\"{node}\",\"at\":\"{node}\",\
                 \"attemptId\":\"{id}\",\"attemptBase\":2,\"attemptAt\":\"{at}\"{extra}}}\n"
            )
        };
        let jsonl = [
            line("lost-history", "a1", "2026-11-24T10:01:00Z", ""),
            line(
                "moved-database",
                "a2",
                "2026-11-24T10:02:00Z",
                ",\"undecided\":\"other-database\"",
            ),
            line(
                "never-answered",
                "a3",
                "2026-11-24T10:03:00Z",
                ",\"undecided\":\"query-failed\"",
            ),
            line("rerun", "a4", "2026-11-24T10:04:00Z", ""),
        ]
        .concat();
        let (code, out, _) = run(AuditReplayArgs {
            instance_id: "inst-8".into(),
            from_jsonl: Some(scratch_file("restored.jsonl", &jsonl)),
            tenant: None,
            until: None,
        });
        assert_eq!(code, crate::exit::OK);
        assert!(out.contains("lost-history"), "{out}");
        assert!(out.contains("moved-database"), "{out}");
        assert!(!out.contains("never-answered"), "{out}");
        assert!(out.contains("rerun"), "{out}");
        assert!(out.contains("(3 events shown)"), "{out}");
    }
}
