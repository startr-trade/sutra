//! The open-work call: what a deployment still has to do, against real PostgreSQL.

use std::time::Duration;

use serde_json::{json, Value};
use uuid::Uuid;

use crate::audit_admin_support::{package_for, waiting, Engine, Fixture, Options, KEY};

async fn open_work(engine: &Engine, deployment: &str, query: &str) -> Value {
    let (status, answer) = engine
        .call(
            "GET",
            &format!("/sutra/deployments/{deployment}/open-work{query}"),
            "",
        )
        .await;
    assert_eq!(status, 200, "{answer}");
    answer
}

async fn run(engine: &Engine, statement: &str, deployment: &str) {
    sqlx::query(statement)
        .bind(deployment)
        .execute(&engine.pool)
        .await
        .expect(statement);
}

/// A pending and a poisoned delivery, an external task and a call chain of `deployment`.
async fn work_of(engine: &Engine, deployment: &str) {
    for (poisoned, key) in [(false, "pending"), (true, "poisoned")] {
        run(
            engine,
            &format!(
                "INSERT INTO outbox_entry (entry_id, deployment_id, instance_id, body, \
                 destination, outbox_key, poisoned, next_attempt_at) \
                 VALUES (gen_random_uuid(), $1, gen_random_uuid(), ''::bytea, 'local://go', \
                         '{key}', {poisoned}, now() + interval '1 day')"
            ),
            deployment,
        )
        .await;
    }
    run(
        engine,
        "INSERT INTO external_task (task_id, deployment_id, instance_id, channel, tenant, \
         module_key, body, outbox_key) VALUES (gen_random_uuid(), $1, gen_random_uuid(), 'go', \
         't1', 't1/kept/1.0.0', ''::bytea, 'task')",
        deployment,
    )
    .await;
    run(
        engine,
        "INSERT INTO inflight_sync_chain (deployment_id, instance_id, holder) \
         VALUES ($1, gen_random_uuid(), 'holder')",
        deployment,
    )
    .await;
}

/// The figures of a deployment with nothing to do.
fn assert_nothing(work: &Value) {
    assert_eq!(
        work["instances"],
        json!({ "open": 0, "working": 0, "waiting": 0, "failed": 0, "nextTimerAt": null }),
        "{work}"
    );
    assert_eq!(
        work["deliveries"],
        json!({ "pending": 0, "poisoned": 0 }),
        "{work}"
    );
    assert_eq!(work["externalTasks"], 0, "{work}");
    assert_eq!(work["callChains"], 0, "{work}");
    assert_eq!(work["messagesInProgress"], 0, "{work}");
    assert_eq!(work["items"], json!([]), "{work}");
}

/// Send one message to `path` while no instance can be written, so that it stays in its lane
/// until the returned transaction ends.
async fn blocked(
    engine: &Engine,
    path: &str,
) -> (
    sqlx::Transaction<'static, sqlx::Postgres>,
    tokio::task::JoinHandle<()>,
) {
    let mut lock = engine.pool.begin().await.expect("begin");
    sqlx::query("LOCK TABLE instance_state IN EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .expect("lock");
    let url = format!(
        "http://127.0.0.1:{}{path}",
        engine.running.local_addr.port()
    );
    let sent = tokio::spawn(async move {
        reqwest::Client::new()
            .post(url)
            .header("X-Api-Key", KEY)
            .header("Content-Type", "application/json")
            .body("{}")
            .send()
            .await
            .expect("request");
    });
    (lock, sent)
}

/// Wait until `deployment` has `count` messages in progress.
async fn in_progress(engine: &Engine, deployment: &str, count: u64) {
    for _ in 0..200 {
        if open_work(engine, deployment, "").await["messagesInProgress"] == count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{deployment} never had {count} messages in progress");
}

#[ignore = "docker"]
#[tokio::test]
async fn open_work_lists_what_a_deployment_still_does() {
    let engine = Engine::boot(&waiting("v1"), Options::default()).await;
    let deployment = engine.active_deployment().await;
    let working = engine.park("{}").await;
    let waits = engine.park("{}").await;
    let failed = engine.park("{}").await;
    sqlx::query(
        "UPDATE instance_state SET claim_owner = 'other', claimed_at = now(), \
         last_heartbeat_at = now() WHERE instance_id = $1",
    )
    .bind(Uuid::parse_str(&working).expect("id"))
    .execute(&engine.pool)
    .await
    .expect("claim");
    sqlx::query("DELETE FROM waiting_event WHERE instance_id = $1")
        .bind(Uuid::parse_str(&failed).expect("id"))
        .execute(&engine.pool)
        .await
        .expect("no wait");
    work_of(&engine, &deployment).await;

    let work = open_work(&engine, &deployment, "").await;
    assert_eq!(work["deploymentId"], deployment.as_str());
    assert!(!work["replica"].as_str().expect("replica").is_empty());
    assert_eq!(work["instances"]["open"], 3, "{work}");
    assert_eq!(work["instances"]["working"], 1, "{work}");
    assert_eq!(work["instances"]["waiting"], 1, "{work}");
    assert_eq!(work["instances"]["failed"], 1, "{work}");
    assert!(work["instances"]["nextTimerAt"].is_string(), "{work}");
    assert_eq!(work["deliveries"], json!({ "pending": 1, "poisoned": 1 }));
    assert_eq!(work["externalTasks"], 1, "{work}");
    assert_eq!(work["callChains"], 1, "{work}");
    assert_eq!(work["messagesInProgress"], 0, "{work}");
    assert_eq!(work["next"], Value::Null);
    let item = |id: &str| {
        work["items"]
            .as_array()
            .expect("items")
            .iter()
            .find(|item| item["instanceId"] == id)
            .expect("item")
            .clone()
    };
    assert_eq!(item(&working)["state"], "working");
    assert_eq!(item(&failed)["state"], "failed");
    assert_eq!(item(&failed)["waits"], json!([]));
    let waiting = item(&waits);
    assert_eq!(waiting["state"], "waiting", "{waiting}");
    assert_eq!(waiting["processId"], "kept", "{waiting}");
    assert_eq!(waiting["waits"], json!(["Wait"]), "{waiting}");
    assert!(waiting["nextTimerAt"].is_string(), "{waiting}");
    assert_eq!(waiting["coverageCycle"], Value::Null, "{waiting}");

    let (status, admin) = engine
        .call(
            "GET",
            &format!("/admin/deployments/{deployment}/open-work"),
            "",
        )
        .await;
    assert_eq!((status, &admin["instances"]), (200, &work["instances"]));
    let (status, _) = engine
        .call(
            "GET",
            "/sutra/deployments/dep-000000000000000000000000/open-work",
            "",
        )
        .await;
    assert_eq!(status, 404);
}

#[ignore = "docker"]
#[tokio::test]
async fn open_work_pages_by_instance_id() {
    let engine = Engine::boot(&waiting("v1"), Options::default()).await;
    let deployment = engine.active_deployment().await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(engine.park("{}").await);
    }
    ids.sort();

    let first = open_work(&engine, &deployment, "?limit=2").await;
    assert_eq!(first["items"][0]["instanceId"], ids[0].as_str(), "{first}");
    assert_eq!(first["items"][1]["instanceId"], ids[1].as_str(), "{first}");
    assert_eq!(first["next"], ids[1].as_str(), "{first}");
    let second = open_work(&engine, &deployment, &format!("?limit=2&after={}", ids[1])).await;
    assert_eq!(
        second["items"].as_array().map(Vec::len),
        Some(1),
        "{second}"
    );
    assert_eq!(second["items"][0]["instanceId"], ids[2].as_str());
    assert_eq!(second["next"], Value::Null, "{second}");
    assert_eq!(second["instances"]["open"], 3, "the counts are of all");
    for query in ["?limit=0", "?after=x"] {
        let (status, _) = engine
            .call(
                "GET",
                &format!("/sutra/deployments/{deployment}/open-work{query}"),
                "",
            )
            .await;
        assert_eq!(status, 400, "{query}");
    }
}

#[ignore = "docker"]
#[tokio::test]
async fn open_work_counts_only_its_own_deployment() {
    let engine = Engine::boot(&waiting("v1"), Options::default()).await;
    let first = engine.active_deployment().await;
    // The same module, process and channel names, for another tenant.
    let other = package_for(
        "t2",
        "t2/",
        &Fixture {
            extension: "<q:audit/>",
            start: r#"<q:source channel="go"/>"#,
            first: "Wait",
            body: r#"<bpmn:intermediateCatchEvent id="Wait">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT600S</bpmn:timeDuration></bpmn:timerEventDefinition>
      <bpmn:incoming>f1</bpmn:incoming>
      <bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f2" sourceRef="Wait" targetRef="End"/>
    <bpmn:endEvent id="End"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>"#,
            channels: &[],
            files: &[],
            pool: None,
        },
    );
    let staged = engine.deployments.join("other.sutra.tmp");
    std::fs::write(&staged, other).expect("write archive");
    std::fs::rename(&staged, engine.deployments.join("other.sutra")).expect("rename");
    let mut second = None;
    for _ in 0..200 {
        let (_, status) = engine.call("GET", "/sutra/deployments", "").await;
        second = status["active"]
            .as_array()
            .expect("active")
            .iter()
            .filter_map(|d| d["deploymentId"].as_str())
            .find(|id| *id != first)
            .map(str::to_owned);
        if second.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let second = second.expect("the second deployment");
    let (status, _) = engine.call("POST", "/t2/channels/go", "{}").await;
    assert!(status == 200 || status == 202, "{status}");
    work_of(&engine, &second).await;
    let (lock, sent) = blocked(&engine, "/t2/channels/go").await;
    in_progress(&engine, &second, 1).await;

    assert_nothing(&open_work(&engine, &first, "").await);
    let work = open_work(&engine, &second, "").await;
    assert_eq!(work["instances"]["open"], 1, "{work}");
    assert_eq!(work["externalTasks"], 1, "{work}");

    lock.rollback().await.expect("release");
    sent.await.expect("sent");
    in_progress(&engine, &second, 0).await;
}

#[ignore = "docker"]
#[tokio::test]
async fn an_answer_for_a_draining_version_is_counted_there() {
    let engine = Engine::boot(&waiting("v1"), Options::default()).await;
    let draining = engine.active_deployment().await;
    engine.park("{}").await;
    let active = engine.redeploy(&waiting("v2")).await;
    let (lock, sent) = blocked(&engine, "/channels/go").await;

    in_progress(&engine, &active, 1).await;
    in_progress(&engine, &draining, 1).await;

    lock.rollback().await.expect("release");
    sent.await.expect("sent");
    in_progress(&engine, &active, 0).await;
}

/// The migration that makes the index of open instances, as it ships.
const LIVE_INDEX: &str = include_str!(
    "../../../sutra-persistence/migrations/shipped/core/instance/V407__instance_live_index.sql"
);

/// Messages after the first that each instance of the measured process takes in, one per wait.
const RELAYS: usize = 4;
/// Open instances that are there all the time and do nothing.
const PARKED: i64 = 10_000;

/// A process that parks `RELAYS` times and is found by its key each time. Without `audited` it
/// writes no audit, so the writes of the instance row are as large a share of its steps as they
/// can be.
fn relayed(audited: bool) -> Vec<u8> {
    let mut body = String::new();
    for wait in 1..=RELAYS {
        let (into, out) = (wait, wait + 1);
        let next = if wait == RELAYS {
            "End".to_string()
        } else {
            format!("Wait{out}")
        };
        body.push_str(&format!(
            r#"<bpmn:userTask id="Wait{wait}">
      <bpmn:extensionElements><q:source channel="relay"/></bpmn:extensionElements>
      <bpmn:incoming>f{into}</bpmn:incoming><bpmn:outgoing>f{out}</bpmn:outgoing>
    </bpmn:userTask>
    <bpmn:sequenceFlow id="f{out}" sourceRef="Wait{wait}" targetRef="{next}"/>
    "#
        ));
    }
    body.push_str(&format!(
        r#"<bpmn:endEvent id="End"><bpmn:incoming>f{}</bpmn:incoming></bpmn:endEvent>"#,
        RELAYS + 1
    ));
    package_for(
        "t1",
        "",
        &Fixture {
            extension: if audited { "<q:audit/>" } else { "" },
            start: r#"<q:source channel="go"/>
        <q:alias name="key" expression="payload.key" unique="true" onConflict="correlate"/>"#,
            first: "Wait1",
            body: &body,
            channels: &["relay"],
            files: &[],
            pool: None,
        },
    )
}

/// Steps per second of `clients` callers that each take `instances` instances from start to end,
/// one message after the other.
async fn engine_step_rate(engine: &Engine, clients: usize, instances: usize) -> f64 {
    let base = format!("http://127.0.0.1:{}", engine.running.local_addr.port());
    let http = reqwest::Client::new();
    let started = std::time::Instant::now();
    let callers: Vec<_> = (0..clients)
        .map(|_| {
            let (base, http) = (base.clone(), http.clone());
            tokio::spawn(async move {
                for _ in 0..instances {
                    let body = json!({ "key": Uuid::new_v4().to_string() }).to_string();
                    for step in 0..=RELAYS {
                        let channel = if step == 0 { "go" } else { "relay" };
                        let answer = http
                            .post(format!("{base}/channels/{channel}"))
                            .header("X-Api-Key", KEY)
                            .header("Content-Type", "application/json")
                            .body(body.clone())
                            .send()
                            .await
                            .expect("request");
                        let status = answer.status();
                        let text = answer.text().await.unwrap_or_default();
                        assert!(status.is_success(), "step {step}: {status} {text}");
                    }
                }
            })
        })
        .collect();
    for caller in callers {
        caller.await.expect("caller");
    }
    let rate = (clients * instances * (RELAYS + 1)) as f64 / started.elapsed().as_secs_f64();
    let ended: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM instance_state WHERE terminal_at IS NOT NULL")
            .fetch_one(&engine.pool)
            .await
            .expect("ended");
    assert_eq!(ended as usize, clients * instances, "every instance ended");
    rate
}

async fn live_index(engine: &Engine, present: bool) {
    let drop = "DROP INDEX IF EXISTS instance_state_live".to_string();
    let statements = if present {
        let code: Vec<&str> = LIVE_INDEX
            .lines()
            .filter(|line| !line.trim_start().starts_with("--"))
            .collect();
        code.join("\n").split(';').map(str::to_string).collect()
    } else {
        vec![drop]
    };
    for statement in statements.iter().filter(|s| !s.trim().is_empty()) {
        // One at a time: a concurrent build runs in no transaction.
        sqlx::query(statement)
            .execute(&engine.pool)
            .await
            .expect(statement);
    }
}

fn quartiles(values: &[f64]) -> (f64, f64, f64) {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let at = |share: f64| sorted[((sorted.len() - 1) as f64 * share).round() as usize];
    (at(0.25), at(0.5), at(0.75))
}

/// The cost of the index of open instances on whole engine steps: message in, claim, instance
/// row, wait and alias rows, commit, answer. A measurement: run it in a release build, on a
/// machine that does nothing else. `SUTRA_ENGINE_SHARDS` sets the lanes, `STEP_RATE_ROUNDS` the
/// pairs of rounds, `STEP_RATE_INSTANCES` the instances of a round; `STEP_RATE_FSYNC=on` makes
/// the database sync each commit to the disk, which the suite's container leaves out.
#[ignore = "measurement"]
#[tokio::test(flavor = "multi_thread")]
async fn engine_step_rate_with_and_without_the_live_index() {
    let number = |name: &str, default: usize| {
        std::env::var(name).map_or(default, |v| v.parse().expect("a number"))
    };
    let rounds = number("STEP_RATE_ROUNDS", 12);
    let instances = number("STEP_RATE_INSTANCES", 640);
    let lanes = crate::shard_support::engine_shards_from_env().shards as usize;
    let clients = lanes * 8;
    let engine = Engine::boot(&relayed(false), Options::default()).await;
    let deployment = engine.active_deployment().await;
    let fsync: String = sqlx::query_scalar("SHOW fsync")
        .fetch_one(&engine.pool)
        .await
        .expect("fsync");

    let (mut with, mut without, mut change) = (Vec::new(), Vec::new(), Vec::new());
    // The first pair warms the engine and the database up and is not counted.
    for round in 0..=rounds {
        let mut pair = [0.0; 2];
        // The order alternates, so that a drift of the machine counts for neither.
        for present in [round % 2 == 0, round % 2 != 0] {
            sqlx::query("TRUNCATE instance_state, alias_index, waiting_event")
                .execute(&engine.pool)
                .await
                .expect("truncate");
            live_index(&engine, present).await;
            sqlx::query(
                "INSERT INTO instance_state (deployment_id, instance_id, serialised) \
                 SELECT $1, gen_random_uuid(), decode(repeat('07', 600), 'hex') \
                   FROM generate_series(1, $2)",
            )
            .bind(&deployment)
            .bind(PARKED)
            .execute(&engine.pool)
            .await
            .expect("parked");
            for statement in ["VACUUM ANALYZE instance_state", "CHECKPOINT"] {
                sqlx::query(statement)
                    .execute(&engine.pool)
                    .await
                    .expect(statement);
            }
            pair[usize::from(present)] = engine_step_rate(&engine, clients, instances / 8).await;
        }
        println!(
            "round {round}: {:.0} steps/s without, {:.0} with",
            pair[0], pair[1]
        );
        if round > 0 {
            without.push(pair[0]);
            with.push(pair[1]);
            change.push((pair[1] / pair[0] - 1.0) * 100.0);
        }
    }
    let (w1, w2, w3) = quartiles(&without);
    let (i1, i2, i3) = quartiles(&with);
    let (c1, c2, c3) = quartiles(&change);
    println!(
        "RESULT lanes {lanes} fsync {fsync}: without {w2:.0} ({w1:.0}..{w3:.0}), \
         with {i2:.0} ({i1:.0}..{i3:.0}) steps/s; medians {:+.1} %, \
         by pair {c2:+.1} % ({c1:+.1}..{c3:+.1})",
        (i2 / w2 - 1.0) * 100.0
    );
}

/// How the records of a step travel to the audit store.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AuditWay {
    None,
    HandOver,
    Spool,
}

/// One round of [`step_rate_with_and_without_audit`]: an engine on new databases, its step rate,
/// and for an audited one the proof that its records went the way asked for.
async fn audit_round(way: AuditWay, clients: usize, instances: usize) -> f64 {
    let audited = way != AuditWay::None;
    let options = Options {
        hand_over: way != AuditWay::Spool,
        ..Options::default()
    };
    let engine = Engine::boot(&relayed(audited), options).await;
    engine.active_deployment().await;
    let fsync: String = sqlx::query_scalar("SHOW fsync")
        .fetch_one(&engine.pool)
        .await
        .expect("fsync");
    assert_eq!(
        fsync, "on",
        "a step rate over a database that does not sync says nothing: set STEP_RATE_FSYNC=on"
    );
    // The hand-over opens just after a start.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let rate = engine_step_rate(&engine, clients, instances).await;
    if audited {
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        loop {
            let waiting: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_hand_over")
                .fetch_one(&engine.pool)
                .await
                .expect("rows");
            if waiting == 0 {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "{waiting} rows wait");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let handed: Option<String> = sqlx::query_scalar(
            "SELECT max(last_reference) FROM audit_hand_over_state WHERE sink = 'sql'",
        )
        .fetch_one(&engine.pool)
        .await
        .expect("state");
        assert_eq!(handed.is_some(), way == AuditWay::HandOver, "{handed:?}");
    }
    engine.running.shutdown().await;
    rate
}

/// What auditing costs the step rate of one lane on a database that syncs: with audit at least
/// 85 % of without, handed over in the step's transaction. The way over the spool runs beside it
/// and is printed. A measurement: run it in a release build, on a machine that does nothing
/// else, with `SUTRA_ENGINE_SHARDS=1`, `STEP_RATE_FSYNC=on` and `TMPDIR` on a disk (the spool
/// lies there). `STEP_RATE_ROUNDS` sets the rounds, `STEP_RATE_INSTANCES` the
/// instances of a round.
#[ignore = "measurement"]
#[tokio::test(flavor = "multi_thread")]
async fn step_rate_with_and_without_audit() {
    let number = |name: &str, default: usize| {
        std::env::var(name).map_or(default, |v| v.parse().expect("a number"))
    };
    let rounds = number("STEP_RATE_ROUNDS", 6);
    let instances = number("STEP_RATE_INSTANCES", 640);
    let lanes = crate::shard_support::engine_shards_from_env().shards as usize;
    let clients = lanes * 8;

    const WAYS: [AuditWay; 3] = [AuditWay::None, AuditWay::HandOver, AuditWay::Spool];
    let mut rates: [Vec<f64>; 3] = Default::default();
    // The first round warms the database up and is not counted.
    for round in 0..=rounds {
        let mut rate = [0.0; 3];
        // The order turns, so that a drift of the machine counts for none.
        for turn in 0..WAYS.len() {
            let way = (round + turn) % WAYS.len();
            rate[way] = audit_round(WAYS[way], clients, instances / 8).await;
        }
        println!(
            "round {round}: {:.0} steps/s without audit, {:.0} handed over ({:.3}), {:.0} over \
             the spool ({:.3})",
            rate[0],
            rate[1],
            rate[1] / rate[0],
            rate[2],
            rate[2] / rate[0]
        );
        if round > 0 {
            for (all, one) in rates.iter_mut().zip(rate) {
                all.push(one);
            }
        }
    }
    let ratios = |way: usize| -> Vec<f64> {
        let pairs = rates[way].iter().zip(&rates[0]);
        pairs.map(|(with, without)| with / without).collect()
    };
    let (h1, h2, h3) = quartiles(&ratios(1));
    let (s1, s2, s3) = quartiles(&ratios(2));
    println!(
        "RESULT lanes {lanes}, {clients} clients: without audit {:.0} steps/s; handed over \
         {h2:.3} of it (quartiles {h1:.3}..{h3:.3}), over the spool {s2:.3} ({s1:.3}..{s3:.3})",
        quartiles(&rates[0]).1
    );
    assert!(
        h2 >= 0.85,
        "steps that hand their records over run at {h2:.3} of the rate without audit"
    );
}
