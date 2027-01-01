//! A step whose `COMMIT` was answered by a broken connection, against real PostgreSQL: the commit
//! landed, and before the bridge tries again something else happens to the instance. The repeated
//! attempt must recognise its own commit and write over nothing.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use sqlx::PgPool;
use uuid::Uuid;

use sutra_channels::bridge::{
    AliasRecord, InstanceBridge, InstanceClaimOutcome, OutboxEmission, SuspendedInstance,
};
use sutra_engine::bridge::PersistenceBridge;

use crate::cancel_and_resume_it::{
    container_port, deployment, fresh_pool, in_own_runtime, persist_dep, stored, Stored, DEP,
};
use crate::commit_cut::{Between, CommitCut, Cut};

fn snapshot(waiting: &str) -> SuspendedInstance {
    SuspendedInstance {
        process_id: "answered".to_string(),
        deployment_id: DEP.to_string(),
        status: "SUSPENDED".to_string(),
        suspended: true,
        waiting_nodes: vec![waiting.to_string()],
        ..Default::default()
    }
}

fn alias(value: &str) -> AliasRecord {
    AliasRecord {
        name: "conv".to_string(),
        value: value.to_string(),
        unique: true,
    }
}

fn emission(instance: Uuid, key: &str) -> OutboxEmission {
    OutboxEmission {
        instance_id: instance.to_string(),
        node_id: "Work".to_string(),
        destination: "notify://ops/out".to_string(),
        body: sutra_executor::Sensitive::new(b"{}".to_vec()),
        content_type: Some("application/json".to_string()),
        required: false,
        mode: sutra_bpmn::qbindings::ReplyMode::Native,
        outbox_key: key.to_string(),
        cloud_event_json: None,
        auth_ref_json: None,
        labels: Default::default(),
        traceparent: None,
        headers: Default::default(),
    }
}

fn retention(retain: bool) -> Duration {
    if retain {
        Duration::from_secs(3600)
    } else {
        Duration::ZERO
    }
}

/// A database, and a bridge whose pool reaches it through the proxy.
struct Rig {
    direct: PgPool,
    proxy: CommitCut,
    bridge: PersistenceBridge,
    instance: Uuid,
}

async fn rig(retain: bool) -> Rig {
    let direct = fresh_pool().await;
    let proxy = CommitCut::start(container_port());
    let options = (*direct.connect_options())
        .clone()
        .port(proxy.port())
        .ssl_mode(PgSslMode::Disable);
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options)
        .await
        .expect("pool through the proxy");
    let bridge = PersistenceBridge::new(pool)
        .with_shard_owner(0)
        .with_retention(retention(retain));
    Rig {
        direct,
        proxy,
        bridge,
        instance: Uuid::new_v4(),
    }
}

impl Rig {
    async fn park(&self) -> Result<(), sutra_channels::Diagnostic> {
        self.bridge
            .commit_park(
                &deployment(),
                &self.instance.to_string(),
                &snapshot("W"),
                &[alias("k-1")],
                &[],
                &[emission(self.instance, "park")],
            )
            .await
    }

    async fn claim(&self) {
        let claim = self
            .bridge
            .claim_instance(&deployment(), &self.instance.to_string())
            .await
            .expect("claim");
        assert_eq!(claim, InstanceClaimOutcome::Granted);
    }

    async fn repark(&self) -> Result<(), sutra_channels::Diagnostic> {
        self.bridge
            .commit_repark(
                &deployment(),
                &self.instance.to_string(),
                &snapshot("W2"),
                &["W".to_string()],
                &[alias("k-2")],
                &[],
                &[emission(self.instance, "repark")],
            )
            .await
    }

    async fn complete(&self) -> Result<(), sutra_channels::Diagnostic> {
        self.bridge
            .commit_complete(
                &deployment(),
                &self.instance.to_string(),
                &[emission(self.instance, "complete")],
            )
            .await
    }
}

/// What happens to the instance between the two attempts.
#[derive(Debug, Clone, Copy)]
enum Meanwhile {
    Nothing,
    Cancel {
        retain: bool,
    },
    /// Another replica completes it, keeping no history.
    Complete,
    /// Another replica re-parks it.
    Advance,
}

/// The closure for the proxy: do `what`, then note what the database holds.
fn between(
    options: PgConnectOptions,
    instance: Uuid,
    what: Meanwhile,
    left: Arc<Mutex<Option<Stored>>>,
) -> Between {
    Box::new(move || {
        in_own_runtime(options, |pool| async move {
            let other = PersistenceBridge::new(pool.clone())
                .with_shard_owner(7)
                .with_retention(Duration::ZERO);
            let id = instance.to_string();
            match what {
                Meanwhile::Nothing => {}
                Meanwhile::Cancel { retain } => {
                    sutra_persistence::step::commit_instance_cancel(
                        &pool,
                        &persist_dep(),
                        instance,
                        retain,
                    )
                    .await
                    .expect("cancel");
                }
                Meanwhile::Complete | Meanwhile::Advance => {
                    let claim = other
                        .claim_instance(&deployment(), &id)
                        .await
                        .expect("claim");
                    assert_eq!(claim, InstanceClaimOutcome::Granted);
                    if matches!(what, Meanwhile::Complete) {
                        other
                            .commit_complete(&deployment(), &id, &[])
                            .await
                            .expect("complete");
                    } else {
                        other
                            .commit_repark(
                                &deployment(),
                                &id,
                                &snapshot("W3"),
                                &["W".to_string(), "W2".to_string()],
                                &[alias("k-3")],
                                &[],
                                &[],
                            )
                            .await
                            .expect("re-park");
                    }
                }
            }
            *left.lock().unwrap() = Some(stored(&pool).await);
        })
    })
}

#[ignore = "docker"]
#[tokio::test(flavor = "multi_thread")]
async fn a_first_park_whose_answer_was_lost_is_not_written_again() {
    for what in [
        Meanwhile::Cancel { retain: true },
        Meanwhile::Cancel { retain: false },
        Meanwhile::Complete,
        Meanwhile::Advance,
    ] {
        let rig = rig(true).await;
        let left = Arc::default();
        rig.proxy.arm(Cut::LoseAnswer(between(
            (*rig.direct.connect_options()).clone(),
            rig.instance,
            what,
            Arc::clone(&left),
        )));
        let answer = rig.park().await;
        assert!(rig.proxy.fired(), "{what:?}: the cut was made");
        let left = left.lock().unwrap().clone().expect("the closure ran");
        assert_eq!(stored(&rig.direct).await, left, "{what:?}");
        assert!(answer.is_ok(), "{what:?}: {answer:?}");
    }
}

#[ignore = "docker"]
#[tokio::test(flavor = "multi_thread")]
async fn a_later_step_whose_answer_was_lost_reports_its_commit() {
    // (terminal step, retain, what happens meanwhile)
    let cases = [
        (false, true, Meanwhile::Nothing),
        (false, false, Meanwhile::Nothing),
        (false, true, Meanwhile::Advance),
        (false, false, Meanwhile::Advance),
        (true, true, Meanwhile::Nothing),
        (true, false, Meanwhile::Nothing),
    ];
    for (terminal, retain, what) in cases {
        let case = format!("terminal={terminal} retain={retain} {what:?}");
        let rig = rig(retain).await;
        rig.park().await.expect("park");
        rig.claim().await;
        let left = Arc::default();
        rig.proxy.arm(Cut::LoseAnswer(between(
            (*rig.direct.connect_options()).clone(),
            rig.instance,
            what,
            Arc::clone(&left),
        )));
        let answer = if terminal {
            rig.complete().await
        } else {
            rig.repark().await
        };
        assert!(rig.proxy.fired(), "{case}: the cut was made");
        let left = left.lock().unwrap().clone().expect("the closure ran");
        assert_eq!(stored(&rig.direct).await, left, "{case}");
        assert!(answer.is_ok(), "{case}: {answer:?}");
    }
}

#[ignore = "docker"]
#[tokio::test(flavor = "multi_thread")]
async fn an_attempt_that_never_committed_is_run_again() {
    let rig_park = rig(true).await;
    rig_park.proxy.arm(Cut::NeverSend);
    rig_park.park().await.expect("the park is written");
    assert!(rig_park.proxy.fired());
    let state = stored(&rig_park.direct).await;
    assert_eq!(state.status().as_deref(), Some("SUSPENDED"));
    assert_eq!(state.outbox, 1);

    for terminal in [false, true] {
        let rig = rig(true).await;
        rig.park().await.expect("park");
        rig.claim().await;
        rig.proxy.arm(Cut::NeverSend);
        let answer = if terminal {
            rig.complete().await
        } else {
            rig.repark().await
        };
        answer.expect("the step is written");
        assert!(rig.proxy.fired());
        let state = stored(&rig.direct).await;
        let status = if terminal { "COMPLETED" } else { "SUSPENDED" };
        assert_eq!(state.status().as_deref(), Some(status));
        assert_eq!(
            state.outbox, 2,
            "terminal={terminal}: the step is written once"
        );
    }
}
