//! Two engines of one process over one engine database: each claims under its own replica id, and
//! neither takes what the other holds.

use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use sutra_engine::sweeper::StuckInstanceScanner;
use sutra_persistence::stores::{
    PgCapacitySlotStore, PgInflightChainStore, SlotClaim, SlotGrant, SLOT_INBOUND,
};
use uuid::Uuid;

use crate::audit_admin_support::{self as admin, Engine, Options, Stores};
use crate::transport_audit_it::answered_wait;

const CLAIM_HELD: &str = "SUTRA.RUNTIME.RESUME.CLAIM_HELD";

/// A process that waits on the channel `more` under the key its start message named.
fn keyed_wait() -> Vec<u8> {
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
        start: r#"<q:source channel="go" name="payload"/>"#,
        first: "Arm",
        body,
        channels: &["more"],
        files: &[],
        pool: None,
    })
}

/// A, and B on A's engine database with the same archive, each with a file store of its own.
async fn two_engines(archive: &[u8]) -> (Engine, Engine) {
    let (pool, url) = admin::database(&["shipped/core", "shipped/deploy", "native"]).await;
    let files = || Options {
        stores: Stores::Files,
        ..Default::default()
    };
    let a = Engine::boot_over(archive, files(), pool.clone(), url.clone()).await;
    let b = Engine::boot_over(archive, files(), pool, url).await;
    (a, b)
}

/// The replica id an engine answers with.
async fn replica(engine: &Engine) -> String {
    let deployment = engine.active_deployment().await;
    let (status, work) = engine
        .call(
            "GET",
            &format!("/sutra/deployments/{deployment}/open-work"),
            "",
        )
        .await;
    assert_eq!(status, 200, "{work}");
    work["replica"].as_str().expect("replica").to_owned()
}

/// Write `owner` as the claim of the instance, as a pass does, or take the claim out.
async fn set_claim(pool: &PgPool, instance: &str, owner: Option<&str>) {
    let written = sqlx::query(
        "UPDATE instance_state SET claim_owner = $1, \
         claimed_at = CASE WHEN $1::text IS NULL THEN NULL ELSE now() END, \
         last_heartbeat_at = CASE WHEN $1::text IS NULL THEN NULL ELSE now() END \
         WHERE instance_id = $2::uuid",
    )
    .bind(owner)
    .bind(instance)
    .execute(pool)
    .await
    .expect("claim")
    .rows_affected();
    assert_eq!(written, 1);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn two_engines_on_one_database_do_not_share_a_claim() {
    let (a, b) = two_engines(&keyed_wait()).await;
    let instance = a.park(r#"{"ref":"K"}"#).await;

    let held = format!("{}-s0", replica(&a).await);
    set_claim(&a.pool, &instance, Some(&held)).await;
    let (status, answer) = b.call("POST", "/channels/more", r#"{"ref":"K"}"#).await;
    assert!(
        answer.to_string().contains(CLAIM_HELD),
        "B is refused what A holds: {status} {answer}"
    );

    set_claim(&a.pool, &instance, None).await;
    let (status, answer) = b.call("POST", "/channels/more", r#"{"ref":"K"}"#).await;
    assert!(status < 300, "B resumes: {status} {answer}");
    for _ in 0..200 {
        if !b.instances("SUSPENDED").await.contains(&instance) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!b.instances("SUSPENDED").await.contains(&instance));

    a.running.shutdown().await;
    b.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn two_engines_on_one_database_name_two_replicas() {
    let (a, b) = two_engines(&answered_wait("one")).await;
    assert_ne!(replica(&a).await, replica(&b).await);
    a.running.shutdown().await;
    b.running.shutdown().await;
}

/// The holders of `table`'s rows.
async fn holders(pool: &PgPool, table: &str) -> Vec<String> {
    sqlx::query_scalar(&format!("SELECT holder FROM {table} ORDER BY holder"))
        .fetch_all(pool)
        .await
        .expect("holders")
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "docker"]
async fn a_sweep_leaves_the_markers_and_slots_of_a_running_neighbour() {
    let (a, b) = two_engines(&answered_wait("one")).await;
    let running = replica(&a).await;
    let sweeping = replica(&b).await;
    // A holder of the same host and process that no engine runs under.
    let (process, _) = running.rsplit_once('-').expect("a replica id");
    let dead = format!("{process}-deadbeef");

    let active = a.active_deployment().await;
    let deployment = sutra_persistence::DeploymentId::new(active.as_str()).expect("deployment id");
    let markers = PgInflightChainStore::new(a.pool.clone());
    let slots = PgCapacitySlotStore::new(a.pool.clone());
    for holder in [running.as_str(), dead.as_str()] {
        markers
            .begin(&deployment, Uuid::new_v4(), &[], holder)
            .await
            .expect("marker");
        let grant = slots
            .acquire(
                &SlotClaim {
                    deployment: &deployment,
                    pool: "lines",
                    tenant: "acme",
                    instance: Uuid::new_v4(),
                    call_key: "call-1",
                    direction: SLOT_INBOUND,
                    holder,
                    require_live: false,
                },
                &|_, _| true,
            )
            .await
            .expect("slot");
        assert!(matches!(grant, SlotGrant::Acquired), "{grant:?}");
    }

    let scanner = StuckInstanceScanner::new(
        a.pool.clone(),
        sutra_channels::LiveDeploymentSet::new(vec![
            sutra_executor::DeploymentId::of(&active).expect("deployment id")
        ]),
        Arc::new(sutra_channels::AlwaysLeading),
        Default::default(),
    )
    .with_holder(&sweeping)
    .with_capacity_sweep(true);
    scanner.sweep_inflight_chains().await;
    scanner.sweep_capacity_slots().await;

    // The engines' own sweeps may have released the dead holder's rows first.
    assert_eq!(
        holders(&a.pool, "inflight_sync_chain").await,
        vec![running.clone()]
    );
    assert_eq!(holders(&a.pool, "capacity_slot").await, vec![running]);

    a.running.shutdown().await;
    b.running.shutdown().await;
}
