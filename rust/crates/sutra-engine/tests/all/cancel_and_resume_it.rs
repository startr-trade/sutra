//! A step that meets a cancel, an erasure or a lost claim while its tasks run, against real
//! PostgreSQL through the durable bridge. The task of `Work` acts on its own instance from a
//! thread with a runtime and a pool of its own, so the order of the two is fixed without sleeps.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use uuid::Uuid;

use sutra_bpmn::BpmnModelLoader;
use sutra_channels::bridge::{AliasRecord, InstanceBridge, InstanceClaimOutcome};
use sutra_channels::{
    ChannelBinding, ChannelEngine, CodecRegistry, Diagnostic, DispatchOutcome, DrainingSink,
    InboundChain, InboundMessage, Namespace, TimerFireOutcome, ValidatorRegistry,
};
use sutra_engine::bridge::PersistenceBridge;
use sutra_executor::{TaskError, TaskRegistry, TimerFire, TokenExecutor};
use sutra_feel::FeelValue;
use sutra_persistence::migrate::{apply_migrations, collect_migrations};
use sutra_persistence::snapshot::InstanceSnapshot;
use sutra_persistence::stores::{InstanceStore, PgInstanceStore};

pub(crate) const DEP: &str = "dep-0000000000000000000000f1";
const TENANT: &str = "acme";
const NOT_SUSPENDED: &str = "SUTRA.RUNTIME.RESUME.NOT_SUSPENDED";
const CLAIM_HELD: &str = "SUTRA.RUNTIME.RESUME.CLAIM_HELD";

static CONTAINER: OnceLock<(
    testcontainers::Container<testcontainers_modules::postgres::Postgres>,
    u16,
)> = OnceLock::new();
static DB_SEQ: AtomicU32 = AtomicU32::new(0);

pub(crate) fn container_port() -> u16 {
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

pub(crate) async fn fresh_pool() -> PgPool {
    let port = container_port();
    let base = PgConnectOptions::new()
        .host("127.0.0.1")
        .port(port)
        .username("postgres")
        .password("postgres");
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(base.clone().database("postgres"))
        .await
        .expect("admin pool");
    let db = format!("cancel_resume_{}", DB_SEQ.fetch_add(1, Ordering::SeqCst));
    sqlx::query(&format!("CREATE DATABASE {db}"))
        .execute(&admin)
        .await
        .expect("create database");
    admin.close().await;
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(base.database(&db))
        .await
        .expect("pool");
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .expect("repo root")
        .to_path_buf();
    let roots = [
        repo.join("rust/crates/sutra-persistence/migrations/shipped/core"),
        repo.join("rust/crates/sutra-persistence/migrations/native"),
    ];
    let root_refs: Vec<&Path> = roots.iter().map(PathBuf::as_path).collect();
    let scripts = collect_migrations(&root_refs).expect("collect migrations");
    let mut conn = pool.acquire().await.expect("migration connection");
    apply_migrations(&mut conn, &scripts)
        .await
        .expect("apply migrations");
    drop(conn);
    pool
}

/// Run `work` to its end on a thread of its own, with its own runtime and pool.
pub(crate) fn in_own_runtime<T, F, Fut>(options: PgConnectOptions, work: F) -> T
where
    T: Send,
    F: FnOnce(PgPool) -> Fut + Send,
    Fut: std::future::Future<Output = T>,
{
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("runtime");
                runtime.block_on(async move {
                    let pool = PgPoolOptions::new()
                        .max_connections(2)
                        .connect_with(options)
                        .await
                        .expect("own pool");
                    work(pool).await
                })
            })
            .join()
            .expect("own thread")
    })
}

pub(crate) fn deployment() -> sutra_executor::DeploymentId {
    sutra_executor::DeploymentId::of(DEP).expect("deployment id")
}

pub(crate) fn persist_dep() -> sutra_persistence::DeploymentId {
    sutra_persistence::DeploymentId::new(DEP).expect("deployment id")
}

/// What the database holds of the one instance a test runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Stored {
    /// Snapshot bytes and whether `terminal_at` is set; `None`: no row.
    pub(crate) row: Option<(Vec<u8>, bool)>,
    pub(crate) claim_owner: Option<String>,
    /// `(node_id, status)` of every wait row.
    pub(crate) waits: Vec<(String, String)>,
    /// `(name, value)` of every live alias.
    pub(crate) live_aliases: Vec<(String, String)>,
    pub(crate) outbox: i64,
}

impl Stored {
    pub(crate) fn status(&self) -> Option<String> {
        self.row
            .as_ref()
            .map(|(bytes, _)| InstanceSnapshot::peek(bytes).expect("snapshot").status)
    }

    fn waiting(&self) -> Vec<&str> {
        self.waits
            .iter()
            .filter(|(_, status)| status == "WAITING")
            .map(|(node, _)| node.as_str())
            .collect()
    }
}

pub(crate) async fn stored(pool: &PgPool) -> Stored {
    let row: Option<(Vec<u8>, bool, Option<String>)> = sqlx::query_as(
        "SELECT serialised, terminal_at IS NOT NULL, claim_owner FROM instance_state",
    )
    .fetch_optional(pool)
    .await
    .expect("instance row");
    Stored {
        claim_owner: row.as_ref().and_then(|r| r.2.clone()),
        row: row.map(|r| (r.0, r.1)),
        waits: sqlx::query_as("SELECT node_id, status FROM waiting_event ORDER BY node_id")
            .fetch_all(pool)
            .await
            .expect("wait rows"),
        live_aliases: sqlx::query_as(
            "SELECT alias_name, alias_value FROM alias_index WHERE live ORDER BY alias_value",
        )
        .fetch_all(pool)
        .await
        .expect("alias rows"),
        outbox: sqlx::query_scalar("SELECT COUNT(*) FROM outbox_entry")
            .fetch_one(pool)
            .await
            .expect("outbox rows"),
    }
}

/// S → W (message catch, or a 10 s timer catch) → Work (sends) → E, or a second catch W2.
pub(crate) fn flow(timer: bool, park_again: bool) -> String {
    let first = if timer {
        r#"<bpmn:intermediateCatchEvent id="W">
      <bpmn:timerEventDefinition><bpmn:timeDuration>PT10S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>"#
    } else {
        r#"<bpmn:intermediateCatchEvent id="W">
      <bpmn:extensionElements>
        <q:source channel="go-in" name="go"/>
        <q:alias name="conv" expression="if conv != null then conv else event.body"/>
      </bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>"#
    };
    let last = if park_again {
        r#"<bpmn:intermediateCatchEvent id="W2">
      <bpmn:extensionElements>
        <q:source channel="again-in" name="more"/>
        <q:alias name="conv2" expression="if conv != null then conv else event.body"/>
      </bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f4" sourceRef="W2" targetRef="E"/>"#
    } else {
        ""
    };
    let target = if park_again { "W2" } else { "E" };
    let end = if park_again {
        ""
    } else {
        r#"<bpmn:endEvent id="E"/>"#
    };
    format!(
        r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="cancelled">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="event.body" unique="true" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    {first}
    <bpmn:serviceTask id="Work" implementation="${{work}}">
      <bpmn:extensionElements><q:send destination="notify://ops/out"/></bpmn:extensionElements>
    </bpmn:serviceTask>
    {end}{last}
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="W"/>
    <bpmn:sequenceFlow id="f2" sourceRef="W" targetRef="Work"/>
    <bpmn:sequenceFlow id="f3" sourceRef="Work" targetRef="{target}"/>
  </bpmn:process>
</bpmn:definitions>"#
    )
}

/// The due time of the timer wait at `W`, as a fire names it.
pub(crate) async fn timer_due_at(pool: &PgPool) -> String {
    let due: time::OffsetDateTime = sqlx::query_scalar(
        "SELECT timer_due_at FROM waiting_event WHERE node_id = 'W' AND status = 'WAITING'",
    )
    .fetch_one(pool)
    .await
    .expect("the timer wait");
    due.format(&time::format_description::well_known::Rfc3339)
        .expect("due time")
}

/// The engine over the durable bridge. `work` is what the task of `Work` does.
fn engine(
    bpmn: &str,
    pool: PgPool,
    retain: bool,
    work: impl Fn() -> Result<(), TaskError> + 'static,
) -> ChannelEngine {
    let mut bridge = PersistenceBridge::new(pool).with_shard_owner(0);
    if !retain {
        bridge = bridge.with_retention(Duration::ZERO);
    }
    engine_over(bpmn, bridge, work)
}

/// [`engine`] over a bridge of the caller's.
pub(crate) fn engine_over(
    bpmn: &str,
    bridge: PersistenceBridge,
    work: impl Fn() -> Result<(), TaskError> + 'static,
) -> ChannelEngine {
    let module = BpmnModelLoader::new()
        .load(bpmn.as_bytes())
        .expect("BPMN loads");
    let tasks = TaskRegistry::new().register("work", move |_, _| work().map(|()| FeelValue::Null));
    let sink = Rc::new(DrainingSink::new());
    let executor = TokenExecutor::builder(tasks)
        .with_feel()
        .with_emission_sink(Rc::clone(&sink) as Rc<dyn sutra_executor::EmissionSink>)
        .build();
    let mut builder = ChannelEngine::builder(
        executor,
        sink,
        InboundChain::new(
            CodecRegistry::with_builtins(),
            sutra_channels::FormatRegistry::with_builtins(),
            ValidatorRegistry::new(),
        ),
    );
    for channel in ["start-in", "go-in", "again-in"] {
        builder = builder.with_binding(ChannelBinding::new(
            channel,
            Namespace::new(TENANT, "cancel", "1.0.0"),
            deployment(),
            "raw-text",
        ));
    }
    builder
        .with_module(&deployment(), &module)
        .with_instance_bridge(Rc::new(bridge) as Rc<dyn InstanceBridge>)
        .build()
}

pub(crate) fn inbound(channel: &str, key: &str) -> InboundMessage {
    InboundMessage {
        tenant: TENANT.to_string(),
        module_key: Namespace::new(TENANT, "cancel", "1.0.0").module_key(),
        channel: channel.to_string(),
        headers: BTreeMap::new(),
        body: b"C-1".to_vec().into(),
        content_type: Some("text/plain".to_string()),
        idempotency_key: key.to_string(),
        explicit_event_id: true,
        received_at: "2026-10-25T10:00:00Z".to_string(),
        cloud_event: None,
    }
}

/// The code a relay reports: its error, or the cause of its dead-letter.
fn relay_code(result: &Result<DispatchOutcome, Diagnostic>) -> String {
    match result {
        Err(d) => d.code.clone(),
        Ok(DispatchOutcome::DeadLettered { cause_code, .. }) => cause_code.clone(),
        Ok(other) => format!("{other:?}"),
    }
}

async fn instance_id(pool: &PgPool) -> Uuid {
    sqlx::query_scalar("SELECT instance_id FROM instance_state")
        .fetch_one(pool)
        .await
        .expect("one instance")
}

/// What the task of `Work` does to its own instance while its pass runs.
type Act = Arc<dyn Fn(PgConnectOptions) + Send + Sync>;

struct Run {
    pool: PgPool,
    relay: Result<DispatchOutcome, Diagnostic>,
    /// How many times `Work` ran.
    ran: u32,
}

/// Park an instance at `W`, then relay to it; `Work` does `act` and ends as `fails` says.
fn run(rt: &tokio::runtime::Runtime, park_again: bool, retain: bool, fails: bool, act: Act) -> Run {
    let pool = rt.block_on(fresh_pool());
    let options = (*pool.connect_options()).clone();
    let ran = Rc::new(Cell::new(0));
    let count = Rc::clone(&ran);
    let engine = engine(&flow(false, park_again), pool.clone(), retain, move || {
        count.set(count.get() + 1);
        act(options.clone());
        if fails {
            Err(TaskError::Failed("synthetic task failure".to_string()))
        } else {
            Ok(())
        }
    });
    rt.block_on(engine.dispatch(&inbound("start-in", "s-1")))
        .expect("the instance parks");
    let relay = rt.block_on(engine.dispatch(&inbound("go-in", "r-1")));
    Run {
        pool,
        relay,
        ran: ran.get(),
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn cancel(retain: bool) -> Act {
    Arc::new(move |options| {
        in_own_runtime(options, |pool| async move {
            let id = instance_id(&pool).await;
            sutra_persistence::step::commit_instance_cancel(&pool, &persist_dep(), id, retain)
                .await
                .expect("cancel");
        })
    })
}

fn assert_cancelled(state: &Stored, retain: bool, case: &str) {
    if retain {
        assert_eq!(state.status().as_deref(), Some("TERMINATED"), "{case}");
        assert!(state.row.as_ref().unwrap().1, "{case}: terminal_at is set");
    } else {
        assert!(
            state.row.is_none(),
            "{case}: the row stays deleted: {state:?}"
        );
    }
    assert!(state.waiting().is_empty(), "{case}: {state:?}");
    assert!(state.live_aliases.is_empty(), "{case}: {state:?}");
    assert_eq!(state.outbox, 0, "{case}: no message of the losing step");
}

#[ignore = "docker"]
#[test]
fn a_cancel_during_a_running_resume_stays_cancelled() {
    let rt = runtime();
    for park_again in [false, true] {
        for retain in [true, false] {
            let case = format!("park_again={park_again} retain={retain}");
            let done = run(&rt, park_again, retain, false, cancel(retain));
            assert_cancelled(&rt.block_on(stored(&done.pool)), retain, &case);
            assert_eq!(relay_code(&done.relay), NOT_SUSPENDED, "{case}");
        }
    }
}

#[ignore = "docker"]
#[test]
fn a_resume_that_fails_after_a_cancel_stays_cancelled() {
    let rt = runtime();
    let done = run(&rt, false, true, true, cancel(true));
    assert_cancelled(&rt.block_on(stored(&done.pool)), true, "failing tail");
}

#[ignore = "docker"]
#[test]
fn an_erasure_during_a_running_resume_stays_erased() {
    let rt = runtime();
    let erase: Act = Arc::new(|options| {
        in_own_runtime(options, |pool| async move {
            for table in ["instance_state", "alias_index", "subject_index"] {
                sqlx::query(&format!("DELETE FROM {table}"))
                    .execute(&pool)
                    .await
                    .expect("erase");
            }
        })
    });
    let done = run(&rt, true, true, false, erase);
    for table in ["instance_state", "alias_index", "subject_index"] {
        let rows: i64 = rt
            .block_on(
                sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}")).fetch_one(&done.pool),
            )
            .expect("count");
        assert_eq!(rows, 0, "{table} keeps nothing of an erased instance");
    }
}

#[ignore = "docker"]
#[test]
fn a_timer_that_lost_to_a_cancel_is_stale() {
    let rt = runtime();
    let pool = rt.block_on(fresh_pool());
    let options = (*pool.connect_options()).clone();
    let act = cancel(true);
    let engine = engine(&flow(true, false), pool.clone(), true, move || {
        act(options.clone());
        Ok(())
    });
    rt.block_on(engine.dispatch(&inbound("start-in", "s-1")))
        .expect("the instance parks");
    let id = rt.block_on(instance_id(&pool));
    let outcome = rt.block_on(engine.fire_timer(&TimerFire {
        deployment: deployment(),
        instance_id: id.to_string(),
        node_id: "W".to_string(),
        due_at: rt.block_on(timer_due_at(&pool)),
        fired_at: "2026-10-27T10:00:10Z".to_string(),
    }));
    assert_cancelled(&rt.block_on(stored(&pool)), true, "timer");
    assert!(
        matches!(outcome, Ok(TimerFireOutcome::Stale)),
        "{outcome:?}"
    );
}

/// `Work` sweeps its own claim, and another replica takes the instance and re-parks it at `W3`;
/// `again` then takes the claim once more. `after` receives what that replica left.
fn taken_over(again: bool, after: Arc<Mutex<Option<Stored>>>) -> Act {
    Arc::new(move |options| {
        let after = Arc::clone(&after);
        in_own_runtime(options, |pool| async move {
            let id = instance_id(&pool).await;
            let swept = PgInstanceStore::new(pool.clone())
                .sweep_stuck(&persist_dep(), Duration::ZERO)
                .await
                .expect("sweep");
            assert_eq!(swept, 1, "the running pass lost its claim");
            let other = PersistenceBridge::new(pool.clone()).with_shard_owner(7);
            let dep = deployment();
            let id = id.to_string();
            let claim = other.claim_instance(&dep, &id).await.expect("claim");
            assert_eq!(claim, InstanceClaimOutcome::Granted);
            let mut snapshot = other
                .load(&dep, &id)
                .await
                .expect("load")
                .expect("the instance");
            snapshot.waiting_nodes = vec!["W3".to_string()];
            other
                .commit_repark_retiring(
                    &dep,
                    &id,
                    &snapshot,
                    &["W".to_string()],
                    &[AliasRecord {
                        name: "conv".to_string(),
                        value: "W3-key".to_string(),
                        unique: false,
                    }],
                    &[],
                    &[],
                    &[],
                )
                .await
                .expect("the other replica advances the instance");
            if again {
                let claim = other.claim_instance(&dep, &id).await.expect("claim again");
                assert_eq!(claim, InstanceClaimOutcome::Granted);
            }
            *after.lock().unwrap() = Some(stored(&pool).await);
        })
    })
}

#[ignore = "docker"]
#[test]
fn a_step_that_lost_its_claim_does_not_overwrite_progress() {
    let rt = runtime();
    for again in [false, true] {
        for park_again in [false, true] {
            let case = format!("claimed_again={again} park_again={park_again}");
            let after = Arc::default();
            let done = run(
                &rt,
                park_again,
                true,
                false,
                taken_over(again, Arc::clone(&after)),
            );
            let left = after
                .lock()
                .unwrap()
                .clone()
                .expect("the other replica ran");
            assert_eq!(rt.block_on(stored(&done.pool)), left, "{case}");
            assert_eq!(left.outbox, 0, "{case}");
            assert_eq!(relay_code(&done.relay), CLAIM_HELD, "{case}");
        }
    }
}

#[ignore = "docker"]
#[test]
fn a_failed_pass_that_lost_its_claim_does_not_fail_the_instance() {
    let rt = runtime();
    for again in [false, true] {
        let after = Arc::default();
        let done = run(
            &rt,
            false,
            true,
            true,
            taken_over(again, Arc::clone(&after)),
        );
        let left = after
            .lock()
            .unwrap()
            .clone()
            .expect("the other replica ran");
        assert_eq!(left.status().as_deref(), Some("SUSPENDED"));
        assert_eq!(
            rt.block_on(stored(&done.pool)),
            left,
            "claimed_again={again}"
        );
    }
}

#[ignore = "docker"]
#[test]
fn a_claim_lost_in_a_database_crash_does_not_discard_the_step() {
    let rt = runtime();
    // What a crash that lost the unflushed claim leaves: no owner, bytes and `updated_at` as read.
    let forget: Act = Arc::new(|options| {
        in_own_runtime(options, |pool| async move {
            sqlx::query(
                "UPDATE instance_state SET claim_owner = NULL, claimed_at = NULL, \
                 last_heartbeat_at = NULL",
            )
            .execute(&pool)
            .await
            .expect("forget the claim");
        })
    });
    // (park again, retain, the task fails, the status afterwards)
    let cases = [
        (true, true, false, Some("SUSPENDED")),
        (false, true, false, Some("COMPLETED")),
        (false, false, false, None),
        (false, true, true, Some("FAILED")),
    ];
    for (park_again, retain, fails, status) in cases {
        let case = format!("park_again={park_again} retain={retain} fails={fails}");
        let done = run(&rt, park_again, retain, fails, Arc::clone(&forget));
        assert_eq!(done.ran, 1, "{case}: the pass is not run again");
        let state = rt.block_on(stored(&done.pool));
        assert_eq!(state.status().as_deref(), status, "{case}: {state:?}");
        assert_eq!(state.outbox, i64::from(!fails), "{case}");
    }
}

/// S → F, then X on the way to J (taken while nothing has been answered), and W → J → E.
const JOIN_OVER_A_WAIT: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="cancelled">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="event.body" unique="true" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:parallelGateway id="F"/>
    <bpmn:exclusiveGateway id="X" default="x_other"/>
    <bpmn:intermediateCatchEvent id="W">
      <bpmn:extensionElements>
        <q:source channel="go-in" name="go"/>
        <q:alias name="conv" expression="if conv != null then conv else event.body"/>
      </bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:parallelGateway id="J"/>
    <bpmn:endEvent id="E"/>
    <bpmn:endEvent id="Other"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="F"/>
    <bpmn:sequenceFlow id="f2" sourceRef="F" targetRef="X"/>
    <bpmn:sequenceFlow id="f3" sourceRef="F" targetRef="W"/>
    <bpmn:sequenceFlow id="x_join" sourceRef="X" targetRef="J">
      <bpmn:conditionExpression>go = null</bpmn:conditionExpression>
    </bpmn:sequenceFlow>
    <bpmn:sequenceFlow id="x_other" sourceRef="X" targetRef="Other"/>
    <bpmn:sequenceFlow id="f4" sourceRef="W" targetRef="J"/>
    <bpmn:sequenceFlow id="f5" sourceRef="J" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[ignore = "docker"]
#[test]
fn a_join_survives_a_changed_value_in_the_engine() {
    let rt = runtime();
    let pool = rt.block_on(fresh_pool());
    let parking = engine(JOIN_OVER_A_WAIT, pool.clone(), true, || Ok(()));
    rt.block_on(parking.dispatch(&inbound("start-in", "s-1")))
        .expect("the instance parks");
    drop(parking);
    let state = rt.block_on(stored(&pool));
    let snapshot = InstanceSnapshot::read(&state.row.as_ref().expect("row").0).expect("snapshot");
    assert_eq!(
        snapshot.gateways(),
        Some(r#"{"scopes":{"":{"parallel":{"J":{"x_join":1}}}},"v":1}"#)
    );

    let restarted = engine(JOIN_OVER_A_WAIT, pool.clone(), true, || Ok(()));
    rt.block_on(restarted.dispatch(&inbound("go-in", "r-1")))
        .expect("the answer resumes the instance");
    let state = rt.block_on(stored(&pool));
    assert_eq!(state.status().as_deref(), Some("COMPLETED"), "{state:?}");
}

/// S → F into two message catches; what follows `W` is a terminate end event.
const TERMINATE_BESIDE_A_WAIT: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="cancelled">
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="start-in" name="req"/>
        <q:alias name="conv" expression="event.body" unique="true" onConflict="correlate"/>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:parallelGateway id="F"/>
    <bpmn:intermediateCatchEvent id="W">
      <bpmn:extensionElements>
        <q:source channel="go-in" name="go"/>
        <q:alias name="conv" expression="if conv != null then conv else event.body"/>
      </bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:intermediateCatchEvent id="W2">
      <bpmn:extensionElements>
        <q:source channel="again-in" name="more"/>
        <q:alias name="conv2" expression="if conv != null then conv else event.body"/>
      </bpmn:extensionElements>
      <bpmn:messageEventDefinition/>
    </bpmn:intermediateCatchEvent>
    <bpmn:endEvent id="Stop"><bpmn:terminateEventDefinition/></bpmn:endEvent>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="F"/>
    <bpmn:sequenceFlow id="f2" sourceRef="F" targetRef="W"/>
    <bpmn:sequenceFlow id="f3" sourceRef="F" targetRef="W2"/>
    <bpmn:sequenceFlow id="f4" sourceRef="W" targetRef="Stop"/>
    <bpmn:sequenceFlow id="f5" sourceRef="W2" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

#[ignore = "docker"]
#[test]
fn a_terminated_instance_keeps_no_open_wait() {
    let rt = runtime();
    let pool = rt.block_on(fresh_pool());
    let engine = engine(TERMINATE_BESIDE_A_WAIT, pool.clone(), true, || Ok(()));
    rt.block_on(engine.dispatch(&inbound("start-in", "s-1")))
        .expect("the instance parks");
    assert_eq!(rt.block_on(stored(&pool)).waiting(), ["W", "W2"]);
    rt.block_on(engine.dispatch(&inbound("go-in", "r-1")))
        .expect("the answer resumes the instance");
    let state = rt.block_on(stored(&pool));
    assert_eq!(state.status().as_deref(), Some("COMPLETED"), "{state:?}");
    assert!(state.waiting().is_empty(), "{state:?}");
}
