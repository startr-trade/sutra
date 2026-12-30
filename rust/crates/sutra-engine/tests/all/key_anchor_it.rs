//! The at-rest key anchor across parks, at the bridge seam against real Postgres.
//!
//! Every assertion about encryption reads the stored `serialised` column itself: a load would
//! decrypt, and so would prove nothing about what is on disk.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};

use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

use sutra_channels::bridge::{InstanceBridge, SuspendedInstance, TimerWaitRecord};
use sutra_crypto::{HkdfKeyProvider, KeyProvider};
use sutra_engine::bridge::PersistenceBridge;
use sutra_feel::FeelValue;
use sutra_persistence::migrate::{apply_migrations, collect_migrations};
use uuid::Uuid;

const DEP: &str = "dep-0000000000000000000000e4";
const VALUE: &str = "salary-value-7f3a9c";

static CONTAINER: OnceLock<(
    testcontainers::Container<testcontainers_modules::postgres::Postgres>,
    u16,
)> = OnceLock::new();
static DB_SEQ: AtomicU32 = AtomicU32::new(0);

fn container_port() -> u16 {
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

async fn fresh_pool() -> PgPool {
    let port = container_port();
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!(
            "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
        ))
        .await
        .expect("admin pool");
    let db = format!("key_anchor_{}", DB_SEQ.fetch_add(1, Ordering::SeqCst));
    sqlx::query(&format!("CREATE DATABASE {db}"))
        .execute(&admin)
        .await
        .expect("create database");
    drop(admin);

    {
        use sqlx::ConnectOptions;
        let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(3)
            .expect("repo root")
            .to_path_buf();
        let roots = [repo.join("rust/crates/sutra-persistence/migrations/shipped/core")];
        let root_refs: Vec<&Path> = roots.iter().map(PathBuf::as_path).collect();
        let scripts = collect_migrations(&root_refs).expect("collect migrations");
        let mut conn = sqlx::postgres::PgConnectOptions::new()
            .host("127.0.0.1")
            .port(port)
            .username("postgres")
            .password("postgres")
            .database(&db)
            .connect()
            .await
            .expect("migration connection");
        apply_migrations(&mut conn, &scripts)
            .await
            .expect("apply migrations");
    }
    PgPoolOptions::new()
        .max_connections(4)
        .connect(&format!(
            "postgres://postgres:postgres@127.0.0.1:{port}/{db}"
        ))
        .await
        .expect("pool")
}

fn deployment() -> sutra_executor::DeploymentId {
    sutra_executor::DeploymentId::of(DEP).expect("deployment id")
}

fn encrypting_bridge(pool: &PgPool) -> PersistenceBridge {
    let provider: Arc<dyn KeyProvider + Send + Sync> =
        Arc::new(HkdfKeyProvider::new(b"key-anchor-it"));
    PersistenceBridge::with_key_provider(pool.clone(), Some(provider))
}

/// A first park with nothing sensitive in it, under the anchor `key_id`.
fn plain_park(key_id: &str) -> SuspendedInstance {
    SuspendedInstance {
        process_id: "review".to_string(),
        deployment_id: DEP.to_string(),
        status: "SUSPENDED".to_string(),
        suspended: true,
        completed_nodes: vec!["S".to_string()],
        variables: vec![("ticket".to_string(), FeelValue::from("T-1"))],
        waiting_nodes: vec!["W".to_string()],
        start_node: "S".to_string(),
        audit_seq: 1,
        key_id: key_id.to_string(),
        ..Default::default()
    }
}

/// What a resumed step adds: a value marked sensitive that is also a subject key.
fn add_salary(snapshot: &mut SuspendedInstance) {
    snapshot
        .variables
        .push(("salary".to_string(), FeelValue::from(VALUE)));
    snapshot.sensitive = vec!["salary".to_string()];
    snapshot.encrypt_names = vec!["salary".to_string()];
    snapshot.subjects = vec![("employee".to_string(), VALUE.to_string())];
}

async fn park(bridge: &PersistenceBridge, id: &str, snapshot: &SuspendedInstance) {
    bridge
        .commit_park(
            &deployment(),
            id,
            snapshot,
            &[],
            &[] as &[TimerWaitRecord],
            &[],
        )
        .await
        .expect("park commits");
}

async fn load(bridge: &PersistenceBridge, id: &str) -> SuspendedInstance {
    InstanceBridge::load(bridge, &deployment(), id)
        .await
        .expect("load")
        .expect("the parked row is there")
}

/// Claim, as a resume does, then park again at the same wait.
async fn repark(
    bridge: &PersistenceBridge,
    id: &str,
    snapshot: &SuspendedInstance,
) -> Result<(), sutra_channels::diag::Diagnostic> {
    bridge
        .claim_instance(&deployment(), id)
        .await
        .expect("claim");
    bridge
        .commit_repark(
            &deployment(),
            id,
            snapshot,
            &[],
            &[],
            &[] as &[TimerWaitRecord],
            &[],
        )
        .await
}

async fn stored(pool: &PgPool, id: &str) -> Vec<u8> {
    sqlx::query_scalar("SELECT serialised FROM instance_state WHERE instance_id = $1")
        .bind(Uuid::parse_str(id).expect("uuid"))
        .fetch_one(pool)
        .await
        .expect("the stored row")
}

fn holds(bytes: &[u8], needle: &str) -> bool {
    bytes.windows(needle.len()).any(|w| w == needle.as_bytes())
}

async fn index_rows(pool: &PgPool, id: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM subject_index WHERE instance_id = $1")
        .bind(Uuid::parse_str(id).expect("uuid"))
        .fetch_one(pool)
        .await
        .expect("subject index")
}

/// The stored row holds `salary` only as ciphertext, the index has its subject row, and the
/// value still reads back.
async fn assert_encrypted_and_indexed(pool: &PgPool, bridge: &PersistenceBridge, id: &str) {
    let bytes = stored(pool, id).await;
    assert!(
        !holds(&bytes, VALUE),
        "the stored row holds the sensitive value in clear"
    );
    assert!(!holds(&bytes, "sutra.var.salary"));
    assert!(holds(&bytes, "sutra.enc.salary"));
    assert_eq!(index_rows(pool, id).await, 1, "one subject index row");
    let loaded = load(bridge, id).await;
    assert!(loaded
        .variables
        .contains(&("salary".to_string(), FeelValue::from(VALUE))));
}

#[ignore = "docker"]
#[test]
fn a_value_that_becomes_sensitive_after_the_first_park_is_encrypted() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let pool = fresh_pool().await;
        let bridge = encrypting_bridge(&pool);
        let id = Uuid::new_v4().to_string();
        park(&bridge, &id, &plain_park("tenant-a")).await;

        let mut resumed = load(&bridge, &id).await;
        add_salary(&mut resumed);
        repark(&bridge, &id, &resumed)
            .await
            .expect("re-park commits");

        assert_encrypted_and_indexed(&pool, &bridge, &id).await;
    });
}

/// The deployment's tenant label, as assembly hands it to the bridge.
fn anchors() -> HashMap<String, String> {
    HashMap::from([(DEP.to_string(), "tenant-a".to_string())])
}

/// A row as an engine without a stored anchor left it: plaintext, neither anchor key.
async fn park_unanchored(pool: &PgPool) -> String {
    let id = Uuid::new_v4().to_string();
    park(
        &PersistenceBridge::new(pool.clone()),
        &id,
        &plain_park("tenant-a"),
    )
    .await;
    let bytes = stored(pool, &id).await;
    assert!(!holds(&bytes, "sutra.keyAnchor") && !holds(&bytes, "sutra.keyId"));
    id
}

#[ignore = "docker"]
#[test]
fn an_instance_parked_without_an_anchor_is_encrypted_at_its_next_park() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let pool = fresh_pool().await;
        let id = park_unanchored(&pool).await;

        let bridge = encrypting_bridge(&pool).with_deployment_key_anchors(anchors());
        let mut resumed = load(&bridge, &id).await;
        add_salary(&mut resumed);
        repark(&bridge, &id, &resumed)
            .await
            .expect("re-park commits");

        assert_encrypted_and_indexed(&pool, &bridge, &id).await;
    });
}

#[ignore = "docker"]
#[test]
fn with_no_anchor_to_recover_the_park_is_refused_and_the_row_is_unchanged() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let pool = fresh_pool().await;
        let id = park_unanchored(&pool).await;
        let before = stored(&pool, &id).await;

        let bridge = encrypting_bridge(&pool);
        let mut resumed = load(&bridge, &id).await;
        add_salary(&mut resumed);
        let refused = repark(&bridge, &id, &resumed)
            .await
            .expect_err("no anchor to encrypt under");

        assert_eq!(refused.code, "SUTRA.RUNTIME.SNAPSHOT.KEY_ANCHOR_MISSING");
        assert_eq!(stored(&pool, &id).await, before);
        assert_eq!(index_rows(&pool, &id).await, 0);
    });
}
