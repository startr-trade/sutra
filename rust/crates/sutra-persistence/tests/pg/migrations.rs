//! Migration-runner proofs against a real database: full shipped set applies, re-run
//! is a no-op, history is recorded under `sutra_schema_history` (same table name as
//! `tools/sutra-migrate`).

use std::path::{Path, PathBuf};

use sqlx::postgres::PgPoolOptions;
use sutra_persistence::migrate::{apply_migrations, collect_migrations, MigrationScript};

use crate::audit_isolation::in_container;
use crate::fixture::{
    apply_audit_migrations, create_app_role, dep_a, fresh_audit_pool_below, role_pool,
    shipped_migration_roots,
};

#[ignore = "docker"]
#[tokio::test]
async fn applies_java_migrations_once_and_is_idempotent() {
    // fresh_pool() already migrates; here we drive the runner explicitly on a virgin DB.
    let (pool, _) = crate::fixture::fresh_pool_named().await; // migrated once by the fixture
    drop(pool);

    // Build a second, un-migrated database by connecting to a new one.
    let (migrated_pool, db) = fresh_unmigrated().await;

    let roots = shipped_migration_roots();
    let refs: Vec<&Path> = roots.iter().map(PathBuf::as_path).collect();
    let scripts = collect_migrations(&refs).unwrap();
    assert_eq!(
        scripts.len(),
        47,
        "V101..V802 subsystems + V304 inbox instance + V305/V306 inbox owner + V404 terminal-retention marker + V406 finished-deployment lookups + V407 live instance index + V604 outbox poison flag + V606 outbox emitting node + \
         V605 external-task pull parking + V1001 deployment-archive + V1002 endpoint holder + V1003 retained channels (deploy family) + \
         V1101 subject-index + V1201 dead-letter + V1202 dead-letter payload capture + \
         V1301 data-key + V202 audit transport events + V203 audit journal ordinal + V204 audit media-pending index + V205 audit spool reference + V206 audit attempt + V208 audit deployment list + V209 audit marks + V210 audit mark indexes + V212 audit erasure marks + V213 audit engine + V214 audit engine indexes + V207 audit point members + V215 audit point view + V216 audit point indexes + V1501 engine identity + V1601 audit hand-over + V1602 the policy its shipper reads by"
    );

    let mut conn = migrated_pool.acquire().await.unwrap();
    let first_run = apply_migrations(&mut conn, &scripts).await.unwrap();
    assert_eq!(first_run, 47);
    let second_run = apply_migrations(&mut conn, &scripts).await.unwrap();
    assert_eq!(second_run, 0, "already-applied versions are skipped");
    drop(conn);

    let history: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM sutra_schema_history ORDER BY version")
            .fetch_all(&migrated_pool)
            .await
            .unwrap();
    assert_eq!(
        history,
        vec![
            101, 201, 202, 203, 204, 205, 206, 207, 208, 209, 210, 212, 213, 214, 215, 216, 301,
            304, 305, 306, 401, 402, 403, 404, 406, 407, 501, 601, 602, 603, 604, 605, 606, 701,
            702, 801, 802, 1001, 1002, 1003, 1101, 1201, 1202, 1301, 1501, 1601, 1602
        ]
    );

    // Every table family exists (the audit family included).
    for table in [
        "alias_index",
        "audit_deployment",
        "audit_erasure",
        "audit_event",
        "audit_hand_over",
        "audit_hand_over_state",
        "inbox_seen",
        "instance_state",
        "lease",
        "outbox_entry",
        "external_task",
        "channel_instance",
        "waiting_event",
        "dead_letter",
        "data_key",
    ] {
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(&migrated_pool)
            .await
            .unwrap();
        assert_eq!(count, 0, "{table} exists and is empty in {db}");
    }

    // V1202's replay capture: nullable columns on the existing dead_letter table (an ALTER, so a
    // deployment that already carries V1201 rows migrates without a rewrite or a default).
    let capture_columns: Vec<(String, String)> = sqlx::query_as(
        "SELECT column_name, is_nullable FROM information_schema.columns \
         WHERE table_name = 'dead_letter' AND column_name IN \
         ('payload', 'headers_json', 'content_type', 'tenant', 'module_key') \
         ORDER BY column_name",
    )
    .fetch_all(&migrated_pool)
    .await
    .unwrap();
    assert_eq!(
        capture_columns
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        vec![
            "content_type",
            "headers_json",
            "module_key",
            "payload",
            "tenant"
        ],
        "V1202 added the five replay-capture columns in {db}"
    );
    assert!(
        capture_columns
            .iter()
            .all(|(_, nullable)| nullable == "YES"),
        "every capture column is NULLABLE — pre-capture rows stay valid"
    );

    // V404's terminal-retention marker: an ADDED nullable column, so an existing deployment's
    // in-flight instances migrate without a table rewrite and read back as live (NULL = live).
    let terminal_at: Vec<(String, String)> = sqlx::query_as(
        "SELECT column_name, is_nullable FROM information_schema.columns \
         WHERE table_name = 'instance_state' AND column_name = 'terminal_at'",
    )
    .fetch_all(&migrated_pool)
    .await
    .unwrap();
    assert_eq!(
        terminal_at,
        vec![("terminal_at".to_owned(), "YES".to_owned())],
        "V404 added a nullable terminal_at to instance_state in {db}"
    );
    let terminal_index: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_indexes WHERE tablename = 'instance_state' \
         AND indexname = 'instance_state_terminal_at'",
    )
    .fetch_one(&migrated_pool)
    .await
    .unwrap();
    assert_eq!(
        terminal_index, 1,
        "the partial purge index ships with V404 — the sweep must not seq-scan a live table"
    );
}

/// The high-churn tables carry their own autovacuum storage parameters after the engine's full
/// migration set (V102/V303/V405/V607/V805): the outbox queue vacuums after a fixed 5,000 dead
/// tuples, unthrottled; the larger tables at 1% with a 5,000 floor, at the server's throttle.
#[ignore = "docker"]
#[tokio::test]
async fn the_high_churn_tables_carry_their_autovacuum_settings() {
    let pool = crate::fixture::fresh_pool().await;
    let options = |table: &'static str| {
        let pool = pool.clone();
        async move {
            let mut opts: Vec<String> = sqlx::query_scalar(
                "SELECT unnest(reloptions) FROM pg_class \
                 WHERE relname = $1 AND relkind = 'r'",
            )
            .bind(table)
            .fetch_all(&pool)
            .await
            .unwrap();
            opts.sort();
            opts
        }
    };
    assert_eq!(
        options("outbox_entry").await,
        vec![
            "autovacuum_analyze_scale_factor=0",
            "autovacuum_analyze_threshold=5000",
            "autovacuum_vacuum_cost_delay=0",
            "autovacuum_vacuum_scale_factor=0",
            "autovacuum_vacuum_threshold=5000",
        ]
    );
    for table in [
        "alias_index",
        "inbox_seen",
        "instance_state",
        "waiting_event",
    ] {
        assert_eq!(
            options(table).await,
            vec![
                "autovacuum_analyze_scale_factor=0.02",
                "autovacuum_analyze_threshold=5000",
                "autovacuum_vacuum_scale_factor=0.01",
                "autovacuum_vacuum_threshold=5000",
            ],
            "{table}"
        );
    }
}

fn no_transaction_script(version: i64) -> MigrationScript {
    MigrationScript {
        version,
        description: "rebuild_t_key".to_owned(),
        path: PathBuf::from(format!("V{version}__rebuild_t_key.sql")),
        sql: "-- sutra:no-transaction\n\
              -- Rebuilt concurrently, so writes to t are never blocked.\n\
              DROP INDEX CONCURRENTLY IF EXISTS t_key;\n\
              CREATE UNIQUE INDEX CONCURRENTLY t_key ON t (a) WHERE a IS NOT NULL;\n"
            .to_owned(),
    }
}

async fn index_is_valid(pool: &sqlx::PgPool, name: &str) -> Option<bool> {
    sqlx::query_scalar(
        "SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
         WHERE c.relname = $1",
    )
    .bind(name)
    .fetch_optional(pool)
    .await
    .unwrap()
}

/// A script marked `-- sutra:no-transaction` runs its statements in autocommit (a concurrent
/// index build is refused inside a transaction), and its DROP first clears an index a crashed
/// build left invalid.
#[ignore = "docker"]
#[tokio::test]
async fn a_no_transaction_script_rebuilds_an_invalid_index() {
    let (pool, _) = fresh_unmigrated().await;
    sqlx::raw_sql("CREATE TABLE t (a TEXT); CREATE UNIQUE INDEX t_key ON t (a);")
        .execute(&pool)
        .await
        .unwrap();
    // What a crash inside CREATE INDEX CONCURRENTLY leaves behind.
    sqlx::query(
        "UPDATE pg_index SET indisvalid = false \
         WHERE indexrelid = 't_key'::regclass",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(index_is_valid(&pool, "t_key").await, Some(false));

    let mut conn = pool.acquire().await.unwrap();
    let ran = apply_migrations(&mut conn, &[no_transaction_script(9001)])
        .await
        .unwrap();
    assert_eq!(ran, 1);
    drop(conn);
    assert_eq!(index_is_valid(&pool, "t_key").await, Some(true));
    let partial: String =
        sqlx::query_scalar("SELECT indexdef FROM pg_indexes WHERE indexname = 't_key'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(partial.contains("WHERE (a IS NOT NULL)"), "{partial}");
    let recorded: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM sutra_schema_history WHERE version = 9001")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(recorded, 1);
}

/// Two engines booting together on one database apply a no-transaction script once: the second
/// waits on the runner's advisory lock, re-reads the ledger and skips it.
#[ignore = "docker"]
#[tokio::test]
async fn two_runners_apply_it_once() {
    let (pool, _) = fresh_unmigrated().await;
    sqlx::raw_sql("CREATE TABLE t (a TEXT);")
        .execute(&pool)
        .await
        .unwrap();
    // The ledger table first: both runners creating it at once is not what this proves.
    let mut setup = pool.acquire().await.unwrap();
    apply_migrations(&mut setup, &[]).await.unwrap();
    drop(setup);

    let scripts = [no_transaction_script(9002)];
    let mut first = pool.acquire().await.unwrap();
    let mut second = pool.acquire().await.unwrap();
    let (a, b) = tokio::join!(
        apply_migrations(&mut first, &scripts),
        apply_migrations(&mut second, &scripts)
    );
    assert_eq!(a.unwrap() + b.unwrap(), 1, "exactly one runner applied it");
    drop((first, second));
    let recorded: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM sutra_schema_history WHERE version = 9002")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(recorded, 1);
    assert_eq!(index_is_valid(&pool, "t_key").await, Some(true));
}

/// Creates a database WITHOUT running the fixture's migrations.
async fn fresh_unmigrated() -> (sqlx::PgPool, String) {
    // Reuse the fixture's container by asking it for a migrated db first (starts the
    // container if needed), then create a sibling raw database by hand.
    let (bootstrap, migrated_db) = crate::fixture::fresh_pool_named().await;
    let raw_db = format!("{migrated_db}_raw");
    sqlx::query(&format!("CREATE DATABASE {raw_db}"))
        .execute(&bootstrap)
        .await
        .unwrap();
    bootstrap.close().await;
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect(&crate::fixture::db_url(&raw_db))
        .await
        .unwrap();
    (pool, raw_db)
}

/// Audit rows and list entries stored by an earlier release take the scripts: the rows have no
/// engine, the list is kept, and the index script can run again.
#[ignore = "docker"]
#[tokio::test]
async fn the_audit_scripts_upgrade_stored_rows() {
    // Below V208: the last release. Below V213: with the list and the erasure marks.
    for below in [207, 213] {
        let pool = fresh_audit_pool_below(below).await;
        for seq in 1..=3 {
            sqlx::query(
                "INSERT INTO audit_event (deployment_id, instance_id, seq, at, event_type) \
                 VALUES ($1, gen_random_uuid(), $2, now(), 'INSTANCE_STARTED')",
            )
            .bind(dep_a().as_str())
            .bind(seq)
            .execute(&pool)
            .await
            .unwrap();
        }
        apply_audit_migrations(&pool, i64::MAX).await;
        sqlx::query("DELETE FROM sutra_schema_history WHERE version = 214")
            .execute(&pool)
            .await
            .unwrap();
        apply_audit_migrations(&pool, i64::MAX).await;

        let rows: (i64, i64) = sqlx::query_as("SELECT COUNT(*), MAX(engine) FROM audit_event")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(rows, (3, 0), "from {below}");
        let list: Vec<(String, i64)> =
            sqlx::query_as("SELECT deployment_id::text, engine FROM audit_deployment")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(list, [(dep_a().as_str().to_owned(), 0)], "from {below}");
        for index in ["audit_event_engine_at", "audit_event_without_engine"] {
            assert_eq!(index_is_valid(&pool, index).await, Some(true), "{index}");
        }
        assert_eq!(index_is_valid(&pool, "audit_event_tenant_at").await, None);
    }
}

/// A dump made by the owning role holds every row, or the tool fails; none ends without rows.
#[ignore = "docker"]
#[tokio::test]
async fn a_dump_holds_every_row_or_fails() {
    let superuser = fresh_audit_pool_below(0).await;
    let db: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&superuser)
        .await
        .unwrap();
    // The role that runs the migrations owns the ledger too.
    sqlx::query("DROP TABLE sutra_schema_history")
        .execute(&superuser)
        .await
        .unwrap();
    let role = create_app_role(&superuser, &[]).await;
    sqlx::query(&format!("GRANT ALL ON SCHEMA public TO {role}"))
        .execute(&superuser)
        .await
        .unwrap();
    let owner = role_pool(&db, &role).await;
    apply_audit_migrations(&owner, i64::MAX).await;
    for engine in [1_i64, 2] {
        sqlx::query(
            "INSERT INTO audit_event (deployment_id, instance_id, seq, at, event_type, engine) \
             VALUES ($1, gen_random_uuid(), 1, now(), 'INSTANCE_STARTED', $2)",
        )
        .bind(dep_a().as_str())
        .bind(engine)
        .execute(&superuser)
        .await
        .unwrap();
    }
    let across = "-c sutra.audit_across=on";
    let dump = |options: &str, user: &str, extra: &[&str]| {
        let mut args = vec!["pg_dump", "-U", user, "-d", &db];
        args.extend_from_slice(extra);
        in_container(options, &args)
    };

    let (code, _, stderr) = dump("", &role, &[]);
    assert!(
        code == 1 && stderr.contains("row-level security"),
        "{stderr}"
    );
    let (code, _, stderr) = dump("", &role, &["--enable-row-security"]);
    assert!(
        code == 1 && stderr.contains("has not said which engine"),
        "{stderr}"
    );
    let (code, _, stderr) = dump(across, &role, &[]);
    assert!(
        code == 1 && stderr.contains("row-level security"),
        "{stderr}"
    );
    let (code, out, stderr) = dump(
        across,
        &role,
        &["--enable-row-security", "--data-only", "--inserts"],
    );
    assert_eq!(code, 0, "{stderr}");
    assert_eq!(
        out.matches("INSERT INTO public.audit_event ").count(),
        2,
        "{out}"
    );

    // Custom format and plain SQL, by the owning role and by a superuser, into an empty database.
    for (n, (options, user, extra)) in [
        (across, role.as_str(), &["--enable-row-security"][..]),
        ("", "postgres", &[][..]),
    ]
    .into_iter()
    .enumerate()
    {
        for format in ["custom", "plain"] {
            let file = format!("/tmp/{db}-{n}-{format}");
            let mut args: Vec<&str> = extra.to_vec();
            let format_arg = format!("--format={format}");
            args.extend([format_arg.as_str(), "-f", file.as_str()]);
            let (code, _, stderr) = dump(options, user, &args);
            assert_eq!(code, 0, "{stderr}");
            let target = format!("{db}_{n}_{format}");
            sqlx::query(&format!("CREATE DATABASE {target}"))
                .execute(&superuser)
                .await
                .unwrap();
            let restore: Vec<&str> = if format == "custom" {
                vec![
                    "pg_restore",
                    "-U",
                    "postgres",
                    "--exit-on-error",
                    "-d",
                    &target,
                    &file,
                ]
            } else {
                vec![
                    "psql",
                    "-U",
                    "postgres",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-d",
                    &target,
                    "-f",
                    &file,
                ]
            };
            let (code, _, stderr) = in_container("", &restore);
            assert_eq!(code, 0, "{stderr}");
            let (code, out, stderr) = in_container(
                "",
                &[
                    "psql",
                    "-U",
                    "postgres",
                    "-d",
                    &target,
                    "-At",
                    "-c",
                    "SELECT COUNT(*), bool_and(c.relforcerowsecurity) FROM audit_event, pg_class c \
                     WHERE c.relname = 'audit_event'",
                ],
            );
            assert_eq!((code, out.trim()), (0, "2|t"), "{stderr}");
        }
    }
}
