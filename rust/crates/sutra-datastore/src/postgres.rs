//! The sqlx/PostgreSQL store — [`PostgresDataStore`] / [`PostgresDataStoreTx`] on the
//! `(store_name, store_key)` predicate. Every statement is pinned to the contract's SQL surface
//! (lock-via-UPDATE, portable upsert, the CAS shapes); only the namespace
//! columns are gone — within the store's declared connection, the two-column predicate IS
//! the isolation.
//!
//! API shape: the public operations return boxed, provably-`Send` futures ([`SendFuture`])
//! built from named `async fn`s over owned state (store level) or a single `&mut` borrow
//! (transaction level). This deliberately avoids `async` blocks/closures capturing borrows
//! across sqlx's generic executors, which trip rustc's auto-trait generalization
//! (rust-lang/rust#96865 / #100013) at `tokio::spawn` sites.

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;

use serde_json::Value as Json;
use sqlx::error::ErrorKind;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions};
use sqlx::{ConnectOptions, Connection, Postgres, Row, Transaction};
use tokio::sync::Mutex;

use crate::config::StoreDefinition;
use crate::coverage::{
    self, check_deployment_id, CoverageCounts, CoverageFragmentRow, CoverageMetrics,
};
use crate::error::DataStoreError;
use crate::keyquery::{self, KeyAggregateResult, KeyQueryPage, KeyRangeQuery};
use crate::migration::{self, LedgerAction, MigrationScript, StoreMigrations};
use crate::projected::{ActualColumn, ProjectedStore, SqlDialect};

/// This module's dialect, for the shared projected-store SQL builder.
const DIALECT: SqlDialect = SqlDialect::Postgres;

/// A boxed, provably-`Send` future — see the module docs for why the public API boxes.
pub type SendFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

const WHERE_KEY: &str = " WHERE store_name = $1 AND store_key = $2";

/// Namespace half of the PG advisory-lock key guarding first-use migrations (the second half is
/// `hashtext(MIGRATION_LOCK_NAME)`), so concurrent engine replicas serialise the idempotent
/// migration run instead of racing it.
const MIGRATION_LOCK_SPACE: i32 = 0x5D5A; // "SDS" — sutra data store

/// The second half of the migration lock key. ONE key for every store, not one per store name:
/// several stores on one database commonly share a table and the same idempotent DDL, and
/// `CREATE TABLE IF NOT EXISTS` is not safe against itself in two sessions (the loser fails on
/// `pg_type_typname_nsp_index`). Advisory locks are per database, so stores on different
/// databases never wait for each other.
const MIGRATION_LOCK_NAME: &str = "sutra-data-store-migrations";

/// A `sql`-provider data store over the module's OWN connection (never the engine
/// datasource — each store owns its connection). Cheap to clone; all clones share one pool
/// and one run-once migration gate.
#[derive(Clone)]
pub struct PostgresDataStore {
    inner: Arc<StoreInner>,
}

struct StoreInner {
    name: String,
    pool: PgPool,
    /// The store's resolved connect options — kept so the migration run can open its own
    /// dedicated connection (see [`run_migration_scripts`]).
    options: PgConnectOptions,
    migrations: StoreMigrations,
    /// `true` once the module-resident migrations ran (the run-once-per-instance gate;
    /// the PG advisory lock serialises the run across replicas).
    migrated: Mutex<bool>,
    /// Pre-cutover compatibility: the `(tenant, module, version)` triple stamped into the
    /// LEGACY namespace columns on INSERT. The cutover shape drops those columns,
    /// but a module whose own migrations still create the 5-column pre-cutover table
    /// (`NOT NULL` namespace columns — e.g. the shipped examples) needs them supplied or
    /// every new-key INSERT fails. `None` = cutover table shape (the Rust-era default).
    legacy_namespace: Option<(String, String, String)>,
    /// The store's declared row structure, resolved at plan time. `Some` switches every
    /// operation onto the TYPED-COLUMN path — the author's own table, one column per declared
    /// field — and arms the first-use table verification. `None` is exactly today's opaque
    /// key→JSON behaviour, which is the compatibility guarantee.
    projected: Option<Arc<ProjectedStore>>,
    /// `true` once the key column's collation was found bytewise (checked before the first key
    /// query, then never again).
    key_order_verified: std::sync::atomic::AtomicBool,
}

impl PostgresDataStore {
    /// Close the store's connections: every clone of this handle shares the pool, which gives no
    /// connection afterwards. Waits for the connections that are out to come back.
    pub async fn close(&self) {
        self.inner.pool.close().await;
    }

    /// Build a store from its declaration: resolve the env-indirected connection
    /// (`sql.url[-ref]` + credentials — fails closed when no connection is declared) and
    /// hold the migrations its first use applies — [`StoreMigrations::Recorded`] package scripts
    /// (run once per database via the ledger) or plain idempotent strings. The pool is
    /// lazy — nothing connects until the store is first used (a registered
    /// definition costs nothing).
    pub fn from_definition(
        def: &StoreDefinition,
        migrations: impl Into<StoreMigrations>,
    ) -> Result<PostgresDataStore, DataStoreError> {
        Self::from_definition_with_namespace(def, migrations, None)
    }

    /// [`Self::from_definition`] with the pre-cutover namespace triple: INSERTs stamp the
    /// legacy `(tenant_id, module_id, module_version)` columns so modules whose migrations
    /// still create the 5-column table keep working until the cutover collapses
    /// them. Reads/updates are unaffected — `(store_name, store_key)` stays the predicate.
    pub fn from_definition_with_namespace(
        def: &StoreDefinition,
        migrations: impl Into<StoreMigrations>,
        legacy_namespace: Option<(String, String, String)>,
    ) -> Result<PostgresDataStore, DataStoreError> {
        Self::from_definition_projected(def, migrations, legacy_namespace, None)
    }

    /// [`Self::from_definition_with_namespace`] plus the store's resolved row PROJECTION.
    ///
    /// `Some` serves the store from the author's own typed-column table (design §4.5): every
    /// operation binds/reads one column per declared field instead of the `store_value` blob, and
    /// first use verifies the live table can satisfy the projection before anything is written.
    /// The projection is derived at PLAN time (it needs the module's compiled schemas, which this
    /// crate deliberately cannot reach), so a structure that cannot be projected has already
    /// failed the deploy by the time this is called.
    pub fn from_definition_projected(
        def: &StoreDefinition,
        migrations: impl Into<StoreMigrations>,
        legacy_namespace: Option<(String, String, String)>,
        projected: Option<ProjectedStore>,
    ) -> Result<PostgresDataStore, DataStoreError> {
        Ok(PostgresDataStore {
            inner: Arc::new(store_inner(
                def,
                migrations.into(),
                legacy_namespace,
                projected,
            )?),
        })
    }

    /// The store's declared name (from `datastores.yaml`).
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// Autocommit read; `None` when the key is absent.
    pub fn get(&self, key: &str) -> SendFuture<'static, Result<Option<Json>, DataStoreError>> {
        Box::pin(store_get(Arc::clone(&self.inner), key.to_string()))
    }

    /// Autocommit write (insert-or-replace).
    pub fn put(&self, key: &str, value: &Json) -> SendFuture<'static, Result<(), DataStoreError>> {
        Box::pin(store_put(
            Arc::clone(&self.inner),
            key.to_string(),
            value.clone(),
        ))
    }

    /// Autocommit delete; a no-op when the key is absent.
    pub fn delete(&self, key: &str) -> SendFuture<'static, Result<(), DataStoreError>> {
        Box::pin(store_delete(Arc::clone(&self.inner), key.to_string()))
    }

    /// The revision of the value at `key` — `0` when absent, bumped on every write.
    pub fn revision(&self, key: &str) -> SendFuture<'static, Result<i64, DataStoreError>> {
        Box::pin(store_revision(Arc::clone(&self.inner), key.to_string()))
    }

    /// The value at `key` and its revision (`0` when absent) in ONE round trip from one
    /// snapshot — the read a data task makes, which used to be two separate reads (value, then
    /// revision) that a concurrent write could fall between.
    pub fn get_with_revision(
        &self,
        key: &str,
    ) -> SendFuture<'static, Result<(Option<Json>, i64), DataStoreError>> {
        Box::pin(store_get_with_revision(
            Arc::clone(&self.inner),
            key.to_string(),
        ))
    }

    /// Autocommit conditional delete (`<q:store delete="true" expect="unchanged">`): `expected_rev
    /// <= 0` applies only while the key is absent (deleting nothing); otherwise the row is deleted
    /// only while its revision is `expected_rev`. `false` = conflict.
    pub fn delete_if_revision(
        &self,
        key: &str,
        expected_rev: i64,
    ) -> SendFuture<'static, Result<bool, DataStoreError>> {
        Box::pin(store_delete_if_revision(
            Arc::clone(&self.inner),
            key.to_string(),
            expected_rev,
        ))
    }

    /// Autocommit compare-and-set (`<q:store expect="unchanged">`); `false` = conflict.
    pub fn put_if_revision(
        &self,
        key: &str,
        value: &Json,
        expected_rev: i64,
    ) -> SendFuture<'static, Result<bool, DataStoreError>> {
        Box::pin(store_put_if_revision(
            Arc::clone(&self.inner),
            key.to_string(),
            value.clone(),
            expected_rev,
        ))
    }

    /// Key query (`<q:store query=…>`): the rows whose key lies in the query's range, in key
    /// order, plus its aggregates over every matching row. Plain autocommit `SELECT`s at the
    /// connection's READ COMMITTED: no locks, no transaction, never the read cache.
    pub fn query(
        &self,
        query: &KeyRangeQuery,
    ) -> SendFuture<'static, Result<KeyQueryPage, DataStoreError>> {
        Box::pin(store_query(Arc::clone(&self.inner), query.clone()))
    }

    /// Opens a caller-managed transaction — the atomicity boundary the engine threads
    /// across the data tasks enclosed in a `<bpmn:transaction>` scope. Dropping the handle
    /// without `commit` rolls back (drop-without-commit is a rollback).
    pub fn begin(&self) -> SendFuture<'static, Result<PostgresDataStoreTx, DataStoreError>> {
        Box::pin(store_begin(Arc::clone(&self.inner)))
    }
}

/// Resolve a store declaration into its live connection state — the env-indirected URL +
/// credentials, the config-driven pool sizing, and the scripts its first use applies. Shared by
/// the KV store above and the [`PostgresCoverageStore`] below, whose only difference is WHOSE
/// scripts those are: the package's for a business store, the engine's for coverage.
fn store_inner(
    def: &StoreDefinition,
    migrations: StoreMigrations,
    legacy_namespace: Option<(String, String, String)>,
    projected: Option<ProjectedStore>,
) -> Result<StoreInner, DataStoreError> {
    let url = def
        .resolved("sql.url")?
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            DataStoreError::new(format!(
                "sql data store '{}' declares no connection. A store must own its \
                 connection in datastores.yaml (sql.url + credentials, or *-ref \
                 secret-refs). The engine's datasource is reserved for engine-internal \
                 tables and is never a module's store — point the store at its own database.",
                def.name
            ))
        })?;
    let mut options = PgConnectOptions::from_str(&url).map_err(|e| {
        DataStoreError::with_source(
            format!(
                "sql data store '{}' has an invalid connection URL",
                def.name
            ),
            e,
        )
    })?;
    if let Some(user) = def.resolved("sql.username")? {
        options = options.username(&user);
    }
    if let Some(password) = def.resolved("sql.password")? {
        options = options.password(&password);
    }
    // Config-driven pool sizing (datastores.yaml `maxConnections` / `acquireTimeout`),
    // defaulting to the shared ceiling when unset — no hardcoded pool size.
    let pool_config = def.pool_config()?;
    //
    // No ping on every acquire: sqlx already pings a connection when it is returned (and closes
    // one that fails), so only a connection idle for a second or more — long enough for the
    // server or a proxy to have dropped it — is pinged before it is handed out. That saves a
    // round trip per read without handing out connections nobody has checked lately.
    let mut pool_options = PgPoolOptions::new()
        .max_connections(pool_config.max_connections)
        .test_before_acquire(false)
        .before_acquire(|conn, meta| {
            Box::pin(async move {
                if meta.idle_for < std::time::Duration::from_secs(1) {
                    return Ok(true);
                }
                Ok(sqlx::Connection::ping(conn).await.is_ok())
            })
        });
    if let Some(acquire_timeout) = pool_config.acquire_timeout {
        pool_options = pool_options.acquire_timeout(acquire_timeout);
    }
    let pool = pool_options.connect_lazy_with(options.clone());
    Ok(StoreInner {
        name: def.name.clone(),
        pool,
        options,
        migrations,
        migrated: Mutex::new(false),
        legacy_namespace,
        projected: projected.map(Arc::new),
        key_order_verified: std::sync::atomic::AtomicBool::new(false),
    })
}

// ---- coverage store (engine-owned schema, author-chosen connection) --------

/// The coverage store on a PostgreSQL connection the AUTHOR declared (`datastore-schema-
/// projection.md` §7). Same connection machinery as the KV store above — same
/// `datastores.yaml` declaration, same lazy pool, same run-once first-use migration gate — with
/// ONE difference: the scripts it applies are the ENGINE's ([`crate::coverage::shipped_ddl`]),
/// because the coverage schema is an in-built feature and the author writes no coverage SQL.
///
/// Statements come from [`crate::coverage`] (dialect-parameterised, the `projected` module's
/// precedent); this type is the PostgreSQL driver half.
#[derive(Clone)]
pub struct PostgresCoverageStore {
    inner: Arc<StoreInner>,
    /// The compliance cycle whose rows this handle addresses; `None` for the plain rows.
    cycle: Option<String>,
}

impl PostgresCoverageStore {
    /// Close the store's connections: every clone of this handle shares the pool, which gives no
    /// connection afterwards. Waits for the connections that are out to come back.
    pub async fn close(&self) {
        self.inner.pool.close().await;
    }

    /// Build the coverage store over the declared `coverage` store's own connection. Nothing
    /// connects here (the pool is lazy) and nothing migrates until first use.
    pub fn from_definition(def: &StoreDefinition) -> Result<PostgresCoverageStore, DataStoreError> {
        Ok(PostgresCoverageStore {
            inner: Arc::new(store_inner(
                def,
                crate::coverage::shipped_ddl(DIALECT).into(),
                None,
                None,
            )?),
            cycle: None,
        })
    }

    /// The same store, addressing `cycle`'s rows (or the plain rows for `None`).
    pub fn in_cycle(&self, cycle: Option<&str>) -> PostgresCoverageStore {
        PostgresCoverageStore {
            inner: Arc::clone(&self.inner),
            cycle: cycle.map(str::to_string),
        }
    }

    fn row_scope(&self) -> coverage::CoverageRowScope {
        match self.cycle {
            Some(_) => coverage::CoverageRowScope::InCycle,
            None => coverage::CoverageRowScope::NoCycle,
        }
    }

    /// A statement with its scope's keys bound: the deployment id, then the cycle label if any.
    fn scoped<'q>(
        &'q self,
        sql: &'q str,
        deployment_id: &'q str,
    ) -> sqlx::query::Query<'q, Postgres, sqlx::postgres::PgArguments> {
        let query = sqlx::query(sql).bind(deployment_id);
        match &self.cycle {
            Some(cycle) => query.bind(cycle.as_str()),
            None => query,
        }
    }

    /// The declared store name this coverage store was built from.
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// Open a transaction, applying the engine's coverage DDL on first use.
    async fn begin(&self) -> Result<Transaction<'static, Postgres>, DataStoreError> {
        ensure_migrated(&self.inner).await?;
        self.inner
            .pool
            .begin()
            .await
            .map_err(|e| cov_err(&self.inner.name, "connect", e))
    }

    /// A read transaction at REPEATABLE READ — the portable replacement for the single-statement
    /// snapshot the PG-only aggregate used to get for free (see [`crate::coverage`]).
    async fn begin_snapshot(&self) -> Result<Transaction<'static, Postgres>, DataStoreError> {
        let mut tx = self.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *tx)
            .await
            .map_err(|e| cov_err(&self.inner.name, "snapshot isolation", e))?;
        Ok(tx)
    }

    /// Idempotently seed every declared path as uncovered (the "total to cover"). Returns how many
    /// rows were newly inserted; an already-seeded or already-covered flag is left untouched.
    pub async fn seed_declared(
        &self,
        deployment_id: &str,
        path_urns: &[String],
    ) -> Result<u64, DataStoreError> {
        check_deployment_id(deployment_id)?;
        if path_urns.is_empty() {
            return Ok(0);
        }
        let sql = coverage::seed_sql(DIALECT, self.row_scope());
        let mut tx = self.begin().await?;
        let mut inserted = 0u64;
        for urn in path_urns {
            inserted += self
                .scoped(&sql, deployment_id)
                .bind(urn)
                .execute(&mut *tx)
                .await
                .map_err(|e| cov_err(&self.inner.name, "seed", e))?
                .rows_affected();
        }
        tx.commit()
            .await
            .map_err(|e| cov_err(&self.inner.name, "seed commit", e))?;
        Ok(inserted)
    }

    /// Flip a declared path to covered. `true` when THIS call newly covered it — the durable
    /// first-covers-wins signal, carried by the guarded flip's row count (and, for a path that was
    /// never seeded, by the insert's conflict branch). Never a read-then-write.
    pub async fn mark_path_covered(
        &self,
        deployment_id: &str,
        path_urn: &str,
    ) -> Result<bool, DataStoreError> {
        check_deployment_id(deployment_id)?;
        let mut tx = self.begin().await?;
        let flipped = self
            .scoped(
                &coverage::mark_update_sql(DIALECT, self.row_scope()),
                deployment_id,
            )
            .bind(path_urn)
            .execute(&mut *tx)
            .await
            .map_err(|e| cov_err(&self.inner.name, "mark", e))?
            .rows_affected();
        let newly = if flipped > 0 {
            true
        } else {
            self.scoped(
                &coverage::mark_insert_sql(DIALECT, self.row_scope()),
                deployment_id,
            )
            .bind(path_urn)
            .execute(&mut *tx)
            .await
            .map_err(|e| cov_err(&self.inner.name, "mark insert", e))?
            .rows_affected()
                > 0
        };
        tx.commit()
            .await
            .map_err(|e| cov_err(&self.inner.name, "mark commit", e))?;
        Ok(newly)
    }

    /// The subset of `path_urns` currently covered — one round trip per chunk, in place of a `get`
    /// per declared path. A path with no row reads as uncovered.
    pub async fn covered_among(
        &self,
        deployment_id: &str,
        path_urns: &[String],
    ) -> Result<BTreeSet<String>, DataStoreError> {
        check_deployment_id(deployment_id)?;
        if path_urns.is_empty() {
            return Ok(BTreeSet::new());
        }
        let mut tx = self.begin_snapshot().await?;
        let mut covered = BTreeSet::new();
        for chunk in path_urns.chunks(coverage::IN_CHUNK) {
            let sql = coverage::covered_among_sql(DIALECT, self.row_scope(), chunk.len());
            let mut query = self.scoped(&sql, deployment_id);
            for urn in chunk {
                query = query.bind(urn);
            }
            let rows = query
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| cov_err(&self.inner.name, "covered_among", e))?;
            covered.extend(rows.into_iter().map(|r| r.get::<String, _>(0)));
        }
        tx.commit()
            .await
            .map_err(|e| cov_err(&self.inner.name, "covered_among commit", e))?;
        Ok(covered)
    }

    /// Clear the covered flag on the named paths (rows stay seeded), returning how many were
    /// actually flipped `true → false` — the `coverage:reset` `cleared` count.
    pub async fn clear_paths(
        &self,
        deployment_id: &str,
        path_urns: &[String],
    ) -> Result<u64, DataStoreError> {
        check_deployment_id(deployment_id)?;
        if path_urns.is_empty() {
            return Ok(0);
        }
        let mut tx = self.begin().await?;
        let mut cleared = 0u64;
        for chunk in path_urns.chunks(coverage::IN_CHUNK) {
            let sql = coverage::clear_paths_sql(DIALECT, self.row_scope(), chunk.len());
            let mut query = self.scoped(&sql, deployment_id);
            for urn in chunk {
                query = query.bind(urn);
            }
            cleared += query
                .execute(&mut *tx)
                .await
                .map_err(|e| cov_err(&self.inner.name, "clear", e))?
                .rows_affected();
        }
        tx.commit()
            .await
            .map_err(|e| cov_err(&self.inner.name, "clear commit", e))?;
        Ok(cleared)
    }

    /// The counts alone, as one aggregate — for callers that never list the uncovered set.
    pub async fn count_metrics(
        &self,
        deployment_id: &str,
    ) -> Result<CoverageCounts, DataStoreError> {
        check_deployment_id(deployment_id)?;
        let mut tx = self.begin().await?;
        let row = self
            .scoped(
                &coverage::counts_sql(DIALECT, self.row_scope()),
                deployment_id,
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| cov_err(&self.inner.name, "count", e))?;
        tx.commit()
            .await
            .map_err(|e| cov_err(&self.inner.name, "count commit", e))?;
        Ok(CoverageCounts {
            total: row.get::<i64, _>(0) as u64,
            covered: row.get::<i64, _>(1) as u64,
        })
    }

    /// Counts + the uncovered set. Both statements run in ONE REPEATABLE READ transaction, so the
    /// list can never disagree with the counts.
    pub async fn read_metrics(
        &self,
        deployment_id: &str,
    ) -> Result<CoverageMetrics, DataStoreError> {
        check_deployment_id(deployment_id)?;
        let mut tx = self.begin_snapshot().await?;
        let counts = self
            .scoped(
                &coverage::counts_sql(DIALECT, self.row_scope()),
                deployment_id,
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| cov_err(&self.inner.name, "count", e))?;
        let uncovered = self
            .scoped(
                &coverage::uncovered_sql(DIALECT, self.row_scope()),
                deployment_id,
            )
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| cov_err(&self.inner.name, "uncovered", e))?;
        tx.commit()
            .await
            .map_err(|e| cov_err(&self.inner.name, "read commit", e))?;
        Ok(CoverageMetrics {
            total: counts.get::<i64, _>(0) as u64,
            covered: counts.get::<i64, _>(1) as u64,
            uncovered: uncovered
                .into_iter()
                .map(|r| r.get::<String, _>(0))
                .collect(),
        })
    }

    /// Append a reconstruction fragment.
    pub async fn write_fragment(
        &self,
        deployment_id: &str,
        row: &CoverageFragmentRow,
    ) -> Result<(), DataStoreError> {
        check_deployment_id(deployment_id)?;
        let mut tx = self.begin().await?;
        self.scoped(
            &coverage::write_fragment_sql(DIALECT, self.row_scope()),
            deployment_id,
        )
        .bind(&row.route_urn)
        .bind(&row.segment_process)
        .bind(&row.instance_id)
        .bind(&row.business_key)
        .bind(&row.trace_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| cov_err(&self.inner.name, "fragment insert", e))?;
        tx.commit()
            .await
            .map_err(|e| cov_err(&self.inner.name, "fragment commit", e))?;
        Ok(())
    }

    /// All reconstruction fragments for the deployment, in insertion order.
    pub async fn read_fragments(
        &self,
        deployment_id: &str,
    ) -> Result<Vec<CoverageFragmentRow>, DataStoreError> {
        check_deployment_id(deployment_id)?;
        let mut tx = self.begin().await?;
        let rows = self
            .scoped(
                &coverage::read_fragments_sql(DIALECT, self.row_scope()),
                deployment_id,
            )
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| cov_err(&self.inner.name, "fragment read", e))?;
        tx.commit()
            .await
            .map_err(|e| cov_err(&self.inner.name, "fragment read commit", e))?;
        Ok(rows
            .into_iter()
            .map(|r| CoverageFragmentRow {
                route_urn: r.get("route_urn"),
                segment_process: r.get("segment_process"),
                instance_id: r.get("instance_id"),
                business_key: r.get("business_key"),
                trace_id: r.get("trace_id"),
            })
            .collect())
    }

    /// Re-seed every declared path to uncovered and drop the deployment's fragments — atomic, one
    /// transaction.
    pub async fn reset(&self, deployment_id: &str) -> Result<(), DataStoreError> {
        check_deployment_id(deployment_id)?;
        let mut tx = self.begin().await?;
        self.scoped(
            &coverage::reset_metrics_sql(DIALECT, self.row_scope()),
            deployment_id,
        )
        .execute(&mut *tx)
        .await
        .map_err(|e| cov_err(&self.inner.name, "reset", e))?;
        self.scoped(
            &coverage::delete_fragments_sql(DIALECT, self.row_scope()),
            deployment_id,
        )
        .execute(&mut *tx)
        .await
        .map_err(|e| cov_err(&self.inner.name, "fragment reset", e))?;
        tx.commit()
            .await
            .map_err(|e| cov_err(&self.inner.name, "reset commit", e))?;
        Ok(())
    }

    /// Run a cycle-registry write; the affected-row count, with a duplicate key counting as zero.
    pub(crate) async fn cycle_write(
        &self,
        sql: &str,
        binds: &[&str],
        op: &'static str,
    ) -> Result<u64, DataStoreError> {
        let mut tx = self.begin().await?;
        let mut query = sqlx::query(sql);
        for bind in binds {
            query = query.bind(*bind);
        }
        let affected = query
            .execute(&mut *tx)
            .await
            .map_err(|e| cov_err(&self.inner.name, op, e))?
            .rows_affected();
        tx.commit()
            .await
            .map_err(|e| cov_err(&self.inner.name, op, e))?;
        Ok(affected)
    }

    /// Run a cycle-registry read; the labels of its single text column.
    pub(crate) async fn cycle_labels(
        &self,
        sql: &str,
        binds: &[&str],
        op: &'static str,
    ) -> Result<Vec<String>, DataStoreError> {
        let mut tx = self.begin().await?;
        let mut query = sqlx::query(sql);
        for bind in binds {
            query = query.bind(*bind);
        }
        let rows = query
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| cov_err(&self.inner.name, op, e))?;
        tx.commit()
            .await
            .map_err(|e| cov_err(&self.inner.name, op, e))?;
        Ok(rows.into_iter().map(|r| r.get::<String, _>(0)).collect())
    }
}

/// A coverage-store failure, named by store and operation (the store name is the author's, so the
/// message points at the declaration that chose the database).
fn cov_err(store: &str, op: &str, e: sqlx::Error) -> DataStoreError {
    DataStoreError::with_source(format!("coverage store '{store}': {op} failed"), e)
}

// ---- store-level bodies (owned state — `'static`, freely spawnable) --------

async fn store_begin(inner: Arc<StoreInner>) -> Result<PostgresDataStoreTx, DataStoreError> {
    ensure_migrated(&inner).await?;
    let tx = inner.pool.begin().await.map_err(|e| {
        DataStoreError::with_source(
            format!("failed to open connection for store '{}'", inner.name),
            e,
        )
    })?;
    Ok(PostgresDataStoreTx {
        tx: Some(tx),
        store: inner.name.clone(),
        legacy_namespace: inner.legacy_namespace.clone(),
        projected: inner.projected.clone(),
    })
}

async fn store_get(inner: Arc<StoreInner>, key: String) -> Result<Option<Json>, DataStoreError> {
    let mut tx = store_begin(inner).await?;
    let value = tx_select(&mut tx, &key).await?;
    tx.commit().await?;
    Ok(value)
}

async fn store_put(inner: Arc<StoreInner>, key: String, value: Json) -> Result<(), DataStoreError> {
    let mut tx = store_begin(inner).await?;
    tx_put(&mut tx, &key, &value).await?;
    tx.commit().await
}

async fn store_delete(inner: Arc<StoreInner>, key: String) -> Result<(), DataStoreError> {
    let mut tx = store_begin(inner).await?;
    tx_delete(&mut tx, &key).await?;
    tx.commit().await
}

async fn store_get_with_revision(
    inner: Arc<StoreInner>,
    key: String,
) -> Result<(Option<Json>, i64), DataStoreError> {
    let mut tx = store_begin(inner).await?;
    let result = if tx.projected.is_some() {
        // A projected store reads its typed columns; take value and revision in the same
        // transaction (two statements — the projection owns the column list).
        let value = tx_select(&mut tx, &key).await?;
        let rev = tx_revision(&mut tx, &key).await?;
        (value, rev)
    } else {
        let store = tx.store.clone();
        let sql = format!("SELECT store_value, rev FROM data_store{WHERE_KEY}");
        let row = sqlx::query(&sql)
            .bind(&store)
            .bind(&key)
            .fetch_optional(&mut **tx.conn()?)
            .await
            .map_err(|e| op_err(&store, &key, "get", e))?;
        match row {
            None => (None, 0),
            Some(r) => {
                let text: String = r.get(0);
                let rev: i64 = r.get(1);
                let value = serde_json::from_str(&text).map_err(|e| {
                    DataStoreError::with_source(
                        format!("stored value at '{store}'[{key}] is not valid JSON"),
                        e,
                    )
                })?;
                (Some(value), rev)
            }
        }
    };
    tx.commit().await?;
    Ok(result)
}

async fn store_delete_if_revision(
    inner: Arc<StoreInner>,
    key: String,
    expected_rev: i64,
) -> Result<bool, DataStoreError> {
    let mut tx = store_begin(inner).await?;
    let applied = tx_delete_if_revision(&mut tx, &key, expected_rev).await?;
    tx.commit().await?;
    Ok(applied)
}

async fn store_revision(inner: Arc<StoreInner>, key: String) -> Result<i64, DataStoreError> {
    let mut tx = store_begin(inner).await?;
    let rev = tx_revision(&mut tx, &key).await?;
    tx.commit().await?;
    Ok(rev)
}

async fn store_put_if_revision(
    inner: Arc<StoreInner>,
    key: String,
    value: Json,
    expected_rev: i64,
) -> Result<bool, DataStoreError> {
    let mut tx = store_begin(inner).await?;
    let applied = tx_put_if_revision(&mut tx, &key, &value, expected_rev).await?;
    tx.commit().await?;
    Ok(applied)
}

async fn store_query(
    inner: Arc<StoreInner>,
    query: KeyRangeQuery,
) -> Result<KeyQueryPage, DataStoreError> {
    let store = inner.name.clone();
    // A projected store is queried over its own table (no `store_name` column), its rows read
    // back as typed records; `None` is the key/value `data_store` path.
    let typed = inner.projected.clone();
    match &typed {
        Some(projected) => keyquery::validate_typed(projected, &query)?,
        None => keyquery::validate(&store, &query)?,
    }
    ensure_migrated(&inner).await?;
    let q_err =
        |e: sqlx::Error| DataStoreError::with_source(format!("key query on '{store}' failed"), e);
    let mut conn = inner.pool.acquire().await.map_err(q_err)?;
    if !inner
        .key_order_verified
        .load(std::sync::atomic::Ordering::Acquire)
    {
        let (order_probe, index_probe) = match &typed {
            Some(p) => (
                keyquery::typed_key_order_probe_sql(DIALECT, p.table()),
                keyquery::typed_key_index_probe_sql(DIALECT, p.table()),
            ),
            None => (
                keyquery::key_order_probe_sql(DIALECT).to_string(),
                keyquery::key_index_probe_sql(DIALECT).to_string(),
            ),
        };
        let collation: Option<String> = sqlx::query_scalar(&order_probe)
            .fetch_optional(&mut *conn)
            .await
            .map_err(q_err)?
            .flatten();
        if !keyquery::is_bytewise_collation(DIALECT, collation.as_deref()) {
            return Err(match &typed {
                Some(p) => keyquery::typed_key_order_error(p, DIALECT, collation.as_deref()),
                None => keyquery::key_order_error(&store, DIALECT, collation.as_deref()),
            });
        }
        let indexes: i64 = sqlx::query_scalar(&index_probe)
            .fetch_one(&mut *conn)
            .await
            .map_err(q_err)?;
        if indexes == 0 {
            return Err(match &typed {
                Some(p) => keyquery::typed_key_index_error(p),
                None => keyquery::key_index_error(&store),
            });
        }
        inner
            .key_order_verified
            .store(true, std::sync::atomic::Ordering::Release);
    }
    let (rows, truncated, next) = match query.row_limit {
        None => (Vec::new(), false, None),
        Some(limit) => {
            let (sql, binds) = match &typed {
                Some(p) => (
                    keyquery::typed_rows_sql(DIALECT, p, &query, limit),
                    keyquery::typed_binds(&query, true),
                ),
                None => (
                    keyquery::rows_sql(DIALECT, &query, limit),
                    keyquery::binds(&store, &query, true),
                ),
            };
            let mut statement = sqlx::query(&sql);
            for value in binds {
                statement = statement.bind(value);
            }
            let fetched = statement.fetch_all(&mut *conn).await.map_err(q_err)?;
            let mut rows = Vec::with_capacity(fetched.len());
            for r in fetched {
                let key: String = r.try_get(0).map_err(q_err)?;
                let value = match &typed {
                    Some(p) => {
                        let mut cells = Vec::with_capacity(p.projection().fields.len());
                        for i in 0..p.projection().fields.len() {
                            cells.push(r.try_get::<Option<String>, _>(i + 1).map_err(q_err)?);
                        }
                        p.row_to_json(&cells)
                    }
                    None => {
                        let text: String = r.try_get(1).map_err(q_err)?;
                        serde_json::from_str(&text).map_err(|e| {
                            DataStoreError::with_source(
                                format!("stored value at '{store}'[{key}] is not valid JSON"),
                                e,
                            )
                        })?
                    }
                };
                rows.push((key, value));
            }
            keyquery::finish_page(rows, limit)
        }
    };
    let mut aggregates = Vec::with_capacity(query.aggregates.len());
    for agg in &query.aggregates {
        let (sql, binds) = match &typed {
            Some(p) => (
                keyquery::typed_aggregate_sql(DIALECT, p, &query, agg)?,
                keyquery::typed_binds(&query, false),
            ),
            None => (
                keyquery::aggregate_sql(DIALECT, &query, agg),
                keyquery::binds(&store, &query, false),
            ),
        };
        let mut statement = sqlx::query(&sql);
        for value in binds {
            statement = statement.bind(value);
        }
        let fetched = statement.fetch_all(&mut *conn).await.map_err(q_err)?;
        if agg.group_by.is_some() {
            let mut groups = std::collections::BTreeMap::new();
            for r in fetched {
                let mut group: String = r.try_get(0).map_err(q_err)?;
                if let Some(p) = &typed {
                    group = keyquery::typed_group_key(p, agg, group);
                }
                let cell = keyquery::cell(
                    agg,
                    r.try_get(1).map_err(q_err)?,
                    r.try_get(2).map_err(q_err)?,
                    r.try_get(3).map_err(q_err)?,
                );
                groups.insert(group, cell);
            }
            aggregates.push(KeyAggregateResult::Grouped(groups));
        } else {
            let cell = match fetched.first() {
                Some(r) => keyquery::cell(
                    agg,
                    r.try_get(0).map_err(q_err)?,
                    r.try_get(1).map_err(q_err)?,
                    r.try_get(2).map_err(q_err)?,
                ),
                None => keyquery::cell(agg, 0, None, 0),
            };
            aggregates.push(KeyAggregateResult::Total(cell));
        }
    }
    Ok(KeyQueryPage {
        rows,
        aggregates,
        truncated,
        next,
    })
}

/// Apply the store's migrations once per store instance (and, via the PG advisory lock, once at
/// a time across concurrent replicas). Package scripts are RECORDED: the per-database
/// `sutra_store_migrations` ledger makes each one run once per database, and an applied script
/// that has since been edited refuses the store (see [`crate::migration`]). The engine-owned
/// coverage DDL stays on the idempotent, ledger-less path. Fail-closed: the flag stays `false`
/// on error, so a later use retries.
///
/// The scripts run through `sqlx::raw_sql` (simple-query protocol — multi-statement DDL,
/// dollar-quoted function bodies). Under rustc 1.96 a `raw_sql` future is not provably
/// `Send` in any formulation (the `Executor` HRTB generalization bug the module docs cite),
/// so the run happens on a dedicated connection inside `spawn_blocking` + a current-thread
/// runtime, where `Send` is not required. Migrations are a one-shot boot cost — blocking a
/// worker thread briefly is fine.
/// (Since the projection work this is also the FIRST-USE gate for a projected store's table
/// verification — the two run under the same once-per-instance flag, so a projected store costs
/// one extra catalog round-trip on first use and none thereafter.)
async fn ensure_migrated(inner: &StoreInner) -> Result<(), DataStoreError> {
    let mut migrated = inner.migrated.lock().await;
    if *migrated {
        return Ok(());
    }
    if !inner.migrations.is_empty() {
        let options = inner.options.clone();
        let name = inner.name.clone();
        let scripts = inner.migrations.clone();
        tokio::task::spawn_blocking(move || run_migrations(options, &name, &scripts))
            .await
            .map_err(|e| DataStoreError::with_source("migration task failed", e))??;
    }
    if let Some(projected) = &inner.projected {
        verify_projection(&inner.pool, projected).await?;
    }
    *migrated = true;
    Ok(())
}

/// First-use verification (design §4.5, RULED fail-closed): read the live table's columns from
/// `information_schema` and refuse to serve the store if the projection is not satisfiable.
///
/// Lint proves the package-time case from the package's own migrations; this is the defence
/// against a DEPLOYED table that drifted from them — a hand-applied `ALTER`. It runs on the same
/// once-per-instance path as the migrations above (which the advisory lock already serialises
/// across replicas), never per operation.
async fn verify_projection(
    pool: &PgPool,
    projected: &ProjectedStore,
) -> Result<(), DataStoreError> {
    let sql = projected.columns_probe_sql(DIALECT);
    let rows = sqlx::query(&sql)
        .bind(projected.table())
        .fetch_all(pool)
        .await
        .map_err(|e| {
            DataStoreError::with_source(
                format!(
                    "data store '{}' could not read the columns of table '{}' to verify its \
                     declared structure",
                    projected.store(),
                    projected.table()
                ),
                e,
            )
        })?;
    let actual: Vec<ActualColumn> = rows
        .iter()
        .map(|row| ActualColumn {
            name: row.get::<String, _>(0),
            nullable: row.get::<String, _>(1).eq_ignore_ascii_case("YES"),
            has_default: row.get::<String, _>(2) == "Y",
        })
        .collect();
    projected.verify(&actual)
}

/// Blocking-thread body of the migration run: dedicated connection, advisory lock, the scripts
/// (recorded or idempotent), unlock, close.
fn run_migrations(
    options: PgConnectOptions,
    name: &str,
    migrations: &StoreMigrations,
) -> Result<(), DataStoreError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| DataStoreError::with_source("failed to build migration runtime", e))?;
    runtime.block_on(async move {
        let mut conn: PgConnection = options
            .connect()
            .await
            .map_err(|e| migration_err(name, e))?;
        sqlx::query("SELECT pg_advisory_lock($1, hashtext($2))")
            .bind(MIGRATION_LOCK_SPACE)
            .bind(MIGRATION_LOCK_NAME)
            .execute(&mut conn)
            .await
            .map_err(|e| migration_err(name, e))?;
        let result = match migrations {
            StoreMigrations::Idempotent(scripts) => run_idempotent(&mut conn, name, scripts).await,
            StoreMigrations::Recorded(scripts) => run_recorded(&mut conn, name, scripts).await,
        };
        // Release the advisory lock even when a script failed (session-scoped, but be
        // explicit before the close below).
        let _ = sqlx::query("SELECT pg_advisory_unlock($1, hashtext($2))")
            .bind(MIGRATION_LOCK_SPACE)
            .bind(MIGRATION_LOCK_NAME)
            .execute(&mut conn)
            .await;
        let _ = conn.close().await;
        result
    })
}

/// The ledger-less path: every script, every first use (engine-owned idempotent DDL).
async fn run_idempotent(
    conn: &mut PgConnection,
    name: &str,
    scripts: &[String],
) -> Result<(), DataStoreError> {
    for script in scripts {
        sqlx::raw_sql(script)
            .execute(&mut *conn)
            .await
            .map_err(|e| migration_err(name, e))?;
    }
    Ok(())
}

/// The ledger path (caller holds the migration lock). Each unrecorded script runs in ONE
/// transaction with its ledger row — PostgreSQL DDL is transactional, so a failed script leaves
/// neither its changes nor a record behind. A database migrated before the ledger existed has no
/// rows for the store, so its idempotent scripts simply run once more and are recorded.
async fn run_recorded(
    conn: &mut PgConnection,
    name: &str,
    scripts: &[MigrationScript],
) -> Result<(), DataStoreError> {
    sqlx::raw_sql(migration::ledger_ddl(DIALECT))
        .execute(&mut *conn)
        .await
        .map_err(|e| migration_err(name, e))?;
    let recorded: std::collections::BTreeMap<String, String> =
        sqlx::query("SELECT version, checksum FROM sutra_store_migrations WHERE store_name = $1")
            .bind(name)
            .fetch_all(&mut *conn)
            .await
            .map_err(|e| migration_err(name, e))?
            .iter()
            .map(|row| (row.get::<String, _>(0), row.get::<String, _>(1)))
            .collect();
    for script in scripts {
        if migration::ledger_action(name, script, &recorded)? == LedgerAction::Skip {
            continue;
        }
        let script_err = |e| script_err(name, script, e);
        let mut tx = conn.begin().await.map_err(script_err)?;
        sqlx::raw_sql(&script.sql)
            .execute(&mut *tx)
            .await
            .map_err(script_err)?;
        sqlx::query(
            "INSERT INTO sutra_store_migrations (store_name, version, script, checksum) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(name)
        .bind(&script.version)
        .bind(&script.file)
        .bind(&script.checksum)
        .execute(&mut *tx)
        .await
        .map_err(script_err)?;
        tx.commit().await.map_err(script_err)?;
    }
    Ok(())
}

fn script_err(store: &str, script: &MigrationScript, e: sqlx::Error) -> DataStoreError {
    DataStoreError::with_source(
        format!(
            "migration '{}' (version {}) failed for data store '{store}'",
            script.file, script.version
        ),
        e,
    )
}

fn migration_err(store: &str, e: sqlx::Error) -> DataStoreError {
    DataStoreError::with_source(format!("migration failed for data store '{store}'"), e)
}

/// A caller-managed transaction over one store — [`PostgresDataStoreTx`]: one connection
/// for its whole life, READ COMMITTED (the PostgreSQL default), commit/rollback as the
/// atomicity boundary, drop-without-commit = rollback.
pub struct PostgresDataStoreTx {
    tx: Option<Transaction<'static, Postgres>>,
    store: String,
    legacy_namespace: Option<(String, String, String)>,
    /// `Some` for a store that declares a `structure`: the same operations run against the
    /// author's typed-column table instead of the generic blob table.
    projected: Option<Arc<ProjectedStore>>,
}

impl PostgresDataStoreTx {
    /// Read within the transaction; `None` when the key is absent.
    pub fn get<'a>(
        &'a mut self,
        key: &str,
    ) -> SendFuture<'a, Result<Option<Json>, DataStoreError>> {
        let key = key.to_string();
        Box::pin(tx_select_owned(self, key))
    }

    /// Pessimistic-locking read: takes the row lock with a rev-bumping `UPDATE` (the
    /// portable `SELECT … FOR UPDATE` substitute — a guaranteed non-no-op write, so the
    /// row-exclusive lock is held to commit). On an absent key it touches no row (no lock);
    /// the subsequent read returns `None` and [`Self::put`] will INSERT.
    pub fn get_for_update<'a>(
        &'a mut self,
        key: &str,
    ) -> SendFuture<'a, Result<Option<Json>, DataStoreError>> {
        let key = key.to_string();
        Box::pin(tx_get_for_update_owned(self, key))
    }

    /// Write (insert-or-replace) within the transaction — the portable upsert: `UPDATE`,
    /// and only if it touches no row `INSERT` (falling back to `UPDATE` on a lost insert
    /// race, detected by the ANSI integrity-violation SQLSTATE class 23).
    pub fn put<'a>(
        &'a mut self,
        key: &str,
        value: &Json,
    ) -> SendFuture<'a, Result<(), DataStoreError>> {
        let key = key.to_string();
        let value = value.clone();
        Box::pin(tx_put_owned(self, key, value))
    }

    /// Delete within the transaction; a no-op when the key is absent.
    pub fn delete<'a>(&'a mut self, key: &str) -> SendFuture<'a, Result<(), DataStoreError>> {
        let key = key.to_string();
        Box::pin(tx_delete_owned(self, key))
    }

    /// The revision at `key` within this transaction — `0` when absent.
    pub fn revision<'a>(&'a mut self, key: &str) -> SendFuture<'a, Result<i64, DataStoreError>> {
        let key = key.to_string();
        Box::pin(tx_revision_owned(self, key))
    }

    /// Conditional delete within the transaction — the contract of the store-level
    /// `delete_if_revision`.
    pub fn delete_if_revision<'a>(
        &'a mut self,
        key: &str,
        expected_rev: i64,
    ) -> SendFuture<'a, Result<bool, DataStoreError>> {
        Box::pin(tx_delete_if_revision_owned(
            self,
            key.to_string(),
            expected_rev,
        ))
    }

    /// Compare-and-set (`<q:store expect="unchanged">`): `expected_rev <= 0` expects
    /// ABSENT — insert-only, a unique/PK violation means a concurrent writer created the
    /// key first (conflict, `false`); otherwise the conditional `UPDATE … AND rev = $n`
    /// touches 0 rows when a concurrent commit bumped `rev` (or the row is gone) — the
    /// detected conflict.
    pub fn put_if_revision<'a>(
        &'a mut self,
        key: &str,
        value: &Json,
        expected_rev: i64,
    ) -> SendFuture<'a, Result<bool, DataStoreError>> {
        let key = key.to_string();
        let value = value.clone();
        Box::pin(tx_put_if_revision_owned(self, key, value, expected_rev))
    }

    /// Marks a point to go back to inside this transaction. `level` is 1 or more, and a level
    /// is set again only after it was left.
    pub fn savepoint<'a>(&'a mut self, level: u32) -> SendFuture<'a, Result<(), DataStoreError>> {
        Box::pin(tx_savepoint_owned(self, level))
    }

    /// Undoes everything since savepoint `level` and forgets it. The transaction stays usable.
    pub fn rollback_to_savepoint<'a>(
        &'a mut self,
        level: u32,
    ) -> SendFuture<'a, Result<(), DataStoreError>> {
        Box::pin(tx_rollback_to_savepoint_owned(self, level))
    }

    /// Forgets savepoint `level` and keeps what followed it.
    pub fn release_savepoint<'a>(
        &'a mut self,
        level: u32,
    ) -> SendFuture<'a, Result<(), DataStoreError>> {
        Box::pin(tx_release_savepoint_owned(self, level))
    }

    /// Commits and releases the transaction.
    pub async fn commit(mut self) -> Result<(), DataStoreError> {
        let store = self.store.clone();
        let tx = self.tx.take().ok_or_else(|| released(&store))?;
        tx.commit()
            .await
            .map_err(|e| DataStoreError::with_source(format!("commit failed for '{store}'"), e))
    }

    /// Rolls back and releases the transaction. (Dropping the handle without either call
    /// also rolls back — drop is a rollback.)
    pub async fn rollback(mut self) -> Result<(), DataStoreError> {
        let store = self.store.clone();
        let tx = self.tx.take().ok_or_else(|| released(&store))?;
        tx.rollback()
            .await
            .map_err(|e| DataStoreError::with_source(format!("rollback failed for '{store}'"), e))
    }

    fn conn(&mut self) -> Result<&mut Transaction<'static, Postgres>, DataStoreError> {
        let store = &self.store;
        self.tx.as_mut().ok_or_else(|| {
            DataStoreError::new(format!("transaction on '{store}' already released"))
        })
    }
}

// ---- transaction-level bodies (single `&mut` borrow + owned params) --------

async fn tx_select_owned(
    tx: &mut PostgresDataStoreTx,
    key: String,
) -> Result<Option<Json>, DataStoreError> {
    tx_select(tx, &key).await
}

async fn tx_get_for_update_owned(
    tx: &mut PostgresDataStoreTx,
    key: String,
) -> Result<Option<Json>, DataStoreError> {
    let store = tx.store.clone();
    match tx.projected.clone() {
        Some(projected) => {
            let sql = projected.lock_sql(DIALECT);
            sqlx::query(&sql)
                .bind(&key)
                .execute(&mut **tx.conn()?)
                .await
                .map_err(|e| op_err(&store, &key, "lock-for-update", e))?;
        }
        None => {
            let sql = format!("UPDATE data_store SET rev = rev + 1{WHERE_KEY}");
            sqlx::query(&sql)
                .bind(&store)
                .bind(&key)
                .execute(&mut **tx.conn()?)
                .await
                .map_err(|e| op_err(&store, &key, "lock-for-update", e))?;
        }
    }
    tx_select(tx, &key).await
}

async fn tx_put_owned(
    tx: &mut PostgresDataStoreTx,
    key: String,
    value: Json,
) -> Result<(), DataStoreError> {
    tx_put(tx, &key, &value).await
}

async fn tx_savepoint_owned(
    tx: &mut PostgresDataStoreTx,
    level: u32,
) -> Result<(), DataStoreError> {
    scope_savepoint_stmt(tx, format!("SAVEPOINT sutra_scope_{level}"), level).await
}

async fn tx_rollback_to_savepoint_owned(
    tx: &mut PostgresDataStoreTx,
    level: u32,
) -> Result<(), DataStoreError> {
    // Going back to a savepoint leaves it set, so it is released after.
    let undo = format!("ROLLBACK TO SAVEPOINT sutra_scope_{level}");
    scope_savepoint_stmt(tx, undo, level).await?;
    tx_release_savepoint_owned(tx, level).await
}

async fn tx_release_savepoint_owned(
    tx: &mut PostgresDataStoreTx,
    level: u32,
) -> Result<(), DataStoreError> {
    scope_savepoint_stmt(tx, format!("RELEASE SAVEPOINT sutra_scope_{level}"), level).await
}

/// Runs one statement that sets, undoes or releases a scope savepoint. The name carries only the
/// level the caller counts, so no outside text reaches the statement. It differs from the
/// `sutra_put` savepoint that one put uses inside a scope.
async fn scope_savepoint_stmt(
    tx: &mut PostgresDataStoreTx,
    sql: String,
    level: u32,
) -> Result<(), DataStoreError> {
    let store = tx.store.clone();
    sqlx::query(&sql)
        .execute(&mut **tx.conn()?)
        .await
        .map_err(|e| {
            DataStoreError::with_source(format!("savepoint {level} failed for '{store}'"), e)
        })?;
    Ok(())
}

async fn tx_delete_owned(tx: &mut PostgresDataStoreTx, key: String) -> Result<(), DataStoreError> {
    tx_delete(tx, &key).await
}

async fn tx_revision_owned(
    tx: &mut PostgresDataStoreTx,
    key: String,
) -> Result<i64, DataStoreError> {
    tx_revision(tx, &key).await
}

async fn tx_put_if_revision_owned(
    tx: &mut PostgresDataStoreTx,
    key: String,
    value: Json,
    expected_rev: i64,
) -> Result<bool, DataStoreError> {
    tx_put_if_revision(tx, &key, &value, expected_rev).await
}

async fn tx_select(
    tx: &mut PostgresDataStoreTx,
    key: &str,
) -> Result<Option<Json>, DataStoreError> {
    let store = tx.store.clone();
    if let Some(projected) = tx.projected.clone() {
        let sql = projected.select_sql(DIALECT);
        let row = sqlx::query(&sql)
            .bind(key)
            .fetch_optional(&mut **tx.conn()?)
            .await
            .map_err(|e| op_err(&store, key, "get", e))?;
        return Ok(row.map(|r| {
            let cells: Vec<Option<String>> = (0..projected.projection().fields.len())
                .map(|i| r.get::<Option<String>, _>(i))
                .collect();
            projected.row_to_json(&cells)
        }));
    }
    let sql = format!("SELECT store_value FROM data_store{WHERE_KEY}");
    let row = sqlx::query(&sql)
        .bind(&store)
        .bind(key)
        .fetch_optional(&mut **tx.conn()?)
        .await
        .map_err(|e| op_err(&store, key, "get", e))?;
    match row {
        None => Ok(None),
        Some(r) => {
            let text: String = r.get(0);
            serde_json::from_str(&text).map(Some).map_err(|e| {
                DataStoreError::with_source(
                    format!("stored value at '{store}'[{key}] is not valid JSON"),
                    e,
                )
            })
        }
    }
}

async fn tx_put(
    tx: &mut PostgresDataStoreTx,
    key: &str,
    value: &Json,
) -> Result<(), DataStoreError> {
    // The projected path marshals FIRST, so an undeclared field is refused before any statement
    // runs — a rejected write touches nothing (design §4.2).
    if let Some(projected) = tx.projected.clone() {
        let cells = projected.bind_values(key, value)?;
        if tx_update_projected(tx, &projected, key, &cells).await? > 0 {
            return Ok(());
        }
        savepoint_stmt(tx, PUT_SAVEPOINT, "put", key).await?;
        return match tx_insert_projected(tx, &projected, key, &cells).await {
            Ok(()) => savepoint_stmt(tx, PUT_SAVEPOINT_RELEASE, "put", key).await,
            Err(e) => {
                undo_insert(tx, "put", key).await?;
                let store = tx.store.clone();
                if !is_duplicate_key(&e) {
                    return Err(op_err(&store, key, "put", e));
                }
                // Another writer inserted the key first — the retried UPDATE IS the write, so
                // its row count is load-bearing: zero means the row went away again.
                match tx_update_projected(tx, &projected, key, &cells).await? {
                    0 => Err(vanished_row_err(&store, key)),
                    _ => Ok(()),
                }
            }
        };
    }
    let json = value.to_string();
    if tx_update(tx, key, &json).await? > 0 {
        return Ok(()); // existing row replaced
    }
    savepoint_stmt(tx, PUT_SAVEPOINT, "put", key).await?;
    match tx_insert(tx, key, &json).await {
        Ok(()) => savepoint_stmt(tx, PUT_SAVEPOINT_RELEASE, "put", key).await,
        Err(e) => {
            undo_insert(tx, "put", key).await?;
            let store = tx.store.clone();
            if !is_duplicate_key(&e) {
                return Err(op_err(&store, key, "put", e));
            }
            // another writer inserted the key first — replace its value
            match tx_update(tx, key, &json).await? {
                0 => Err(vanished_row_err(&store, key)),
                _ => Ok(()),
            }
        }
    }
}

async fn tx_delete(tx: &mut PostgresDataStoreTx, key: &str) -> Result<(), DataStoreError> {
    let store = tx.store.clone();
    match tx.projected.clone() {
        Some(projected) => {
            let sql = projected.delete_sql(DIALECT);
            sqlx::query(&sql)
                .bind(key)
                .execute(&mut **tx.conn()?)
                .await
                .map_err(|e| op_err(&store, key, "delete", e))?;
        }
        None => {
            let sql = format!("DELETE FROM data_store{WHERE_KEY}");
            sqlx::query(&sql)
                .bind(&store)
                .bind(key)
                .execute(&mut **tx.conn()?)
                .await
                .map_err(|e| op_err(&store, key, "delete", e))?;
        }
    }
    Ok(())
}

async fn tx_delete_if_revision_owned(
    tx: &mut PostgresDataStoreTx,
    key: String,
    expected_rev: i64,
) -> Result<bool, DataStoreError> {
    tx_delete_if_revision(tx, &key, expected_rev).await
}

/// The conditional delete: expected `<= 0` applies only while the key is absent (nothing to
/// delete, nothing written); otherwise `DELETE … AND rev = expected`, applied iff it removed a row.
async fn tx_delete_if_revision(
    tx: &mut PostgresDataStoreTx,
    key: &str,
    expected_rev: i64,
) -> Result<bool, DataStoreError> {
    if expected_rev <= 0 {
        return Ok(tx_revision(tx, key).await? == 0);
    }
    let store = tx.store.clone();
    let deleted = match tx.projected.clone() {
        Some(projected) => {
            let sql = projected.delete_if_revision_sql(DIALECT);
            sqlx::query(&sql)
                .bind(key)
                .bind(expected_rev)
                .execute(&mut **tx.conn()?)
                .await
                .map_err(|e| op_err(&store, key, "conditional delete", e))?
                .rows_affected()
        }
        None => {
            let sql = format!("DELETE FROM data_store{WHERE_KEY} AND rev = $3");
            sqlx::query(&sql)
                .bind(&store)
                .bind(key)
                .bind(expected_rev)
                .execute(&mut **tx.conn()?)
                .await
                .map_err(|e| op_err(&store, key, "conditional delete", e))?
                .rows_affected()
        }
    };
    Ok(deleted > 0)
}

async fn tx_revision(tx: &mut PostgresDataStoreTx, key: &str) -> Result<i64, DataStoreError> {
    let store = tx.store.clone();
    let row = match tx.projected.clone() {
        Some(projected) => {
            let sql = projected.revision_sql(DIALECT);
            sqlx::query(&sql)
                .bind(key)
                .fetch_optional(&mut **tx.conn()?)
                .await
        }
        None => {
            let sql = format!("SELECT rev FROM data_store{WHERE_KEY}");
            sqlx::query(&sql)
                .bind(&store)
                .bind(key)
                .fetch_optional(&mut **tx.conn()?)
                .await
        }
    }
    .map_err(|e| op_err(&store, key, "revision", e))?;
    Ok(row.map(|r| r.get::<i64, _>(0)).unwrap_or(0))
}

async fn tx_put_if_revision(
    tx: &mut PostgresDataStoreTx,
    key: &str,
    value: &Json,
    expected_rev: i64,
) -> Result<bool, DataStoreError> {
    if let Some(projected) = tx.projected.clone() {
        let cells = projected.bind_values(key, value)?;
        if expected_rev <= 0 {
            // Expect-absent. The savepoint matters here too: `Ok(false)` means "conflict, no
            // write", and the caller may well carry on inside the same transaction — which it
            // could not do if the failed INSERT had aborted it.
            savepoint_stmt(tx, PUT_SAVEPOINT, "compare-and-set", key).await?;
            return match tx_insert_projected(tx, &projected, key, &cells).await {
                Ok(()) => {
                    savepoint_stmt(tx, PUT_SAVEPOINT_RELEASE, "compare-and-set", key).await?;
                    Ok(true)
                }
                Err(e) => {
                    undo_insert(tx, "compare-and-set", key).await?;
                    if is_duplicate_key(&e) {
                        return Ok(false);
                    }
                    let store = tx.store.clone();
                    Err(op_err(&store, key, "compare-and-set", e))
                }
            };
        }
        let sql = projected.update_if_revision_sql(DIALECT);
        let store = tx.store.clone();
        let mut query = sqlx::query(&sql);
        for cell in &cells {
            query = query.bind(cell.as_deref());
        }
        let result = query
            .bind(key)
            .bind(expected_rev)
            .execute(&mut **tx.conn()?)
            .await
            .map_err(|e| op_err(&store, key, "compare-and-set", e))?;
        return Ok(result.rows_affected() > 0);
    }
    let json = value.to_string();
    if expected_rev <= 0 {
        savepoint_stmt(tx, PUT_SAVEPOINT, "compare-and-set", key).await?;
        return match tx_insert(tx, key, &json).await {
            Ok(()) => {
                savepoint_stmt(tx, PUT_SAVEPOINT_RELEASE, "compare-and-set", key).await?;
                Ok(true)
            }
            Err(e) => {
                undo_insert(tx, "compare-and-set", key).await?;
                if is_duplicate_key(&e) {
                    return Ok(false);
                }
                let store = tx.store.clone();
                Err(op_err(&store, key, "compare-and-set", e))
            }
        };
    }
    let sql = format!(
        "UPDATE data_store SET store_value = $3, rev = rev + 1, \
         updated_at = CURRENT_TIMESTAMP{WHERE_KEY} AND rev = $4"
    );
    let store = tx.store.clone();
    let result = sqlx::query(&sql)
        .bind(&store)
        .bind(key)
        .bind(&json)
        .bind(expected_rev)
        .execute(&mut **tx.conn()?)
        .await
        .map_err(|e| op_err(&store, key, "compare-and-set", e))?;
    Ok(result.rows_affected() > 0)
}

/// The projected upsert's `UPDATE` half — binds `[fields…, key]`, in statement-text order.
async fn tx_update_projected(
    tx: &mut PostgresDataStoreTx,
    projected: &ProjectedStore,
    key: &str,
    cells: &[Option<String>],
) -> Result<u64, DataStoreError> {
    let sql = projected.update_sql(DIALECT);
    let store = tx.store.clone();
    let mut query = sqlx::query(&sql);
    for cell in cells {
        query = query.bind(cell.as_deref());
    }
    let result = query
        .bind(key)
        .execute(&mut **tx.conn()?)
        .await
        .map_err(|e| op_err(&store, key, "put", e))?;
    Ok(result.rows_affected())
}

/// The projected upsert's `INSERT` half — binds `[key, fields…]`, in statement-text order.
async fn tx_insert_projected(
    tx: &mut PostgresDataStoreTx,
    projected: &ProjectedStore,
    key: &str,
    cells: &[Option<String>],
) -> Result<(), sqlx::Error> {
    let sql = projected.insert_sql(DIALECT);
    let conn = tx.conn().map_err(|_| sqlx::Error::PoolClosed)?;
    let mut query = sqlx::query(&sql).bind(key);
    for cell in cells {
        query = query.bind(cell.as_deref());
    }
    query.execute(&mut **conn).await?;
    Ok(())
}

async fn tx_update(
    tx: &mut PostgresDataStoreTx,
    key: &str,
    json: &str,
) -> Result<u64, DataStoreError> {
    let sql = format!(
        "UPDATE data_store SET store_value = $3, rev = rev + 1, \
         updated_at = CURRENT_TIMESTAMP{WHERE_KEY}"
    );
    let store = tx.store.clone();
    let result = sqlx::query(&sql)
        .bind(&store)
        .bind(key)
        .bind(json)
        .execute(&mut **tx.conn()?)
        .await
        .map_err(|e| op_err(&store, key, "put", e))?;
    Ok(result.rows_affected())
}

/// Cutover insert: only `(store_name, store_key, store_value, rev, updated_at)` —
/// the collapsed-away namespace columns do not exist in the Rust-era table shape. With a
/// configured pre-cutover namespace triple, the INSERT stamps the legacy columns instead
/// (decided up-front — a failed statement would abort the enclosing PG transaction, so
/// there is deliberately no try-then-fallback here).
async fn tx_insert(tx: &mut PostgresDataStoreTx, key: &str, json: &str) -> Result<(), sqlx::Error> {
    let store = tx.store.clone();
    let legacy = tx.legacy_namespace.clone();
    let conn = tx.conn().map_err(|_| sqlx::Error::PoolClosed)?;
    match legacy {
        Some((tenant, module, version)) => {
            sqlx::query(&format!(
                "INSERT INTO data_store (tenant_id, module_id, module_version, store_name, \
                 store_key, store_value, rev, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, {seed}, CURRENT_TIMESTAMP)",
                seed = DIALECT.revision_seed()
            ))
            .bind(&tenant)
            .bind(&module)
            .bind(&version)
            .bind(&store)
            .bind(key)
            .bind(json)
            .execute(&mut **conn)
            .await?;
        }
        None => {
            sqlx::query(&format!(
                "INSERT INTO data_store (store_name, store_key, store_value, rev, updated_at) \
                 VALUES ($1, $2, $3, {seed}, CURRENT_TIMESTAMP)",
                seed = DIALECT.revision_seed()
            ))
            .bind(&store)
            .bind(key)
            .bind(json)
            .execute(&mut **conn)
            .await?;
        }
    }
    Ok(())
}

fn released(store: &str) -> DataStoreError {
    DataStoreError::new(format!("transaction on '{store}' already released"))
}

fn op_err(store: &str, key: &str, op: &str, e: sqlx::Error) -> DataStoreError {
    DataStoreError::with_source(format!("{op} failed for '{store}'[{key}]"), e)
}

/// Duplicate key ONLY — the insert lost a race and the row is already there.
///
/// Deliberately **not** the whole SQLSTATE class `23`: that family also carries `NOT NULL`
/// (23502), `CHECK` (23514) and foreign-key (23503) violations. The KV table is the engine's
/// own fixed shape and never raises those, but a PROJECTED table is the author's, with the
/// author's constraints — and a `field=`-narrowed create of an absent key binds every other
/// declared column `NULL`, which is precisely a 23502. Matching the whole class sends those
/// down the duplicate-key retry path, where they surface as a *conflict* (or, on a dialect
/// that does not poison the transaction, as silent success). `sqlx`'s driver-mapped
/// `ErrorKind::UniqueViolation` is the portable narrow predicate; SQL Server narrows the same
/// way on 2627/2601 (`mssql.rs`).
fn is_duplicate_key(e: &sqlx::Error) -> bool {
    matches!(e, sqlx::Error::Database(db) if matches!(db.kind(), ErrorKind::UniqueViolation))
}

/// The savepoint every INSERT-with-a-fallback runs inside.
///
/// PostgreSQL aborts the WHOLE transaction on ANY failed statement, and every store write is
/// transactional — so without this the duplicate-key fallbacks below could never actually run:
/// the retried `UPDATE` would itself fail with `25P02` (*current transaction is aborted*), and
/// a legitimate lost race would surface as an error rather than as the write it is. Rolling
/// back to a savepoint undoes only the failed INSERT and leaves the transaction usable, which
/// is what makes a concurrent create converge here the way it already does on the other two
/// dialects. This is the ONE place the reference dialect needs machinery its siblings do not:
/// MySQL and SQL Server leave the transaction usable after a failed statement.
///
/// One name is reused throughout: every path releases or rolls back before it returns, and a
/// store operation is never re-entered mid-flight.
const PUT_SAVEPOINT: &str = "SAVEPOINT sutra_put";
const PUT_SAVEPOINT_RELEASE: &str = "RELEASE SAVEPOINT sutra_put";
const PUT_SAVEPOINT_UNDO: &str = "ROLLBACK TO SAVEPOINT sutra_put";

/// Execute one savepoint control statement (see [`PUT_SAVEPOINT`]).
async fn savepoint_stmt(
    tx: &mut PostgresDataStoreTx,
    stmt: &'static str,
    op: &str,
    key: &str,
) -> Result<(), DataStoreError> {
    let store = tx.store.clone();
    sqlx::query(stmt)
        .execute(&mut **tx.conn()?)
        .await
        .map_err(|e| op_err(&store, key, op, e))?;
    Ok(())
}

/// Undo a failed INSERT: roll back to the savepoint and release it, leaving the enclosing
/// transaction exactly as it was before the attempt.
async fn undo_insert(
    tx: &mut PostgresDataStoreTx,
    op: &str,
    key: &str,
) -> Result<(), DataStoreError> {
    savepoint_stmt(tx, PUT_SAVEPOINT_UNDO, op, key).await?;
    savepoint_stmt(tx, PUT_SAVEPOINT_RELEASE, op, key).await
}

/// The retried `UPDATE` after a duplicate-key insert matched nothing: the row the insert
/// collided with was deleted in between. Reporting `Ok` there would claim a write that never
/// landed, so it is a loud failure — see the call sites in [`tx_put`].
fn vanished_row_err(store: &str, key: &str) -> DataStoreError {
    DataStoreError::new(format!(
        "put failed for '{store}'[{key}]: the insert collided with an existing row, but the \
         retried update matched none — the row was deleted concurrently. Nothing was written."
    ))
}
