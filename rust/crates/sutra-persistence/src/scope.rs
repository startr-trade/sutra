//! Deployment-scoped transactions.
//!
//! Two-layer isolation enforcement:
//!
//! 1. **Application layer** — every SQL statement in [`crate::stores`] carries an explicit
//!    `deployment_id` bind.
//! 2. **Database layer** — PostgreSQL Row-Level Security policies key off the
//!    `sutra.deployment_id` GUC, set per transaction via
//!    `SELECT set_config('sutra.deployment_id', $1, true)`. The `true` (is_local) argument
//!    scopes the setting to the current transaction — it resets automatically at
//!    commit/rollback, matching `SET LOCAL` semantics, so no explicit `RESET` is needed.
//!
//! [`set_deployment_guc`] binds the value as a statement parameter. The two `begin_*` entry
//! points send `BEGIN` and the `set_config` together, as one simple-protocol query — one round
//! trip instead of two on every transaction — so there the value is written into the SQL text.
//! That is only done for a value that passes the [`DeploymentId`] form check (`dep-` and 24
//! lowercase hex digits: no quote, backslash or whitespace can occur), re-checked right before
//! the text is built; anything else falls back to the bound-parameter path.

use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};

use crate::stores::audit_across::AUDIT_ACROSS_SETTING;
use crate::{DeploymentId, PersistenceError, Result};

/// The key of an engine database on its audit rows. Never 0, which stands for a row without a
/// known engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AuditOwner(i64);

impl AuditOwner {
    /// The first eight bytes, big-endian and signed, of the SHA-256 of the engine database's name;
    /// a result of 0 becomes 1. A derived key needs no answer from the audit database, so two
    /// replicas, or an audit database restored to an earlier moment, cannot give one number to two
    /// engines.
    pub fn of(engine_database: &str) -> AuditOwner {
        let digest = Sha256::digest(engine_database.as_bytes());
        let mut first = [0u8; 8];
        first.copy_from_slice(&digest[..8]);
        match i64::from_be_bytes(first) {
            0 => AuditOwner(1),
            key => AuditOwner(key),
        }
    }

    pub fn key(self) -> i64 {
        self.0
    }
}

/// `BEGIN` with `sutra.audit_engine` and `sutra.deployment_id` set, and the setting that reads over
/// engines empty, for the transaction: a role or a database can have that one on by default. The
/// settings end with the transaction, so a pooled connection carries none to the next user.
pub async fn begin_audit_tx(
    pool: &PgPool,
    owner: AuditOwner,
    deployment: &DeploymentId,
) -> Result<Transaction<'static, Postgres>> {
    begin_audit(pool, owner, deployment, "").await
}

/// [`begin_audit_tx`] for a transaction that inserts into `audit_event`: it has its transaction id
/// before it asks for the first row id. A reader that follows the rows by id can then tell, from
/// the database's snapshot, when every transaction that could still commit a lower id has ended.
/// A transaction that only reads must not use it: a transaction id costs it a write.
pub async fn begin_audit_write_tx(
    pool: &PgPool,
    owner: AuditOwner,
    deployment: &DeploymentId,
) -> Result<Transaction<'static, Postgres>> {
    begin_audit(pool, owner, deployment, ", pg_current_xact_id()::text").await
}

/// `column` is one more item of the settings' `SELECT`, or empty.
async fn begin_audit(
    pool: &PgPool,
    owner: AuditOwner,
    deployment: &DeploymentId,
    column: &str,
) -> Result<Transaction<'static, Postgres>> {
    if let Some(literal) = guc_literal(deployment) {
        return pool
            .begin_with(format!(
                "BEGIN; SELECT set_config('sutra.audit_engine', '{}', true), \
                 set_config('sutra.deployment_id', {literal}, true), \
                 set_config('{AUDIT_ACROSS_SETTING}', '', true){column}",
                owner.key()
            ))
            .await
            .map_err(PersistenceError::db("begin audit transaction"));
    }
    let mut tx = pool
        .begin()
        .await
        .map_err(PersistenceError::db("begin transaction"))?;
    sqlx::query(&format!(
        "SELECT set_config('sutra.audit_engine', $1, true), \
                set_config('sutra.deployment_id', $2, true), set_config($3, '', true){column}"
    ))
    .bind(owner.key().to_string())
    .bind(deployment.as_str())
    .bind(AUDIT_ACROSS_SETTING)
    .execute(&mut *tx)
    .await
    .map_err(PersistenceError::db("set the audit scope"))?;
    Ok(tx)
}

/// Sets the `sutra.deployment_id` GUC on an already-open transaction so RLS policies engage
/// for the statements that follow. Transaction-local: dies with the commit/rollback.
pub async fn set_deployment_guc(conn: &mut PgConnection, deployment: &DeploymentId) -> Result<()> {
    sqlx::query("SELECT set_config('sutra.deployment_id', $1, true)")
        .bind(deployment.as_str())
        .execute(conn)
        .await
        .map_err(PersistenceError::db("set_config(sutra.deployment_id)"))?;
    Ok(())
}

/// Opens a transaction with the `sutra.deployment_id` GUC already set — the standard entry
/// point for every deployment-scoped store operation. The caller commits or rolls back.
pub async fn begin_deployment_tx(
    pool: &PgPool,
    deployment: &DeploymentId,
) -> Result<Transaction<'static, Postgres>> {
    if let Some(literal) = guc_literal(deployment) {
        return pool
            .begin_with(format!(
                "BEGIN; SELECT set_config('sutra.deployment_id', {literal}, true)"
            ))
            .await
            .map_err(PersistenceError::db(
                "begin transaction + set_config(sutra.deployment_id)",
            ));
    }
    let mut tx = pool
        .begin()
        .await
        .map_err(PersistenceError::db("begin transaction"))?;
    set_deployment_guc(&mut tx, deployment).await?;
    Ok(tx)
}

/// The deployment id as a SQL string literal, for the one-round-trip `BEGIN; SELECT set_config`
/// — only when it has the validated `dep-<24 lowercase hex>` form (re-checked here, so the text
/// can hold nothing but `[a-z0-9-]`). `None` sends the caller down the bound-parameter path.
fn guc_literal(deployment: &DeploymentId) -> Option<String> {
    DeploymentId::is_valid(deployment.as_str()).then(|| format!("'{}'", deployment.as_str()))
}

/// [`begin_deployment_tx`] for a transaction whose commit need not wait for its own WAL flush
/// (`synchronous_commit = off` for THIS transaction only; the server setting is untouched).
///
/// Only for writes that are safe to lose in a crash: bookkeeping a crash voids anyway, so losing
/// it can neither lose an acknowledged state nor create one. (A lost instance claim is also why a
/// step accepts an unowned row that has not changed since it was read.) The complete list of callers: the
/// instance ownership claim (`PgInstanceStore::claim_flush_deferred` — a crashed process's claim
/// is void), the outbox claim and its lease renewal (`PgOutboxStore::claim_due_excluding`,
/// `PgOutboxStore::renew_claims` — a lost lease only makes the rows claimable again, a
/// redelivery the at-least-once contract allows) and the delete of delivered outbox rows (`PgOutboxStore::delete_many` — a lost delete redelivers,
/// which the outbox's at-least-once contract already allows). Add to this list only with the
/// same argument, and record it in the design notes and the public tuning guide.
///
/// The row is visible to other transactions as soon as this commit returns, exactly as with a
/// synchronous commit; only its durability is deferred, by at most `wal_writer_delay`.
pub async fn begin_deployment_tx_flush_deferred(
    pool: &PgPool,
    deployment: &DeploymentId,
) -> Result<Transaction<'static, Postgres>> {
    if let Some(literal) = guc_literal(deployment) {
        return pool
            .begin_with(format!(
                "BEGIN; SELECT set_config('synchronous_commit', 'off', true), \
                 set_config('sutra.deployment_id', {literal}, true)"
            ))
            .await
            .map_err(PersistenceError::db(
                "begin transaction + set_config(synchronous_commit, sutra.deployment_id)",
            ));
    }
    let mut tx = pool
        .begin()
        .await
        .map_err(PersistenceError::db("begin transaction"))?;
    sqlx::query(
        "SELECT set_config('synchronous_commit', 'off', true), \
                set_config('sutra.deployment_id', $1, true)",
    )
    .bind(deployment.as_str())
    .execute(&mut *tx)
    .await
    .map_err(PersistenceError::db(
        "set_config(synchronous_commit, sutra.deployment_id)",
    ))?;
    Ok(tx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_owner_key_is_derived_from_the_name() {
        assert_eq!(AuditOwner::of("db-1").key(), 7_499_915_032_096_760_487);
        assert_eq!(
            AuditOwner::of("7380000000000000001:16384").key(),
            2_897_203_621_431_812_438
        );
        assert_ne!(AuditOwner::of("").key(), 0);
    }

    #[test]
    fn only_one_type_opens_the_store_over_engines() {
        let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("the crates directory");
        let mut pending = vec![crates.to_path_buf()];
        let mut found = Vec::new();
        while let Some(dir) = pending.pop() {
            for entry in std::fs::read_dir(&dir).expect("readable source tree") {
                let path = entry.expect("directory entry").path();
                let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
                if path.is_dir() {
                    if !["tests", "benches", "examples", "target"].contains(&name) {
                        pending.push(path);
                    }
                } else if name.ends_with(".rs") {
                    let text = std::fs::read_to_string(&path).expect("readable source file");
                    let code = text.split("#[cfg(test)]").next().unwrap_or("");
                    if code.contains(AUDIT_ACROSS_SETTING) {
                        found.push(name.to_owned());
                    }
                }
            }
        }
        assert_eq!(found, ["audit_across.rs"]);
    }

    #[test]
    fn the_one_round_trip_begin_inlines_only_the_validated_form() {
        let id = DeploymentId::new("dep-0123456789abcdef01234567").unwrap();
        assert_eq!(
            guc_literal(&id).as_deref(),
            Some("'dep-0123456789abcdef01234567'")
        );
        assert_eq!(
            guc_literal(&DeploymentId::system()).as_deref(),
            Some("'dep-000000000000000000000000'")
        );
    }
}
