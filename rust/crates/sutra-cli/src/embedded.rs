//! The engine schema-migration SQL, embedded in the binary at build time so
//! `sutra migrate` needs no SQL mount — the same trees the engine image bakes under its
//! migrations root. `--migrations <dir>` overrides the embedded set.
//!
//! Four trees are baked in, all Rust-owned under `sutra-persistence/migrations`:
//! - the core persistence subsystems `shipped/core` (alias/inbox/instance/lease/outbox/
//!   channel/waitstate and the hand-over of audit records — including the channel V7xx family an earlier standalone migrator
//!   omitted),
//! - the audit subsystem `shipped/audit` (V2xx),
//! - the DB-backed deployment source `shipped/deploy` (V10xx — the `deployment_archive` store),
//! - the Rust-only addendum `native` (V803 timer wait-states, V804 timer-start schedules and V806, who starts an occurrence,
//!   V1401 `llm` transport async jobs, V302 synchronous-call chain in-flight markers, V703
//!   capacity pools, and the per-table autovacuum settings of the high-churn tables V102, V303,
//!   V405, V607, V805, and the V103 retired-alias lookup index).
//!
//! `shipped/{core,audit}` are byte-identical copies of the frozen reference engine
//! migration trees, so the checksummed `sutra_schema_history` ledger stays interoperable.
//!
//! Coverage is deliberately NOT here. Its tables live
//! in the deployment's own declared `coverage` data store, so their engine-owned DDL ships with
//! `sutra-datastore` and is applied to that connection on first use — it is not engine-database
//! schema and never enters this ledger.

use std::path::PathBuf;

use include_dir::{include_dir, Dir, DirEntry};
use sutra_persistence::migrate::{order_scripts, parse_script_name, MigrationScript};
use sutra_persistence::Result;

static CORE_TREE: Dir<'static> =
    include_dir!("$CARGO_MANIFEST_DIR/../sutra-persistence/migrations/shipped/core");
static AUDIT_TREE: Dir<'static> =
    include_dir!("$CARGO_MANIFEST_DIR/../sutra-persistence/migrations/shipped/audit");
static DEPLOY_TREE: Dir<'static> =
    include_dir!("$CARGO_MANIFEST_DIR/../sutra-persistence/migrations/shipped/deploy");
static ADDENDUM_TREE: Dir<'static> =
    include_dir!("$CARGO_MANIFEST_DIR/../sutra-persistence/migrations/native");

/// All embedded scripts in apply order (ascending V-number, duplicate-free — the same
/// invariants as filesystem discovery, enforced by the persistence runner).
pub fn engine_scripts() -> Result<Vec<MigrationScript>> {
    let mut scripts = Vec::new();
    for tree in [&CORE_TREE, &AUDIT_TREE, &DEPLOY_TREE, &ADDENDUM_TREE] {
        collect(tree, &mut scripts);
    }
    order_scripts(scripts)
}

fn collect(dir: &Dir<'static>, out: &mut Vec<MigrationScript>) {
    for entry in dir.entries() {
        match entry {
            DirEntry::Dir(d) => collect(d, out),
            DirEntry::File(f) => {
                let Some(name) = f.path().file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                let Some((version, description)) = parse_script_name(name) else {
                    continue;
                };
                let Some(sql) = f.contents_utf8() else {
                    continue;
                };
                out.push(MigrationScript {
                    version,
                    description,
                    path: PathBuf::from(format!("embedded:{}", f.path().display())),
                    sql: sql.to_owned(),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_set_is_the_full_engine_set_including_channel_and_timer() {
        let scripts = engine_scripts().unwrap();
        let versions: Vec<i64> = scripts.iter().map(|s| s.version).collect();
        assert_eq!(
            versions,
            vec![
                101, 102, 103, 201, 202, 203, 204, 205, 206, 207, 208, 209, 210, 212, 213, 214, 215, 216, 301, 302, 303, 304, 305, 306, 401, 402, 403, 404, 405, 406, 407, 501,
                601, 602, 603, 604, 605, 606, 607, 701, 702, 703, 704, 801, 802, 803, 804, 805, 806,
                1001, 1002, 1003, 1101, 1201, 1202, 1301, 1401, 1501, 1601, 1602
            ],
            "core subsystems + audit (V202: transport events outside the replay dedup; V203: the journal ordinal; V204: the media-pending index; V205: the spool reference; V206: the attempt; V207: the members of named audit points; V208: the deployments the audit database holds; V209 and V210: the record marks and their indexes; V212: the erasure marks; V213 and V214: the engine of each audit row and its indexes; V215 and V216: the view and indexes of audit points) + channel V7xx + the V803/V804 addenda + the V806 mark of who starts a timer-start occurrence + deploy V10xx + subject-index V11xx (GDPR erasure) + dead-letter V12xx + data-key V13xx + the V1401 llm-job addendum + the V302 sync-chain in-flight marker + the V406 finished-deployment lookups + the V407 live instance index + the V1501 engine identity + the V1601 hand-over of audit records + the V1602 policy its shipper reads by + the V305/V306 inbox dedup per owner + the V703 capacity pools and V704 session ends + the V102/V303/V405/V607/V805 per-table autovacuum settings + the V103 retired-alias lookup (no V9xx — coverage migrates the store the deployment declares, not the engine database); V606 is the outbox emitting-node column (channel-call <q:retry>)"
        );
        assert!(scripts.iter().all(|s| !s.sql.is_empty()));
        // The ledger `script` column records the file name from the synthetic path.
        assert_eq!(
            scripts[0].path.file_name().and_then(|n| n.to_str()),
            Some("V101__alias_index.sql")
        );
    }
}
