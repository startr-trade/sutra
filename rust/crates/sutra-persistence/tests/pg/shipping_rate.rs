//! The rate of the audit shipper's batches with the members of audit points, against the store
//! without them. A measurement: run it in a release build, on a machine that does nothing else.

use std::time::Instant;

use sqlx::PgPool;
use sutra_persistence::scope::{begin_audit_tx, AuditOwner};
use sutra_persistence::stores::{AuditEventRow, PgAuditEventStore};
use uuid::Uuid;

use crate::fixture::{
    apply_audit_migrations_where, create_app_role, dep_a, fresh_audit_pool_below, now_micros,
    role_pool,
};

const BATCHES: usize = 20;
const ROUNDS: usize = 16;
const INSTANCES: usize = 50;
const RECORDS: i32 = 10;

/// The scripts of the members of audit points, their view and their indexes.
const POINT_SCRIPTS: [i64; 3] = [207, 215, 216];

fn me() -> AuditOwner {
    AuditOwner::of("db-1")
}

/// Ships as the store without the point scripts did, by literal statements: touch, BEGIN with the
/// scope, adoption, batch insert, COMMIT. The rows are engine events of one deployment, without an
/// attempt.
async fn ship_by_the_former_statements(pool: &PgPool, rows: &[AuditEventRow]) {
    let mut ordered: Vec<&AuditEventRow> = rows.iter().collect();
    ordered.sort_by_key(|r| r.instance_id);
    let deployment = &ordered[0].deployment;

    sqlx::query("SELECT audit_touch_deployments($1, $2)")
        .bind(vec![deployment.as_str()])
        .bind(me().key())
        .execute(pool)
        .await
        .expect("touch");
    let mut tx = begin_audit_tx(pool, me(), deployment).await.expect("begin");

    let mut journals: Vec<Uuid> = ordered.iter().filter_map(|r| r.instance_id).collect();
    journals.dedup();
    sqlx::query("SELECT audit_adopt_instances($1, $2)")
        .bind(deployment.as_str())
        .bind(&journals)
        .execute(&mut *tx)
        .await
        .expect("adopt");

    let mut counted: std::collections::HashMap<Uuid, i32> = std::collections::HashMap::new();
    let places: Vec<i32> = ordered
        .iter()
        .map(|r| {
            r.instance_id.map_or(0, |id| {
                let place = counted.entry(id).or_insert(0);
                *place += 1;
                *place
            })
        })
        .collect();
    let none_text: Vec<Option<&str>> = vec![None; ordered.len()];
    let done = sqlx::query(
        "INSERT INTO audit_event \
         (deployment_id, instance_id, seq, at, event_type, node_id, diagnostic_code, \
          diagnostic_json, payload_json, spool_ref, attempt_id, attempt_base, attempt_at, \
          undecided, masked_json, redaction_off, engine, ordinal) \
         SELECT $1, u.instance_id, u.seq, u.at, u.event_type, u.node_id, u.diagnostic_code, \
                u.diagnostic_json, u.payload_json, u.spool_ref, u.attempt_id, u.attempt_base, \
                u.attempt_at, u.undecided, u.masked_json, u.redaction_off, $17, \
                j.last_ordinal + u.pos \
         FROM UNNEST($2::uuid[], $3::int4[], $4::timestamptz[], $5::text[], $6::text[], \
                     $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::int4[], \
                     $13::timestamptz[], $14::text[], $15::text[], $16::bool[], $18::int4[]) \
              WITH ORDINALITY AS u(instance_id, seq, at, event_type, node_id, diagnostic_code, \
                                   diagnostic_json, payload_json, spool_ref, attempt_id, \
                                   attempt_base, attempt_at, undecided, masked_json, \
                                   redaction_off, pos, ord) \
         LEFT JOIN audit_open_journals($1, $19::uuid[]) j ON j.instance_id = u.instance_id \
         ORDER BY u.ord \
         ON CONFLICT DO NOTHING",
    )
    .bind(deployment.as_str())
    .bind(ordered.iter().map(|r| r.instance_id).collect::<Vec<_>>())
    .bind(ordered.iter().map(|r| r.seq).collect::<Vec<_>>())
    .bind(ordered.iter().map(|r| r.at).collect::<Vec<_>>())
    .bind(
        ordered
            .iter()
            .map(|r| r.event_type.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(
        ordered
            .iter()
            .map(|r| r.node_id.as_deref())
            .collect::<Vec<_>>(),
    )
    .bind(none_text.clone())
    .bind(none_text.clone())
    .bind(
        ordered
            .iter()
            .map(|r| r.payload_json.as_str())
            .collect::<Vec<_>>(),
    )
    .bind(none_text.clone())
    .bind(none_text.clone())
    .bind(vec![None::<i32>; ordered.len()])
    .bind(vec![None::<time::OffsetDateTime>; ordered.len()])
    .bind(none_text.clone())
    .bind(none_text)
    .bind(vec![false; ordered.len()])
    .bind(me().key())
    .bind(places)
    .bind(journals)
    .execute(&mut *tx)
    .await
    .expect("batch insert");
    assert_eq!(done.rows_affected(), rows.len() as u64);
    tx.commit().await.expect("commit");
}

/// 50 new instances with 10 records each.
fn batch() -> Vec<AuditEventRow> {
    (0..INSTANCES)
        .flat_map(|_| {
            let instance = Uuid::new_v4();
            (1..=RECORDS).map(move |seq| AuditEventRow {
                deployment: dep_a(),
                instance_id: Some(instance),
                seq,
                at: now_micros(),
                event_type: "NODE_ENTERED".to_string(),
                node_id: Some("Start".to_string()),
                diagnostic_code: None,
                diagnostic_json: None,
                payload_json: "{}".to_string(),
                spool_ref: None,
                attempt: None,
                undecided: None,
                masked_json: None,
                redaction_off: false,
                point: None,
                point_key: None,
                fields_json: None,
                correlation_json: None,
                trace_id: None,
            })
        })
        .collect()
}

/// [`batch`] with one row in four a point of 20 fields (about 650 bytes), a key and correlation
/// keys.
fn point_batch() -> Vec<AuditEventRow> {
    let fields: Vec<String> = (0..20)
        .map(|i| format!("\"field{i:02}\":\"value-{i:02}-0123456789\""))
        .collect();
    let fields = format!("{{{}}}", fields.join(","));
    let mut rows = batch();
    for (n, row) in rows.iter_mut().enumerate().filter(|(n, _)| n % 4 == 0) {
        let instance = row.instance_id.expect("instance");
        row.event_type = "POINT".to_string();
        row.point = Some("in.partner.reply".to_string());
        row.point_key = Some(format!("{instance}|{n}"));
        row.fields_json = Some(fields.clone());
        row.correlation_json = Some(format!("{{\"OrderRef\":\"{instance}\"}}"));
        row.trace_id = Some("4bf92f3577b34da6a3ce929d0e0e4736".to_string());
    }
    rows
}

/// A database with the audit scripts `wanted` answers true for, 1 000 000 rows and 10 000 marks where there is
/// a table for them, owned by a role without superuser rights, analysed; and a pool of that role.
async fn loaded(wanted: fn(i64) -> bool) -> PgPool {
    let admin = fresh_audit_pool_below(0).await;
    let role = create_app_role(&admin, &[]).await;
    let db = format!("shipping_rate_{role}");
    sqlx::query(&format!("CREATE DATABASE {db} OWNER {role}"))
        .execute(&admin)
        .await
        .expect("create the measured database");
    let pool = role_pool(&db, &role).await;
    apply_audit_migrations_where(&pool, wanted).await;

    sqlx::query("ALTER TABLE audit_event DISABLE TRIGGER USER")
        .execute(&pool)
        .await
        .expect("triggers off");
    // The policy binds the owning role: the fill says that it writes over engines.
    let mut fill = pool.begin().await.expect("begin the fill");
    sqlx::query("SELECT set_config('sutra.audit_across', 'on', true)")
        .execute(&mut *fill)
        .await
        .expect("write over engines");
    sqlx::query(
        "INSERT INTO audit_event \
         (deployment_id, instance_id, seq, ordinal, at, event_type, node_id, payload_json) \
         SELECT $1, md5(i::text)::uuid, s, s, now() - interval '1 day', 'NODE_ENTERED', 'Start', \
                '{}' \
           FROM generate_series(1, 100000) AS i, generate_series(1, 10) AS s",
    )
    .bind(dep_a().as_str())
    .execute(&mut *fill)
    .await
    .expect("fill");
    fill.commit().await.expect("commit the fill");
    sqlx::query("ALTER TABLE audit_event ENABLE TRIGGER USER")
        .execute(&pool)
        .await
        .expect("triggers on");
    let marks: bool = sqlx::query_scalar("SELECT to_regclass('audit_erasure') IS NOT NULL")
        .fetch_one(&pool)
        .await
        .expect("table of marks");
    if marks {
        sqlx::query(
            "INSERT INTO audit_erasure (instance_id) \
             SELECT md5(i::text)::uuid FROM generate_series(1, 100000, 10) AS i",
        )
        .execute(&pool)
        .await
        .expect("marks");
    }
    sqlx::query("VACUUM ANALYZE")
        .execute(&pool)
        .await
        .expect("analyse");
    pool
}

/// The value at `fraction` of the sorted rates.
fn quantile(sorted: &[f64], fraction: f64) -> f64 {
    let at = fraction * (sorted.len() - 1) as f64;
    let (low, high) = (sorted[at.floor() as usize], sorted[at.ceil() as usize]);
    low + (high - low) * at.fract()
}

/// The median rates, in rows a second, of the store without the point scripts shipping [`batch`]
/// and of the store as it is shipping `latest_batch`, in interleaved rounds.
async fn measured(latest_batch: fn() -> Vec<AuditEventRow>) -> [f64; 2] {
    let former = loaded(|version| !POINT_SCRIPTS.contains(&version)).await;
    let latest = loaded(|_| true).await;
    let store = PgAuditEventStore::new(latest.clone(), me());
    // Both fills are written out before the first timed round.
    let admin = fresh_audit_pool_below(0).await;
    sqlx::query("CHECKPOINT")
        .execute(&admin)
        .await
        .expect("checkpoint");

    let mut rates: [Vec<f64>; 2] = [Vec::new(), Vec::new()];
    for round in 0..ROUNDS {
        for turn in 0..2 {
            let side = (round + turn) % 2;
            let make = if side == 0 { batch } else { latest_batch };
            let batches: Vec<Vec<AuditEventRow>> = (0..BATCHES).map(|_| make()).collect();
            let started = Instant::now();
            for rows in &batches {
                if side == 0 {
                    ship_by_the_former_statements(&former, rows).await;
                } else {
                    let shipped = store.insert_shipped(rows).await.expect("ship");
                    assert_eq!(shipped.inserted, rows.len() as u64);
                }
            }
            let rows = batches.iter().map(Vec::len).sum::<usize>();
            // The first round warms the caches and is left out.
            if round > 0 {
                rates[side].push(rows as f64 / started.elapsed().as_secs_f64());
            }
        }
    }

    let mut medians = [0.0; 2];
    for (side, name) in ["without the point scripts", "with them"]
        .into_iter()
        .enumerate()
    {
        rates[side].sort_by(f64::total_cmp);
        medians[side] = quantile(&rates[side], 0.5);
        println!(
            "{name}: median {:.0} rows/s, quartiles {:.0} to {:.0}",
            medians[side],
            quantile(&rates[side], 0.25),
            quantile(&rates[side], 0.75),
        );
    }
    println!(
        "change of the median: {:+.1} %",
        (medians[1] / medians[0] - 1.0) * 100.0
    );
    medians
}

/// The budget: without points, the batches of the shipper are at most 5 % slower than on the
/// store without the point scripts.
#[ignore = "measurement"]
#[tokio::test]
async fn the_shipping_rate_stays_within_its_budget() {
    let [former, latest] = measured(batch).await;
    let change = latest / former - 1.0;
    assert!(
        change >= -0.05,
        "the shipping rate is {:.1} % under the store without the point scripts",
        -change * 100.0
    );
}

/// The budget with one point in four rows: at least three quarters of that rate.
#[ignore = "measurement"]
#[tokio::test]
async fn points_ship_at_their_rate() {
    let [former, latest] = measured(point_batch).await;
    assert!(
        latest >= former * 0.75,
        "points ship at {:.0} % of the rate of the store without the point scripts",
        latest / former * 100.0
    );
}
