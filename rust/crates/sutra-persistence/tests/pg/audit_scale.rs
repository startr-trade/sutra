//! The measurements of an audit database that engines share: erasure and history over many
//! deployments, the index script and the adoption on a large table, and the plans of the
//! statements that bind the engine when they are prepared on a small table. Run each in a release
//! build, on a machine that does nothing else.

use std::time::{Duration, Instant};

use sqlx::{PgPool, Row};
use sutra_persistence::scope::{begin_audit_tx, AuditOwner};
use sutra_persistence::stores::{
    audit_across_instance_statements_sql, audit_instance_statements_sql, delete_expired_batch_sql,
    history_by_ordinal_sql, list_media_page_sql, AdoptionStep, AuditEventRow, PgAuditAcrossStore,
    PgAuditEventStore,
};
use uuid::Uuid;

use crate::fixture::{
    apply_audit_migrations, dep_a, fresh_audit_pool, fresh_audit_pool_below, now_micros,
};

fn me() -> AuditOwner {
    AuditOwner::of("measured:1")
}

fn spread(mut taken: Vec<Duration>) -> String {
    taken.sort();
    format!(
        "median {:?}, max {:?}",
        taken[taken.len() / 2],
        taken[taken.len() - 1]
    )
}

async fn sql(pool: &PgPool, statement: &str) {
    sqlx::raw_sql(statement)
        .execute(pool)
        .await
        .expect(statement);
}

/// Rows of the engine `engine` (0: none) in `deployments` deployments from number `first`, `each`
/// rows in every one, ten rows to an instance. Row triggers are off while they are put.
async fn fill(pool: &PgPool, engine: i64, first: i32, deployments: i32, each: i32) {
    sql(pool, "ALTER TABLE audit_event DISABLE TRIGGER USER").await;
    sqlx::query(
        "INSERT INTO audit_event (deployment_id, instance_id, seq, ordinal, at, event_type, \
                                  payload_json, engine) \
         SELECT 'dep-' || lpad(to_hex(d), 24, '0'), md5(d::text || ':' || (g / 10)::text)::uuid, \
                g, g % 10 + 1, now() - interval '1 day', 'NODE_COMPLETED', '{\"x\":1}', $1 \
           FROM generate_series($2::int, $2::int + $3::int - 1) d, generate_series(0, $4::int - 1) g",
    )
    .bind(engine)
    .bind(first)
    .bind(deployments)
    .bind(each)
    .execute(pool)
    .await
    .expect("fill");
    sql(pool, "ALTER TABLE audit_event ENABLE TRIGGER USER").await;
    sqlx::query(
        "INSERT INTO audit_deployment (deployment_id, engine) \
         SELECT 'dep-' || lpad(to_hex(d), 24, '0'), $1 \
           FROM generate_series($2::int, $2::int + $3::int - 1) d ON CONFLICT DO NOTHING",
    )
    .bind(engine)
    .bind(first)
    .bind(deployments)
    .execute(pool)
    .await
    .expect("list");
}

#[ignore = "measurement"]
#[tokio::test]
async fn erasure_and_history_at_a_thousand_deployments() {
    let pool = fresh_audit_pool().await;
    let engine = me().key();
    fill(&pool, engine, 1, 1000, 500).await;
    sql(&pool, "ANALYZE").await;
    let across = PgAuditAcrossStore::new(pool.clone(), me(), Vec::new());
    let store = PgAuditEventStore::new(pool.clone(), me());

    let (mut histories, mut erasures) = (Vec::new(), Vec::new());
    for round in 0..40_i32 {
        let d = 25 * round + 1;
        let (deployment, instance): (String, Uuid) = sqlx::query_as(
            "SELECT 'dep-' || lpad(to_hex($1::int), 24, '0'), md5($1::text || ':7')::uuid",
        )
        .bind(d)
        .fetch_one(&pool)
        .await
        .expect("instance");
        let deployment = sutra_persistence::DeploymentId::new(deployment).expect("id");

        let started = Instant::now();
        let page = store
            .list_for_instance_after_ordinal(&deployment, instance, 0, 100)
            .await
            .expect("history");
        across.rows_elsewhere(instance).await.expect("elsewhere");
        histories.push(started.elapsed());
        assert_eq!(page.len(), 10);

        let started = Instant::now();
        let found = across.deployments_of(instance).await.expect("deployments");
        for deployment in &found {
            across
                .list_media_for_instance(deployment, instance)
                .await
                .expect("media");
            across
                .redact_instance(deployment, instance, &[])
                .await
                .expect("erase");
        }
        across
            .rows_of_other_engines(instance)
            .await
            .expect("others");
        erasures.push(started.elapsed());
        assert_eq!(found.len(), 1);
    }
    println!("1000 deployments, history page: {}", spread(histories));
    println!("1000 deployments, erasure: {}", spread(erasures));
}

#[ignore = "measurement"]
#[tokio::test]
async fn the_index_script_and_the_adoption_at_ten_million_rows() {
    let pool = fresh_audit_pool_below(213).await;
    sql(&pool, "ALTER TABLE audit_event DISABLE TRIGGER USER").await;
    let started = Instant::now();
    sql(
        &pool,
        "INSERT INTO audit_event (deployment_id, instance_id, seq, ordinal, at, event_type, \
                                  payload_json) \
         SELECT 'dep-' || lpad(to_hex(g % 4 + 1), 24, '0'), md5((g / 40)::text)::uuid, g, g, \
                now() - interval '10 days' + g * interval '10 milliseconds', 'NODE_COMPLETED', \
                '{\"amount\":\"100\",\"state\":\"accepted\"}' \
           FROM generate_series(1, 10000000) g",
    )
    .await;
    sql(&pool, "ALTER TABLE audit_event ENABLE TRIGGER USER").await;
    sql(
        &pool,
        "INSERT INTO audit_deployment (deployment_id) \
         SELECT 'dep-' || lpad(to_hex(d), 24, '0') FROM generate_series(1, 4) d \
         ON CONFLICT DO NOTHING",
    )
    .await;
    sql(&pool, "VACUUM ANALYZE audit_event").await;
    println!("ten million rows put in {:?}", started.elapsed());

    for version in [213, 214] {
        let started = Instant::now();
        apply_audit_migrations(&pool, version + 1).await;
        println!("V{version}: {:?}", started.elapsed());
    }
    sql(&pool, "VACUUM ANALYZE audit_event").await;
    sql(&pool, "DELETE FROM audit_older_writer").await;

    let across = PgAuditAcrossStore::new(pool.clone(), me(), Vec::new());
    let started = Instant::now();
    let (mut adopted, mut batches) = (0, Vec::new());
    loop {
        let batch = Instant::now();
        let step = across.adopt_unowned_batch(2000).await.expect("batch");
        batches.push(batch.elapsed());
        match step {
            AdoptionStep::Adopted(rows) => adopted += rows,
            AdoptionStep::NothingLeft => break,
            AdoptionStep::Refused(refusals) => panic!("{refusals:?}"),
        }
        if batches.len() % 500 == 0 {
            println!("{adopted} rows after {:?}", started.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(adopted, 10_000_000);
    println!(
        "adoption of ten million rows: {:?}, batches of 2000: {}",
        started.elapsed(),
        spread(batches)
    );
}

/// The nodes of a plan that read a table or an index.
async fn scans(pool: &PgPool, name: &str, statement: &str, arguments: &str) -> String {
    let mut tx = begin_audit_tx(pool, me(), &dep_a()).await.expect("begin");
    if name.starts_with("across") {
        sqlx::raw_sql("SELECT set_config('sutra.audit_across', 'on', true)")
            .execute(&mut *tx)
            .await
            .expect("across");
    }
    // The deployment of the transport insert is compared and stored, so its type is said.
    let types = if name == "transport insert" {
        "(varchar)"
    } else {
        ""
    };
    sqlx::raw_sql(&format!(
        "PREPARE planned {types} AS {statement}; SET LOCAL plan_cache_mode = force_generic_plan"
    ))
    .execute(&mut *tx)
    .await
    .expect(name);
    let lines = sqlx::raw_sql(&format!("EXPLAIN EXECUTE planned({arguments})"))
        .fetch_all(&mut *tx)
        .await
        .expect(name);
    sqlx::raw_sql("DEALLOCATE planned")
        .execute(&mut *tx)
        .await
        .expect("deallocate");
    lines
        .iter()
        .filter_map(|row| row.try_get::<String, _>(0).ok())
        .filter(|line| line.contains("Scan"))
        .map(|line| {
            line.split("  (cost")
                .next()
                .unwrap_or_default()
                .trim()
                .trim_start_matches("-> ")
                .trim()
                .to_string()
        })
        .collect::<Vec<_>>()
        .join("; ")
}

fn arguments(name: &str) -> String {
    let dep = format!("'{}'", dep_a().as_str());
    let id = "md5('1')::uuid";
    let engine = me().key();
    let ids = format!("ARRAY[{id}]");
    let engines = format!("ARRAY[{engine}, 0]::bigint[]");
    match name {
        "history by seq" | "history by ordinal" => format!("{dep}, {id}, 0, 100, {engine}"),
        "settle doubtful" => format!("{dep}, {ids}, ARRAY['x'], 1000000, {engine}"),
        "erase clear records" => format!("{dep}, NULL, NULL, {ids}, 100, {engine}"),
        "transport insert" => format!(
            "{dep}, {id}, now(), 'http.SENT', NULL, NULL, NULL, '{{}}', NULL, NULL, NULL, NULL, \
             NULL, NULL, FALSE, 0, NULL, {engine}, NULL, NULL, NULL, NULL, NULL"
        ),
        "media of an instance" | "erasure" => format!("{dep}, {id}, {engines}"),
        "across deployments of an instance" | "across rows of other engines" => {
            format!("{id}, {engines}")
        }
        "across rows elsewhere" => format!("{id}, {engine}"),
        "across marks without rows" => format!("{ids}, {engine}"),
        "media page" => format!("{dep}, 0, 604800, 1000, {engine}"),
        "age sweep" => format!("{dep}, 604800, 1000, {engine}"),
        other => panic!("no arguments for {other}"),
    }
}

fn statements() -> Vec<(String, String)> {
    let mut statements: Vec<(String, String)> = audit_instance_statements_sql()
        .into_iter()
        .map(|(name, statement)| (name.to_string(), statement))
        .collect();
    for (name, statement) in audit_across_instance_statements_sql() {
        let name = match name {
            "erasure" => name.to_string(),
            other => format!("across {other}"),
        };
        statements.push((name, statement));
    }
    statements.push(("history by ordinal".to_string(), history_by_ordinal_sql()));
    statements.push(("media page".to_string(), list_media_page_sql()));
    statements.push(("age sweep".to_string(), delete_expired_batch_sql()));
    statements
}

/// A batch of ten engine events of one instance.
fn batch(n: i32) -> Vec<AuditEventRow> {
    let instance = Uuid::new_v4();
    (0..10)
        .map(|i| AuditEventRow {
            deployment: dep_a(),
            instance_id: Some(instance),
            seq: n * 10 + i,
            at: now_micros(),
            event_type: "NODE_COMPLETED".to_owned(),
            node_id: None,
            diagnostic_code: None,
            diagnostic_json: None,
            payload_json: "{}".to_owned(),
            spool_ref: Some(format!("s:{n}:{i}")),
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
        .collect()
}

/// One row, twenty and five hundred, analyzed; the plans of a session that prepares then, and the
/// time of its inserts after the table has grown without another analysis.
#[ignore = "measurement"]
#[tokio::test]
async fn statements_prepared_on_a_small_table_keep_their_indexes() {
    for rows in [1, 20, 500] {
        let pool = fresh_audit_pool().await;
        sql(
            &pool,
            "ALTER TABLE audit_event SET (autovacuum_enabled = false)",
        )
        .await;
        fill(&pool, me().key(), 0xa, 1, rows).await;
        sql(
            &pool,
            &format!(
                "UPDATE audit_event SET deployment_id = '{}'; ANALYZE",
                dep_a().as_str()
            ),
        )
        .await;
        for (name, statement) in statements() {
            let found = scans(&pool, &name, &statement, &arguments(&name)).await;
            println!("{rows} rows | {name} | {found}");
        }

        // One connection, whose plans and those of its functions are made now.
        let one = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .expect("one connection");
        let store = PgAuditEventStore::new(one, me());
        for n in 0..8 {
            store.insert_shipped(&batch(n)).await.expect("ship");
        }
        sql(&pool, "ALTER TABLE audit_event DISABLE TRIGGER USER").await;
        sqlx::query(
            "INSERT INTO audit_event (deployment_id, instance_id, seq, ordinal, at, event_type, \
                                      payload_json, engine) \
             SELECT $1, md5('grown:' || (g / 10)::text)::uuid, g + 1000000, g % 10 + 1, now(), \
                    'NODE_COMPLETED', '{}', $2 FROM generate_series(1, 300000) g",
        )
        .bind(dep_a().as_str())
        .bind(me().key())
        .execute(&pool)
        .await
        .expect("grow");
        sql(&pool, "ALTER TABLE audit_event ENABLE TRIGGER USER").await;
        let mut taken = Vec::new();
        for n in 100..140 {
            let started = Instant::now();
            store.insert_shipped(&batch(n)).await.expect("ship");
            taken.push(started.elapsed());
        }
        println!(
            "{rows} rows | bulk insert of 10 after 300000 more rows | {}",
            spread(taken)
        );
        // An analysis, as autovacuum makes it, drops the plans made before.
        sql(&pool, "ANALYZE audit_event").await;
        let mut taken = Vec::new();
        for n in 200..240 {
            let started = Instant::now();
            store.insert_shipped(&batch(n)).await.expect("ship");
            taken.push(started.elapsed());
        }
        println!(
            "{rows} rows | bulk insert of 10 after the next analysis | {}",
            spread(taken)
        );
    }
}
