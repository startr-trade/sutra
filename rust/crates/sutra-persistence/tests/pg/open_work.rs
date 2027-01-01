//! The open-work read: that it goes by the index of open instances.

use std::time::Instant;

use sqlx::PgPool;
use sutra_persistence::stores::{
    open_instance_counts_sql, open_instance_page_sql, InstanceState, InstanceStore,
    PgInstanceStore, PgOpenWorkStore,
};
use uuid::Uuid;

use crate::fixture::{dep_a, fresh_pool};

#[ignore = "docker"]
#[tokio::test]
async fn open_work_is_read_by_index() {
    let pool = fresh_pool().await;
    let dep = dep_a();
    for statement in [
        "INSERT INTO instance_state (deployment_id, instance_id, serialised, terminal_at) \
         SELECT $1, gen_random_uuid(), ''::bytea, now() FROM generate_series(1, 50000)",
        "INSERT INTO instance_state (deployment_id, instance_id, serialised) \
         SELECT $1, gen_random_uuid(), ''::bytea FROM generate_series(1, 100)",
    ] {
        sqlx::query(statement)
            .bind(dep.as_str())
            .execute(&pool)
            .await
            .expect("rows");
    }
    sqlx::raw_sql("ANALYZE instance_state; ANALYZE waiting_event")
        .execute(&pool)
        .await
        .expect("analyze");

    let literal = format!("'{}'", dep.as_str());
    for (statement, arguments) in [
        (open_instance_counts_sql(), literal.clone()),
        (open_instance_page_sql(), format!("{literal}, NULL, 101")),
    ] {
        let mut tx = pool.begin().await.expect("begin");
        sqlx::raw_sql(&format!(
            "PREPARE planned AS {statement}; SET LOCAL plan_cache_mode = force_generic_plan"
        ))
        .execute(&mut *tx)
        .await
        .expect("prepare");
        let plan: Vec<String> =
            sqlx::query_scalar(&format!("EXPLAIN EXECUTE planned({arguments})"))
                .fetch_all(&mut *tx)
                .await
                .expect("plan");
        sqlx::raw_sql("DEALLOCATE planned")
            .execute(&mut *tx)
            .await
            .expect("deallocate");
        let plan = plan.join("\n");
        assert!(plan.contains("instance_state_live"), "{plan}");
        assert!(!plan.contains("Seq Scan on instance_state"), "{plan}");
    }

    let work = PgOpenWorkStore::new(pool)
        .read(&dep, None)
        .await
        .expect("counts");
    assert_eq!((work.open, work.failed), (100, 100));
}

/// Instances each lane steps in one round, and the steps of each.
const INSTANCES: usize = 200;
const STEPS: usize = 5;

/// Steps per second of `lanes` lanes that each claim, write and release instances of their own.
async fn step_rate(pool: &PgPool, lanes: usize) -> f64 {
    let started = Instant::now();
    let tasks: Vec<_> = (0..lanes)
        .map(|lane| {
            let store = PgInstanceStore::new(pool.clone());
            tokio::spawn(async move {
                let dep = dep_a();
                let owner = format!("lane-{lane}");
                let states: Vec<InstanceState> = (0..INSTANCES)
                    .map(|_| InstanceState {
                        instance_id: Uuid::new_v4(),
                        serialised: vec![7; 600],
                    })
                    .collect();
                for _ in 0..STEPS {
                    for state in &states {
                        store.persist(&dep, state).await.expect("persist");
                        store
                            .claim(&dep, state.instance_id, &owner)
                            .await
                            .expect("claim");
                        store
                            .release(&dep, state.instance_id, &owner)
                            .await
                            .expect("release");
                    }
                }
            })
        })
        .collect();
    for task in tasks {
        task.await.expect("lane");
    }
    (lanes * INSTANCES * STEPS) as f64 / started.elapsed().as_secs_f64()
}

fn median(mut rates: Vec<f64>) -> f64 {
    rates.sort_by(f64::total_cmp);
    rates[rates.len() / 2]
}

/// The cost of the index of open instances on the writes of a step. A measurement: run it in a
/// release build, on a machine that does nothing else.
#[ignore = "measurement"]
#[tokio::test(flavor = "multi_thread")]
async fn step_rate_with_and_without_the_live_index() {
    const CREATE: &str = "CREATE INDEX instance_state_live ON instance_state \
                          (deployment_id, instance_id) WHERE terminal_at IS NULL";
    let pool = fresh_pool().await;
    for lanes in [1, 4] {
        let (mut with, mut without) = (Vec::new(), Vec::new());
        for round in 0..5 {
            // The order alternates, so that a drift of the machine counts for neither.
            for indexed in [round % 2 == 0, round % 2 != 0] {
                sqlx::raw_sql("DROP INDEX IF EXISTS instance_state_live")
                    .execute(&pool)
                    .await
                    .expect("drop");
                sqlx::raw_sql("TRUNCATE instance_state")
                    .execute(&pool)
                    .await
                    .expect("truncate");
                if indexed {
                    sqlx::raw_sql(CREATE).execute(&pool).await.expect("index");
                }
                sqlx::raw_sql("CHECKPOINT")
                    .execute(&pool)
                    .await
                    .expect("checkpoint");
                let rate = step_rate(&pool, lanes).await;
                if indexed {
                    with.push(rate);
                } else {
                    without.push(rate);
                }
            }
        }
        let (with, without) = (median(with), median(without));
        println!(
            "lanes {lanes}: {without:.0} steps/s without V407, {with:.0} with, {:+.1} %",
            (with / without - 1.0) * 100.0
        );
    }
}
