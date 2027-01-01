//! The engine database as the audit path sees it.
//!
//! Whether a step committed is asked of the database that ran it, by transaction id. An id means
//! something only to that database, and only while it still holds what it held then: a database
//! that was replaced, restored or that lost its last transactions can give the id out again. So a
//! step is marked with where it ran ([`StepMarkQuery`]), and this process remembers where the
//! server stood each time it opened a connection ([`StepDatabase::fell_behind`]).
//!
//! An error inside a step's transaction would break the step, and a privilege check does not show
//! whether a function raises one, so the optional members of the mark are tried by running them,
//! outside any step. Nothing about audit is written to this database.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use sqlx::postgres::PgPoolOptions;
use sqlx::{PgConnection, PgPool};
use sutra_channels::audit_attempts::{PreparedStep, StepDatabaseMark};
use sutra_persistence::PersistenceError;
use tracing::{debug, info};

const POSITION: &str = "pg_current_wal_insert_lsn()::text";
const TIMELINE: &str = "substr(pg_walfile_name(pg_current_wal_insert_lsn()), 1, 8)";
const SYSTEM: &str = "(SELECT system_identifier::text FROM pg_control_system())";
const ABSENT: &str = "NULL::text";

/// The statement that reads a step's mark, with only those members that this server answered.
#[derive(Clone)]
pub(crate) struct StepMarkQuery {
    timeline: bool,
    position: bool,
    system: bool,
}

impl StepMarkQuery {
    const ALL: StepMarkQuery = StepMarkQuery {
        timeline: true,
        position: true,
        system: true,
    };

    /// `timeline, position, system`, with `NULL` for a member that is left out.
    fn members(&self) -> String {
        let pick =
            |wanted: bool, expression: &'static str| if wanted { expression } else { ABSENT };
        format!(
            "{}, {}, {}",
            pick(self.timeline, TIMELINE),
            pick(self.position, POSITION),
            pick(self.system, SYSTEM)
        )
    }

    /// The id of the transaction open on `conn` and where it runs, in one statement.
    pub(crate) async fn read(&self, conn: &mut PgConnection) -> Result<PreparedStep, sqlx::Error> {
        let sql = format!("SELECT pg_current_xact_id()::text, {}", self.members());
        let (xid, timeline, position, system): (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
        ) = sqlx::query_as(&sql).fetch_one(conn).await?;
        Ok(PreparedStep {
            xid,
            mark: StepDatabaseMark {
                system,
                timeline,
                position,
            },
            since: Some(Instant::now()),
        })
    }
}

/// Where the server stood at one moment: its log position, and a transaction id it gave out then.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Sighting {
    position: Option<u64>,
    xid: u64,
}

impl Sighting {
    fn is_below(&self, other: &Sighting) -> bool {
        let position = matches!((self.position, other.position), (Some(a), Some(b)) if a < b);
        position || self.xid < other.xid
    }
}

/// Where the server stood each time this process opened a connection.
#[derive(Default)]
struct ServerSightings {
    /// The lowest position and transaction id since this process started.
    lowest: Option<Sighting>,
    /// The highest of both; prepared steps raise it too.
    highest: Option<Sighting>,
    /// Each sighting lower than `highest`, with when it was taken.
    steps_back: Vec<(Instant, Sighting)>,
}

/// Combine two sightings member by member; a position that is not known does not count.
fn combine(a: Sighting, b: Sighting, pick: fn(u64, u64) -> u64) -> Sighting {
    Sighting {
        position: match (a.position, b.position) {
            (Some(x), Some(y)) => Some(pick(x, y)),
            (x, y) => x.or(y),
        },
        xid: pick(a.xid, b.xid),
    }
}

impl ServerSightings {
    fn record(&mut self, at: Instant, seen: Sighting) {
        if self.highest.is_some_and(|highest| seen.is_below(&highest)) {
            self.steps_back.push((at, seen));
        }
        self.lowest = Some(match self.lowest {
            Some(lowest) => combine(lowest, seen, std::cmp::min),
            None => seen,
        });
        self.raise(seen);
    }

    fn raise(&mut self, seen: Sighting) {
        self.highest = Some(match self.highest {
            Some(highest) => combine(highest, seen, std::cmp::max),
            None => seen,
        });
    }

    fn fell_behind(&self, step: &PreparedStep) -> bool {
        let Ok(xid) = step.xid.parse::<u64>() else {
            return false;
        };
        let position = step.mark.position.as_deref().and_then(parse_position);
        let lost = |seen: &Sighting| {
            matches!((seen.position, position), (Some(a), Some(b)) if a < b) || seen.xid <= xid
        };
        match step.since {
            Some(since) => self
                .steps_back
                .iter()
                .any(|(at, seen)| *at > since && lost(seen)),
            None => self.lowest.as_ref().is_some_and(lost),
        }
    }
}

/// A log position (`high/low`, both hexadecimal) as a number.
fn parse_position(text: &str) -> Option<u64> {
    let (high, low) = text.split_once('/')?;
    let high = u64::from_str_radix(high, 16).ok()?;
    let low = u64::from_str_radix(low, 16).ok()?;
    Some((high << 32) | low)
}

/// The SQLSTATE of an error the server answered about the statement itself; `None` for a lost
/// connection or a server that is not serving.
fn refusal(error: &sqlx::Error) -> Option<String> {
    let code = error.as_database_error()?.code()?.into_owned();
    let gone = code.starts_with("08") || matches!(code.as_str(), "57P01" | "57P02" | "57P03");
    (!gone).then_some(code)
}

/// The engine database as the audit path sees it. One per process.
pub(crate) struct StepDatabase {
    /// Set once: a process that watches new connections makes this value before its pool.
    pool: OnceLock<PgPool>,
    query: Mutex<StepMarkQuery>,
    sightings: Mutex<ServerSightings>,
    /// The members are to be tried again before the next use.
    reprobe: AtomicBool,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl StepDatabase {
    fn empty() -> StepDatabase {
        StepDatabase {
            pool: OnceLock::new(),
            query: Mutex::new(StepMarkQuery::ALL),
            sightings: Mutex::default(),
            reprobe: AtomicBool::new(true),
        }
    }

    /// Without the hook: probes on first use and takes no sightings.
    #[cfg(test)]
    pub(crate) fn unobserved(pool: PgPool) -> Arc<StepDatabase> {
        let database = StepDatabase::empty();
        let _ = database.pool.set(pool);
        Arc::new(database)
    }

    /// For a process that watches its connections: [`Self::observe`] the pool options, then
    /// [`Self::bind`] the pool built from them.
    pub(crate) fn observed() -> Arc<StepDatabase> {
        Arc::new(StepDatabase::empty())
    }

    /// The pool whose connections this value watches.
    pub(crate) fn bind(&self, pool: PgPool) {
        let _ = self.pool.set(pool);
    }

    /// A hook for every new physical connection: probe on the first one, then read a sighting.
    /// Never fails the connection.
    ///
    /// The hook holds this value weakly. A pool owns its hooks and this value holds the pool
    /// ([`Self::bind`]), so a strong reference would keep both, and every open connection, for the
    /// life of the process. Once nobody else holds this value, nobody can ask it anything, and a
    /// new connection is not watched.
    pub(crate) fn observe(self: &Arc<Self>, options: PgPoolOptions) -> PgPoolOptions {
        let database = Arc::downgrade(self);
        options.after_connect(move |conn, _| {
            let database = database.upgrade();
            Box::pin(async move {
                if let Some(database) = database {
                    database.connected(conn).await;
                }
                Ok(())
            })
        })
    }

    async fn connected(&self, conn: &mut PgConnection) {
        if self.reprobe.swap(false, Ordering::AcqRel) {
            self.probe(conn).await;
        } else {
            // A connection may reach another server that answers less (a failover).
            let combined = format!("SELECT {}", self.query().members());
            if sqlx::query(&combined).fetch_one(&mut *conn).await.is_err() {
                self.probe(conn).await;
            }
        }
        self.sight(conn).await;
    }

    /// Run each optional member once on its own. A member the server refuses is left out.
    async fn probe(&self, conn: &mut PgConnection) {
        let before = self.query();
        let mut found = StepMarkQuery::ALL;
        for (name, expression, member, was_there) in [
            ("position", POSITION, &mut found.position, before.position),
            ("timeline", TIMELINE, &mut found.timeline, before.timeline),
            (
                "system identifier",
                SYSTEM,
                &mut found.system,
                before.system,
            ),
        ] {
            let sql = format!("SELECT {expression}");
            if let Err(e) = sqlx::query(&sql).fetch_one(&mut *conn).await {
                let Some(sqlstate) = refusal(&e) else {
                    // Nothing was learnt about the member: try again later.
                    self.reprobe.store(true, Ordering::Release);
                    return;
                };
                *member = false;
                if was_there {
                    info!(
                        member = name,
                        sqlstate,
                        "audit: the database does not give this part of a step's mark; steps are \
                         marked without it"
                    );
                }
            }
        }
        *lock(&self.query) = found;
    }

    /// Record where the server stands. A server in recovery is not recorded.
    ///
    /// The statement takes a transaction id of its own, because no function reads the next one:
    /// a snapshot's upper bound follows the last completed transaction, so beside an open step it
    /// would not be above the step's id. The transaction writes no data.
    async fn sight(&self, conn: &mut PgConnection) {
        let position = if self.query().position {
            "CASE WHEN pg_is_in_recovery() THEN NULL ELSE pg_current_wal_insert_lsn()::text END"
        } else {
            ABSENT
        };
        let sql = format!(
            "SELECT pg_is_in_recovery(), \
             CASE WHEN pg_is_in_recovery() THEN NULL ELSE pg_current_xact_id()::text END, \
             {position}"
        );
        let at = Instant::now();
        let row: Result<(bool, Option<String>, Option<String>), sqlx::Error> =
            sqlx::query_as(&sql).fetch_one(conn).await;
        match row {
            Ok((false, Some(xid), position)) => {
                if let Ok(xid) = xid.parse() {
                    let seen = Sighting {
                        position: position.as_deref().and_then(parse_position),
                        xid,
                    };
                    lock(&self.sightings).record(at, seen);
                }
            }
            Ok(_) => {}
            Err(e) => debug!(error = %e, "audit: where the server stands could not be read"),
        }
    }

    pub(crate) fn pool(&self) -> Option<&PgPool> {
        self.pool.get()
    }

    /// The gate's statement.
    pub(crate) fn query(&self) -> StepMarkQuery {
        lock(&self.query).clone()
    }

    /// The gate's statement failed: probe again before the next step opens its transaction.
    pub(crate) fn mark_failed(&self) {
        self.reprobe.store(true, Ordering::Release);
    }

    /// Try the members, if that is due. A database that does not answer leaves it due.
    pub(crate) async fn probe_if_needed(&self) {
        let Some(pool) = self.pool() else {
            return;
        };
        if !self.reprobe.swap(false, Ordering::AcqRel) {
            return;
        }
        match pool.acquire().await {
            Ok(mut conn) => self.probe(&mut conn).await,
            Err(e) => {
                debug!(error = %e, "audit: the database could not be probed");
                self.reprobe.store(true, Ordering::Release);
            }
        }
    }

    /// Where the server stands now, without a transaction id.
    pub(crate) async fn current_mark(&self) -> Result<StepDatabaseMark, PersistenceError> {
        self.probe_if_needed().await;
        let Some(pool) = self.pool() else {
            return Ok(StepDatabaseMark::default());
        };
        let sql = format!("SELECT {}", self.query().members());
        let (timeline, position, system): (Option<String>, Option<String>, Option<String>) =
            sqlx::query_as(&sql)
                .fetch_one(pool)
                .await
                .map_err(PersistenceError::db("audit step database mark"))?;
        Ok(StepDatabaseMark {
            system,
            timeline,
            position,
        })
    }

    /// The gate read this mark: it counts as the highest the server has stood.
    pub(crate) fn note_prepared(&self, step: &PreparedStep) {
        let Ok(xid) = step.xid.parse::<u64>() else {
            return;
        };
        lock(&self.sightings).raise(Sighting {
            position: step.mark.position.as_deref().and_then(parse_position),
            xid: xid.saturating_add(1),
        });
    }

    /// Whether the server lost what it held when `step` was prepared: a connection opened since
    /// saw a lower position than the step's, or was given a transaction id not above the step's.
    pub(crate) fn fell_behind(&self, step: &PreparedStep) -> bool {
        lock(&self.sightings).fell_behind(step)
    }
}

impl std::fmt::Debug for StepDatabase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StepDatabase")
    }
}

#[cfg(test)]
impl StepDatabase {
    /// Record that a connection was given the transaction id `xid`, as a new one records it.
    pub(crate) fn record_sighting(&self, xid: u64) {
        lock(&self.sightings).record(
            Instant::now(),
            Sighting {
                position: None,
                xid,
            },
        );
    }
}

/// `<system identifier>:<oid of the database>`; `None` when it cannot be read.
pub(crate) async fn engine_database_identity(pool: &PgPool) -> Option<String> {
    sqlx::query_scalar(
        "SELECT system_identifier::text || ':' || \
         (SELECT oid::text FROM pg_database WHERE datname = current_database()) \
         FROM pg_control_system()",
    )
    .fetch_one(pool)
    .await
    .ok()
}

/// Where the engine database's server is and since when it runs: its address, port and start
/// time. A copy of the database that runs beside its original answers from another place.
pub(crate) async fn engine_server_place(pool: &PgPool) -> Option<String> {
    sqlx::query_scalar(
        "SELECT COALESCE(host(inet_server_addr()), 'local') || ':' || \
                COALESCE(inet_server_port()::text, '') || ' ' || pg_postmaster_start_time()::text",
    )
    .fetch_one(pool)
    .await
    .ok()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::audit_recovery::tests::{connect, fresh_database, server_port, start_server};
    use crate::audit_recovery::{decide_step, StepVerdict, UndecidedReason};

    fn step(xid: &str, position: &str, since: Option<Instant>) -> PreparedStep {
        PreparedStep {
            xid: xid.to_string(),
            mark: StepDatabaseMark {
                position: Some(position.to_string()),
                ..Default::default()
            },
            since,
        }
    }

    fn seen(position: u64, xid: u64) -> Sighting {
        Sighting {
            position: Some(position),
            xid,
        }
    }

    #[test]
    fn a_server_that_stood_lower_has_lost_the_step() {
        let start = Instant::now();
        let at = |ms: u64| start + Duration::from_millis(ms);

        // Read back from the spool: whatever this process has seen counts.
        let database = StepDatabase::observed();
        let recovered = step("100", "0/500", None);
        assert!(!database.fell_behind(&recovered), "nothing seen yet");
        lock(&database.sightings).record(at(0), seen(0x600, 101));
        assert!(!database.fell_behind(&recovered));
        lock(&database.sightings).record(at(1), seen(0x400, 200));
        assert!(database.fell_behind(&recovered), "a lower position");
        assert!(database.fell_behind(&step("200", "0/100", None)), "an id");

        // Prepared by this process: only what was seen afterwards counts.
        let database = StepDatabase::observed();
        lock(&database.sightings).record(at(0), seen(0x100, 50));
        let prepared = step("100", "0/500", Some(at(10)));
        database.note_prepared(&prepared);
        assert!(
            !database.fell_behind(&prepared),
            "what was seen before does not count"
        );
        // Others writing to the server only move it on.
        lock(&database.sightings).record(at(20), seen(0x900, 140));
        assert!(!database.fell_behind(&prepared));
        lock(&database.sightings).record(at(30), seen(0x450, 141));
        assert!(database.fell_behind(&prepared), "a lower position");

        let database = StepDatabase::observed();
        database.note_prepared(&prepared);
        lock(&database.sightings).record(at(20), seen(0x900, 100));
        assert!(database.fell_behind(&prepared), "the id is given out again");

        assert_eq!(parse_position("16/B374D848"), Some(0x16_B374_D848));
        assert_eq!(parse_position("none"), None);
    }

    /// What a step does with the gate's statement, without the gate: read the mark inside a
    /// transaction and commit.
    async fn run_step(database: &StepDatabase) -> Result<PreparedStep, sqlx::Error> {
        let mut tx = database.pool().expect("pool").begin().await?;
        let step = database.query().read(&mut tx).await?;
        tx.commit().await?;
        Ok(step)
    }

    /// A fresh database, and a plain role's pool on it.
    async fn database_with_role(role: &str) -> (PgPool, PgPool) {
        let (superuser, name) = fresh_database().await;
        // Roles belong to the cluster: each test names its own.
        sqlx::query(&format!("CREATE ROLE {role} LOGIN PASSWORD 'postgres'"))
            .execute(&superuser)
            .await
            .expect("role");
        let pool = connect(server_port(), role, &name).await;
        (superuser, pool)
    }

    async fn execute(pool: &PgPool, sql: &str) {
        sqlx::query(sql).execute(pool).await.expect(sql);
    }

    async fn marked(pool: &PgPool) -> StepDatabaseMark {
        let database = StepDatabase::unobserved(pool.clone());
        database.probe_if_needed().await;
        run_step(&database).await.expect("the step commits").mark
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "docker"]
    async fn a_member_the_server_refuses_is_left_out() {
        let (_superuser, pool) = database_with_role("mark_all").await;
        let mark = marked(&pool).await;
        assert!(mark.system.is_some() && mark.timeline.is_some() && mark.position.is_some());

        let (superuser, pool) = database_with_role("mark_no_system").await;
        execute(
            &superuser,
            "REVOKE EXECUTE ON FUNCTION pg_control_system() FROM PUBLIC",
        )
        .await;
        let mark = marked(&pool).await;
        assert_eq!(mark.system, None);
        assert!(mark.timeline.is_some() && mark.position.is_some());

        let (superuser, pool) = database_with_role("mark_no_position").await;
        execute(
            &superuser,
            "REVOKE EXECUTE ON FUNCTION pg_current_wal_insert_lsn() FROM PUBLIC",
        )
        .await;
        let mark = marked(&pool).await;
        assert_eq!((mark.position, mark.timeline), (None, None));
        assert!(mark.system.is_some());

        let (superuser, pool) = database_with_role("mark_no_timeline").await;
        execute(
            &superuser,
            "REVOKE EXECUTE ON FUNCTION pg_walfile_name(pg_lsn) FROM PUBLIC",
        )
        .await;
        let mark = marked(&pool).await;
        assert_eq!(mark.timeline, None);
        assert!(mark.system.is_some() && mark.position.is_some());

        // The role may call it, and it raises.
        let (superuser, name) = fresh_database().await;
        execute(
            &superuser,
            "CREATE ROLE mark_raising LOGIN PASSWORD 'postgres'",
        )
        .await;
        execute(&superuser, "CREATE SCHEMA shadow").await;
        execute(
            &superuser,
            "CREATE FUNCTION shadow.pg_walfile_name(pg_lsn) RETURNS text LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'not offered here'; END $$",
        )
        .await;
        execute(&superuser, "GRANT USAGE ON SCHEMA shadow TO mark_raising").await;
        execute(
            &superuser,
            &format!("ALTER DATABASE {name} SET search_path = shadow, pg_catalog, public"),
        )
        .await;
        let pool = connect(server_port(), "mark_raising", &name).await;
        let mark = marked(&pool).await;
        assert_eq!(mark.timeline, None);
        assert!(mark.system.is_some() && mark.position.is_some());

        // Revoked while the engine runs: the step fails once and commits at its second run.
        let (superuser, pool) = database_with_role("mark_revoked_live").await;
        let database = StepDatabase::unobserved(pool);
        database.probe_if_needed().await;
        assert!(run_step(&database)
            .await
            .expect("first step")
            .mark
            .system
            .is_some());
        execute(
            &superuser,
            "REVOKE EXECUTE ON FUNCTION pg_control_system() FROM PUBLIC",
        )
        .await;
        run_step(&database)
            .await
            .expect_err("the statement fails inside the step");
        database.mark_failed();
        database.probe_if_needed().await;
        let step = run_step(&database).await.expect("the second run commits");
        assert_eq!(step.mark.system, None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "docker"]
    async fn a_new_connection_takes_a_sighting_and_the_database_has_an_identity() {
        let (_superuser, name) = fresh_database().await;
        let database = StepDatabase::observed();
        let pool = database
            .observe(PgPoolOptions::new().max_connections(2))
            .connect(&format!(
                "postgres://postgres:postgres@127.0.0.1:{}/{name}",
                server_port()
            ))
            .await
            .expect("observed pool");
        database.bind(pool.clone());
        assert!(lock(&database.sightings).lowest.is_some());

        let step = run_step(&database).await.expect("step");
        database.note_prepared(&step);
        assert!(!database.fell_behind(&step));

        let identity = engine_database_identity(&pool).await.expect("identity");
        let (system, oid) = identity.split_once(':').expect("two parts");
        assert_eq!(Some(system), step.mark.system.as_deref());
        assert!(oid.parse::<u32>().is_ok(), "{identity}");
    }

    /// A database as a process that watches its connections has it, on a pool of `size`.
    async fn watched(port: u16, size: u32) -> (Arc<StepDatabase>, PgPool) {
        let database = StepDatabase::observed();
        let pool = database
            .observe(PgPoolOptions::new().max_connections(size))
            .connect(&format!(
                "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
            ))
            .await
            .expect("observed pool");
        database.bind(pool.clone());
        (database, pool)
    }

    async fn verdict(database: &StepDatabase, step: &PreparedStep) -> StepVerdict {
        let now = database.current_mark().await.expect("current mark");
        decide_step(Some(database), &now, step, Instant::now()).await
    }

    /// The verdicts on a step while a connection is opened beside it, and once it has ended.
    /// `restarted` is a process that reads the step back and connects while it is still open.
    async fn open_step(port: u16, restarted: bool, commit: bool) -> [StepVerdict; 2] {
        let (database, pool) = watched(port, 2).await;
        let mut tx = pool.begin().await.expect("begin");
        let mut step = database.query().read(&mut tx).await.expect("mark");
        database.note_prepared(&step);
        let (resolver, resolver_pool) = if restarted {
            step.since = None;
            watched(port, 2).await
        } else {
            // The first connection is held by the step, so this opens the second.
            drop(pool.acquire().await.expect("second connection"));
            (Arc::clone(&database), pool.clone())
        };
        let open = verdict(&resolver, &step).await;
        if commit {
            tx.commit().await.expect("commit");
        } else {
            tx.rollback().await.expect("rollback");
        }
        let ended = verdict(&resolver, &step).await;
        resolver_pool.close().await;
        pool.close().await;
        [open, ended]
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "docker"]
    async fn a_step_open_while_a_connection_opens_is_decided() {
        use StepVerdict::{Aborted, Committed, Pending};
        // A server of its own: nothing else completes a transaction while a step is open.
        let (server, port) = start_server();
        let found = [
            open_step(port, false, true).await,
            open_step(port, true, true).await,
            open_step(port, false, false).await,
            open_step(port, true, false).await,
        ];
        // A blocking container handle must be dropped off the runtime.
        std::thread::spawn(move || drop(server))
            .join()
            .expect("drop");
        assert_eq!(
            found,
            [
                [Pending, Committed],
                [Pending, Committed],
                [Pending, Aborted],
                [Pending, Aborted],
            ],
            "this process committing, a restarted one committing, then both rolling back; \
             behind would be {:?}",
            StepVerdict::Undecidable(UndecidedReason::Behind)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "docker"]
    async fn a_step_the_server_lost_in_a_crash_is_behind() {
        // A server of its own: the crash takes every connection to it down.
        let (server, port) = start_server();
        let (database, pool) = watched(port, 2).await;
        let superuser = connect(port, "postgres", "postgres").await;
        let writers = PgPoolOptions::new()
            .max_connections(5)
            .connect(&format!(
                "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
            ))
            .await
            .expect("writers");
        // All are open before the first id is given out, so nothing logs a higher one.
        let mut open = Vec::new();
        for _ in 0..5 {
            open.push(writers.begin().await.expect("begin"));
        }
        let mut last = None;
        for tx in &mut open {
            let step = database.query().read(tx).await.expect("mark");
            database.note_prepared(&step);
            last = Some(step);
        }
        let highest = last.expect("five steps");
        let mut unplaced = highest.clone();
        unplaced.mark.position = None;
        assert!(
            !database.fell_behind(&highest),
            "the server has lost nothing"
        );

        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *open[0])
            .await
            .expect("backend");
        // The server ends every connection, this one included, and recovers from its log.
        let _ = sqlx::query(&format!("COPY (SELECT 1) TO PROGRAM 'kill -9 {pid}'"))
            .execute(&superuser)
            .await;
        drop(open);

        let started = Instant::now();
        // The pool drops its dead connection and opens a new one, which is observed.
        while !database.fell_behind(&highest) {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "no connection after the crash saw the step lost"
            );
            let _ = pool.acquire().await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(database.fell_behind(&unplaced), "by the id alone");

        // A restarted process, for a step read back from the spool.
        let (restarted, restarted_pool) = watched(port, 2).await;
        for mut step in [highest, unplaced] {
            step.since = None;
            assert!(restarted.fell_behind(&step), "{step:?}");
        }

        restarted_pool.close().await;
        writers.close().await;
        superuser.close().await;
        pool.close().await;
        std::thread::spawn(move || drop(server))
            .join()
            .expect("drop");
    }
}
