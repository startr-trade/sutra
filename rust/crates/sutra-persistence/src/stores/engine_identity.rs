//! The name of an engine database (`engine_identity`, V1501), which the audit store marks its rows
//! with.
//!
//! The server identity (system identifier and database oid) is the same after a restart, a failover
//! and a restore from a base backup, and changes when the database is dumped and loaded or moved to
//! a new major version. It cannot be read everywhere. So the database keeps its own name: the
//! server identity it first had, or a random one, and a new one when it finds itself elsewhere.

use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::{PersistenceError, Result};

/// The current name of an engine database and the names it had before.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineIdentity {
    pub name: String,
    pub former: Vec<String>,
}

/// The current entry of the table.
#[derive(Debug, Clone, PartialEq, Eq)]
struct StoredIdentity {
    name: String,
    server: Option<String>,
}

/// What to do with the table, given its current entry and the server identity read.
#[derive(Debug, Clone, PartialEq, Eq)]
enum IdentityStep {
    /// The stored name stands.
    Keep,
    /// No entry: the server identity becomes the name.
    TakeServer(String),
    /// No entry and no server identity: a random name.
    TakeRandom,
    /// The entry has no server identity yet: store it beside the name.
    NoteServer(String),
    /// The database is elsewhere: leave the name and take the server identity.
    Move(String),
}

fn decide(current: Option<&StoredIdentity>, server: Option<&str>) -> IdentityStep {
    match (current, server) {
        (None, Some(server)) => IdentityStep::TakeServer(server.to_owned()),
        (None, None) => IdentityStep::TakeRandom,
        (Some(_), None) => IdentityStep::Keep,
        (Some(current), Some(server)) => match current.server.as_deref() {
            None => IdentityStep::NoteServer(server.to_owned()),
            Some(stored) if stored == server => IdentityStep::Keep,
            Some(_) => IdentityStep::Move(server.to_owned()),
        },
    }
}

const SQL_CURRENT: &str =
    "SELECT engine_database, server_identity FROM engine_identity WHERE left_at IS NULL";

const SQL_FORMER: &str = "SELECT engine_database FROM engine_identity \
     WHERE left_at IS NOT NULL ORDER BY left_at, engine_database";

/// A name the database had before is taken up again.
const SQL_TAKE: &str = "INSERT INTO engine_identity (engine_database, server_identity) \
     VALUES ($1, $2) ON CONFLICT (engine_database) \
     DO UPDATE SET server_identity = EXCLUDED.server_identity, taken_at = now(), left_at = NULL";

const SQL_LEAVE: &str = "UPDATE engine_identity SET left_at = now() WHERE left_at IS NULL";

const SQL_NOTE_SERVER: &str =
    "UPDATE engine_identity SET server_identity = $1 WHERE left_at IS NULL";

/// The table of the names of one engine database.
#[derive(Debug, Clone)]
pub struct PgEngineIdentityStore {
    pool: PgPool,
}

impl PgEngineIdentityStore {
    /// Wraps a pool of the engine database.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// The name of this database, given its server identity when that can be read. Writes only
    /// when the table has to change, in one transaction under an advisory lock that reads the entry
    /// again, so replicas that start together agree.
    pub async fn settle(&self, server: Option<&str>) -> Result<EngineIdentity> {
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(PersistenceError::db("engine_identity connection"))?;
        let current = current(&mut conn).await?;
        if decide(current.as_ref(), server) == IdentityStep::Keep {
            if let Some(current) = current {
                return identity(&mut conn, current.name).await;
            }
        }
        drop(conn);

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(PersistenceError::db("engine_identity begin"))?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('engine_identity', 0))")
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("engine_identity lock"))?;
        let stored = self::current(&mut tx).await?;
        let step = decide(stored.as_ref(), server);
        let name = match (&step, stored) {
            (IdentityStep::TakeServer(server), _) => {
                take(&mut tx, server, Some(server)).await?;
                server.clone()
            }
            (IdentityStep::TakeRandom, _) => {
                let name = format!("db:{}", Uuid::new_v4());
                take(&mut tx, &name, None).await?;
                name
            }
            (IdentityStep::Move(server), _) => {
                sqlx::query(SQL_LEAVE)
                    .execute(&mut *tx)
                    .await
                    .map_err(PersistenceError::db("engine_identity leave"))?;
                take(&mut tx, server, Some(server)).await?;
                server.clone()
            }
            (IdentityStep::NoteServer(server), Some(stored)) => {
                sqlx::query(SQL_NOTE_SERVER)
                    .bind(server)
                    .execute(&mut *tx)
                    .await
                    .map_err(PersistenceError::db("engine_identity note server"))?;
                stored.name
            }
            (IdentityStep::Keep, Some(stored)) => stored.name,
            (IdentityStep::Keep | IdentityStep::NoteServer(_), None) => {
                return Err(PersistenceError::InvalidArgument(
                    "engine_identity has no current entry to keep".to_owned(),
                ));
            }
        };
        let identity = identity(&mut tx, name).await?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("engine_identity commit"))?;
        Ok(identity)
    }
}

async fn current(conn: &mut PgConnection) -> Result<Option<StoredIdentity>> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(SQL_CURRENT)
        .fetch_optional(conn)
        .await
        .map_err(PersistenceError::db("engine_identity read"))?;
    Ok(row.map(|(name, server)| StoredIdentity { name, server }))
}

async fn identity(conn: &mut PgConnection, name: String) -> Result<EngineIdentity> {
    let former: Vec<String> = sqlx::query_scalar(SQL_FORMER)
        .fetch_all(conn)
        .await
        .map_err(PersistenceError::db("engine_identity former names"))?;
    Ok(EngineIdentity { name, former })
}

async fn take(conn: &mut PgConnection, name: &str, server: Option<&str>) -> Result<()> {
    sqlx::query(SQL_TAKE)
        .bind(name)
        .bind(server)
        .execute(conn)
        .await
        .map_err(PersistenceError::db("engine_identity take a name"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_name_of_an_engine_database_is_decided() {
        let stored = |server: Option<&str>| StoredIdentity {
            name: "kept".to_owned(),
            server: server.map(str::to_owned),
        };
        assert_eq!(
            decide(None, Some("s:1")),
            IdentityStep::TakeServer("s:1".to_owned())
        );
        assert_eq!(decide(None, None), IdentityStep::TakeRandom);
        for current in [stored(None), stored(Some("s:1"))] {
            assert_eq!(decide(Some(&current), None), IdentityStep::Keep);
        }
        assert_eq!(
            decide(Some(&stored(Some("s:1"))), Some("s:1")),
            IdentityStep::Keep
        );
        assert_eq!(
            decide(Some(&stored(None)), Some("s:1")),
            IdentityStep::NoteServer("s:1".to_owned())
        );
        assert_eq!(
            decide(Some(&stored(Some("s:1"))), Some("s:2")),
            IdentityStep::Move("s:2".to_owned())
        );
    }
}
