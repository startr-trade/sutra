//! Which engine this process writes and reads audit rows for.
//!
//! The owner of a row is derived from the name of the engine database. That name is kept in the
//! engine database itself (`engine_identity`); where the table cannot be used, the server identity
//! stands in for it.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::PgPool;
use sutra_channels::Diagnostic;
use sutra_persistence::scope::AuditOwner;
use sutra_persistence::stores::{EngineIdentity, PgEngineIdentityStore};
use tokio::sync::Mutex;
use tracing::warn;

use crate::step_database::{engine_database_identity, engine_server_place};

/// Neither the table of names nor the server identity can be read.
pub const AUDIT_ENGINE_UNKNOWN: &str = "SUTRA.AUDIT.ENGINE_UNKNOWN";

/// Two servers use one engine database name in turn.
pub const AUDIT_ENGINE_NAME_SHARED: &str = "SUTRA.AUDIT.ENGINE_NAME_SHARED";

/// How long a name read is used before it is read again.
const NAME_FRESH: Duration = Duration::from_secs(60 * 60);

/// How often an engine says that it is there.
const HEARTBEAT: Duration = Duration::from_secs(10 * 60);

/// How often a shared name is reported while it lasts.
const SHARED_REPEAT: Duration = Duration::from_secs(60 * 60);

#[derive(Default)]
struct Known {
    identity: Option<(Instant, EngineIdentity)>,
    /// The names entered in the audit database by this process.
    entered: HashSet<String>,
    grant_reported: bool,
}

/// Which engine this process writes and reads audit rows for.
#[derive(Clone)]
pub struct AuditIdentity {
    engine: PgPool,
    audit: PgPool,
    known: Arc<Mutex<Known>>,
}

impl AuditIdentity {
    /// Over a pool of the engine database and one of the audit database.
    pub fn new(engine: PgPool, audit: PgPool) -> AuditIdentity {
        AuditIdentity {
            engine,
            audit,
            known: Arc::default(),
        }
    }

    /// The pool of the audit database.
    pub(crate) fn audit_pool(&self) -> &PgPool {
        &self.audit
    }

    /// Whether the engine database has a name, without asking the audit database: the check of
    /// the start, which must not depend on that database answering.
    pub(crate) async fn name_known(&self) -> Result<(), Diagnostic> {
        let mut known = self.known.lock().await;
        self.identity(&mut known).await.map(drop)
    }

    /// The owner; read again when older than an hour, the last one while the engine database does
    /// not answer. A name not used before is entered with `audit_engine_seen` first; an error
    /// there is returned.
    pub async fn owner(&self) -> Result<AuditOwner, Diagnostic> {
        let mut known = self.known.lock().await;
        let identity = self.identity(&mut known).await?;
        let owner = AuditOwner::of(&identity.name);
        if !known.entered.contains(&identity.name) {
            self.seen(owner, &identity.name).await?;
            known.entered.insert(identity.name);
        }
        Ok(owner)
    }

    /// The keys of the names the engine database had before, as last read.
    pub async fn former(&self) -> Vec<String> {
        let mut known = self.known.lock().await;
        self.identity(&mut known)
            .await
            .map(|identity| identity.former)
            .unwrap_or_default()
    }

    /// Every ten minutes until aborted: `audit_engine_seen`, with the address and start time of the
    /// engine database's server. An answer of `true` is reported with
    /// `SUTRA.AUDIT.ENGINE_NAME_SHARED`, once an hour.
    pub fn spawn_heartbeat(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticks = tokio::time::interval(HEARTBEAT);
            let mut reported: Option<Instant> = None;
            loop {
                ticks.tick().await;
                if let Err(d) = self.owner().await {
                    warn!(code = %d.code, error = %d.message, "audit: the engine's name is unknown");
                    continue;
                }
                let name = {
                    let known = self.known.lock().await;
                    known.identity.as_ref().map(|(_, i)| i.name.clone())
                };
                let Some(name) = name else { continue };
                match self.seen(AuditOwner::of(&name), &name).await {
                    Ok(true) if reported.is_none_or(|at| at.elapsed() >= SHARED_REPEAT) => {
                        reported = Some(Instant::now());
                        warn!(
                            code = AUDIT_ENGINE_NAME_SHARED,
                            engine_database = %name,
                            "two servers use one engine database name in turn: a copy of the \
                             engine database runs beside its original, and each acts on the other's \
                             audit records; give the copy an audit database of its own"
                        );
                    }
                    Ok(_) => {}
                    Err(d) => warn!(error = %d.message, "audit: the engine was not noted"),
                }
            }
        })
    }

    async fn seen(&self, owner: AuditOwner, name: &str) -> Result<bool, Diagnostic> {
        let place = engine_server_place(&self.engine).await;
        sqlx::query_scalar("SELECT audit_engine_seen($1, $2, $3)")
            .bind(owner.key())
            .bind(name)
            .bind(place)
            .fetch_one(&self.audit)
            .await
            .map_err(|e| {
                Diagnostic::error(
                    sutra_channels::AUDIT_SINK_WRITE_FAILED,
                    format!("the engine '{name}' could not be entered in the audit database: {e}"),
                )
            })
    }

    async fn identity(&self, known: &mut Known) -> Result<EngineIdentity, Diagnostic> {
        if let Some((read, identity)) = &known.identity {
            if read.elapsed() < NAME_FRESH {
                return Ok(identity.clone());
            }
        }
        let server = engine_database_identity(&self.engine).await;
        let table = PgEngineIdentityStore::new(self.engine.clone())
            .settle(server.as_deref())
            .await;
        let identity = match (table, server) {
            (Ok(identity), _) => identity,
            // The name read last stands while the engine database does not answer.
            (Err(e), server) => match (&known.identity, server) {
                (Some((_, last)), _) => return Ok(last.clone()),
                (None, Some(name)) => {
                    if !known.grant_reported {
                        known.grant_reported = true;
                        warn!(
                            error = %e,
                            "audit: the table engine_identity cannot be used, so the server \
                             identity names this engine database; grant SELECT, INSERT and UPDATE \
                             on engine_identity to the engine's role"
                        );
                    }
                    EngineIdentity {
                        name,
                        former: Vec::new(),
                    }
                }
                (None, None) => {
                    return Err(Diagnostic::error(
                        AUDIT_ENGINE_UNKNOWN,
                        format!(
                            "the name of the engine database cannot be read: {e}; grant SELECT, \
                             INSERT and UPDATE on engine_identity to the engine's role"
                        ),
                    ))
                }
            },
        };
        known.identity = Some((Instant::now(), identity.clone()));
        Ok(identity)
    }
}
