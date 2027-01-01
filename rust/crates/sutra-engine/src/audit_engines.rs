//! Audit rows that no engine of this database reads: rows without an engine, which versions before
//! 0.9.4 wrote, and rows of an engine that is gone or has been renamed.
//!
//! Three things act on them: the setting `sutra.audit.sql.adopt-unowned`
//! ([`UnownedAdoption`]), the warnings of the terminal sweeper's lease holder, and the routes
//! under `/admin/audit/engines` ([`list`], [`adopt_former`], [`remove`]).

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use axum::Json;
use serde_json::{json, Value};
use sutra_channels::audit_spool::AuditSpoolSender;
use sutra_channels::AuditEvent;
use sutra_executor::DeploymentId;
use sutra_persistence::scope::AuditOwner;
use sutra_persistence::stores::{
    AdoptionRefusal, AdoptionStep, EngineEntry, EngineRange, EngineRows, PgAuditAcrossStore,
    RouteStep, AUDIT_ENGINE_GONE_AFTER,
};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tracing::{info, warn};

use crate::audit_owner::AuditIdentity;

/// Audit records without an engine, or of an engine that is gone, are left out.
pub(crate) const ROWS_WITHOUT_ENGINE: &str = "SUTRA.AUDIT.ROWS_WITHOUT_ENGINE";
/// The setting is on and the adoption may not run yet.
pub(crate) const ADOPTION_REFUSED: &str = "SUTRA.AUDIT.ADOPTION_REFUSED";
/// The setting is on although the adoption is done.
pub(crate) const ADOPTION_SETTING_UNUSED: &str = "SUTRA.AUDIT.ADOPTION_SETTING_UNUSED";
/// Rows of a former name of this engine database are there.
pub(crate) const ENGINE_MOVED: &str = "SUTRA.AUDIT.ENGINE_MOVED";
/// The refusal of a route for an engine that runs, or ran lately.
pub(crate) const ENGINE_IN_USE: &str = "SUTRA.ADMIN.AUDIT.ENGINE_IN_USE";

/// The audit event of rows that got another engine.
const ROWS_ADOPTED: &str = "SUTRA.AUDIT.ROWS_ADOPTED";
/// The audit event of rows removed with their engine.
const ROWS_REMOVED: &str = "SUTRA.AUDIT.ROWS_REMOVED";
/// The configuration key of the adoption.
const SETTING_KEY: &str = "sutra.audit.sql.adopt-unowned";

/// Rows counted for each engine before the count is reported as capped.
const COUNT_CAP: u64 = 100_000;
/// Rows one transaction changes.
const BATCH: i64 = 2000;
/// The pause between two batches.
const BATCH_PAUSE: Duration = Duration::from_millis(20);
/// The pause after a batch whose rows other transactions held.
const HELD_PAUSE: Duration = Duration::from_secs(1);
/// How long one call of a route changes rows.
const ROUTE_BUDGET: Duration = Duration::from_secs(20);
/// How often an unchanged refusal is reported again.
const REFUSAL_REPEAT: Duration = Duration::from_secs(24 * 60 * 60);

/// What the routes and their answers need of the configuration.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct AuditRowSettings {
    /// `sutra.audit.sql.adopt-unowned`.
    pub(crate) adopt_unowned: bool,
    /// `sutra.audit.retention`.
    pub(crate) retention: Option<Duration>,
}

/// Where the events of an adoption or a removal go: the spool, once for each audit store.
#[derive(Clone)]
pub(crate) struct AuditRowEvents {
    pub(crate) spool: AuditSpoolSender,
    /// The sink of every store.
    pub(crate) sinks: Vec<String>,
}

impl AuditRowEvents {
    /// Appends one event under the system deployment to every store and waits for its sync.
    async fn append(&self, event_type: &str, detail: &Value) -> Result<(), String> {
        let at = OffsetDateTime::now_utc()
            .format(&Rfc3339)
            .unwrap_or_default();
        for sink in &self.sinks {
            self.spool.append(AuditEvent {
                sink: sink.clone(),
                deployment_id: DeploymentId::system().value().to_string(),
                at: at.clone(),
                event_type: event_type.to_string(),
                diagnostic_json: Some(detail.to_string()),
                payload_json: "{}".to_string(),
                ..Default::default()
            });
        }
        self.spool.barrier().await.map_err(|e| e.to_string())
    }
}

/// Whether a later call of [`UnownedAdoption::run_once`] has work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdoptionPass {
    Done,
    /// Ask again in ten minutes.
    Again,
}

/// What a pass does, decided without a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdoptionAction {
    /// The setting is off: the rows stay as they are.
    LeaveOut {
        reopen: bool,
        warn: bool,
    },
    /// The setting is on and the adoption has been completed before.
    Unused,
    Refuse,
    Adopt,
}

/// What to do, without a database.
fn decide(
    setting: bool,
    done_at: Option<OffsetDateTime>,
    rows: u64,
    refusals: &[AdoptionRefusal],
) -> AdoptionAction {
    match (setting, done_at) {
        (false, done_at) => AdoptionAction::LeaveOut {
            reopen: done_at.is_some(),
            warn: rows > 0,
        },
        (true, Some(_)) => AdoptionAction::Unused,
        (true, None) if !refusals.is_empty() => AdoptionAction::Refuse,
        (true, None) => AdoptionAction::Adopt,
    }
}

fn instant(at: Option<OffsetDateTime>) -> Option<String> {
    at.and_then(|at| at.format(&Rfc3339).ok())
}

/// The reason as an operator reads it.
fn refusal_text(refusal: &AdoptionRefusal) -> String {
    let at = |at: &OffsetDateTime| instant(Some(*at)).unwrap_or_default();
    match refusal {
        AdoptionRefusal::OlderWriter {
            login,
            client,
            last_written_at,
            free_at,
        } => {
            // The entry the migration made for the rows it found names no writer.
            let writer = if login == "any" && client == "before the upgrade" {
                format!(
                    "Rows without an engine were in the audit database when it was upgraded at {}.",
                    at(last_written_at)
                )
            } else {
                format!(
                    "An engine older than 0.9.4 wrote to the audit database at {} (login {login}, \
                     from {client}).",
                    at(last_written_at)
                )
            };
            format!(
                "{writer} Upgrade or stop every engine on this database. The rows are adopted \
                 after {} without a restart.",
                at(free_at)
            )
        }
        AdoptionRefusal::EngineNotSettled {
            engine_database,
            last_seen_at,
        } => format!(
            "The engine {engine_database} has not finished its first retention sweep; last seen \
             {}.",
            at(last_seen_at)
        ),
    }
}

/// What tells two refusals apart: not the times, which move while an older engine writes.
fn refusal_reason(refusal: &AdoptionRefusal) -> String {
    match refusal {
        AdoptionRefusal::OlderWriter { login, client, .. } => format!("writer {login} {client}"),
        AdoptionRefusal::EngineNotSettled {
            engine_database, ..
        } => format!("engine {engine_database}"),
    }
}

/// The count of rows as a warning gives it.
fn counted(rows: &EngineRows) -> String {
    if rows.capped {
        format!("more than {COUNT_CAP}")
    } else {
        rows.rows.to_string()
    }
}

fn warn_rows_left_out(rows: &EngineRows) {
    warn!(
        code = ROWS_WITHOUT_ENGINE,
        records = %counted(rows),
        deployments = rows.deployments,
        oldest = %instant(rows.oldest).unwrap_or_default(),
        "audit records without an engine are in the audit database: the history, the age retention \
         and the removal of clear records leave them out. Set {SETTING_KEY}: true \
         (SUTRA_AUDIT_SQL_ADOPT_UNOWNED=true) and this engine adopts them"
    );
}

/// The engine as a pass or a call sees it.
struct Acting {
    across: PgAuditAcrossStore,
    owner: AuditOwner,
    former: Vec<String>,
}

async fn acting(identity: &AuditIdentity) -> Result<Acting, String> {
    let owner = identity.owner().await.map_err(|d| d.message)?;
    let former = identity.former().await;
    Ok(Acting {
        across: PgAuditAcrossStore::new(
            identity.audit_pool().clone(),
            owner,
            former.iter().map(|name| AuditOwner::of(name)).collect(),
        ),
        owner,
        former,
    })
}

/// The entry of this engine on the list of engines.
async fn own_entry(acting: &Acting) -> Result<Option<EngineEntry>, String> {
    Ok(acting
        .across
        .engines()
        .await
        .map_err(|e| e.to_string())?
        .into_iter()
        .find(|entry| entry.engine == acting.owner.key()))
}

/// The rows without an engine, when there are any.
async fn unowned(across: &PgAuditAcrossStore) -> Result<Option<EngineRows>, String> {
    Ok(across
        .rows_by_engine(COUNT_CAP)
        .await
        .map_err(|e| e.to_string())?
        .into_iter()
        .find(|rows| rows.engine == 0 && rows.rows > 0))
}

/// The work of the setting, on the holder of the terminal sweeper's lease, after its first sweep.
pub(crate) struct UnownedAdoption {
    identity: AuditIdentity,
    settings: AuditRowSettings,
    events: AuditRowEvents,
    /// The reasons last reported, and when.
    refused: Option<(Vec<String>, Instant)>,
    /// Whether the warning of a former name was given.
    moved_reported: bool,
}

impl UnownedAdoption {
    pub(crate) fn new(
        identity: AuditIdentity,
        settings: AuditRowSettings,
        events: AuditRowEvents,
    ) -> UnownedAdoption {
        UnownedAdoption {
            identity,
            settings,
            events,
            refused: None,
            moved_reported: false,
        }
    }

    /// One pass: warns, refuses, adopts or does nothing. `Again` asks for a call in ten minutes.
    pub(crate) async fn run_once(&mut self) -> AdoptionPass {
        match self.pass().await {
            Ok(pass) => pass,
            Err(e) => {
                warn!(error = %e, "audit: the rows without an engine could not be looked at");
                AdoptionPass::Again
            }
        }
    }

    async fn pass(&mut self) -> Result<AdoptionPass, String> {
        let acting = acting(&self.identity).await?;
        let own = own_entry(&acting).await?;
        let done_at = own.as_ref().and_then(|own| own.adoption_done_at);
        if own.as_ref().is_some_and(|own| {
            own.adoption_done_at.is_some() && own.adopted_rows > own.adopted_rows_reported
        }) {
            // The event of an earlier adoption is missing.
            if self.report(&acting).await? == AdoptionPass::Again {
                return Ok(AdoptionPass::Again);
            }
        }
        let rows = unowned(&acting.across).await?;
        let refusals = if self.settings.adopt_unowned && done_at.is_none() {
            acting
                .across
                .adoption_refusals()
                .await
                .map_err(|e| e.to_string())?
        } else {
            Vec::new()
        };
        let count = rows.as_ref().map_or(0, |rows| rows.rows);
        match decide(self.settings.adopt_unowned, done_at, count, &refusals) {
            AdoptionAction::LeaveOut { reopen, warn } => {
                if reopen {
                    acting
                        .across
                        .reopen_adoption()
                        .await
                        .map_err(|e| e.to_string())?;
                }
                if let Some(rows) = rows.filter(|_| warn) {
                    warn_rows_left_out(&rows);
                }
                Ok(AdoptionPass::Done)
            }
            AdoptionAction::Unused => {
                let records = rows.as_ref().map_or_else(|| "0".to_string(), counted);
                warn!(
                    code = ADOPTION_SETTING_UNUSED,
                    records_without_engine = %records,
                    "the adoption of audit records without an engine was completed at {}: take \
                     {SETTING_KEY} out. Records without an engine that came since are adopted \
                     after one start without the key and then one with it",
                    instant(done_at).unwrap_or_default()
                );
                Ok(AdoptionPass::Done)
            }
            AdoptionAction::Refuse => {
                self.refuse(&refusals);
                Ok(AdoptionPass::Again)
            }
            AdoptionAction::Adopt => self.adopt(&acting).await,
        }
    }

    /// Reports the reasons when they change, and once a day.
    fn refuse(&mut self, refusals: &[AdoptionRefusal]) {
        let reasons: Vec<String> = refusals.iter().map(refusal_reason).collect();
        if self
            .refused
            .as_ref()
            .is_some_and(|(last, at)| *last == reasons && at.elapsed() < REFUSAL_REPEAT)
        {
            return;
        }
        let texts: Vec<String> = refusals.iter().map(refusal_text).collect();
        warn!(
            code = ADOPTION_REFUSED,
            "audit records without an engine are not adopted yet: {}",
            texts.join(" ")
        );
        self.refused = Some((reasons, Instant::now()));
    }

    async fn adopt(&mut self, acting: &Acting) -> Result<AdoptionPass, String> {
        loop {
            match acting
                .across
                .adopt_unowned_batch(BATCH)
                .await
                .map_err(|e| e.to_string())?
            {
                AdoptionStep::Refused(refusals) => {
                    self.refuse(&refusals);
                    return Ok(AdoptionPass::Again);
                }
                AdoptionStep::Adopted(0) => tokio::time::sleep(HELD_PAUSE).await,
                AdoptionStep::Adopted(_) => tokio::time::sleep(BATCH_PAUSE).await,
                AdoptionStep::NothingLeft => return self.report(acting).await,
            }
        }
    }

    /// The event of what was adopted and not reported yet; nothing when there is none. Read,
    /// appended and noted under one lock of the audit database, so that a second leader does not
    /// write it again. `Again` when another one holds the lock.
    async fn report(&self, acting: &Acting) -> Result<AdoptionPass, String> {
        let Some(mut report) = acting
            .across
            .begin_adoption_report()
            .await
            .map_err(|e| e.to_string())?
        else {
            return Ok(AdoptionPass::Again);
        };
        let Some(own) = report.entry().await.map_err(|e| e.to_string())? else {
            return Ok(AdoptionPass::Done);
        };
        let records = own.adopted_rows.saturating_sub(own.adopted_rows_reported);
        if records == 0 {
            return Ok(AdoptionPass::Done);
        }
        let past = match self.settings.retention {
            None => None,
            Some(retention) => Some(
                report
                    .own_rows_past(retention)
                    .await
                    .map_err(|e| e.to_string())?,
            ),
        };
        let detail = json!({
            "origin": SETTING_KEY,
            "engine": own.engine_database,
            "records": records,
            "deployments": own.adopted_deployments,
            "oldest": instant(own.adopted_oldest),
            "newest": instant(own.adopted_newest),
            "pastRetention": past,
        });
        self.events.append(ROWS_ADOPTED, &detail).await?;
        report
            .reported(own.adopted_rows)
            .await
            .map_err(|e| e.to_string())?;
        info!(records, "audit records without an engine adopted");
        Ok(AdoptionPass::Done)
    }

    /// The warnings of rows nobody attends to: of a former name of this engine database, given at
    /// the first call, and of an engine not seen for a long time.
    pub(crate) async fn warn_unattended(&mut self) {
        if let Err(e) = self.unattended().await {
            warn!(error = %e, "audit: the rows of other engines could not be counted");
        }
    }

    async fn unattended(&mut self) -> Result<(), String> {
        let acting = acting(&self.identity).await?;
        let former: Vec<i64> = acting
            .former
            .iter()
            .map(|name| AuditOwner::of(name).key())
            .collect();
        let engines = acting
            .across
            .rows_by_engine(COUNT_CAP)
            .await
            .map_err(|e| e.to_string())?;
        let gone_before = OffsetDateTime::now_utc() - AUDIT_ENGINE_GONE_AFTER;
        for rows in engines
            .iter()
            .filter(|rows| rows.rows > 0 && rows.engine != 0 && rows.engine != acting.owner.key())
        {
            let name = rows.engine_database.as_deref().unwrap_or("unknown");
            if former.contains(&rows.engine) {
                if !self.moved_reported {
                    warn!(
                        code = ENGINE_MOVED,
                        records = %counted(rows),
                        former_name = %name,
                        "the engine database has a new name and audit records of its former one \
                         are there: adopt them with POST /admin/audit/engines/adopt \
                         {{\"from\": \"{name}\", \"dryRun\": false}}"
                    );
                }
            } else if rows.last_seen_at.is_none_or(|seen| seen < gone_before) {
                warn!(
                    code = ROWS_WITHOUT_ENGINE,
                    records = %counted(rows),
                    deployments = rows.deployments,
                    engine_database = %name,
                    last_seen = %instant(rows.last_seen_at).unwrap_or_default(),
                    "audit records of an engine that has not been seen for 30 days: remove them \
                     with POST /admin/audit/engines/remove"
                );
            }
        }
        self.moved_reported = true;
        Ok(())
    }
}

type Answer = (StatusCode, Json<Value>);

fn answer(status: StatusCode, body: Value) -> Answer {
    (status, Json(body))
}

fn refused(status: StatusCode, message: String) -> Answer {
    answer(status, json!({ "error": message }))
}

fn failed(error: String) -> Answer {
    refused(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("the call stopped, repeat it: {error}"),
    )
}

/// The two routes that act on the rows of one engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Act {
    Adopt,
    Remove,
}

/// The body of `POST /admin/audit/engines/adopt` and `.../remove`.
#[derive(Debug, Clone)]
struct EngineRequest {
    /// The engine's name; `None` for the rows without an engine.
    from: Option<String>,
    dry_run: bool,
    deployment: Option<sutra_persistence::DeploymentId>,
    before: Option<OffsetDateTime>,
}

impl EngineRequest {
    fn parse(act: Act, body: &Value) -> Result<EngineRequest, String> {
        let Some(body) = body.as_object() else {
            return Err("the body is a JSON object".to_string());
        };
        let known: &[&str] = match act {
            Act::Adopt => &["from", "dryRun"],
            Act::Remove => &["from", "dryRun", "deploymentId", "before"],
        };
        // A misspelled bound would widen the act, so an unknown member is refused.
        if let Some(unknown) = body.keys().find(|k| !known.contains(&k.as_str())) {
            return Err(format!("unknown member '{unknown}'"));
        }
        let from = match body.get("from") {
            None => return Err("'from' is required".to_string()),
            Some(Value::Null) if act == Act::Adopt => {
                return Err(format!(
                    "rows without an engine are adopted by the setting {SETTING_KEY}, not by a call"
                ))
            }
            Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_str()
                    .ok_or("'from' is the name of an engine")?
                    .to_string(),
            ),
        };
        let dry_run = body
            .get("dryRun")
            .and_then(Value::as_bool)
            .ok_or("'dryRun' is required and is a boolean")?;
        let deployment = match body.get("deploymentId") {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_str()
                    .and_then(|d| sutra_persistence::DeploymentId::new(d).ok())
                    .ok_or("'deploymentId' is a deployment id (dep-<24 hex>)")?,
            ),
        };
        let before = match body.get("before") {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_str()
                    .and_then(|s| OffsetDateTime::parse(s, &Rfc3339).ok())
                    .ok_or("'before' is an RFC 3339 instant")?,
            ),
        };
        Ok(EngineRequest {
            from,
            dry_run,
            deployment,
            before,
        })
    }
}

/// `GET /admin/audit/engines`.
pub(crate) async fn list(
    across: &PgAuditAcrossStore,
    owner: AuditOwner,
    former: &[String],
    settings: AuditRowSettings,
) -> Answer {
    let former: Vec<i64> = former
        .iter()
        .map(|name| AuditOwner::of(name).key())
        .collect();
    let read = async {
        Ok::<_, sutra_persistence::PersistenceError>((
            across.rows_by_engine(COUNT_CAP).await?,
            across.engines().await?,
            across.adoption_refusals().await?,
        ))
    };
    let (rows, entries, refusals) = match read.await {
        Ok(read) => read,
        Err(e) => return failed(e.to_string()),
    };
    let entry = |key: i64| entries.iter().find(|entry| entry.engine == key);
    let engines: Vec<Value> = rows
        .iter()
        .map(|rows| {
            json!({
                "name": rows.engine_database,
                "self": rows.engine == owner.key(),
                "former": former.contains(&rows.engine),
                "lastSeenAt": instant(rows.last_seen_at),
                "settledAt": instant(entry(rows.engine).and_then(|e| e.settled_at)),
                "deployments": rows.deployments,
                "records": rows.rows,
                "capped": rows.capped,
                "oldest": instant(rows.oldest),
            })
        })
        .collect();
    answer(
        StatusCode::OK,
        json!({
            "engines": engines,
            "adoption": {
                "setting": settings.adopt_unowned,
                "doneAt": instant(entry(owner.key()).and_then(|e| e.adoption_done_at)),
                "refusals": refusals.iter().map(refusal_text).collect::<Vec<_>>(),
            },
        }),
    )
}

/// What the batches of a real call did.
#[derive(Default)]
struct Batches {
    rows: u64,
    deployments: BTreeSet<String>,
    /// The time the engine was seen or wrote, when that stopped the call.
    in_use: Option<OffsetDateTime>,
}

/// Which batch a call repeats.
enum Batch {
    Adopt(AuditOwner),
    Remove(EngineRange),
}

async fn repeat(across: &PgAuditAcrossStore, batch: &Batch) -> Result<Batches, String> {
    let deadline = Instant::now() + ROUTE_BUDGET;
    let mut done = Batches::default();
    loop {
        let step = match batch {
            Batch::Adopt(from) => across.adopt_former_batch(*from, BATCH).await,
            Batch::Remove(range) => across.remove_batch(range, BATCH).await,
        };
        match step.map_err(|e| e.to_string())? {
            RouteStep::InUse(seen) => {
                done.in_use = Some(seen);
                return Ok(done);
            }
            RouteStep::Changed { rows, deployments } => {
                done.rows += rows;
                done.deployments.extend(deployments);
                if rows == 0 || Instant::now() >= deadline {
                    return Ok(done);
                }
            }
        }
        tokio::time::sleep(BATCH_PAUSE).await;
    }
}

fn in_use(seen: OffsetDateTime, records: u64, deployments: u64) -> Answer {
    answer(
        StatusCode::CONFLICT,
        json!({
            "code": ENGINE_IN_USE,
            "error": format!(
                "the engine was seen at {}: its records are left as they are",
                instant(Some(seen)).unwrap_or_default()
            ),
            "records": records,
            "deployments": deployments,
            "lastSeenAt": instant(Some(seen)),
        }),
    )
}

/// The event of a call that changed something.
async fn record(
    events: Option<&AuditRowEvents>,
    event_type: &str,
    mut detail: Value,
    by: &str,
    body: &mut Value,
) -> Result<(), String> {
    match events {
        Some(events) => {
            detail["by"] = Value::String(by.to_string());
            events.append(event_type, &detail).await
        }
        None => {
            body["auditEvent"] = "no audit store".into();
            Ok(())
        }
    }
}

/// `POST /admin/audit/engines/adopt`: the rows and marks of a former name of this engine database
/// become this engine's.
pub(crate) async fn adopt_former(
    across: &PgAuditAcrossStore,
    former: &[String],
    settings: AuditRowSettings,
    events: Option<&AuditRowEvents>,
    by: &str,
    body: &Value,
) -> Answer {
    let request = match EngineRequest::parse(Act::Adopt, body) {
        Ok(request) => request,
        Err(message) => return refused(StatusCode::BAD_REQUEST, message),
    };
    let name = request.from.unwrap_or_default();
    if !former.contains(&name) {
        return refused(
            StatusCode::BAD_REQUEST,
            format!("'{name}' is not a former name of this engine database"),
        );
    }
    let from = AuditOwner::of(&name);
    let range = EngineRange {
        engine: from.key(),
        deployment: None,
        before: None,
    };
    if request.dry_run {
        let count = match across.count_range(&range, settings.retention).await {
            Ok(count) => count,
            Err(e) => return failed(e.to_string()),
        };
        return answer(
            StatusCode::OK,
            json!({
                "dryRun": true,
                "records": count.rows,
                "deployments": count.deployments,
                "pastRetention": settings.retention.map(|_| count.past_retention),
                "complete": count.rows == 0,
            }),
        );
    }
    let done = match repeat(across, &Batch::Adopt(from)).await {
        Ok(done) => done,
        Err(e) => return failed(e),
    };
    let deployments = done.deployments.len() as u64;
    let finished = async {
        let left = across.range_left(&range).await?;
        across.forget_entries(&range).await?;
        let past = match settings.retention {
            None => None,
            Some(retention) => Some(across.own_rows_past(retention).await?),
        };
        Ok::<_, sutra_persistence::PersistenceError>((left, past))
    };
    // A refused batch stops the call; what the batches before it changed is still recorded.
    let (left, past) = match finished.await {
        Ok(finished) => finished,
        Err(e) => return failed(e.to_string()),
    };
    let complete = !left.rows && left.media_pending == 0;
    let mut result = json!({
        "dryRun": false,
        "records": done.rows,
        "deployments": deployments,
        "pastRetention": past,
        "complete": complete,
    });
    if done.rows > 0 {
        let detail = json!({
            "from": name,
            "records": done.rows,
            "deployments": deployments,
            "pastRetention": past,
            "complete": complete,
        });
        if let Err(e) = record(events, ROWS_ADOPTED, detail, by, &mut result).await {
            return failed(e);
        }
    }
    match done.in_use {
        Some(seen) => in_use(seen, done.rows, deployments),
        None => answer(StatusCode::OK, result),
    }
}

/// `POST /admin/audit/engines/remove`: the rows and marks of an engine, or of no engine, are
/// deleted; a media event whose object is not deleted yet stays.
pub(crate) async fn remove(
    across: &PgAuditAcrossStore,
    owner: AuditOwner,
    events: Option<&AuditRowEvents>,
    by: &str,
    body: &Value,
) -> Answer {
    let request = match EngineRequest::parse(Act::Remove, body) {
        Ok(request) => request,
        Err(message) => return refused(StatusCode::BAD_REQUEST, message),
    };
    let engine = match &request.from {
        None => 0,
        Some(name) => {
            let entries = match across.engines().await {
                Ok(entries) => entries,
                Err(e) => return failed(e.to_string()),
            };
            match entries.iter().find(|e| e.engine_database == *name) {
                Some(entry) => entry.engine,
                None => {
                    return refused(
                        StatusCode::BAD_REQUEST,
                        format!("no engine '{name}' is known to the audit database"),
                    )
                }
            }
        }
    };
    if engine == owner.key() {
        return answer(
            StatusCode::CONFLICT,
            json!({
                "code": ENGINE_IN_USE,
                "error": "this is the engine that answers: its records are not removed by this call",
            }),
        );
    }
    let range = EngineRange {
        engine,
        deployment: request.deployment.clone(),
        before: request.before,
    };
    if request.dry_run {
        let count = match across.count_range(&range, None).await {
            Ok(count) => count,
            Err(e) => return failed(e.to_string()),
        };
        let records = count.rows.saturating_sub(count.media_pending);
        return answer(
            StatusCode::OK,
            json!({
                "dryRun": true,
                "records": records,
                "deployments": count.deployments,
                "mediaKept": count.media_pending,
                "complete": count.rows == 0,
            }),
        );
    }
    let done = match repeat(across, &Batch::Remove(range.clone())).await {
        Ok(done) => done,
        Err(e) => return failed(e),
    };
    let deployments = done.deployments.len() as u64;
    let finished = async {
        let left = across.range_left(&range).await?;
        across.forget_entries(&range).await?;
        Ok::<_, sutra_persistence::PersistenceError>(left)
    };
    let left = match finished.await {
        Ok(left) => left,
        Err(e) => return failed(e.to_string()),
    };
    let complete = !left.rows && left.media_pending == 0;
    let mut result = json!({
        "dryRun": false,
        "records": done.rows,
        "deployments": deployments,
        "mediaKept": left.media_pending,
        "complete": complete,
    });
    if done.rows > 0 {
        let detail = json!({
            "from": request.from,
            "deploymentId": request.deployment.as_ref().map(|d| d.as_str()),
            "before": instant(request.before),
            "records": done.rows,
            "deployments": deployments,
            "mediaKept": left.media_pending,
            "complete": complete,
        });
        if let Err(e) = record(events, ROWS_REMOVED, detail, by, &mut result).await {
            return failed(e);
        }
    }
    match done.in_use {
        Some(seen) => in_use(seen, done.rows, deployments),
        None => answer(StatusCode::OK, result),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_state_of_the_setting_has_one_action() {
        let done = Some(OffsetDateTime::UNIX_EPOCH);
        let refusal = [AdoptionRefusal::EngineNotSettled {
            engine_database: "other".to_string(),
            last_seen_at: OffsetDateTime::UNIX_EPOCH,
        }];
        let left_out = |reopen, warn| AdoptionAction::LeaveOut { reopen, warn };

        assert_eq!(decide(false, None, 0, &[]), left_out(false, false));
        assert_eq!(decide(false, None, 7, &[]), left_out(false, true));
        assert_eq!(decide(false, done, 7, &[]), left_out(true, true));
        assert_eq!(decide(true, None, 7, &refusal), AdoptionAction::Refuse);
        assert_eq!(decide(true, None, 7, &[]), AdoptionAction::Adopt);
        // With no row the adoption is done as well.
        assert_eq!(decide(true, None, 0, &[]), AdoptionAction::Adopt);
        assert_eq!(decide(true, done, 7, &[]), AdoptionAction::Unused);
    }

    #[test]
    fn an_engine_request_names_its_source_and_says_whether_it_acts() {
        for act in [Act::Adopt, Act::Remove] {
            let parse = |body: Value| EngineRequest::parse(act, &body);
            assert!(parse(json!({ "from": "a:1", "dryRun": true })).is_ok());
            assert!(parse(json!({ "dryRun": true })).is_err());
            assert!(parse(json!({ "from": "a:1" })).is_err());
            assert!(parse(json!({ "from": "a:1", "dryRun": "yes" })).is_err());
            assert!(parse(json!({ "from": "a:1", "dryRun": true, "form": 1 })).is_err());
        }
        assert!(EngineRequest::parse(
            Act::Remove,
            &json!({ "from": null, "dryRun": false, "before": "yesterday" })
        )
        .is_err());
        assert!(
            EngineRequest::parse(Act::Remove, &json!({ "from": null, "dryRun": false })).is_ok()
        );
        let adoption = EngineRequest::parse(Act::Adopt, &json!({ "from": null, "dryRun": false }))
            .expect_err("no adoption from no engine");
        assert!(adoption.contains(SETTING_KEY), "{adoption}");
    }
}
