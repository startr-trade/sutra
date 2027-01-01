//! Audit-event store (`audit_event`, V201) — the durable per-instance audit trail.
//!
//! Semantics: `(deployment_id, instance_id, seq, attempt)` UNIQUE (V210) + `INSERT ... ON CONFLICT
//! DO NOTHING`. Re-emitting an already-persisted row of one attempt, or a row without an attempt
//! whose `(instance, seq)` is stored without one, is a NO-OP rather than a constraint error. Two
//! attempts may hold the same number. Best-effort: the engine-side sink logs any `Err` and never
//! fails execution.
//!
//! A step re-run after a failed or lost commit re-emits the same seqs under a new attempt
//! (V206). The shipper drops the records of an attempt that did not commit, so a stored row of a
//! pass is one whose step committed, unless it is marked `undecided`. Only such a doubtful row is
//! ever replaced ([`PgAuditEventStore::insert_shipped`]): two committed passes from one base exist
//! after an engine database was restored, and both histories stay.
//!
//! pg-only, like the engine's other system stores (instance/inbox/alias) — the runtime
//! persistence bridge is `PgPool`. The `audit_event` mysql/mssql migrations exist for
//! dialect-completeness but there is no engine writer for them.

use sqlx::postgres::PgRow;
use sqlx::{PgConnection, PgPool, Row};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::scope::{begin_audit_tx, begin_audit_write_tx, AuditOwner};
use crate::{DeploymentId, PersistenceError, Result};

/// One row to persist into `audit_event`. The engine's `AuditEvent` maps onto this: the
/// `instance_id` string is parsed to a UUID (`None` when it is not a UUID — the column is
/// nullable and such a row is still recorded best-effort), and `at` is parsed from RFC 3339.
#[derive(Debug, Clone)]
pub struct AuditEventRow {
    pub deployment: DeploymentId,
    pub instance_id: Option<Uuid>,
    /// Monotonic per-instance seq. `INTEGER` in the table (i32) — far beyond any realistic
    /// per-instance event count; the engine sink saturates a `u32` into it.
    pub seq: i32,
    pub at: OffsetDateTime,
    pub event_type: String,
    pub node_id: Option<String>,
    pub diagnostic_code: Option<String>,
    pub diagnostic_json: Option<String>,
    pub payload_json: String,
    /// The audit spool record this row was shipped from, `<spoolId>:<n>` (V205). The shipper
    /// can write a record more than once (after a crash between its write and its checkpoint);
    /// a second row with the same reference is dropped, which the `(deployment, instance, seq)`
    /// index alone cannot do for a deployment-level or transport row. `None` for a row not
    /// shipped from a spool (no dedup beyond that index).
    pub spool_ref: Option<String>,
    /// The pass that wrote the row (V206); `None` for a row outside a pass (transport,
    /// deployment-level, engine-written events, rows from before 0.9.0).
    pub attempt: Option<AuditRowAttempt>,
    /// Why nobody could decide whether the step the record describes committed (V209); `None`
    /// when the outcome is known.
    pub undecided: Option<String>,
    /// What was masked in the record, as JSON (V209); `None` when nothing was.
    pub masked_json: Option<String>,
    /// The record holds values in clear (V209).
    pub redaction_off: bool,
    /// The name of the audit point the record is (V207); `None` on every other row, as are the
    /// four members below.
    pub point: Option<String>,
    /// The point's key.
    pub point_key: Option<String>,
    /// The point's fields, as a JSON object.
    pub fields_json: Option<String>,
    /// The instance's correlation keys at the point, as a JSON object. Stored on a point's row
    /// only.
    pub correlation_json: Option<String>,
    /// The trace the point belongs to.
    pub trace_id: Option<String>,
}

impl AuditEventRow {
    /// The correlation keys as they are stored: those of a point, and none for another row. An
    /// index over every row's keys would cost the shipping rate.
    fn stored_correlation(&self) -> Option<&str> {
        self.point.as_ref().and(self.correlation_json.as_deref())
    }
}

/// The pass (attempt) an engine audit row came from (V206). `base` is the number the pass began
/// from, and `(at, id)` orders the attempts of one base. A later attempt replaces the rows of an
/// earlier one only where nobody could decide whether the earlier step committed, and only for the
/// reasons in [`REPLACEABLE_UNDECIDED`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditRowAttempt {
    pub id: String,
    pub base: i32,
    pub at: OffsetDateTime,
}

/// What a shipped batch did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShippedBatch {
    /// Rows written for the first time, counting a doubtful row that the same batch then removed.
    pub inserted: u64,
    /// Engine rows not written although their spool record was not stored before.
    pub dropped: Vec<DroppedAuditRow>,
}

/// A row of a shipped batch that another row's key kept out of the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedAuditRow {
    pub deployment: DeploymentId,
    pub instance_id: Option<Uuid>,
    pub seq: i32,
    pub event_type: String,
    /// The spool record the row came from. It is not stored under this deployment: it never was,
    /// or a migration has since moved it.
    pub spool_ref: String,
}

/// Default page size of an instance-history read when the caller supplies no `?limit=`.
pub const AUDIT_HISTORY_PAGE_DEFAULT: i64 = 100;
/// Hard ceiling on an instance-history page. A long-lived instance can accumulate thousands of
/// per-token-move events, and each row can carry a captured payload — the ceiling is what keeps one
/// request from materialising the whole journal.
pub const AUDIT_HISTORY_PAGE_MAX: i64 = 1000;

/// One persisted audit row as READ BACK — the journal projection behind
/// `GET /admin/instances/{id}/history`.
///
/// Distinct from [`AuditEventRow`] (the write shape) on purpose: this carries the surrogate `id`
/// the table assigns and the `instance_id` is already known by the caller, so the read shape is
/// what an operator sees rather than what a sink submits. Every field is rendered as-is —
/// including `payload_json`, which is why the endpoint that serves this is ADMIN-ONLY: a captured
/// payload is business data, held to the same posture as a dead letter's bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditEventRecord {
    /// The table's surrogate key (`BIGSERIAL`) — stable ordering tiebreaker, not a cursor.
    pub id: i64,
    /// The engine's per-instance seq (the replay-dedup number). Kept as the legacy `?afterSeq=`
    /// cursor; a transport event shares the seq of the engine event it followed.
    pub seq: i32,
    /// The journal ordinal (V203): the row's position in its instance's journal, in the order in
    /// which rows reached the store — the lossless paging cursor (`?afterOrdinal=`). That is not
    /// always the order of execution: for that, read a finished instance with `afterSeq`. A
    /// transport's event has no number of its own: it takes the number of the last engine event
    /// stored when it arrived, so it can stand before events of a step that was decided later.
    /// `None` only on a deployment-level row, which belongs to no instance journal.
    pub ordinal: Option<i64>,
    /// When the engine emitted the event.
    pub at: OffsetDateTime,
    /// `NODE_ENTERED` / `INSTANCE_COMPLETED` / … (the engine's audit event type).
    pub event_type: String,
    /// The node the event happened at, when it is a node-scoped event.
    pub node_id: Option<String>,
    /// The stable `SUTRA.*` code, for the events that carry a diagnostic.
    pub diagnostic_code: Option<String>,
    /// The diagnostic's JSON body, when one was captured.
    pub diagnostic_json: Option<String>,
    /// The captured payload JSON (`{}` when the process captured nothing, or after a GDPR
    /// erasure redacted it).
    pub payload_json: String,
    /// The pass that wrote the row; `None` for a row outside a pass.
    pub attempt: Option<AuditRowAttempt>,
    /// Why nobody could decide whether the step the record describes committed; `None` when the
    /// outcome is known.
    pub undecided: Option<String>,
    /// What was masked in the record, as JSON; `None` when nothing was.
    pub masked_json: Option<String>,
    /// The record was written with values in clear.
    pub redaction_off: bool,
    /// When the clear values were removed from it.
    pub clear_erased_at: Option<OffsetDateTime>,
    /// The name of the audit point the record is; `None` on every other row, as are the four
    /// members below.
    pub point: Option<String>,
    /// The point's key.
    pub point_key: Option<String>,
    /// The point's fields, as JSON.
    pub fields_json: Option<String>,
    /// The instance's correlation keys at the point, as JSON.
    pub correlation_json: Option<String>,
    /// The trace the point belongs to.
    pub trace_id: Option<String>,
}

/// The time range of [`PgAuditEventStore::erase_clear_batch`] over a row's `at`, both ends
/// included; `None` leaves that end open.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClearRecordRange {
    pub from: Option<OffsetDateTime>,
    pub to: Option<OffsetDateTime>,
}

/// One deployment the audit database holds, or held, rows of for this engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditDeployment {
    pub id: DeploymentId,
}

/// PostgreSQL audit-event store of one engine: every statement on `audit_event` names the engine,
/// and there is no constructor without one. Rows of other engines, and rows without an engine, are
/// reached through [`crate::stores::PgAuditAcrossStore`] only.
#[derive(Debug, Clone)]
pub struct PgAuditEventStore {
    pool: PgPool,
    owner: AuditOwner,
}

/// Puts the deployments of a shipped batch on the list, as a statement of its own.
const SQL_TOUCH_DEPLOYMENTS: &str = "SELECT audit_touch_deployments($1, $2)";

const SQL_LIST_DEPLOYMENTS: &str =
    "SELECT deployment_id FROM audit_deployment WHERE engine = $1 ORDER BY deployment_id";

/// Forget a deployment this engine has not written for `$2` seconds and has no row of left. The
/// `NOT EXISTS` reads `audit_event` in the deployment's scope, so row-level security does not hide
/// the engine's rows.
const SQL_FORGET_EMPTY_DEPLOYMENT: &str = "DELETE FROM audit_deployment d \
     WHERE d.deployment_id = $1 AND d.engine = $3 \
       AND d.last_written_at < now() - make_interval(secs => $2) \
       AND NOT EXISTS (SELECT 1 FROM audit_event a WHERE a.deployment_id = $1 AND a.engine = $3)";

/// The older writers asked for are those since the engine settled.
const SQL_ENGINE_SETTLED: &str = "SELECT e.settled_at IS NOT NULL AND NOT EXISTS (\
     SELECT 1 FROM audit_older_writers(EXTRACT(EPOCH FROM now() - e.settled_at)::double precision)) \
     FROM audit_engines() e WHERE e.engine = $1";

/// Takes over, for the session's engine, the rows without an engine of instances it works on.
const SQL_ADOPT_INSTANCES: &str = "SELECT audit_adopt_instances($1, $2)";

/// An engine event. `ON CONFLICT DO NOTHING` with no target: any unique violation drops the row,
/// so both the V210 `(deployment, instance, seq, attempt)` index and the V205 `spool_ref` index
/// dedup it (first writer wins).
const SQL_INSERT: &str = "INSERT INTO audit_event \
     (deployment_id, instance_id, seq, at, event_type, node_id, diagnostic_code, \
      diagnostic_json, payload_json, spool_ref, attempt_id, attempt_base, attempt_at, \
      undecided, masked_json, redaction_off, clear_erased_at, engine, \
      point, point_key, fields_json, correlation_json, trace_id) \
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, \
             $19, $20, $21::jsonb, $22::jsonb, $23) \
     ON CONFLICT DO NOTHING";

/// Which of the spool records `$1` are stored in the transaction's deployment, under its engine or
/// under none.
const SQL_STORED_SPOOL_REFS: &str = "SELECT audit_stored_spool_refs($1)";

/// A run of engine events in one statement (the batch form of [`SQL_INSERT`]): `$1` is the
/// deployment, `$2..$16` are parallel arrays, one element per row, `$17` the engine, `$18` the
/// place of each row among the rows of its instance in this statement (from 1) and `$19` the
/// distinct instance ids; `$20..$24` are the arrays of a point's five members. `audit_open_journals` takes the journal locks of those instances in id
/// order and gives the last ordinal of each, once for the statement; a row's ordinal is that
/// number plus its place. It has finished, and put the scope back, before the first row is
/// inserted. A replayed row is skipped exactly as in the single-row form and leaves its number
/// unused, which a reader paging by `ordinal > n` does not notice; `DO NOTHING` also tolerates two
/// rows with one key in the same statement.
const SQL_INSERT_BATCH: &str = "INSERT INTO audit_event \
     (deployment_id, instance_id, seq, at, event_type, node_id, diagnostic_code, \
      diagnostic_json, payload_json, spool_ref, attempt_id, attempt_base, attempt_at, \
      undecided, masked_json, redaction_off, engine, ordinal, \
      point, point_key, fields_json, correlation_json, trace_id) \
     SELECT $1, u.instance_id, u.seq, u.at, u.event_type, u.node_id, u.diagnostic_code, \
            u.diagnostic_json, u.payload_json, u.spool_ref, u.attempt_id, u.attempt_base, \
            u.attempt_at, u.undecided, u.masked_json, u.redaction_off, $17, \
            j.last_ordinal + u.pos, \
            u.point, u.point_key, u.fields_json::jsonb, u.correlation_json::jsonb, u.trace_id \
     FROM UNNEST($2::uuid[], $3::int4[], $4::timestamptz[], $5::text[], $6::text[], \
                 $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::int4[], \
                 $13::timestamptz[], $14::text[], $15::text[], $16::bool[], $18::int4[], \
                 $20::text[], $21::text[], $22::text[], $23::text[], $24::text[]) \
          WITH ORDINALITY AS u(instance_id, seq, at, event_type, node_id, diagnostic_code, \
                               diagnostic_json, payload_json, spool_ref, attempt_id, \
                               attempt_base, attempt_at, undecided, masked_json, \
                               redaction_off, pos, point, point_key, fields_json, \
                               correlation_json, trace_id, ord) \
     LEFT JOIN audit_open_journals($1, $19::uuid[]) j ON j.instance_id = u.instance_id \
     ORDER BY u.ord \
     ON CONFLICT DO NOTHING";

/// An event whose type carries a `.` in an instance's journal. Without an attempt (a transport's
/// event) it is numbered with the instance's current high-water seq over the ENGINE's events (1
/// before the first, so a read from the start of the journal — `seq > 0` — sees it), so it sorts
/// right after the event it followed and never takes a number the engine will write. With an
/// attempt (only the engine writes those) it keeps the number `$16` it brings: it can ship before
/// an older attempt is decided, and must still sort after that attempt's events. Outside the V210
/// unique index; a re-shipped one is dropped by its V205 `spool_ref`.
const SQL_INSERT_TRANSPORT_INSTANCE: &str = "INSERT INTO audit_event \
     (deployment_id, instance_id, seq, at, event_type, node_id, diagnostic_code, \
      diagnostic_json, payload_json, spool_ref, attempt_id, attempt_base, attempt_at, \
      undecided, masked_json, redaction_off, clear_erased_at, engine, \
      point, point_key, fields_json, correlation_json, trace_id) \
     SELECT $1, $2, \
            CASE WHEN $10::text IS NOT NULL THEN $16::int4 \
                 ELSE COALESCE((SELECT MAX(seq) FROM audit_event \
                                WHERE deployment_id = $1 AND instance_id = $2 AND engine = $18 \
                                  AND event_type NOT LIKE '%.%'), 1) END, \
            $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $17, $18, \
            $19, $20, $21::jsonb, $22::jsonb, $23 \
     ON CONFLICT DO NOTHING";

/// A dotted event in the deployment-level journal (no instance), seq 0. A re-shipped one is
/// dropped by its V205 `spool_ref`.
const SQL_INSERT_TRANSPORT_DEPLOYMENT: &str = "INSERT INTO audit_event \
     (deployment_id, instance_id, seq, at, event_type, node_id, diagnostic_code, \
      diagnostic_json, payload_json, spool_ref, attempt_id, attempt_base, attempt_at, \
      undecided, masked_json, redaction_off, engine, \
      point, point_key, fields_json, correlation_json, trace_id) \
     VALUES ($1, NULL, 0, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, \
             $16, $17, $18::jsonb, $19::jsonb, $20) \
     ON CONFLICT DO NOTHING";

/// Whether `event_type` is one a transport wrote (`<transport>.<EVENT>`; the engine's own event
/// types never carry a `.`, except the administration events) — the rule the V210 index
/// predicate encodes.
fn is_transport_audit_event_type(event_type: &str) -> bool {
    event_type.contains('.')
}

/// The diagnostic of a failed instance cut to its code: `{"error":"[<code>]"}`. The code is the
/// row's own, or for a row stored without one the bracketed code the text begins with.
macro_rules! failure_code_only {
    () => {
        r#"('{"error":"[' || COALESCE(diagnostic_code, substring(diagnostic_json from '^\{"error":"\[([A-Za-z0-9_.-]+)\]'), '') || ']"}')"#
    };
}
pub(crate) use failure_code_only;

/// One batch of the removal of clear records: up to `$5` rows of deployment `$1` written in clear
/// and not yet removed, within `$2..$3` and, when `$4` is given, of those instances. A media
/// reference stays: it points to an object still to be deleted.
const SQL_ERASE_CLEAR_BATCH: &str = concat!(
    "WITH due AS (SELECT id FROM audit_event \
         WHERE deployment_id = $1 AND engine = $6 AND redaction_off AND clear_erased_at IS NULL \
           AND ($2::timestamptz IS NULL OR at >= $2) \
           AND ($3::timestamptz IS NULL OR at <= $3) \
           AND ($4::uuid[] IS NULL OR instance_id = ANY($4)) \
         ORDER BY id LIMIT $5) \
     UPDATE audit_event SET \
         payload_json = CASE WHEN payload_json LIKE '{\"media\":%' THEN payload_json ELSE '{}' END, \
         diagnostic_json = CASE WHEN event_type = 'INSTANCE_FAILED' AND diagnostic_json IS NOT NULL \
                                THEN ",
    failure_code_only!(),
    " WHEN event_type = 'inbound.RELAY_UNCORRELATED' AND diagnostic_json IS NOT NULL \
                                THEN (diagnostic_json::jsonb - 'keys')::text \
                                ELSE diagnostic_json END, \
         point_key = NULL, fields_json = NULL, correlation_json = NULL, \
         clear_erased_at = now() \
     FROM due WHERE audit_event.deployment_id = $1 AND audit_event.engine = $6 \
       AND audit_event.id = due.id"
);

/// How many rows [`SQL_ERASE_CLEAR_BATCH`] would still take.
const SQL_COUNT_CLEAR: &str = "SELECT COUNT(*) FROM audit_event \
     WHERE deployment_id = $1 AND engine = $4 AND redaction_off AND clear_erased_at IS NULL \
       AND ($2::timestamptz IS NULL OR at >= $2) \
       AND ($3::timestamptz IS NULL OR at <= $3)";

/// The reasons for an undecided mark under which a later attempt from the same base replaces the
/// row: the database answered that it holds no record of the step, or never answered, so an
/// instance that stood at that number again shows the step did not commit. Under every other
/// reason the database changed under the step, which can belong to a history that was lost.
pub const REPLACEABLE_UNDECIDED: [&str; 3] = ["query-failed", "status-gone", "no-database"];

/// The base of the engine's administration events, as the channel layer assigns it: rows from here
/// up are not passes, and one never replaces another by its number.
const FIRST_NON_PASS_BASE: i32 = i32::MAX - 1;

/// Settle the doubtful rows of the instances `$2`. A row marked undecided goes when its reason is
/// one of `$3`, its base is below `$4` and another attempt from the same base began later; an
/// undecided cancel goes when a decided pass of the instance began after it, whatever its reason
/// (the instance ran on). Decided rows are never touched. Rides the V210 `audit_event_undecided`
/// index, which is empty in normal running. `COLLATE "C"` keeps the id tie-break a byte order.
const SQL_SETTLE_DOUBTFUL: &str = "DELETE FROM audit_event a \
     WHERE a.deployment_id = $1 AND a.engine = $5 AND a.instance_id = ANY($2) \
       AND a.undecided IS NOT NULL \
       AND ((a.undecided = ANY($3) AND a.attempt_base < $4 AND EXISTS ( \
              SELECT 1 FROM audit_event b WHERE b.deployment_id = $1 AND b.engine = $5 \
                 AND b.instance_id = a.instance_id AND b.attempt_base = a.attempt_base \
                 AND b.attempt_id IS NOT NULL \
                 AND (b.attempt_at, b.attempt_id COLLATE \"C\") \
                   > (a.attempt_at, a.attempt_id COLLATE \"C\"))) \
         OR (a.event_type = 'SUTRA.INSTANCE_CANCELLED' AND EXISTS ( \
              SELECT 1 FROM audit_event p WHERE p.deployment_id = $1 AND p.engine = $5 \
                 AND p.instance_id = a.instance_id AND p.attempt_id IS NOT NULL \
                 AND p.undecided IS NULL AND p.event_type NOT LIKE '%.%' \
                 AND p.attempt_at > a.attempt_at)))";

/// A media-capture payload (`{"media": [...]}`, what `<q:audit capture="media">` writes) whose
/// media has not been erased yet. The executor serialises the payload with sorted keys and no
/// whitespace, so the prefix test is exact; the erasure marker is the `mediaErasure` key.
///
/// The V204 partial index `audit_event_media_pending` carries this predicate word for word, which
/// is what lets the planner answer the retention sweep's lookup from it instead of reading the
/// whole journal every tick. Change one and the other must change with it.
pub(crate) const MEDIA_PAYLOAD_PREDICATE: &str = "payload_json LIKE '{\"media\":%' \
     AND payload_json NOT LIKE '%\"mediaErasure\":%'";

/// The media rows of one instance under the engines `$3`, still to be erased.
pub(crate) fn sql_list_media_for_instance() -> String {
    format!(
        "SELECT id, payload_json FROM audit_event \
         WHERE deployment_id = $1 AND instance_id = $2 AND engine = ANY($3) \
           AND {MEDIA_PAYLOAD_PREDICATE} \
         ORDER BY seq ASC, id ASC"
    )
}

/// A page of media rows still to be erased, after the id cursor `$2`, each with two facts about its
/// instance against the window `$3`: whether it has a terminal event older than the window, and
/// whether its newest event is older than the window, and whether the instance was erased
/// (V212). A terminal event marked undecided does not
/// count: the database may not hold the end it describes. Only the audit half of "retention is done with
/// this instance": the instance's own row is in the engine database
/// ([`crate::stores::PgInstanceStore::terminal_retention_states`]), and the sweeper combines the two.
///
/// A newer event is looked for by an ordered read of one row: by the order of the instance's
/// numbers the planner takes the instance's index, where with `max` over the time it takes the
/// index on (deployment, engine, time) and passes the rows of other instances. A `NOT EXISTS` in
/// the select list may be planned as one hashed read of the whole journal.
fn sql_list_media_page() -> String {
    format!(
        "SELECT a.id, a.instance_id, a.payload_json, \
                EXISTS (SELECT 1 FROM audit_event t \
                        WHERE t.deployment_id = $1 AND t.engine = $5 \
                          AND t.instance_id = a.instance_id \
                          AND t.event_type IN ('INSTANCE_COMPLETED', 'INSTANCE_FAILED', \
                                               'SUTRA.INSTANCE_CANCELLED', \
                                               'SUTRA.INSTANCE_INTERRUPTED') \
                          AND t.undecided IS NULL \
                          AND t.at <= now() - make_interval(secs => $3)), \
                COALESCE((SELECT false FROM audit_event n \
                          WHERE n.deployment_id = $1 AND n.engine = $5 \
                            AND n.instance_id = a.instance_id \
                            AND n.at > now() - make_interval(secs => $3) \
                          ORDER BY n.ordinal DESC LIMIT 1), true), \
                audit_is_erased(a.instance_id, $5) \
         FROM audit_event a \
         WHERE a.deployment_id = $1 AND a.engine = $5 AND a.instance_id IS NOT NULL \
           AND a.id > $2 \
           AND {MEDIA_PAYLOAD_PREDICATE} \
         ORDER BY a.id ASC LIMIT $4"
    )
}

/// One media row still to be erased, as the retention sweeper reads it from the audit database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingMediaRow {
    /// The row's id (the next page's cursor, and the row [`PgAuditEventStore::amend_payload`]
    /// amends).
    pub id: i64,
    /// The instance the media belongs to.
    pub instance_id: Uuid,
    /// The media payload.
    pub payload_json: String,
    /// Whether the instance has a terminal event older than the window asked for.
    pub terminal_event_expired: bool,
    /// Whether the instance's newest event is older than the window asked for.
    pub quiet_since_retention: bool,
    /// Whether the instance was erased, so its media is due without the retention.
    pub instance_erased: bool,
}

/// One batch of audit retention: up to `$3` rows of deployment `$1` and engine `$4` older than `$2`
/// seconds, oldest first: by id the planner would walk the primary key and read the rows of other
/// engines. A media event whose object is not erased yet is never deleted: it is the only record
/// of an object still to be deleted.
///
/// The ids are gathered into an array before the delete, and its rows are looked up by the primary
/// key whatever the statistics say. With `id IN (SELECT .. LIMIT $3)` a generic plan does not know
/// the limit and guesses the number of rows from the statistics of the engine column: it may then
/// read every row of the engine, or of the table, for each batch.
fn sql_delete_expired_batch() -> String {
    format!(
        "DELETE FROM audit_event WHERE id = ANY(ARRAY( \
           SELECT id FROM audit_event \
           WHERE deployment_id = $1 AND engine = $4 \
             AND at < now() - make_interval(secs => $2) \
             AND NOT ({MEDIA_PAYLOAD_PREDICATE}) \
           ORDER BY at LIMIT $3)) AND engine = $4"
    )
}

const SQL_FORGET_ERASED: &str = "SELECT audit_forget_erased($1)";

const SQL_AMEND_PAYLOAD: &str = "UPDATE audit_event SET payload_json = $3 \
     WHERE deployment_id = $1 AND id = $2 AND engine = $4";

/// The instance-history page: seq-ordered, cursor-paged on `seq > $3`. Where numbers repeat
/// (see the unique index), rows of one number come in the order their attempts began, those
/// without an attempt first. Rides the `audit_event_instance (deployment_id, instance_id, seq)`
/// index.
const SQL_LIST_FOR_INSTANCE: &str = "SELECT id, seq, ordinal, at, event_type, node_id, \
      diagnostic_code, diagnostic_json, payload_json, attempt_id, attempt_base, attempt_at, \
      undecided, masked_json, redaction_off, clear_erased_at, point, point_key, \
      fields_json::text AS fields_json, correlation_json::text AS correlation_json, trace_id \
     FROM audit_event \
     WHERE deployment_id = $1 AND instance_id = $2 AND seq > $3 AND engine = $5 \
     ORDER BY seq ASC, attempt_at ASC NULLS FIRST, ordinal ASC, id ASC LIMIT $4";

/// The instance-history page by journal ordinal: cursor-paged on `ordinal > $3`, riding the V203
/// `audit_event_instance_ordinal (deployment_id, instance_id, ordinal)` index.
const SQL_LIST_FOR_INSTANCE_BY_ORDINAL: &str = "SELECT id, seq, ordinal, at, event_type, \
      node_id, diagnostic_code, diagnostic_json, payload_json, attempt_id, attempt_base, \
      attempt_at, undecided, masked_json, redaction_off, clear_erased_at, point, point_key, \
      fields_json::text AS fields_json, correlation_json::text AS correlation_json, trace_id \
     FROM audit_event \
     WHERE deployment_id = $1 AND instance_id = $2 AND ordinal > $3 AND engine = $5 \
     ORDER BY ordinal ASC LIMIT $4";

/// A row of [`SQL_LIST_FOR_INSTANCE`] and [`SQL_LIST_FOR_INSTANCE_BY_ORDINAL`], read by column
/// name: there are more columns than sqlx maps to a tuple, and the workspace does not enable its
/// `derive` feature.
impl<'r> sqlx::FromRow<'r, PgRow> for AuditEventRecord {
    fn from_row(row: &'r PgRow) -> std::result::Result<Self, sqlx::Error> {
        Ok(Self {
            id: row.try_get("id")?,
            seq: row.try_get("seq")?,
            ordinal: row.try_get("ordinal")?,
            at: row.try_get("at")?,
            event_type: row.try_get("event_type")?,
            node_id: row.try_get("node_id")?,
            diagnostic_code: row.try_get("diagnostic_code")?,
            diagnostic_json: row.try_get("diagnostic_json")?,
            payload_json: row.try_get("payload_json")?,
            attempt: attempt_of(row)?,
            undecided: row.try_get("undecided")?,
            masked_json: row.try_get("masked_json")?,
            redaction_off: row.try_get("redaction_off")?,
            clear_erased_at: row.try_get("clear_erased_at")?,
            point: row.try_get("point")?,
            point_key: row.try_get("point_key")?,
            fields_json: row.try_get("fields_json")?,
            correlation_json: row.try_get("correlation_json")?,
            trace_id: row.try_get("trace_id")?,
        })
    }
}

/// The attempt of a row that holds `attempt_id`, `attempt_base` and `attempt_at`.
pub(crate) fn attempt_of(row: &PgRow) -> std::result::Result<Option<AuditRowAttempt>, sqlx::Error> {
    let id: Option<String> = row.try_get("attempt_id")?;
    let base: Option<i32> = row.try_get("attempt_base")?;
    let at: Option<OffsetDateTime> = row.try_get("attempt_at")?;
    Ok(id
        .zip(base)
        .zip(at)
        .map(|((id, base), at)| AuditRowAttempt { id, base, at }))
}

/// The statements that name an instance and bind the engine, with the name of each, for tests
/// that check their plans. The parameters are those of the statement in place.
#[doc(hidden)]
pub fn audit_instance_statements_sql() -> Vec<(&'static str, String)> {
    vec![
        ("history by seq", SQL_LIST_FOR_INSTANCE.to_owned()),
        ("settle doubtful", SQL_SETTLE_DOUBTFUL.to_owned()),
        ("erase clear records", SQL_ERASE_CLEAR_BATCH.to_owned()),
        ("transport insert", SQL_INSERT_TRANSPORT_INSTANCE.to_owned()),
        ("media of an instance", sql_list_media_for_instance()),
    ]
}

/// The statement [`PgAuditEventStore::delete_expired_batch`] runs (`$1` deployment, `$2`
/// retention in seconds, `$3` limit, `$4` engine), for tests that check its plan.
#[doc(hidden)]
pub fn delete_expired_batch_sql() -> String {
    sql_delete_expired_batch()
}

/// The statement [`PgAuditEventStore::list_for_instance_after_ordinal`] runs (`$1` deployment,
/// `$2` instance, `$3` ordinal, `$4` limit, `$5` engine), for tests that check its plan.
#[doc(hidden)]
pub fn history_by_ordinal_sql() -> String {
    SQL_LIST_FOR_INSTANCE_BY_ORDINAL.to_owned()
}

/// The statement [`PgAuditEventStore::list_media_page`] runs (`$1` deployment, `$2` the id
/// cursor, `$3` retention in seconds, `$4` limit, `$5` engine), for tests that check its plan.
#[doc(hidden)]
pub fn list_media_page_sql() -> String {
    sql_list_media_page()
}

impl PgAuditEventStore {
    /// The store of the engine `owner` over a pool of the audit database.
    pub fn new(pool: PgPool, owner: AuditOwner) -> Self {
        Self { pool, owner }
    }

    /// Every deployment this engine has, or had, rows of, in id order. Needs `SELECT` on
    /// `audit_deployment`. An entry that is not a deployment id cannot be scoped and is left out.
    pub async fn list_deployments(&self) -> Result<Vec<AuditDeployment>> {
        let ids: Vec<String> = sqlx::query_scalar(SQL_LIST_DEPLOYMENTS)
            .bind(self.owner.key())
            .fetch_all(&self.pool)
            .await
            .map_err(PersistenceError::db("audit_deployment list"))?;
        Ok(ids
            .into_iter()
            .filter_map(|id| DeploymentId::new(id).ok())
            .map(|id| AuditDeployment { id })
            .collect())
    }

    /// Take this engine's entry of `deployment` off the list if it has not been written for
    /// `unwritten_for` and no row of the engine is left. `true` when it was taken off. A writer that
    /// arrives at the same time either updates the entry first, and it stays, or puts it back.
    pub async fn forget_empty_deployment(
        &self,
        deployment: &DeploymentId,
        unwritten_for: std::time::Duration,
    ) -> Result<bool> {
        let mut tx = self.begin(deployment).await?;
        let forgotten = sqlx::query(SQL_FORGET_EMPTY_DEPLOYMENT)
            .bind(deployment.as_str())
            .bind(unwritten_for.as_secs_f64())
            .bind(self.owner.key())
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_deployment forget"))?
            .rows_affected();
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_deployment forget commit"))?;
        Ok(forgotten == 1)
    }

    /// Whether this engine has taken over the rows without an engine of all its own instances,
    /// and no older version has written since. `false` while the engine is not on the list.
    pub async fn engine_settled(&self) -> Result<bool> {
        let settled: Option<bool> = sqlx::query_scalar(SQL_ENGINE_SETTLED)
            .bind(self.owner.key())
            .fetch_optional(&self.pool)
            .await
            .map_err(PersistenceError::db("audit_engine settled read"))?;
        Ok(settled.unwrap_or(false))
    }

    /// Note that this engine has taken those rows over.
    pub async fn mark_engine_settled(&self) -> Result<()> {
        sqlx::query("SELECT audit_engine_settled($1)")
            .bind(self.owner.key())
            .execute(&self.pool)
            .await
            .map_err(PersistenceError::db("audit_engine settled"))?;
        Ok(())
    }

    async fn begin(
        &self,
        deployment: &DeploymentId,
    ) -> Result<sqlx::Transaction<'static, sqlx::Postgres>> {
        begin_audit_tx(&self.pool, self.owner, deployment).await
    }

    /// [`Self::begin`] for a method that inserts into `audit_event`.
    async fn begin_write(
        &self,
        deployment: &DeploymentId,
    ) -> Result<sqlx::Transaction<'static, sqlx::Postgres>> {
        begin_audit_write_tx(&self.pool, self.owner, deployment).await
    }

    /// Idempotent INSERT on a caller-supplied connection. `true` for a first-write, `false`
    /// when the row's `(deployment_id, instance_id, seq, attempt)` already exists (idempotent
    /// replay).
    ///
    /// An event whose type carries a `.` and that has no attempt (a transport's event) is not
    /// numbered by the caller: in an instance's journal it takes the instance's current high-water
    /// seq over the engine's events (its `row.seq` is ignored). One with an attempt keeps
    /// `row.seq`. In the deployment-level journal (no instance) both have seq 0. It is always a
    /// first write, unless its `spool_ref` was written before (then `false`).
    pub async fn insert_in(
        conn: &mut PgConnection,
        owner: AuditOwner,
        row: &AuditEventRow,
    ) -> Result<bool> {
        Self::insert_erased_in(conn, owner, row, None).await
    }

    /// [`Self::insert_in`] for a row that is being moved, which keeps the time its clear values
    /// were removed. A row of the deployment-level journal is never moved, and takes none.
    pub(crate) async fn insert_erased_in(
        conn: &mut PgConnection,
        owner: AuditOwner,
        row: &AuditEventRow,
        clear_erased_at: Option<OffsetDateTime>,
    ) -> Result<bool> {
        if is_transport_audit_event_type(&row.event_type) {
            let query = match row.instance_id {
                Some(instance) => sqlx::query(SQL_INSERT_TRANSPORT_INSTANCE)
                    .bind(row.deployment.as_str())
                    .bind(instance),
                None => sqlx::query(SQL_INSERT_TRANSPORT_DEPLOYMENT).bind(row.deployment.as_str()),
            };
            let query = query
                .bind(row.at)
                .bind(&row.event_type)
                .bind(&row.node_id)
                .bind(&row.diagnostic_code)
                .bind(&row.diagnostic_json)
                .bind(&row.payload_json)
                .bind(&row.spool_ref)
                .bind(row.attempt.as_ref().map(|a| a.id.as_str()))
                .bind(row.attempt.as_ref().map(|a| a.base))
                .bind(row.attempt.as_ref().map(|a| a.at))
                .bind(&row.undecided)
                .bind(&row.masked_json)
                .bind(row.redaction_off);
            let query = match row.instance_id {
                Some(_) => query.bind(row.seq).bind(clear_erased_at),
                None => query,
            };
            let query = query
                .bind(owner.key())
                .bind(&row.point)
                .bind(&row.point_key)
                .bind(&row.fields_json)
                .bind(row.stored_correlation())
                .bind(&row.trace_id);
            let inserted = query
                .execute(conn)
                .await
                .map_err(PersistenceError::db("audit_event transport insert"))?
                .rows_affected();
            return Ok(inserted == 1);
        }
        let inserted = sqlx::query(SQL_INSERT)
            .bind(row.deployment.as_str())
            .bind(row.instance_id)
            .bind(row.seq)
            .bind(row.at)
            .bind(&row.event_type)
            .bind(&row.node_id)
            .bind(&row.diagnostic_code)
            .bind(&row.diagnostic_json)
            .bind(&row.payload_json)
            .bind(&row.spool_ref)
            .bind(row.attempt.as_ref().map(|a| a.id.as_str()))
            .bind(row.attempt.as_ref().map(|a| a.base))
            .bind(row.attempt.as_ref().map(|a| a.at))
            .bind(&row.undecided)
            .bind(&row.masked_json)
            .bind(row.redaction_off)
            .bind(clear_erased_at)
            .bind(owner.key())
            .bind(&row.point)
            .bind(&row.point_key)
            .bind(&row.fields_json)
            .bind(row.stored_correlation())
            .bind(&row.trace_id)
            .execute(conn)
            .await
            .map_err(PersistenceError::db("audit_event insert"))?
            .rows_affected();
        Ok(inserted == 1)
    }

    /// Persist one audit row in its own deployment-scoped transaction (RLS GUC set). `true`
    /// for a first-write, `false` for an already-present row (see [`Self::insert_in`]).
    pub async fn insert(&self, row: &AuditEventRow) -> Result<bool> {
        let mut tx = self.begin_write(&row.deployment).await?;
        let first = Self::insert_in(&mut tx, self.owner, row).await?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_event insert commit"))?;
        Ok(first)
    }

    /// Persist a run of rows of ONE deployment in a single deployment-scoped transaction — one
    /// commit for the lot, which is what lets the audit writer keep up with an engine emitting
    /// thousands of events a second on a durable database. Returns the number of first-writes
    /// (replayed rows are skipped, as in [`Self::insert`]).
    ///
    /// Each instance's rows are written in the order given, so their journal ordinals follow it.
    /// Rows of different instances are grouped by instance first (a stable sort, so per-instance
    /// order is untouched): the ordinal trigger takes a per-instance advisory lock that is held
    /// to commit, and taking those locks in one global order means two batches touching the same
    /// instances wait for each other instead of deadlocking. A transport event keeps its place
    /// among its instance's engine events (it is numbered from the engine events before it).
    ///
    /// All or nothing: on `Err` nothing of the batch was committed, so the caller may write the
    /// rows again (one by one, to isolate a bad row) without duplicating any. A row of another
    /// deployment is a caller error, refused before anything is written.
    pub async fn insert_batch(&self, rows: &[AuditEventRow]) -> Result<u64> {
        let Some(first) = rows.first() else {
            return Ok(0);
        };
        let deployment = &first.deployment;
        if let Some(other) = rows.iter().find(|r| &r.deployment != deployment) {
            return Err(PersistenceError::InvalidArgument(format!(
                "audit_event batch mixes deployments '{}' and '{}'",
                deployment.as_str(),
                other.deployment.as_str()
            )));
        }
        let mut ordered: Vec<&AuditEventRow> = rows.iter().collect();
        ordered.sort_by_key(|r| r.instance_id);

        let mut tx = self.begin_write(deployment).await?;
        let written = Self::insert_ordered_in(&mut tx, self.owner, deployment, &ordered).await?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_event batch commit"))?;
        Ok(written.inserted)
    }

    /// Persist rows of ANY deployments in ONE transaction — the SQL audit store's shipped batch.
    /// The transaction re-scopes itself per deployment (`sutra.deployment_id` is transaction-local,
    /// so each run of one deployment's rows is written under its own scope), and commits once.
    /// Returns the number of first-writes and the rows that were lost. A row is skipped when its
    /// `spool_ref` was written before (a repeat), or when its `(deployment, instance, seq,
    /// attempt)` was (then it is [`ShippedBatch::dropped`]).
    ///
    /// After the rows of a deployment are written, the doubtful rows of the instances written are
    /// settled: a row marked undecided for one of [`REPLACEABLE_UNDECIDED`] is deleted when a
    /// later attempt from the same base is stored, and an undecided cancel is deleted when a
    /// later decided pass is. Such a row is not a dropped row. Every insert of an instance's row
    /// holds that instance's lock to commit, so of two overlapping batches the second to get it
    /// sees what the first wrote and settles it, whichever of the two wrote the doubtful row.
    ///
    /// Rows are written grouped by `(deployment, instance)` in one global order (a stable sort,
    /// so each instance's rows keep the order given): the ordinal trigger's per-instance locks are
    /// then always taken in the same order, and two batches never deadlock. All or nothing: on
    /// `Err` nothing was committed and the caller ships the same batch again.
    pub async fn insert_shipped(&self, rows: &[AuditEventRow]) -> Result<ShippedBatch> {
        if rows.is_empty() {
            return Ok(ShippedBatch::default());
        }
        let mut ordered: Vec<&AuditEventRow> = rows.iter().collect();
        ordered.sort_by(|a, b| {
            (a.deployment.as_str(), a.instance_id).cmp(&(b.deployment.as_str(), b.instance_id))
        });
        // Before the batch's transaction: the trigger on `audit_event` then finds fresh entries and
        // takes no lock, so no batch holds a deployment's entry while it waits for an instance's.
        let mut deployments: Vec<&str> = ordered.iter().map(|r| r.deployment.as_str()).collect();
        deployments.dedup();
        sqlx::query(SQL_TOUCH_DEPLOYMENTS)
            .bind(deployments)
            .bind(self.owner.key())
            .execute(&self.pool)
            .await
            .map_err(PersistenceError::db("audit_deployment touch"))?;
        let mut tx = self.begin_write(&ordered[0].deployment).await?;
        let mut shipped = ShippedBatch::default();
        let mut start = 0;
        while start < ordered.len() {
            let deployment = &ordered[start].deployment;
            let mut end = start + 1;
            while end < ordered.len() && &ordered[end].deployment == deployment {
                end += 1;
            }
            if start > 0 {
                crate::scope::set_deployment_guc(&mut tx, deployment).await?;
            }
            let rows = &ordered[start..end];
            // Rows an older version wrote of these instances become this engine's before anything
            // of the batch is numbered, stored or settled.
            let mut of_batch: Vec<Uuid> = rows.iter().filter_map(|r| r.instance_id).collect();
            of_batch.dedup();
            if !of_batch.is_empty() {
                Self::adopt_instances_in(&mut tx, deployment, &of_batch).await?;
            }
            let written = Self::insert_ordered_in(&mut tx, self.owner, deployment, rows).await?;
            let mut instances: Vec<Uuid> = rows
                .iter()
                .filter(|r| r.attempt.is_some())
                .filter_map(|r| r.instance_id)
                .collect();
            instances.dedup();
            if !instances.is_empty() {
                Self::settle_doubtful_in(&mut tx, self.owner, deployment, &instances).await?;
            }
            shipped.inserted += written.inserted;
            shipped.dropped.extend(written.dropped);
            start = end;
        }
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_event shipped batch commit"))?;
        Ok(shipped)
    }

    /// Take over the rows without an engine of `instances` in `deployment`, on a connection in the
    /// scope of the engine and the deployment.
    pub(crate) async fn adopt_instances_in(
        conn: &mut PgConnection,
        deployment: &DeploymentId,
        instances: &[Uuid],
    ) -> Result<u64> {
        let taken: i64 = sqlx::query_scalar(SQL_ADOPT_INSTANCES)
            .bind(deployment.as_str())
            .bind(instances)
            .fetch_one(conn)
            .await
            .map_err(PersistenceError::db("audit_event adopt instances"))?;
        Ok(u64::try_from(taken).unwrap_or(0))
    }

    /// The proof that this engine wrote the rows without an engine of `instances`: it works on
    /// them. In a transaction of its own. Returns the rows taken over.
    pub async fn adopt_instances(
        &self,
        deployment: &DeploymentId,
        instances: &[Uuid],
    ) -> Result<u64> {
        let mut tx = self.begin(deployment).await?;
        let taken = Self::adopt_instances_in(&mut tx, deployment, instances).await?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_event adopt commit"))?;
        Ok(taken)
    }

    /// Delete the doubtful rows of `instances` that the rows now stored show did not happen
    /// ([`SQL_SETTLE_DOUBTFUL`]), on `conn` (in the deployment's scope), as a statement of its own
    /// after the inserts: under READ COMMITTED it sees what a batch that held the instance's lock
    /// before this one committed. Returns the number of rows deleted.
    async fn settle_doubtful_in(
        conn: &mut PgConnection,
        owner: AuditOwner,
        deployment: &DeploymentId,
        instances: &[Uuid],
    ) -> Result<u64> {
        let done = sqlx::query(SQL_SETTLE_DOUBTFUL)
            .bind(deployment.as_str())
            .bind(instances)
            .bind(&REPLACEABLE_UNDECIDED[..])
            .bind(FIRST_NON_PASS_BASE)
            .bind(owner.key())
            .execute(&mut *conn)
            .await
            .map_err(PersistenceError::db("audit_event settle doubtful rows"))?;
        Ok(done.rows_affected())
    }

    /// Write rows of one deployment, already in write order, on `conn` (in its scope): runs of
    /// engine events as one multi-row insert each, transport events one by one.
    async fn insert_ordered_in(
        conn: &mut PgConnection,
        owner: AuditOwner,
        deployment: &DeploymentId,
        ordered: &[&AuditEventRow],
    ) -> Result<ShippedBatch> {
        let mut written = ShippedBatch::default();
        let mut start = 0;
        while start < ordered.len() {
            if is_transport_audit_event_type(&ordered[start].event_type) {
                if Self::insert_in(conn, owner, ordered[start]).await? {
                    written.inserted += 1;
                }
                start += 1;
                continue;
            }
            let mut end = start + 1;
            while end < ordered.len() && !is_transport_audit_event_type(&ordered[end].event_type) {
                end += 1;
            }
            let run = &ordered[start..end];
            let inserted = Self::insert_engine_run_in(conn, owner, deployment, run).await?;
            written.inserted += inserted;
            if inserted < run.len() as u64 {
                written
                    .dropped
                    .extend(Self::dropped_of_run_in(conn, run).await?);
            }
            start = end;
        }
        Ok(written)
    }

    /// The rows of a run of engine events, just written on `conn` with some skipped, whose spool
    /// record is not stored. A row without a spool record cannot be told from a repeat and is not
    /// reported.
    async fn dropped_of_run_in(
        conn: &mut PgConnection,
        run: &[&AuditEventRow],
    ) -> Result<Vec<DroppedAuditRow>> {
        let spool_refs: Vec<&str> = run.iter().filter_map(|r| r.spool_ref.as_deref()).collect();
        if spool_refs.is_empty() {
            return Ok(Vec::new());
        }
        let stored: std::collections::HashSet<String> = sqlx::query_scalar(SQL_STORED_SPOOL_REFS)
            .bind(spool_refs)
            .fetch_all(conn)
            .await
            .map_err(PersistenceError::db("audit_event stored spool records"))?
            .into_iter()
            .collect();
        Ok(run
            .iter()
            .filter_map(|row| {
                let spool_ref = row.spool_ref.as_ref().filter(|r| !stored.contains(*r))?;
                Some(DroppedAuditRow {
                    deployment: row.deployment.clone(),
                    instance_id: row.instance_id,
                    seq: row.seq,
                    event_type: row.event_type.clone(),
                    spool_ref: spool_ref.clone(),
                })
            })
            .collect())
    }

    /// One multi-row INSERT of engine events ([`SQL_INSERT_BATCH`]); returns the rows written.
    async fn insert_engine_run_in(
        conn: &mut PgConnection,
        owner: AuditOwner,
        deployment: &DeploymentId,
        rows: &[&AuditEventRow],
    ) -> Result<u64> {
        let instance_ids: Vec<Option<Uuid>> = rows.iter().map(|r| r.instance_id).collect();
        let seqs: Vec<i32> = rows.iter().map(|r| r.seq).collect();
        let ats: Vec<OffsetDateTime> = rows.iter().map(|r| r.at).collect();
        let event_types: Vec<&str> = rows.iter().map(|r| r.event_type.as_str()).collect();
        let node_ids: Vec<Option<&str>> = rows.iter().map(|r| r.node_id.as_deref()).collect();
        let codes: Vec<Option<&str>> = rows.iter().map(|r| r.diagnostic_code.as_deref()).collect();
        let diagnostics: Vec<Option<&str>> =
            rows.iter().map(|r| r.diagnostic_json.as_deref()).collect();
        let payloads: Vec<&str> = rows.iter().map(|r| r.payload_json.as_str()).collect();
        let spool_refs: Vec<Option<&str>> = rows.iter().map(|r| r.spool_ref.as_deref()).collect();
        let attempt_ids: Vec<Option<&str>> = rows
            .iter()
            .map(|r| r.attempt.as_ref().map(|a| a.id.as_str()))
            .collect();
        let attempt_bases: Vec<Option<i32>> = rows
            .iter()
            .map(|r| r.attempt.as_ref().map(|a| a.base))
            .collect();
        let attempt_ats: Vec<Option<OffsetDateTime>> = rows
            .iter()
            .map(|r| r.attempt.as_ref().map(|a| a.at))
            .collect();
        let undecided: Vec<Option<&str>> = rows.iter().map(|r| r.undecided.as_deref()).collect();
        let masked: Vec<Option<&str>> = rows.iter().map(|r| r.masked_json.as_deref()).collect();
        let redaction_off: Vec<bool> = rows.iter().map(|r| r.redaction_off).collect();
        let points: Vec<Option<&str>> = rows.iter().map(|r| r.point.as_deref()).collect();
        let point_keys: Vec<Option<&str>> = rows.iter().map(|r| r.point_key.as_deref()).collect();
        let fields: Vec<Option<&str>> = rows.iter().map(|r| r.fields_json.as_deref()).collect();
        let correlations: Vec<Option<&str>> = rows.iter().map(|r| r.stored_correlation()).collect();
        let trace_ids: Vec<Option<&str>> = rows.iter().map(|r| r.trace_id.as_deref()).collect();
        let mut counted: std::collections::HashMap<Uuid, i32> = std::collections::HashMap::new();
        let places: Vec<i32> = rows
            .iter()
            .map(|r| {
                r.instance_id.map_or(0, |id| {
                    let place = counted.entry(id).or_insert(0);
                    *place += 1;
                    *place
                })
            })
            .collect();
        let journals: Vec<Uuid> = counted.keys().copied().collect();
        let done = sqlx::query(SQL_INSERT_BATCH)
            .bind(deployment.as_str())
            .bind(instance_ids)
            .bind(seqs)
            .bind(ats)
            .bind(event_types)
            .bind(node_ids)
            .bind(codes)
            .bind(diagnostics)
            .bind(payloads)
            .bind(spool_refs)
            .bind(attempt_ids)
            .bind(attempt_bases)
            .bind(attempt_ats)
            .bind(undecided)
            .bind(masked)
            .bind(redaction_off)
            .bind(owner.key())
            .bind(places)
            .bind(journals)
            .bind(points)
            .bind(point_keys)
            .bind(fields)
            .bind(correlations)
            .bind(trace_ids)
            .execute(conn)
            .await
            .map_err(PersistenceError::db("audit_event batch insert"))?;
        Ok(done.rows_affected())
    }

    /// One seq-ordered PAGE of an instance's audit journal — the read side of the trail this store
    /// has been writing since V201, and the backing of `GET /admin/instances/{id}/history`.
    ///
    /// Cursor paging on the per-instance seq (`seq > after_seq`, ascending; one number's rows in
    /// the order their attempts began, so a page border between two of them loses the rest) — the
    /// LEGACY cursor,
    /// kept for existing clients. It can miss a row: a transport event takes the seq of the engine
    /// event it followed, so one written after a reader passed that seq is behind the cursor.
    /// [`Self::list_for_instance_after_ordinal`] is the lossless form. Pass `after_seq = 0` for
    /// the first page (seqs start at 1) and the last returned `seq` for the next; a short page
    /// means the end of the journal.
    ///
    /// An empty result is NOT an error and NOT proof the instance never ran: the journal is
    /// written only for a process that declares `<q:audit>` and routes it to the SQL audit store,
    /// so an instance without that has no rows at all. The endpoint says so in its response rather
    /// than implying the history was lost.
    pub async fn list_for_instance(
        &self,
        deployment: &DeploymentId,
        instance_id: Uuid,
        after_seq: i32,
        limit: i64,
    ) -> Result<Vec<AuditEventRecord>> {
        self.list_page(
            deployment,
            sqlx::query_as(SQL_LIST_FOR_INSTANCE)
                .bind(deployment.as_str())
                .bind(instance_id)
                .bind(after_seq)
                .bind(limit)
                .bind(self.owner.key()),
        )
        .await
    }

    /// One ordinal-ordered PAGE of an instance's audit journal: the rows with `ordinal >
    /// after_ordinal`, ascending. LOSSLESS while the instance is still writing: an instance's
    /// ordinals become visible in increasing order (V203 assigns them under a per-instance lock
    /// held to commit), so a row a later page could return is never numbered below a cursor
    /// already handed out — which a `seq` cursor cannot promise, because a transport event takes
    /// the seq of the engine event it followed. Pass `after_ordinal = 0` for the first page and
    /// the last returned `ordinal` for the next.
    pub async fn list_for_instance_after_ordinal(
        &self,
        deployment: &DeploymentId,
        instance_id: Uuid,
        after_ordinal: i64,
        limit: i64,
    ) -> Result<Vec<AuditEventRecord>> {
        self.list_page(
            deployment,
            sqlx::query_as(SQL_LIST_FOR_INSTANCE_BY_ORDINAL)
                .bind(deployment.as_str())
                .bind(instance_id)
                .bind(after_ordinal)
                .bind(limit)
                .bind(self.owner.key()),
        )
        .await
    }

    async fn list_page(
        &self,
        deployment: &DeploymentId,
        query: sqlx::query::QueryAs<
            '_,
            sqlx::Postgres,
            AuditEventRecord,
            sqlx::postgres::PgArguments,
        >,
    ) -> Result<Vec<AuditEventRecord>> {
        let mut tx = self.begin(deployment).await?;
        let rows = query
            .fetch_all(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_event list for instance"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_event list for instance commit"))?;
        Ok(rows)
    }

    /// The not-yet-erased media payloads of one instance, as `(row id, payload)`.
    pub async fn list_media_for_instance(
        &self,
        deployment: &DeploymentId,
        instance_id: Uuid,
    ) -> Result<Vec<(i64, String)>> {
        let mut tx = self.begin(deployment).await?;
        let rows: Vec<(i64, String)> = sqlx::query_as(&sql_list_media_for_instance())
            .bind(deployment.as_str())
            .bind(instance_id)
            .bind(vec![self.owner.key()])
            .fetch_all(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_event list media for instance"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_event list media commit"))?;
        Ok(rows)
    }

    /// Delete one batch of `deployment`'s audit rows older than `retention`, at most `batch` rows,
    /// keeping media events whose object is not erased yet. Returns the rows deleted; the caller
    /// loops while a batch comes back full.
    pub async fn delete_expired_batch(
        &self,
        deployment: &DeploymentId,
        retention: std::time::Duration,
        batch: i64,
    ) -> Result<u64> {
        let mut tx = self.begin(deployment).await?;
        let deleted = sqlx::query(&sql_delete_expired_batch())
            .bind(deployment.as_str())
            .bind(retention.as_secs_f64())
            .bind(batch)
            .bind(self.owner.key())
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_event retention delete"))?
            .rows_affected();
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_event retention commit"))?;
        Ok(deleted)
    }

    /// Up to `limit` not-yet-erased media rows of `deployment` with an id above `after_id`, in id
    /// order, each saying whether its instance has a terminal event older than `retention` (see
    /// [`PendingMediaRow`]).
    pub async fn list_media_page(
        &self,
        deployment: &DeploymentId,
        after_id: i64,
        retention: std::time::Duration,
        limit: i64,
    ) -> Result<Vec<PendingMediaRow>> {
        let mut tx = self.begin(deployment).await?;
        let rows: Vec<(i64, Uuid, String, bool, bool, bool)> =
            sqlx::query_as(&sql_list_media_page())
                .bind(deployment.as_str())
                .bind(after_id)
                .bind(retention.as_secs_f64())
                .bind(limit)
                .bind(self.owner.key())
                .fetch_all(&mut *tx)
                .await
                .map_err(PersistenceError::db("audit_event list media page"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_event list media page commit"))?;
        Ok(rows
            .into_iter()
            .map(
                |(
                    id,
                    instance_id,
                    payload_json,
                    terminal_event_expired,
                    quiet_since_retention,
                    instance_erased,
                )| PendingMediaRow {
                    id,
                    instance_id,
                    payload_json,
                    terminal_event_expired,
                    quiet_since_retention,
                    instance_erased,
                },
            )
            .collect())
    }

    /// Replace one row's payload — the media-erasure amendment, which says the media the row
    /// referenced was deleted.
    pub async fn amend_payload(
        &self,
        deployment: &DeploymentId,
        row_id: i64,
        payload_json: &str,
    ) -> Result<u64> {
        let mut tx = self.begin(deployment).await?;
        let amended = sqlx::query(SQL_AMEND_PAYLOAD)
            .bind(deployment.as_str())
            .bind(row_id)
            .bind(payload_json)
            .bind(self.owner.key())
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_event amend payload"))?
            .rows_affected();
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_event amend payload commit"))?;
        Ok(amended)
    }

    /// Take away the erasure marks this engine has set that are older than `older_than`, and return
    /// how many. The audit
    /// retention calls it with its own age: a row that arrives later is older than the retention
    /// and goes with the next sweep. Needs `DELETE` on `audit_event`.
    pub async fn forget_erased(&self, older_than: std::time::Duration) -> Result<u64> {
        let mut tx = self.begin(&DeploymentId::system()).await?;
        let gone: i64 = sqlx::query_scalar(SQL_FORGET_ERASED)
            .bind(older_than.as_secs_f64())
            .fetch_one(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_erasure forget"))?;
        tx.commit()
            .await
            .map_err(PersistenceError::db("audit_erasure forget commit"))?;
        Ok(u64::try_from(gone).unwrap_or(0))
    }

    /// How many of `deployment`'s rows written in clear still hold their values, within
    /// `range`.
    pub async fn count_clear_records(
        &self,
        deployment: &DeploymentId,
        range: &ClearRecordRange,
    ) -> Result<u64> {
        let mut tx = self.begin(deployment).await?;
        let count: i64 = sqlx::query_scalar(SQL_COUNT_CLEAR)
            .bind(deployment.as_str())
            .bind(range.from)
            .bind(range.to)
            .bind(self.owner.key())
            .fetch_one(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_event count clear records"))?;
        tx.commit().await.map_err(PersistenceError::db(
            "audit_event count clear records commit",
        ))?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    /// Remove the values from up to `limit` of `deployment`'s rows written in clear: the payload
    /// (a media reference stays) and a failure's text, keeping the row, its code and the list of
    /// what was masked, and stamping `clear_erased_at`. `instances` narrows it to those instances.
    /// Returns the rows done; the caller loops while a batch comes back full.
    pub async fn erase_clear_batch(
        &self,
        deployment: &DeploymentId,
        range: &ClearRecordRange,
        instances: Option<&[Uuid]>,
        limit: i64,
    ) -> Result<u64> {
        let mut tx = self.begin(deployment).await?;
        let erased = sqlx::query(SQL_ERASE_CLEAR_BATCH)
            .bind(deployment.as_str())
            .bind(range.from)
            .bind(range.to)
            .bind(instances)
            .bind(limit)
            .bind(self.owner.key())
            .execute(&mut *tx)
            .await
            .map_err(PersistenceError::db("audit_event erase clear records"))?
            .rows_affected();
        tx.commit().await.map_err(PersistenceError::db(
            "audit_event erase clear records commit",
        ))?;
        Ok(erased)
    }
}
