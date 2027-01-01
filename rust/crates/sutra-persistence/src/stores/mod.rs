//! Store traits + PostgreSQL (sqlx) implementations for the persistence subsystems
//! (`deployment_id` everywhere, GUC `sutra.deployment_id`).
//!
//! Every deployment-scoped operation follows the same shape: open a transaction, set the
//! `sutra.deployment_id` GUC ([`crate::scope`]), run explicitly-bound SQL, commit. The
//! `*_in` associated functions run the same SQL on a caller-supplied connection — the
//! building blocks for the strict transactional step ([`crate::step`]) and for tests that
//! need to hold transactions open (row locks, SKIP LOCKED).

mod alias;
pub(crate) mod audit_across;
mod audit_event;
mod audit_hand_over;
mod capacity;
mod channel;
mod data_key;
mod dead_letter;
mod deployment_archive;
mod deployment_owner;
mod endpoint_holder;
mod engine_identity;
mod external_task;
mod inbox;
mod inflight;
mod instance;
mod lease;
mod open_work;
mod outbox;
mod subject_index;
mod timer_schedule;
mod wait_state;

pub use alias::{AliasRow, AliasStore, PgAliasStore};
pub use audit_across::{
    audit_across_instance_statements_sql, audit_adoption_statements_sql, AdoptionRefusal,
    AdoptionReport, AdoptionStep, EmptiedRows, EngineEntry, EngineRange, EngineRows,
    OtherEngineRows, PgAuditAcrossStore, RangeCount, RangeLeft, RouteStep, RowsElsewhere,
    AUDIT_ENGINE_GONE_AFTER, AUDIT_ENGINE_IN_USE, AUDIT_OLDER_WRITER_WINDOW,
};
pub(crate) use audit_event::attempt_of;
pub use audit_event::{
    audit_instance_statements_sql, delete_expired_batch_sql, history_by_ordinal_sql,
    list_media_page_sql, AuditDeployment, AuditEventRecord, AuditEventRow, AuditRowAttempt,
    ClearRecordRange, DroppedAuditRow, PendingMediaRow, PgAuditEventStore, ShippedBatch,
    AUDIT_HISTORY_PAGE_DEFAULT, AUDIT_HISTORY_PAGE_MAX, REPLACEABLE_UNDECIDED,
};
pub use audit_hand_over::{
    audit_hand_over_take_sql, HandOverAsk, HandOverBacklog, HandOverBatch, HandOverRow,
    HandOverSight, HandOverState, HandOverTake, HandOverUse, PgAuditHandOverStore, WaitingRow,
};
pub use capacity::{
    PgCapacitySlotStore, SlotClaim, SlotGrant, SlotSelection, SLOT_INBOUND, SLOT_OUTBOUND,
};
pub use channel::{ChannelConcurrencyStore, PgChannelConcurrencyStore};
pub use data_key::PgDataKeyStore;
pub use dead_letter::{
    DeadLetterRecord, DeadLetterReplayPayload, DeadLetterRow, PgDeadLetterStore,
    DEAD_LETTER_PAGE_DEFAULT, DEAD_LETTER_PAGE_MAX,
};
pub use deployment_archive::{
    ActiveArchive, ArchiveStatus, ArchiveStatusRow, NewArchive, PgDeploymentArchiveStore,
    ServedArchiveRow,
};
pub use deployment_owner::PgDeploymentOwnerStore;
pub use endpoint_holder::{
    EndpointHolderRow, PgEndpointHolderStore, ENDPOINT_HOLDER_IDENTITY_MAX,
    ENDPOINT_HOLDER_LABEL_MAX, ENDPOINT_HOLDER_OWNER_MAX, ENDPOINT_HOLDER_TRANSPORT_MAX,
};
pub use engine_identity::{EngineIdentity, PgEngineIdentityStore};
pub use external_task::{ExternalTaskRow, ExternalTaskStore, PgExternalTaskStore};
pub use inbox::{InboxSeenState, InboxStore, PgInboxStore};
pub use inflight::PgInflightChainStore;
pub use instance::{
    HeldRefresh, InstanceFilter, InstanceState, InstanceStore, InstanceSummary, OwnedInstanceState,
    PgInstanceStore,
};
pub use open_work::{
    open_instance_counts_sql, open_instance_page_sql, OpenWork, OpenWorkItem, OpenWorkPage,
    OpenWorkState, PgOpenWorkStore,
};
// Shared decode/status-filter helper for the dialect `list` impls (mysql/mssql).
pub(crate) use instance::summarise_instances;
pub use lease::{Lease, LeaseStore, PgLeaseStore};
pub use outbox::{OutboxEntry, OutboxStore, PgOutboxStore, ReplyMode};
pub use subject_index::{PgSubjectIndexStore, SubjectIndexStore};
pub use timer_schedule::{
    DueTimerSchedule, PgTimerScheduleStore, TimerScheduleArming, TimerScheduleRow,
    SCHEDULE_STATUS_RESOLVED, SCHEDULE_STATUS_SCHEDULED,
};
pub use wait_state::{
    DueTimer, InstanceWait, PgWaitStateStore, WaitStateStore, WaitingEvent, WaitingFilter,
    KIND_MESSAGE, KIND_TIMER, STATUS_RESOLVED, STATUS_WAITING,
};
