//! The telemetry audit store (`"otel"`): each [`AuditEvent`] as an OTLP **log record** on the
//! `sutra.audit` instrumentation scope, through a DEDICATED logs pipeline pointed at
//! `SUTRA_AUDIT_OTEL_ENDPOINT` — a separate audit observability stack, NEVER the engine's telemetry
//! stream. The `sutra.audit` scope plus the audit-context attributes (deployment / instance / seq /
//! event) are what a collector routes on, so audit is precisely cullable and never buried in the
//! telemetry firehose.
//!
//! The pipeline exports only when the shipper asks, so each export's own result is known: the
//! SDK's batch processor drops what does not fit its queue and ignores a refused background export,
//! which would let the shipper's checkpoint pass records no collector holds.
//!
//! The dedicated pipelines are the store's own, one for each engine: engines of one process share
//! nothing of them, so each exports to the endpoint of its own configuration. A pipeline is made
//! in two steps. The gRPC exporter spawns its connection task when it is built, so that build must
//! run inside the tokio runtime: [`OtelAuditSink::open`] takes the runtime handle and enters it,
//! and the engine boot calls it before any executor lane starts. The pipeline around an exporter
//! is made at the first shipment from a source, because its resource names that source
//! (`service.instance.id`): each spool is then a stream of its own, so one engine's backlog is
//! never refused as older than another engine's records. An engine's sources are its spool and the
//! records handed over in its database.
//!
//! Each record also carries the instance's correlation keys, one `correlation.<alias name>`
//! attribute per `<q:alias>` (already redacted by the executor).
//!
//! An observability environment may be the only audit store, so the record of a named audit point
//! is complete: its body is the file store's line, and its name, key and fields are attributes
//! too, for queries.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use opentelemetry::logs::{AnyValue, LogRecord as _, Logger as _, LoggerProvider as _, Severity};
use opentelemetry::trace::{SpanId, TraceId};
use opentelemetry::InstrumentationScope;
use opentelemetry_otlp::WithExportConfig as _;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::logs::{
    LogBatch, LogExporter, LogProcessor, SdkLogRecord, SdkLoggerProvider,
};
use opentelemetry_sdk::Resource;
use sutra_channels::audit_files::file_line;
use sutra_channels::{AuditEvent, AuditPoint, Diagnostic, SpoolRecord, AUDIT_SINK_WRITE_FAILED};

/// Groups up to this many bytes per message; half of what a collector accepts by default.
const GROUP_BYTES: usize = 2 * 1024 * 1024;
/// The default of `sutra.audit.otel.max-record-bytes`, as the tests use it.
#[cfg(test)]
const MAX_RECORD_BYTES: usize = 2 * 1024 * 1024;
/// A point's key or field value over this many bytes is in the body only.
const ATTRIBUTE_VALUE_MAX_BYTES: usize = 512;
/// The point field that holds message text.
const MESSAGE_FIELD: &str = "message";
/// The body of every record but a point's.
const EVENT_BODY: &str = "audit event";
/// The resource attribute that tells one spool's records from another's.
const SERVICE_INSTANCE_ID: &str = "service.instance.id";
const GROUP_BYTES_MIN: usize = 64 * 1024;
/// How often the same message may be refused before it is made smaller.
const REFUSALS_BEFORE_SMALLER: u32 = 3;
/// After this long without a refusal, groups have their full size again.
const GROUP_BYTES_RESTORE: Duration = Duration::from_secs(600);
/// How long one export may take.
const EXPORT_LIMIT: Duration = Duration::from_secs(30);

/// A record was made smaller for the telemetry store.
const RECORD_TRUNCATED: &str = "SUTRA.AUDIT.RECORD_TRUNCATED";
/// `sutra.audit.records_truncated`: records shortened for the telemetry store.
pub(crate) const METRIC_AUDIT_RECORDS_TRUNCATED: &str = "sutra.audit.records_truncated";

/// The audit pipeline's default `service.name`.
pub const AUDIT_SERVICE_NAME: &str = "sutra-audit";

/// One pipeline for each source of records, made by the first call that names it.
struct AuditPipelines<E: LogExporter = opentelemetry_otlp::LogExporter> {
    build: Box<dyn Fn() -> Option<E> + Send>,
    /// The exporter built last that no source has taken yet.
    spare: Option<E>,
    audit: crate::config::AuditConfig,
    by_source: HashMap<String, Arc<AuditOtelPipeline<E>>>,
    /// The records its pipelines shortened.
    shortened: Arc<AtomicU64>,
}

impl<E: LogExporter + 'static> AuditPipelines<E> {
    /// Calls `build` once, for `spare`; `None` when it gives none.
    fn new(
        build: Box<dyn Fn() -> Option<E> + Send>,
        audit: crate::config::AuditConfig,
    ) -> Option<Self> {
        let spare = Some(build()?);
        Some(AuditPipelines {
            build,
            spare,
            audit,
            by_source: HashMap::new(),
            shortened: Arc::default(),
        })
    }

    /// Count the records shortened in `total`, which the engine's meters read.
    fn counting(mut self, total: Arc<AtomicU64>) -> Self {
        self.shortened = total;
        self
    }

    /// The known pipeline, else one around `spare` or a new exporter; `None` when none can be
    /// built.
    fn of(&mut self, source: &str) -> Option<Arc<AuditOtelPipeline<E>>> {
        if let Some(pipeline) = self.by_source.get(source) {
            return Some(Arc::clone(pipeline));
        }
        let exporter = self.spare.take().or_else(|| (self.build)())?;
        let env = std::env::var("OTEL_RESOURCE_ATTRIBUTES").ok();
        let resource = audit_resource(&self.audit, source, env.as_deref());
        let pipeline = Arc::new(
            configured_pipeline(exporter, resource, &self.audit)
                .counting(Arc::clone(&self.shortened)),
        );
        self.by_source
            .insert(source.to_string(), Arc::clone(&pipeline));
        Some(pipeline)
    }
}

/// A pipeline bounded as `audit` configures it.
fn configured_pipeline<E: LogExporter + 'static>(
    exporter: E,
    resource: Resource,
    audit: &crate::config::AuditConfig,
) -> AuditOtelPipeline<E> {
    AuditOtelPipeline::new(exporter, resource, audit.otel_max_record_bytes)
}

/// A pipeline's OTel resource, which is the engine telemetry's (see
/// [`crate::otel::build_resource`]): `OTEL_RESOURCE_ATTRIBUTES` and the engine's
/// `sutra.telemetry.resource-attributes` (`audit.otel_resource_attributes`), with `service.name` =
/// `sutra.audit.otel.service-name`, else [`AUDIT_SERVICE_NAME`], and `service.instance.id` = the
/// source of its records unless those attributes set it.
/// `env_attributes` is the value of `OTEL_RESOURCE_ATTRIBUTES`: an instance id the operator set there, or in the engine's own
/// resource attributes, is kept.
fn audit_resource(
    audit: &crate::config::AuditConfig,
    spool_id: &str,
    env_attributes: Option<&str>,
) -> Resource {
    let mut attributes = audit.otel_resource_attributes.clone();
    let named = attributes.iter().any(|(k, _)| k == SERVICE_INSTANCE_ID)
        || env_attributes.is_some_and(|pairs| {
            pairs
                .split(',')
                .filter_map(|pair| pair.split_once('='))
                .any(|(k, _)| k.trim() == SERVICE_INSTANCE_ID)
        });
    if !named {
        attributes.push((SERVICE_INSTANCE_ID.to_string(), spool_id.to_string()));
    }
    crate::otel::build_resource(
        audit
            .otel_service_name
            .as_deref()
            .unwrap_or(AUDIT_SERVICE_NAME),
        &attributes,
    )
}

fn build_audit_exporter(endpoint: &str) -> Option<opentelemetry_otlp::LogExporter> {
    match opentelemetry_otlp::LogExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
    {
        Ok(exporter) => Some(exporter),
        Err(e) => {
            tracing::warn!("dedicated audit OTLP log exporter unavailable (OTel audit off): {e}");
            None
        }
    }
}

/// The telemetry store of one engine: one OTLP log record per [`AuditEvent`] on the `sutra.audit`
/// scope through its dedicated pipelines. Registered by the assembly when
/// `sutra.audit.otel.endpoint` is set AND [`OtelAuditSink::open`] gave one.
pub struct OtelAuditSink {
    pipelines: Mutex<AuditPipelines>,
}

impl OtelAuditSink {
    /// Builds the first exporter inside `runtime`. `None` without an endpoint, or when it cannot
    /// be built. The records it shortens are counted in `shortened`.
    pub fn open(
        runtime: &tokio::runtime::Handle,
        audit: &crate::config::AuditConfig,
        shortened: Arc<AtomicU64>,
    ) -> Option<OtelAuditSink> {
        let endpoint = audit.otel_endpoint.clone()?;
        // The tonic channel spawns onto the current runtime at build time; an executor lane
        // thread has none, so enter the engine's runtime for the build.
        let _runtime = runtime.enter();
        let build = Box::new(move || build_audit_exporter(&endpoint));
        AuditPipelines::new(build, audit.clone()).map(|pipelines| OtelAuditSink {
            pipelines: Mutex::new(pipelines.counting(shortened)),
        })
    }
}

impl sutra_channels::AuditSink for OtelAuditSink {
    fn name(&self) -> &str {
        "otel"
    }

    /// `Ok` only when the collector accepted every record. OTLP export cannot be idempotent, so a
    /// batch shipped again after a restart is exported again (at least once); every record
    /// carries `sutra.audit.spool_ref` for a consumer to dedup on.
    fn ship<'a>(
        &'a self,
        spool_id: &'a str,
        records: &'a [SpoolRecord],
    ) -> sutra_channels::BoxFuture<'a, Result<(), Diagnostic>> {
        Box::pin(async move {
            // The lock is released before the export.
            let pipeline = self
                .pipelines
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .of(spool_id);
            let Some(pipeline) = pipeline else {
                return Err(Diagnostic::error(
                    AUDIT_SINK_WRITE_FAILED,
                    "there is no dedicated audit OTLP pipeline for these records",
                ));
            };
            pipeline.ship(spool_id, records).await
        })
    }
}

/// Collects what the logger emits and exports it only when asked, so each export's own result is
/// known.
#[derive(Debug)]
struct AuditExport<E: LogExporter> {
    exporter: E,
    pending: Mutex<Vec<(SdkLogRecord, InstrumentationScope)>>,
}

impl<E: LogExporter> AuditExport<E> {
    fn pending(&self) -> std::sync::MutexGuard<'_, Vec<(SdkLogRecord, InstrumentationScope)>> {
        self.pending.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// The processor half: `emit` appends to `pending`; `force_flush` has nothing to do.
#[derive(Debug)]
struct AuditProcessor<E: LogExporter>(Arc<AuditExport<E>>);

impl<E: LogExporter> LogProcessor for AuditProcessor<E> {
    fn emit(&self, data: &mut SdkLogRecord, instrumentation: &InstrumentationScope) {
        self.0
            .pending()
            .push((data.clone(), instrumentation.clone()));
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}

/// The outcome of one export, as far as the exporter tells.
#[derive(Debug, PartialEq, Eq)]
enum ExportOutcome {
    Accepted,
    /// The collector answered, about this message.
    Refused(String),
    /// The collector takes nothing now.
    Unavailable(String),
}

/// The outcome from the SDK's error: the text names the gRPC code, which is all it gives.
fn classify(result: OTelSdkResult) -> ExportOutcome {
    let text = match result {
        Ok(()) => return ExportOutcome::Accepted,
        Err(OTelSdkError::InternalFailure(text)) => text,
        Err(other) => return ExportOutcome::Unavailable(other.to_string()),
    };
    let code: String = text
        .split_once("gRPC code: ")
        .map(|(_, rest)| {
            rest.chars()
                .take_while(|c| c.is_ascii_alphabetic())
                .collect()
        })
        .unwrap_or_default();
    match code.as_str() {
        "ResourceExhausted" | "OutOfRange" | "InvalidArgument" | "Internal" | "Unknown" => {
            ExportOutcome::Refused(text)
        }
        _ => ExportOutcome::Unavailable(text),
    }
}

/// How the record at the head of what is left to send goes out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum RecordForm {
    #[default]
    Full,
    Shortened(usize),
    Bare,
}

/// What a retried batch has done so far, so that a retry starts after the last accepted group.
#[derive(Debug)]
struct ShipProgress {
    /// The first and last reference and the length of the batch being retried.
    batch: Option<(String, String, usize)>,
    accepted: usize,
    group_bytes: usize,
    refused: u32,
    /// The reference of the record `form` is for.
    form_of: String,
    form: RecordForm,
    last_refusal: Option<Instant>,
}

impl Default for ShipProgress {
    fn default() -> ShipProgress {
        ShipProgress {
            batch: None,
            accepted: 0,
            group_bytes: GROUP_BYTES,
            refused: 0,
            form_of: String::new(),
            form: RecordForm::Full,
            last_refusal: None,
        }
    }
}

/// One record as it goes out.
struct Outgoing {
    reference: String,
    event: AuditEvent,
    /// The full payload's size, on a record that was shortened for this store.
    cut_from: Option<usize>,
}

/// The dedicated logs pipeline: the logger that renders records and the exporter that sends them.
#[derive(Debug)]
pub(crate) struct AuditOtelPipeline<E: LogExporter = opentelemetry_otlp::LogExporter> {
    provider: SdkLoggerProvider,
    export: Arc<AuditExport<E>>,
    progress: tokio::sync::Mutex<ShipProgress>,
    truncated: AtomicU64,
    /// The same, over every pipeline of the store.
    shortened: Arc<AtomicU64>,
    /// The most one record is exported with.
    max_record_bytes: usize,
}

impl<E: LogExporter + 'static> AuditOtelPipeline<E> {
    pub(crate) fn new(mut exporter: E, resource: Resource, max_record_bytes: usize) -> Self {
        exporter.set_resource(&resource);
        let export = Arc::new(AuditExport {
            exporter,
            pending: Mutex::new(Vec::new()),
        });
        let provider = SdkLoggerProvider::builder()
            .with_log_processor(AuditProcessor(Arc::clone(&export)))
            .with_resource(resource)
            .build();
        AuditOtelPipeline {
            provider,
            export,
            progress: tokio::sync::Mutex::new(ShipProgress::default()),
            truncated: AtomicU64::new(0),
            shortened: Arc::default(),
            max_record_bytes,
        }
    }

    /// Count what this pipeline shortens in `total` as well.
    fn counting(mut self, total: Arc<AtomicU64>) -> Self {
        self.shortened = total;
        self
    }

    /// This pipeline's own share of the store's count.
    #[cfg(test)]
    pub(crate) fn records_truncated(&self) -> u64 {
        self.truncated.load(Ordering::Relaxed)
    }

    /// Export these records in order. `Ok` only when the collector accepted every one.
    ///
    /// The records go out in groups. A refused group is retried by the caller; after
    /// [`REFUSALS_BEFORE_SMALLER`] refusals in a row the group is halved, and a single record is
    /// shortened and then sent without its payload, fields and texts.
    pub(crate) async fn ship(
        &self,
        spool_id: &str,
        records: &[SpoolRecord],
    ) -> Result<(), Diagnostic> {
        let (Some(first), Some(last)) = (records.first(), records.last()) else {
            return Ok(());
        };
        let mut progress = self.progress.lock().await;
        let batch = (
            first.reference(spool_id),
            last.reference(spool_id),
            records.len(),
        );
        if progress.batch.as_ref() != Some(&batch) {
            progress.batch = Some(batch);
            progress.accepted = 0;
        }
        if progress
            .last_refusal
            .is_some_and(|at| at.elapsed() >= GROUP_BYTES_RESTORE)
        {
            progress.group_bytes = GROUP_BYTES;
            progress.last_refusal = None;
        }
        while progress.accepted < records.len() {
            let group = group(
                spool_id,
                &records[progress.accepted..],
                &progress,
                self.max_record_bytes,
            );
            let outcome = self.export_group(&group).await;
            match outcome {
                ExportOutcome::Accepted => {
                    progress.accepted += group.len();
                    progress.refused = 0;
                    progress.form = RecordForm::Full;
                    self.count_shortened(&group);
                }
                ExportOutcome::Unavailable(why) => {
                    progress.refused = 0;
                    return Err(Diagnostic::error(
                        AUDIT_SINK_WRITE_FAILED,
                        format!("the audit collector is unavailable: {why}"),
                    ));
                }
                ExportOutcome::Refused(why) => {
                    refused(&mut progress, &group);
                    return Err(Diagnostic::error(
                        AUDIT_SINK_WRITE_FAILED,
                        format!(
                            "the audit collector refused {} record(s): {why}",
                            group.len()
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    async fn export_group(&self, group: &[Outgoing]) -> ExportOutcome {
        // Whatever an abandoned export left behind is not part of this group.
        self.export.pending().clear();
        for record in group {
            emit_audit_log(
                &self.provider,
                &record.event,
                &record.reference,
                record.cut_from,
            );
        }
        let pending = std::mem::take(&mut *self.export.pending());
        let borrowed: Vec<(&SdkLogRecord, &InstrumentationScope)> =
            pending.iter().map(|(r, s)| (r, s)).collect();
        let export = self.export.exporter.export(LogBatch::new(&borrowed));
        match tokio::time::timeout(EXPORT_LIMIT, export).await {
            Ok(result) => classify(result),
            Err(_) => {
                ExportOutcome::Unavailable(format!("no answer within {} s", EXPORT_LIMIT.as_secs()))
            }
        }
    }

    fn count_shortened(&self, group: &[Outgoing]) {
        for record in group {
            let Some(payload_bytes) = record.cut_from else {
                continue;
            };
            self.truncated.fetch_add(1, Ordering::Relaxed);
            self.shortened.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                code = RECORD_TRUNCATED,
                deployment = %record.event.deployment_id,
                instance = %record.event.instance_id,
                seq = record.event.seq,
                spool_ref = %record.reference,
                payload_bytes,
                "an audit record was shortened for the telemetry store"
            );
        }
    }
}

/// The next records to send: as many as fit `group_bytes`, at least one.
fn group(
    spool_id: &str,
    left: &[SpoolRecord],
    progress: &ShipProgress,
    max_record_bytes: usize,
) -> Vec<Outgoing> {
    let mut group = Vec::new();
    let mut bytes = 0;
    for record in left {
        let reference = record.reference(spool_id);
        let form = if group.is_empty() && progress.form_of == reference {
            progress.form
        } else {
            RecordForm::Full
        };
        let outgoing = outgoing(reference, record, form, max_record_bytes);
        let size = exported_bytes(&outgoing.event, &outgoing.reference);
        if !group.is_empty() && bytes + size > progress.group_bytes {
            break;
        }
        bytes += size;
        group.push(outgoing);
        // A record in a smaller form goes alone: its refusals are its own.
        if form != RecordForm::Full {
            break;
        }
    }
    group
}

fn outgoing(
    reference: String,
    record: &SpoolRecord,
    form: RecordForm,
    max_record_bytes: usize,
) -> Outgoing {
    let full = &record.event;
    let cut_to = |limit| shortened(full, &reference, limit);
    let event = match form {
        RecordForm::Full => cut_to(max_record_bytes),
        RecordForm::Shortened(limit) => cut_to(limit.min(max_record_bytes)),
        RecordForm::Bare => bare(full),
    };
    let cut = form == RecordForm::Bare
        || event.payload_json != full.payload_json
        || event.point != full.point;
    Outgoing {
        reference,
        cut_from: cut.then_some(full.payload_json.len()),
        event,
    }
}

/// One refusal of `group`: after enough of them in a row, make the next message smaller.
fn refused(progress: &mut ShipProgress, group: &[Outgoing]) {
    progress.last_refusal = Some(Instant::now());
    progress.refused += 1;
    if progress.refused < REFUSALS_BEFORE_SMALLER {
        return;
    }
    progress.refused = 0;
    match group {
        [only] => {
            progress.form = match (progress.form_of == only.reference, progress.form) {
                (true, RecordForm::Shortened(_) | RecordForm::Bare) => RecordForm::Bare,
                _ => RecordForm::Shortened(GROUP_BYTES_MIN),
            };
            progress.form_of.clone_from(&only.reference);
        }
        _ => progress.group_bytes = (progress.group_bytes / 2).max(GROUP_BYTES_MIN),
    }
}

/// The attributes of a record, without its spool reference and its shortening marks.
fn attributes(e: &AuditEvent) -> Vec<(String, AnyValue)> {
    let mut out: Vec<(String, AnyValue)> = Vec::with_capacity(16);
    let mut put = |name: &str, value: AnyValue| out.push((name.to_string(), value));
    put("deployment_id", e.deployment_id.clone().into());
    put("tenant", e.tenant.clone().into());
    put("instance_id", e.instance_id.clone().into());
    put("seq", i64::from(e.seq).into());
    put("event_type", e.event_type.clone().into());
    put(
        "node_id",
        e.node_id.clone().unwrap_or_else(|| "-".to_string()).into(),
    );
    put("sutra.audit.at", e.at.clone().into());
    if let Some(code) = &e.diagnostic_code {
        put("diagnostic_code", code.clone().into());
    }
    if let Some(diagnostic) = &e.diagnostic_json {
        put("diagnostic", diagnostic.clone().into());
    }
    // `{}` is what a process that captures no payload writes.
    if !e.payload_json.is_empty() && e.payload_json != "{}" {
        put("sutra.audit.payload", e.payload_json.clone().into());
    }
    if !e.masked.is_empty() {
        put(
            "sutra.audit.masked",
            sutra_executor::listener::masked_list_to_json(&e.masked)
                .to_string()
                .into(),
        );
    }
    if e.redaction_off {
        put("sutra.audit.redaction_off", true.into());
    }
    if let Some(reason) = &e.undecided {
        put("sutra.audit.undecided", reason.clone().into());
    }
    for (name, value) in &e.correlation {
        put(&format!("correlation.{name}"), value.clone().into());
    }
    if let Some(point) = &e.point {
        point_attributes(point, &mut put);
    }
    // The pass that emitted it: per (deployment_id, instance_id, attempt_base) a reader keeps
    // the records of the latest attempt_at (then attempt_id); an earlier attempt from the same
    // base never committed.
    if let Some(a) = &e.attempt {
        put("sutra.audit.attempt_id", a.id.clone().into());
        put("sutra.audit.attempt_base", i64::from(a.base).into());
        put("sutra.audit.attempt_at", a.at.clone().into());
    }
    out
}

/// The attributes of a named audit point, which serve queries; the body has all of it.
fn point_attributes(point: &AuditPoint, put: &mut impl FnMut(&str, AnyValue)) {
    put("sutra.audit.point", point.name.clone().into());
    if let Some(key) = &point.key {
        if key.len() <= ATTRIBUTE_VALUE_MAX_BYTES {
            put("sutra.audit.key", key.clone().into());
        }
    }
    for (name, value) in &point.fields {
        if let Some(value) = field_attribute(name, value) {
            put(&format!("sutra.audit.field.{name}"), value);
        }
    }
}

/// The attribute of one field of a point; `None` leaves the field in the body only, as message
/// text, a null and a long value are.
fn field_attribute(name: &str, value: &serde_json::Value) -> Option<AnyValue> {
    use serde_json::Value;
    if name == MESSAGE_FIELD {
        return None;
    }
    match value {
        Value::Bool(b) => Some((*b).into()),
        // A number that is not a whole `i64` reaches the event as text.
        Value::Number(n) => n.as_i64().map(AnyValue::from),
        Value::String(s) if s.len() <= ATTRIBUTE_VALUE_MAX_BYTES => Some(s.clone().into()),
        _ => None,
    }
}

/// The record's body: a point's is the file store's line without its line end.
fn body(e: &AuditEvent, reference: &str) -> String {
    if e.point.is_none() {
        return EVENT_BODY.to_string();
    }
    let mut line = file_line(e, reference);
    line.truncate(line.trim_end_matches('\n').len());
    line
}

/// The size of a record as exported: the lengths of its body and of all its attribute names and
/// values, plus 256.
fn exported_bytes(e: &AuditEvent, reference: &str) -> usize {
    attributes(e)
        .iter()
        .map(|(name, value)| {
            name.len()
                + match value {
                    AnyValue::String(s) => s.as_str().len(),
                    _ => 8,
                }
        })
        .sum::<usize>()
        + body(e, reference).len()
        + 256
}

/// Cut a point's message text on a character boundary, halving what is left until the record fits
/// `limit`. `messageBytes` keeps the full size and `messageCut` says that it was cut.
fn shorten_message(e: &mut AuditEvent, reference: &str, limit: usize) {
    let Some(point) = &mut e.point else {
        return;
    };
    let Some(serde_json::Value::String(text)) = point.fields.get(MESSAGE_FIELD) else {
        return;
    };
    let mut text = text.clone();
    // A text already cut when it was recorded has its full size beside it.
    point
        .fields
        .entry("messageBytes".to_string())
        .or_insert_with(|| text.len().into());
    point.fields.insert("messageCut".to_string(), true.into());
    while !text.is_empty() {
        let mut end = text.len() / 2;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        if let Some(point) = &mut e.point {
            point
                .fields
                .insert(MESSAGE_FIELD.to_string(), text.clone().into());
        }
        if exported_bytes(e, reference) <= limit {
            break;
        }
    }
}

/// The event cut to `limit`: a point's message text first; then the payload's largest top-level
/// members, largest first, become `{"truncated":true,"bytes":<n>}` until it fits. The result is
/// valid JSON.
fn shortened(e: &AuditEvent, reference: &str, limit: usize) -> AuditEvent {
    let mut out = e.clone();
    if exported_bytes(&out, reference) <= limit {
        return out;
    }
    shorten_message(&mut out, reference, limit);
    if exported_bytes(&out, reference) <= limit {
        return out;
    }
    let placeholder = |bytes: usize| serde_json::json!({ "truncated": true, "bytes": bytes });
    if let Ok(serde_json::Value::Object(mut members)) = serde_json::from_str(&e.payload_json) {
        let mut sizes: Vec<(usize, String)> = members
            .iter()
            .map(|(name, value)| (value.to_string().len(), name.clone()))
            .collect();
        sizes.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        let mut size = exported_bytes(&out, reference);
        for (bytes, name) in sizes {
            let replacement = placeholder(bytes);
            let smaller = replacement.to_string().len();
            if smaller >= bytes {
                break;
            }
            members.insert(name, replacement);
            size = size.saturating_sub(bytes - smaller);
            if size <= limit {
                break;
            }
        }
        out.payload_json = serde_json::Value::Object(members).to_string();
        if exported_bytes(&out, reference) <= limit {
            return out;
        }
    }
    let whole = placeholder(e.payload_json.len()).to_string();
    if whole.len() < e.payload_json.len() {
        out.payload_json = whole;
    }
    out
}

/// Identifiers, sequence, type, node, attempt, the marks, the code and a point's name and key: no
/// payload, list, diagnostic text, correlation or field.
fn bare(e: &AuditEvent) -> AuditEvent {
    let point = e.point.as_ref().map(|p| {
        Box::new(AuditPoint {
            fields: Default::default(),
            ..(**p).clone()
        })
    });
    AuditEvent {
        point,
        payload_json: "{}".into(),
        diagnostic_json: None,
        masked: Vec::new(),
        correlation: Default::default(),
        ..e.clone()
    }
}

/// Emit one audit event as an OTLP log record on the `sutra.audit` scope. `cut_from` is the full
/// payload's size on a record shortened for this store.
fn emit_audit_log(
    provider: &SdkLoggerProvider,
    e: &AuditEvent,
    reference: &str,
    cut_from: Option<usize>,
) {
    let logger = provider.logger("sutra.audit");
    let mut record = logger.create_log_record();
    let now = SystemTime::now();
    let at = time::OffsetDateTime::parse(&e.at, &time::format_description::well_known::Rfc3339)
        .map(SystemTime::from)
        .unwrap_or(now);
    record.set_timestamp(at);
    record.set_observed_timestamp(now);
    record.set_severity_number(Severity::Info);
    record.set_severity_text("INFO");
    record.set_body(body(e, reference).into());
    let trace_id = e.trace_id.as_deref().map(TraceId::from_hex);
    if let Some(Ok(trace_id)) = trace_id {
        if trace_id != TraceId::INVALID {
            record.set_trace_context(trace_id, SpanId::INVALID, None);
        }
    }
    for (name, value) in attributes(e) {
        record.add_attribute(name, value);
    }
    record.add_attribute("sutra.audit.spool_ref", reference.to_string());
    if let Some(payload_bytes) = cut_from {
        record.add_attribute("sutra.audit.truncated", true);
        record.add_attribute("sutra.audit.payload_bytes", payload_bytes as i64);
    }
    logger.emit(record);
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::SeqCst;

    use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
        LogsService, LogsServiceServer,
    };
    use opentelemetry_proto::tonic::collector::logs::v1::{
        ExportLogsServiceRequest, ExportLogsServiceResponse,
    };
    use opentelemetry_sdk::logs::in_memory_exporter::InMemoryLogExporter;
    use sutra_channels::AuditSink;

    use super::*;

    fn sample() -> AuditEvent {
        AuditEvent {
            sink: "otel".into(),
            deployment_id: "dep-000000000000000000000001".into(),
            tenant: "acme".into(),
            instance_id: "11111111-1111-1111-1111-111111111111".into(),
            seq: 3,
            at: "2026-07-19T12:00:00Z".into(),
            event_type: "NODE_ENTERED".into(),
            node_id: Some("Start".into()),
            diagnostic_code: None,
            diagnostic_json: None,
            payload_json: "{}".into(),
            correlation: [
                ("orderRef".to_string(), "R-1".to_string()),
                (
                    "holder".to_string(),
                    sutra_bpmn::REDACTED_PLACEHOLDER.to_string(),
                ),
            ]
            .into_iter()
            .collect(),
            attempt: Some(sutra_channels::AuditAttempt {
                id: "a-1".into(),
                base: 2,
                at: "2026-07-19T12:00:00Z".into(),
            }),
            ..Default::default()
        }
    }

    fn records(count: u64, event: &AuditEvent) -> Vec<SpoolRecord> {
        (1..=count)
            .map(|n| SpoolRecord {
                n,
                reference: None,
                event: event.clone(),
            })
            .collect()
    }

    fn text(value: &AnyValue) -> String {
        match value {
            AnyValue::String(s) => s.as_str().to_string(),
            other => format!("{other:?}"),
        }
    }

    /// One exported record's attributes.
    type Attrs = HashMap<String, String>;

    fn attrs(record: &SdkLogRecord) -> Attrs {
        record
            .attributes_iter()
            .map(|(k, v)| (k.to_string(), text(v)))
            .collect()
    }

    /// What a test collector does with a message.
    type Rule = Arc<dyn Fn(usize, &[Attrs]) -> Option<&'static str> + Send + Sync>;

    /// An exporter that accepts or refuses each message by `rule` (call number, records), and
    /// keeps what it accepted.
    #[derive(Clone)]
    struct Collector {
        rule: Rule,
        calls: Arc<AtomicUsize>,
        accepted: Arc<Mutex<Vec<Attrs>>>,
    }

    impl std::fmt::Debug for Collector {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Collector")
        }
    }

    impl Collector {
        fn new(
            rule: impl Fn(usize, &[Attrs]) -> Option<&'static str> + Send + Sync + 'static,
        ) -> Collector {
            Collector {
                rule: Arc::new(rule),
                calls: Arc::default(),
                accepted: Arc::default(),
            }
        }

        fn accepted(&self) -> Vec<Attrs> {
            self.accepted.lock().unwrap().clone()
        }
    }

    impl LogExporter for Collector {
        async fn export(&self, batch: LogBatch<'_>) -> OTelSdkResult {
            let records: Vec<Attrs> = batch.iter().map(|(record, _)| attrs(record)).collect();
            let call = self.calls.fetch_add(1, SeqCst);
            match (self.rule)(call, &records) {
                Some(code) => Err(OTelSdkError::InternalFailure(format!(
                    "TonicLogsClient export failed with gRPC code: {code}"
                ))),
                None => {
                    self.accepted.lock().unwrap().extend(records);
                    Ok(())
                }
            }
        }
    }

    fn pipeline<E: LogExporter + 'static>(exporter: E) -> AuditOtelPipeline<E> {
        AuditOtelPipeline::new(exporter, Resource::builder().build(), MAX_RECORD_BYTES)
    }

    fn size(records: &[Attrs]) -> usize {
        records
            .iter()
            .flat_map(|r| r.iter())
            .map(|(k, v)| k.len() + v.len())
            .sum()
    }

    /// Retry as the shipper does, without its backoff; how many calls of `ship` it took.
    async fn ship_until_ok<E: LogExporter + 'static>(
        pipeline: &AuditOtelPipeline<E>,
        records: &[SpoolRecord],
    ) -> usize {
        for attempt in 1..100 {
            if pipeline.ship("spool-a", records).await.is_ok() {
                return attempt;
            }
        }
        panic!("the batch is never shipped");
    }

    /// The pipeline exports one OTLP log record on the `sutra.audit` scope, carrying the audit
    /// context as attributes — proven against an in-memory logs exporter. This is what a
    /// downstream collector culls audit on: scope `sutra.audit` and the deployment, instance,
    /// sequence and event attributes.
    #[tokio::test]
    async fn otel_sink_exports_one_sutra_audit_log_record_with_the_audit_context() {
        let exporter = InMemoryLogExporter::default();
        let pipeline = pipeline(exporter.clone());
        pipeline
            .ship(
                "spool-a",
                &[SpoolRecord {
                    n: 9,
                    reference: None,
                    event: sample(),
                }],
            )
            .await
            .unwrap();

        let logs = exporter.get_emitted_logs().expect("emitted logs");
        assert_eq!(logs.len(), 1, "exactly one sutra.audit log record");
        assert_eq!(
            logs[0].instrumentation.name(),
            "sutra.audit",
            "scope is the cull-out selector"
        );
        let attrs = attrs(&logs[0].record);
        let has = |k: &str, needle: &str| {
            attrs
                .get(k)
                .unwrap_or_else(|| panic!("attribute {k} present; got {attrs:?}"))
                .contains(needle)
        };
        assert!(has("event_type", "NODE_ENTERED"));
        assert!(has("instance_id", "11111111-1111-1111-1111-111111111111"));
        assert!(has("seq", "3"));
        assert!(has("deployment_id", "dep-000000000000000000000001"));
        assert!(has("node_id", "Start"));
        assert!(has("sutra.audit.attempt_id", "a-1"));
        assert!(has("sutra.audit.attempt_base", "2"));
        assert!(has("correlation.orderRef", "R-1"));
        assert!(has("correlation.holder", sutra_bpmn::REDACTED_PLACEHOLDER));
        assert!(has("sutra.audit.spool_ref", "spool-a:9"));
        assert!(!attrs.contains_key("sutra.audit.payload"), "none captured");
        assert!(!attrs.contains_key("sutra.audit.truncated"));
    }

    #[tokio::test]
    async fn the_telemetry_record_has_its_time_its_cause_and_its_payload() {
        let exporter = InMemoryLogExporter::default();
        let pipeline = pipeline(exporter.clone());
        let event = AuditEvent {
            event_type: "INSTANCE_FAILED".into(),
            diagnostic_code: Some("SUTRA.TEST.BROKEN".into()),
            diagnostic_json: Some(r#""[SUTRA.TEST.BROKEN] broken""#.into()),
            payload_json: r#"{"orderRef":"R-1"}"#.into(),
            masked: vec![sutra_executor::listener::MaskedItem::new(
                sutra_executor::listener::MaskedPart::Payload,
                "SUTRA.TEST.MASKED",
            )],
            undecided: Some("behind".into()),
            redaction_off: true,
            ..sample()
        };
        pipeline.ship("spool-a", &records(1, &event)).await.unwrap();

        let logs = exporter.get_emitted_logs().expect("emitted logs");
        let record = &logs[0].record;
        let at = time::OffsetDateTime::parse(
            "2026-07-19T12:00:00Z",
            &time::format_description::well_known::Rfc3339,
        )
        .unwrap();
        assert_eq!(record.timestamp(), Some(at.into()), "the record's time");
        assert!(record.observed_timestamp().is_some());
        let attrs = attrs(record);
        assert_eq!(attrs["sutra.audit.at"], "2026-07-19T12:00:00Z");
        assert_eq!(attrs["diagnostic_code"], "SUTRA.TEST.BROKEN");
        assert!(attrs["diagnostic"].contains("broken"));
        assert_eq!(attrs["sutra.audit.payload"], r#"{"orderRef":"R-1"}"#);
        assert!(attrs["sutra.audit.masked"].contains("SUTRA.TEST.MASKED"));
        assert_eq!(attrs["sutra.audit.undecided"], "behind");
        assert!(attrs["sutra.audit.redaction_off"].contains("true"));
    }

    #[tokio::test]
    async fn a_refused_export_is_not_taken_for_shipped() {
        let collector = Collector::new(|call, _| (call == 0).then_some("ResourceExhausted"));
        let pipeline = pipeline(collector.clone());
        let records = records(600, &sample());
        assert!(pipeline.ship("spool-a", &records).await.is_err());
        ship_until_ok(&pipeline, &records).await;
        assert_eq!(collector.accepted().len(), 600);
    }

    #[tokio::test]
    async fn large_batches_go_out_in_groups_and_none_twice() {
        let event = AuditEvent {
            payload_json: format!(r#"{{"blob":"{}"}}"#, "x".repeat(60 * 1024)),
            ..sample()
        };
        for limit in [4 * 1024 * 1024, 1024 * 1024] {
            let collector = Collector::new(move |_, records| {
                (size(records) > limit).then_some("ResourceExhausted")
            });
            let pipeline = pipeline(collector.clone());
            let records = records(256, &event);
            ship_until_ok(&pipeline, &records).await;
            let accepted = collector.accepted();
            let refs: std::collections::BTreeSet<&str> = accepted
                .iter()
                .map(|r| r["sutra.audit.spool_ref"].as_str())
                .collect();
            assert_eq!((accepted.len(), refs.len()), (256, 256), "limit {limit}");
            assert!(accepted
                .iter()
                .all(|r| r["sutra.audit.payload"] == event.payload_json));
            assert_eq!(pipeline.records_truncated(), 0);
        }
    }

    #[tokio::test]
    async fn a_record_over_the_limit_is_shortened_and_marked() {
        let big = AuditEvent {
            payload_json: format!(r#"{{"blob":"{}","ref":"R-1"}}"#, "x".repeat(5 << 20)),
            ..sample()
        };
        let collector = Collector::new(|_, _| None);
        let pipeline = pipeline(collector.clone());
        let mut batch = records(2, &sample());
        batch[0].event = big.clone();
        pipeline.ship("spool-a", &batch).await.unwrap();

        let accepted = collector.accepted();
        assert_eq!(accepted.len(), 2, "the next record ships");
        let payload: serde_json::Value =
            serde_json::from_str(&accepted[0]["sutra.audit.payload"]).expect("valid JSON");
        assert_eq!(payload["blob"]["truncated"], true);
        assert_eq!(payload["ref"], "R-1", "only what has to be cut is cut");
        assert!(accepted[0]["sutra.audit.truncated"].contains("true"));
        assert!(
            accepted[0]["sutra.audit.payload_bytes"].contains(&big.payload_json.len().to_string())
        );
        assert!(!accepted[1].contains_key("sutra.audit.truncated"));
        assert_eq!(pipeline.records_truncated(), 1);
    }

    #[tokio::test]
    async fn each_store_counts_its_own_rows() {
        let big = AuditEvent {
            payload_json: format!(r#"{{"blob":"{}"}}"#, "x".repeat(5 << 20)),
            ..sample()
        };
        let counters: [Arc<AtomicU64>; 2] = Default::default();
        for (store, shortened) in (1u64..).zip(&counters) {
            let build = Box::new(|| Some(Collector::new(|_, _| None)));
            let mut pipelines = AuditPipelines::new(build, crate::config::AuditConfig::default())
                .expect("pipelines")
                .counting(Arc::clone(shortened));
            // One record for the first store, two for the second.
            let mut batch = records(store, &sample());
            for record in &mut batch {
                record.event = big.clone();
            }
            let pipeline = pipelines.of("spool-a").expect("a pipeline");
            pipeline.ship("spool-a", &batch).await.unwrap();
        }
        assert_eq!(
            counters.map(|shortened| shortened.load(Ordering::Relaxed)),
            [1, 2]
        );
    }

    #[tokio::test]
    async fn a_record_refused_at_any_size_goes_bare_and_an_outage_shortens_nothing() {
        let event = AuditEvent {
            payload_json: format!(r#"{{"blob":"{}"}}"#, "x".repeat(100 * 1024)),
            diagnostic_code: Some("SUTRA.TEST.BROKEN".into()),
            diagnostic_json: Some(r#""broken""#.into()),
            ..sample()
        };
        let collector = Collector::new(|_, records| {
            records
                .iter()
                .any(|r| r.contains_key("sutra.audit.payload"))
                .then_some("InvalidArgument")
        });
        let refusing = pipeline(collector.clone());
        // Three refusals in full, three shortened, then bare.
        assert_eq!(ship_until_ok(&refusing, &records(1, &event)).await, 7);
        let accepted = collector.accepted();
        assert_eq!(accepted.len(), 1);
        assert_eq!(accepted[0]["diagnostic_code"], "SUTRA.TEST.BROKEN");
        for gone in ["sutra.audit.payload", "diagnostic", "correlation.orderRef"] {
            assert!(!accepted[0].contains_key(gone), "{gone}");
        }
        assert!(accepted[0]["sutra.audit.truncated"].contains("true"));
        assert_eq!(refusing.records_truncated(), 1);

        let down = Collector::new(|call, _| (call < 10).then_some("Unavailable"));
        let waiting = pipeline(down.clone());
        assert_eq!(ship_until_ok(&waiting, &records(1, &event)).await, 11);
        assert_eq!(
            down.accepted()[0]["sutra.audit.payload"],
            event.payload_json,
            "in full"
        );
        assert_eq!(waiting.records_truncated(), 0);
    }

    /// Answers every export with one status.
    struct Answering(tonic::Code);

    #[tonic::async_trait]
    impl LogsService for Answering {
        async fn export(
            &self,
            _request: tonic::Request<ExportLogsServiceRequest>,
        ) -> Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status> {
            Err(tonic::Status::new(self.0, "no"))
        }
    }

    /// What a receiver got of each record: its resource's instance id and its spool reference.
    type Received = Arc<Mutex<Vec<(String, String)>>>;

    /// Accepts every export and keeps what it got.
    struct Receiving(Received);

    #[tonic::async_trait]
    impl LogsService for Receiving {
        async fn export(
            &self,
            request: tonic::Request<ExportLogsServiceRequest>,
        ) -> Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status> {
            use opentelemetry_proto::tonic::common::v1::{any_value::Value, KeyValue};
            let value = |pairs: &[KeyValue], key: &str| {
                let pair = pairs.iter().find(|pair| pair.key == key);
                match pair.and_then(|pair| pair.value.as_ref()?.value.as_ref()) {
                    Some(Value::StringValue(text)) => text.clone(),
                    _ => String::new(),
                }
            };
            let mut received = self.0.lock().unwrap();
            for resource in request.into_inner().resource_logs {
                let attributes = resource.resource.map(|r| r.attributes).unwrap_or_default();
                let instance = value(&attributes, SERVICE_INSTANCE_ID);
                for record in resource.scope_logs.iter().flat_map(|s| &s.log_records) {
                    let spool_ref = value(&record.attributes, "sutra.audit.spool_ref");
                    received.push((instance.clone(), spool_ref));
                }
            }
            Ok(tonic::Response::new(ExportLogsServiceResponse::default()))
        }
    }

    /// Serves `service` on a port of its own; the endpoint that reaches it.
    async fn receiver(service: impl LogsService) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(LogsServiceServer::new(service))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        format!("http://{addr}")
    }

    /// The telemetry store of an engine whose audit endpoint is `endpoint`.
    fn store(endpoint: String) -> OtelAuditSink {
        let audit = crate::config::AuditConfig {
            otel_endpoint: Some(endpoint),
            ..Default::default()
        };
        OtelAuditSink::open(&tokio::runtime::Handle::current(), &audit, Arc::default())
            .expect("a store")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn two_engines_in_one_process_export_to_their_own_endpoints() {
        let refusing = receiver(Answering(tonic::Code::Unavailable)).await;
        let received = Received::default();
        let accepting = receiver(Receiving(Arc::clone(&received))).await;
        let first = store(refusing);
        let second = store(accepting);

        assert!(first.ship("spool-a", &records(1, &sample())).await.is_err());
        assert!(received.lock().unwrap().is_empty(), "nothing of the first");
        second
            .ship("spool-b", &records(1, &sample()))
            .await
            .expect("the second engine's own endpoint takes its record");
        assert_eq!(
            *received.lock().unwrap(),
            [("spool-b".to_string(), "spool-b:1".to_string())]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_has_a_pipeline_for_every_source() {
        let received = Received::default();
        let store = store(receiver(Receiving(Arc::clone(&received))).await);
        let sources = ["spool-a", "spool-b", "spool-c"];
        for source in sources {
            store
                .ship(source, &records(1, &sample()))
                .await
                .expect("accepted");
        }
        let expected = sources.map(|s| (s.to_string(), format!("{s}:1")));
        assert_eq!(*received.lock().unwrap(), expected);
    }

    async fn export_to(endpoint: String) -> ExportOutcome {
        let exporter = opentelemetry_otlp::LogExporter::builder()
            .with_tonic()
            .with_endpoint(endpoint)
            .build()
            .unwrap();
        let pipeline = pipeline(exporter);
        let group: Vec<Outgoing> = records(1, &sample())
            .iter()
            .map(|r| {
                let reference = r.reference("spool-a");
                outgoing(reference, r, RecordForm::Full, MAX_RECORD_BYTES)
            })
            .collect();
        pipeline.export_group(&group).await
    }

    /// Pins the SDK's error text: an upgrade that changes it fails here.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_exporters_error_text_names_its_code() {
        use tonic::Code;
        let codes = [
            (Code::Cancelled, false),
            (Code::Unknown, true),
            (Code::InvalidArgument, true),
            (Code::DeadlineExceeded, false),
            (Code::NotFound, false),
            (Code::AlreadyExists, false),
            (Code::PermissionDenied, false),
            (Code::ResourceExhausted, true),
            (Code::FailedPrecondition, false),
            (Code::Aborted, false),
            (Code::OutOfRange, true),
            (Code::Unimplemented, false),
            (Code::Internal, true),
            (Code::Unavailable, false),
            (Code::DataLoss, false),
            (Code::Unauthenticated, false),
        ];
        for (code, refused) in codes {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(LogsServiceServer::new(Answering(code)))
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
            );
            let outcome = export_to(format!("http://{addr}")).await;
            let (text, was_refused) = match &outcome {
                ExportOutcome::Refused(text) => (text, true),
                ExportOutcome::Unavailable(text) => (text, false),
                ExportOutcome::Accepted => panic!("{code:?} was accepted"),
            };
            assert!(text.contains(&format!("gRPC code: {code:?}")), "{text}");
            assert_eq!(was_refused, refused, "{code:?}");
            server.abort();
        }
        // Nobody listens: the collector takes nothing.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let outcome = export_to(format!("http://{addr}")).await;
        assert!(
            matches!(outcome, ExportOutcome::Unavailable(_)),
            "{outcome:?}"
        );
    }

    /// The bug 0.6.9 fixes: an executor lane builds its sinks on a plain OS thread with no tokio
    /// runtime, and building the gRPC exporter there panicked ("there is no reactor running").
    /// Initialising from such a thread with the runtime handle must succeed.
    #[test]
    fn init_from_a_thread_outside_the_runtime_builds_the_pipeline() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        let audit = crate::config::AuditConfig {
            otel_endpoint: Some("http://127.0.0.1:4317".to_string()),
            ..Default::default()
        };
        let built = std::thread::spawn(move || {
            OtelAuditSink::open(&handle, &audit, Arc::default()).is_some()
        })
        .join()
        .expect("no panic on a lane thread");
        assert!(built, "the dedicated audit pipeline is built");
    }

    const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

    fn point_event(key: &str, fields: serde_json::Value) -> AuditEvent {
        AuditEvent {
            event_type: "POINT".into(),
            node_id: Some("LogReply".into()),
            point: Some(Box::new(AuditPoint {
                name: "in.partner.reply".into(),
                key: Some(key.into()),
                fields: serde_json::from_value(fields).expect("fields"),
            })),
            trace_id: Some(TRACE_ID.into()),
            ..sample()
        }
    }

    /// The exported records of one event as record 7 of spool `spool-a`.
    async fn exported(
        event: &AuditEvent,
        max_record_bytes: usize,
    ) -> (SdkLogRecord, AuditOtelPipeline<InMemoryLogExporter>) {
        let exporter = InMemoryLogExporter::default();
        let pipeline = AuditOtelPipeline::new(
            exporter.clone(),
            Resource::builder().build(),
            max_record_bytes,
        );
        let record = SpoolRecord {
            n: 7,
            reference: None,
            event: event.clone(),
        };
        pipeline.ship("spool-a", &[record]).await.unwrap();
        let mut logs = exporter.get_emitted_logs().expect("emitted logs");
        assert_eq!(logs.len(), 1);
        (logs.remove(0).record, pipeline)
    }

    fn body_text(record: &SdkLogRecord) -> String {
        text(record.body().expect("a body"))
    }

    #[tokio::test]
    async fn otel_point_attributes() {
        let event = point_event(
            "A-17",
            serde_json::json!({ "orderRef": "A-17", "count": 3, "open": false }),
        );
        let (record, _) = exported(&event, MAX_RECORD_BYTES).await;
        let attrs = attrs(&record);
        assert_eq!(attrs["sutra.audit.point"], "in.partner.reply");
        assert_eq!(attrs["sutra.audit.key"], "A-17");
        assert_eq!(attrs["sutra.audit.field.orderRef"], "A-17");
        assert!(attrs["sutra.audit.field.count"].contains('3'));
        assert!(attrs["sutra.audit.field.open"].contains("false"));
        assert_eq!(attrs["event_type"], "POINT");
        assert_eq!(attrs["instance_id"], event.instance_id);
        assert_eq!(attrs["correlation.orderRef"], "R-1");
        let context = record.trace_context().expect("trace context");
        assert_eq!(context.trace_id.to_string(), TRACE_ID);

        let (plain, _) = exported(&sample(), MAX_RECORD_BYTES).await;
        assert_eq!(body_text(&plain), "audit event");
        assert!(plain.trace_context().is_none());
    }

    #[tokio::test]
    async fn otel_point_body_is_the_audit_line() {
        let event = point_event("A-17", serde_json::json!({ "message": "<a>\n\"b\"</a>" }));
        let (record, _) = exported(&event, MAX_RECORD_BYTES).await;
        assert_eq!(
            format!("{}\n", body_text(&record)),
            file_line(&event, "spool-a:7")
        );
    }

    #[tokio::test]
    async fn otel_long_values_are_in_the_body_only() {
        let long = "v".repeat(ATTRIBUTE_VALUE_MAX_BYTES + 1);
        let fits = "f".repeat(ATTRIBUTE_VALUE_MAX_BYTES);
        let event = point_event(
            &long,
            serde_json::json!({ "long": long, "fits": fits, "none": null, "message": "short" }),
        );
        let (record, _) = exported(&event, MAX_RECORD_BYTES).await;
        let attrs = attrs(&record);
        assert_eq!(attrs["sutra.audit.field.fits"], fits);
        for gone in [
            "sutra.audit.key",
            "sutra.audit.field.long",
            "sutra.audit.field.none",
            "sutra.audit.field.message",
        ] {
            assert!(!attrs.contains_key(gone), "{gone}");
        }
        let body: serde_json::Value = serde_json::from_str(&body_text(&record)).unwrap();
        assert_eq!(body["key"], long);
        assert_eq!(body["fields"]["long"], long);
        assert_eq!(body["fields"]["message"], "short");
        assert!(body["fields"]["none"].is_null());
    }

    #[tokio::test]
    async fn otel_message_text_is_cut_to_the_record_limit() {
        const LIMIT: usize = 64 * 1024;
        // Two bytes each, so a cut in the middle of one would show.
        let message = "é".repeat(LIMIT);
        let event = point_event("A-17", serde_json::json!({ "message": message }));
        let (record, pipeline) = exported(&event, LIMIT).await;
        let body: serde_json::Value = serde_json::from_str(&body_text(&record)).unwrap();
        let kept = body["fields"]["message"].as_str().expect("message");
        assert!(!kept.is_empty() && message.starts_with(kept));
        assert_eq!(body["fields"]["messageBytes"], message.len());
        assert_eq!(body["fields"]["messageCut"], true);
        assert!(body_text(&record).len() <= LIMIT);
        assert!(attrs(&record)["sutra.audit.truncated"].contains("true"));
        assert_eq!(pipeline.records_truncated(), 1);
    }

    #[tokio::test]
    async fn the_record_limit_comes_from_the_config() {
        const LIMIT: usize = 64 * 1024;
        let message = "m".repeat(2 * LIMIT);
        let event = point_event("A-17", serde_json::json!({ "message": message }));
        let file = [
            ("sutra.deployments.dir", "/r"),
            ("sutra.audit.otel.max-record-bytes", "65536"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .into();
        let audit = crate::config::EngineConfig::from_sources(&file, &|_| None)
            .unwrap()
            .audit;
        let exporter = InMemoryLogExporter::default();
        let pipeline = configured_pipeline(exporter.clone(), Resource::builder().build(), &audit);
        let record = SpoolRecord {
            n: 7,
            reference: None,
            event,
        };
        pipeline.ship("spool-a", &[record]).await.unwrap();
        let logs = exporter.get_emitted_logs().expect("emitted logs");
        assert!(body_text(&logs[0].record).len() <= LIMIT);
        assert_eq!(pipeline.records_truncated(), 1);
    }

    #[tokio::test]
    async fn otel_bare_point_keeps_its_key() {
        let event = point_event("A-17", serde_json::json!({ "orderRef": "A-17" }));
        let collector = Collector::new(|_, records| {
            records
                .iter()
                .any(|r| r.contains_key("sutra.audit.field.orderRef"))
                .then_some("InvalidArgument")
        });
        let refusing = pipeline(collector.clone());
        ship_until_ok(&refusing, &records(1, &event)).await;
        let accepted = collector.accepted();
        assert_eq!(accepted[0]["sutra.audit.point"], "in.partner.reply");
        assert_eq!(accepted[0]["sutra.audit.key"], "A-17");
        assert!(accepted[0]["sutra.audit.truncated"].contains("true"));
        assert_eq!(refusing.records_truncated(), 1);
        let bare = bare(&event);
        assert!(bare.point.expect("point").fields.is_empty());
    }

    #[test]
    fn otel_resource_names_the_spool() {
        let id = |audit: &crate::config::AuditConfig, env: Option<&str>| {
            audit_resource(audit, "spool-a", env)
                .get(&opentelemetry::Key::from_static_str(SERVICE_INSTANCE_ID))
                .map(|v| v.to_string())
        };
        let audit = crate::config::AuditConfig::default();
        assert_eq!(id(&audit, None).as_deref(), Some("spool-a"));
        assert_eq!(id(&audit, Some("a=1")).as_deref(), Some("spool-a"));
        // The operator's own value is not replaced; the SDK reads the environment's itself.
        assert_ne!(
            id(&audit, Some("a=1, service.instance.id=mine")).as_deref(),
            Some("spool-a")
        );
        let audit = crate::config::AuditConfig {
            otel_resource_attributes: vec![(SERVICE_INSTANCE_ID.into(), "mine".into())],
            ..Default::default()
        };
        assert_eq!(id(&audit, None).as_deref(), Some("mine"));
    }

    /// Keeps the resource it was given.
    #[derive(Debug, Default, Clone)]
    struct Named(Arc<Mutex<Option<String>>>);

    impl LogExporter for Named {
        async fn export(&self, _batch: LogBatch<'_>) -> OTelSdkResult {
            Ok(())
        }

        fn set_resource(&mut self, resource: &Resource) {
            *self.0.lock().unwrap() = resource
                .get(&opentelemetry::Key::from_static_str(SERVICE_INSTANCE_ID))
                .map(|v| v.to_string());
        }
    }

    #[tokio::test]
    async fn two_sources_have_their_own_pipeline() {
        let exporters = vec![Named::default(), Named::default()];
        let named = exporters.clone();
        let spare = Mutex::new(exporters);
        let mut all = AuditPipelines::new(
            Box::new(move || spare.lock().unwrap().pop()),
            crate::config::AuditConfig::default(),
        )
        .expect("a first exporter");

        let spool = all.of("spool-a").unwrap();
        let table = all.of("table-b").unwrap();
        assert!(Arc::ptr_eq(&spool, &all.of("spool-a").unwrap()));
        assert!(!Arc::ptr_eq(&spool, &table));
        assert!(all.of("third").is_none());

        // Each names its own source.
        let mut resources: Vec<Option<String>> =
            named.iter().map(|n| n.0.lock().unwrap().clone()).collect();
        resources.sort();
        assert_eq!(
            resources,
            [Some("spool-a".to_string()), Some("table-b".to_string())]
        );

        // Each keeps its own progress through a batch.
        spool.ship("spool-a", &records(2, &sample())).await.unwrap();
        table.ship("table-b", &records(3, &sample())).await.unwrap();
        let accepted = |p: &Arc<AuditOtelPipeline<Named>>| {
            let progress = p.progress.try_lock().unwrap();
            (progress.batch.clone().unwrap().1, progress.accepted)
        };
        assert_eq!(accepted(&spool), ("spool-a:2".to_string(), 2));
        assert_eq!(accepted(&table), ("table-b:3".to_string(), 3));
    }

    #[tokio::test]
    async fn sink_name_is_otel() {
        assert_eq!(store("http://127.0.0.1:4317".to_string()).name(), "otel");
    }
}
