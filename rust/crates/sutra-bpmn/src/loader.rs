//! BPMN reader producing the engine-internal [`ProcessModule`] — the hardened XML load
//! collapsed onto one quick-xml tree; every load-time validation and its `SUTRA.*` diagnostic
//! code string is enforced here.
//!
//! Documented divergences from the reference implementation (message-shape only):
//! - the reference implementation raises a plain uncoded error for unknown enum attribute
//!   values (`ack`, `dataClass`, `onNoMatch`, `onConflict`, `capture`, `auth`) and
//!   for a multi-instance wrapper missing both `loopCardinality`/`loopDataInputRef`; this
//!   loader raises a coded `SUTRA.PARSE.QXSD.INVALID_SOURCE` error with the same message text.

use std::collections::{HashMap, HashSet};

use crate::codes;
use crate::duration::parse_iso8601_duration;
use crate::error::SutraError;
use crate::model::{
    Assignment, BoundaryKind, BpmnDataSpelling, BpmnImport, CoveragePath, DataMapping,
    DeclaredVariable, EndThrow, FieldType, Node, ParamBinding, ProcessAudit, ProcessDefinition,
    ProcessModule, SequenceFlow, ShadowedBpmnVariable, StoreAggregateFunction, StoreQuery,
    StoreQueryAggregate, StoreQueryMode, StoreRead, StoreWrite, ThrowKind, CHANNEL_CALL_PREFIX,
    STORE_QUERY_DEFAULT_LIMIT, STORE_QUERY_MAX_LIMIT,
};
use crate::qbindings::{
    AckMode, AliasBinding, AliasConflict, AuditBinding, AuditCapture, AuditEventScope,
    AuditFieldBinding, AuditPointBinding, CaseEntry, DataClass, DispatchTable, HeaderAttr,
    NodeBindings, OnNoMatch, OnValidationBinding, OnValidationMode, OutboundAuthScheme,
    OutputBinding, ReplyBinding, ReplyMode, RetryBinding, SendBinding, SimpleValidator,
    SourceBinding, TimeoutBinding,
};
use crate::xml::{self, XmlElement};

const BPMN_NS: &str = "http://www.omg.org/spec/BPMN/20100524/MODEL";
/// The `q:` namespace for BPMN extension elements (channel bindings, validators, etc.).
const Q_NS: &str = "urn:sutra:q:1.0";

/// A parsed `<bpmn:dataStoreReference>`: the store it names + its `<q:store>` key /
/// forUpdate / field / expect attributes, and the key query it declares (`@query`), if any —
/// kept as the parse outcome so the association that uses it reports a malformed one.
#[derive(Debug, Clone)]
struct StoreBinding {
    store_name: Option<String>,
    key: Option<String>,
    for_update: bool,
    field: Option<String>,
    expect_unchanged: bool,
    expect_absent: bool,
    query: Option<Result<StoreQuery, String>>,
    /// `@delete`: `Ok(true)` for a row delete; `Err(reason)` when the binding declares a delete
    /// that cannot run (an attribute that makes no sense on a delete, or a non-boolean value).
    delete: Result<bool, String>,
}

/// The lexical surroundings one `assemble_process` call works within: the element whose flow
/// elements are being assembled, the document-wide scan, and the data objects visible from the
/// ENCLOSING container.
///
/// That last field is why this is a struct rather than three parameters. BPMN scopes a
/// `<dataObject>` to its container **and everything nested inside it**, so recursion has to carry
/// the parent's declarations down; grouping them with the container they qualify keeps the
/// relationship visible at every call site instead of leaving a bare map at the end of an argument
/// list nobody can read.
struct ContainerScope<'a> {
    container: &'a XmlElement,
    scan: &'a DocScan,
    inherited_data: &'a HashMap<String, String>,
}

/// Document-wide capture maps recovered up front (the loader's DOM-scan phase).
struct DocScan {
    channels_by_event_id: HashMap<String, Vec<String>>,
    script_file_by_task_id: HashMap<String, String>,
    bindings_by_node_id: HashMap<String, NodeBindings>,
    store_bindings_by_ref_id: HashMap<String, StoreBinding>,
    params_by_service_task_id: HashMap<String, Vec<ParamBinding>>,
    version_by_process_id: HashMap<String, String>,
    variables_by_process_id: HashMap<String, Vec<DeclaredVariable>>,
    /// Names a BPMN spelling declared that a `<q:variable>` of the same name won over —
    /// carried for the `sutra lint` advisory, since the loader has no warning channel.
    shadowed_variables_by_process_id: HashMap<String, Vec<ShadowedBpmnVariable>>,
    coverage_paths_by_process_id: HashMap<String, Vec<CoveragePath>>,
    /// The process-level `<q:audit>` declaration (event scope + capture level).
    audit_by_process_id: HashMap<String, ProcessAudit>,
    /// Process-level `<q:process idempotent>` assertion (absent ⇒ fail-closed `false`).
    idempotent_by_process_id: HashMap<String, bool>,
    /// Process-level `<q:receipt>` attributes (absent ⇒ the flow exposes nothing).
    receipt_by_process_id: HashMap<String, Vec<crate::qbindings::ReceiptAttribute>>,
    error_code_by_id: HashMap<String, String>,
    escalation_code_by_id: HashMap<String, String>,
    signal_name_by_id: HashMap<String, String>,
}

/// The BPMN model loader. Stateless; construct once and [`Self::load`] any number of files.
#[derive(Debug, Clone, Copy, Default)]
pub struct BpmnModelLoader;

impl BpmnModelLoader {
    pub fn new() -> Self {
        BpmnModelLoader
    }

    pub fn load(&self, bpmn_bytes: &[u8]) -> Result<ProcessModule, SutraError> {
        if bpmn_bytes.is_empty() {
            return Err(err(codes::PARSE_BPMN_MISSING_PROCESS, "BPMN body is empty"));
        }
        let root = xml::parse(bpmn_bytes).map_err(|e| {
            err(
                codes::PARSE_BPMN_MISSING_PROCESS,
                format!("BPMN parse failed: {e}"),
            )
        })?;
        if !root.is(BPMN_NS, "definitions") {
            return Err(err(
                codes::PARSE_BPMN_MISSING_PROCESS,
                format!(
                    "Expected <bpmn:definitions> as document element, got {}",
                    root.local
                ),
            ));
        }

        let scan = self.scan_document(&root)?;
        validate_variable_sources(&root)?;

        let target_namespace = root.attr_or_empty("targetNamespace").to_string();
        let mut imports = Vec::new();
        for imp in root.children_ns(BPMN_NS, "import") {
            imports.push(BpmnImport {
                import_type: imp.attr_or_empty("importType").to_string(),
                namespace: imp.attr_or_empty("namespace").to_string(),
                location: imp.attr_or_empty("location").to_string(),
            });
        }

        let mut processes = Vec::new();
        for p in root.children_ns(BPMN_NS, "process") {
            processes.push(self.build_process(p, &scan)?);
        }
        if processes.is_empty() {
            return Err(err(
                codes::PARSE_BPMN_MISSING_PROCESS,
                "<bpmn:definitions> has no <bpmn:process>",
            ));
        }
        ProcessModule::of(target_namespace, imports, processes)
    }

    // ---- document-wide capture (the DOM-scan phase) -------------------------

    fn scan_document(&self, root: &XmlElement) -> Result<DocScan, SutraError> {
        // <bpmn:error>/<bpmn:escalation>/<bpmn:signal> root elements, indexed for
        // QName-based errorRef/escalationRef/signalRef resolution.
        let mut error_code_by_id = HashMap::new();
        let mut escalation_code_by_id = HashMap::new();
        let mut signal_name_by_id = HashMap::new();
        for c in &root.children {
            if c.is(BPMN_NS, "error") && !c.attr_or_empty("id").is_empty() {
                let mut code = c.attr_or_empty("errorCode");
                if code.trim().is_empty() {
                    code = c.attr_or_empty("name");
                }
                error_code_by_id.insert(c.attr_or_empty("id").to_string(), code.to_string());
            } else if c.is(BPMN_NS, "escalation") && !c.attr_or_empty("id").is_empty() {
                let mut code = c.attr_or_empty("escalationCode");
                if code.trim().is_empty() {
                    code = c.attr_or_empty("name");
                }
                escalation_code_by_id.insert(c.attr_or_empty("id").to_string(), code.to_string());
            } else if c.is(BPMN_NS, "signal") && !c.attr_or_empty("id").is_empty() {
                signal_name_by_id.insert(
                    c.attr_or_empty("id").to_string(),
                    c.attr_or_empty("name").to_string(),
                );
            }
        }

        let mut channels_by_event_id = HashMap::new();
        for local in [
            "startEvent",
            "intermediateCatchEvent",
            "userTask",
            "receiveTask",
        ] {
            for event in root.collect_descendants_ns(BPMN_NS, local) {
                let id = event.attr_or_empty("id");
                if id.trim().is_empty() {
                    continue;
                }
                for ext in event.children_ns(BPMN_NS, "extensionElements") {
                    let mut channels = Vec::new();
                    for source in ext.collect_descendants_ns(Q_NS, "source") {
                        let channel = source.attr_or_empty("channel");
                        if !channel.trim().is_empty() {
                            channels.push(channel.to_string());
                        }
                    }
                    if !channels.is_empty() {
                        channels_by_event_id.insert(id.to_string(), channels);
                    }
                }
            }
        }

        let mut script_file_by_task_id = HashMap::new();
        for task in root.collect_descendants_ns(BPMN_NS, "scriptTask") {
            let id = task.attr_or_empty("id");
            if id.trim().is_empty() {
                continue;
            }
            for script in task.children_ns(BPMN_NS, "script") {
                let text = script.trimmed_text();
                if !text.is_empty() {
                    script_file_by_task_id.insert(id.to_string(), text.to_string());
                }
            }
        }

        let mut bindings_by_node_id = HashMap::new();
        collect_node_bindings(root, &mut bindings_by_node_id)?;
        apply_process_level_contracts(root, &mut bindings_by_node_id)?;

        let store_bindings_by_ref_id = collect_store_bindings(root);
        refuse_misplaced_decodes(root, None)?;

        let mut params_by_service_task_id = HashMap::new();
        for task in root.collect_descendants_ns(BPMN_NS, "serviceTask") {
            let id = task.attr_or_empty("id");
            if id.trim().is_empty() {
                continue;
            }
            for ext in task.children_ns(BPMN_NS, "extensionElements") {
                let mut params = Vec::new();
                for p in ext.collect_descendants_ns(Q_NS, "param") {
                    let name = p.attr_or_empty("name");
                    let expression = p.attr_or_empty("expression");
                    if !name.trim().is_empty() && !expression.trim().is_empty() {
                        params.push(ParamBinding {
                            name: name.to_string(),
                            expression: expression.to_string(),
                        });
                    }
                }
                if !params.is_empty() {
                    params_by_service_task_id.insert(id.to_string(), params);
                }
            }
        }

        // `<bpmn:itemDefinition>` is a ROOT element (`substitutionGroup="rootElement"`), so it is
        // indexed once per document rather than per process: an `@itemSubjectRef` anywhere in the
        // file may point at any of them.
        let item_types = item_definition_types(root);

        let mut version_by_process_id = HashMap::new();
        let mut variables_by_process_id = HashMap::new();
        let mut shadowed_variables_by_process_id: HashMap<String, Vec<ShadowedBpmnVariable>> =
            HashMap::new();
        let mut coverage_paths_by_process_id = HashMap::new();
        let mut audit_by_process_id: HashMap<String, ProcessAudit> = HashMap::new();
        let mut idempotent_by_process_id: HashMap<String, bool> = HashMap::new();
        let mut receipt_by_process_id: HashMap<String, Vec<crate::qbindings::ReceiptAttribute>> =
            HashMap::new();
        for process in root.collect_descendants_ns(BPMN_NS, "process") {
            let id = process.attr_or_empty("id");
            if id.trim().is_empty() {
                continue;
            }
            // Step 1: <bpmn:process versionTag="..."/> takes precedence for the version pin.
            let version_tag = process.attr_or_empty("versionTag");
            if !version_tag.trim().is_empty() {
                version_by_process_id.insert(id.to_string(), version_tag.to_string());
            }
            // The PROCESS-LEVEL <q:audit> (a direct child of the process extensionElements — NOT a
            // node's, which is why we don't recurse) carries both the module-version pin (`version`)
            // and the audit declaration. ANY process-level `<q:audit>` declares audit — bare,
            // with attributes, or version-only — so a visible tag always means "audited". The
            // first one is the declaration; `version` is read from every one, as before.
            for ext in process.children_ns(BPMN_NS, "extensionElements") {
                for audit in ext.children_ns(Q_NS, "audit") {
                    if version_tag.trim().is_empty() {
                        let version = audit.attr_or_empty("version");
                        if !version.trim().is_empty() {
                            version_by_process_id
                                .entry(id.to_string())
                                .or_insert_with(|| version.to_string());
                        }
                    }
                    reject_audit_sink_attributes(audit, id)?;
                    reject_process_audit_point(audit, id)?;
                    if audit_by_process_id.contains_key(id) {
                        continue;
                    }
                    let events_attr = audit.attr_or_empty("events");
                    let events = if events_attr.trim().is_empty() {
                        AuditEventScope::default()
                    } else {
                        AuditEventScope::parse(events_attr).ok_or_else(|| {
                            err(
                                codes::BPMN_AUDIT_EVENTS_INVALID,
                                format!(
                                    "process '{id}': q:audit events='{events_attr}' is not one \
                                     of all, points, instance"
                                ),
                            )
                        })?
                    };
                    let capture = parse_audit_capture(audit.attr_or_empty("capture"))?;
                    audit_by_process_id.insert(
                        id.to_string(),
                        ProcessAudit {
                            events,
                            capture,
                            sink: None,
                        },
                    );
                }
            }

            // The PROCESS-LEVEL <q:process idempotent="true|false"> retry-safety assertion
            // (a direct child of the process extensionElements). Absent ⇒ fail-closed `false` (an
            // undeclared process is treated as non-idempotent). Distinct from a dedup key.
            'idem: for ext in process.children_ns(BPMN_NS, "extensionElements") {
                for qp in ext.children_ns(Q_NS, "process") {
                    let raw = qp.attr_or_empty("idempotent");
                    if !raw.trim().is_empty() {
                        idempotent_by_process_id
                            .insert(id.to_string(), raw.trim().eq_ignore_ascii_case("true"));
                        break 'idem;
                    }
                }
            }

            let receipt = parse_receipt_attributes(process, id)?;
            if !receipt.is_empty() {
                receipt_by_process_id.insert(id.to_string(), receipt);
            }

            let mut decls: Vec<DeclaredVariable> = Vec::new();
            for v in process.collect_descendants_ns(Q_NS, "variable") {
                let name = v.attr_or_empty("name");
                if !name.trim().is_empty() {
                    let ft = scalar_type(v.attr_or_empty("type"));
                    let schema = opt_attr(v, "schema")
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty());
                    let source = opt_attr(v, "source")
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty());
                    let transient = v.attr_or_empty("transient").eq_ignore_ascii_case("true");
                    let sensitive = v.attr_or_empty("sensitive").eq_ignore_ascii_case("true");
                    let subject_key = v.attr_or_empty("subjectKey").eq_ignore_ascii_case("true");
                    match decls.iter_mut().find(|d| d.name == name) {
                        Some(slot) => {
                            slot.ty = ft;
                            if slot.schema.is_none() {
                                slot.schema = schema;
                            }
                            if slot.source.is_none() {
                                slot.source = source;
                            }
                            slot.transient |= transient;
                            slot.sensitive |= sensitive;
                            slot.subject_key |= subject_key;
                        }
                        None => decls.push(DeclaredVariable {
                            name: name.to_string(),
                            ty: ft,
                            schema,
                            source,
                            transient,
                            sensitive,
                            subject_key,
                        }),
                    }
                }
            }
            // BPMN's own data vocabulary, mapped onto the SAME declared-variable model. A model
            // authored in a BPMN tool spells its variables `<property>`/`<dataObject>`; read
            // nothing and those declarations vanish without a word, which is the fault the
            // `<task>` advisory exists to prevent, one layer down.
            //
            // `<q:variables>` stays authoritative because it says strictly more: `transient`,
            // `sensitive`, `subjectKey` and `source` have no BPMN equivalent, so a BPMN spelling
            // can only ever contribute a name and a type. On a collision the richer declaration
            // therefore wins outright — taking the BPMN type as well, since a `<q:variable>` with
            // no `@type` is a deliberate "any", not an omission to be filled in from elsewhere.
            let q_declared: HashSet<String> = decls.iter().map(|d| d.name.clone()).collect();
            let mut shadowed: Vec<ShadowedBpmnVariable> = Vec::new();
            for d in bpmn_data_declarations(process, &item_types) {
                if q_declared.contains(&d.var.name) {
                    shadowed.push(ShadowedBpmnVariable {
                        name: d.var.name,
                        element_id: d.element_id,
                        spelling: d.spelling,
                    });
                } else if !decls.iter().any(|existing| existing.name == d.var.name) {
                    decls.push(d.var);
                }
                // A second BPMN spelling of a name a BPMN spelling already declared is dropped in
                // silence: both carry only name and type, so nothing an author said is lost.
            }
            if !decls.is_empty() {
                variables_by_process_id.insert(id.to_string(), decls);
            }
            if !shadowed.is_empty() {
                shadowed_variables_by_process_id.insert(id.to_string(), shadowed);
            }

            let mut paths = Vec::new();
            for c in process.collect_descendants_ns(Q_NS, "coverage") {
                let path_id = c.attr_or_empty("path").trim();
                if path_id.is_empty() {
                    continue;
                }
                let flows: Vec<String> = c
                    .attr_or_empty("flows")
                    .split_whitespace()
                    .map(|s| s.to_string())
                    .collect();
                paths.push(CoveragePath {
                    id: path_id.to_string(),
                    flows,
                });
            }
            if !paths.is_empty() {
                coverage_paths_by_process_id.insert(id.to_string(), paths);
            }
        }

        Ok(DocScan {
            channels_by_event_id,
            script_file_by_task_id,
            bindings_by_node_id,
            store_bindings_by_ref_id,
            params_by_service_task_id,
            version_by_process_id,
            variables_by_process_id,
            shadowed_variables_by_process_id,
            coverage_paths_by_process_id,
            audit_by_process_id,
            idempotent_by_process_id,
            receipt_by_process_id,
            error_code_by_id,
            escalation_code_by_id,
            signal_name_by_id,
        })
    }

    // ---- tree → ProcessModule mapping ---------------------------------------

    fn build_process(
        &self,
        p: &XmlElement,
        scan: &DocScan,
    ) -> Result<ProcessDefinition, SutraError> {
        let id = required(p.attr_or_empty("id"), "process", "id")?;
        let name = non_blank(p.attr_or_empty("name"));
        // isExecutable defaults to true when absent (per the BPMN spec).
        let is_executable = p.attr_or_empty("isExecutable") != "false";
        let module_version = scan
            .version_by_process_id
            .get(&id)
            .cloned()
            .unwrap_or_else(|| "1.0".to_string());

        let process = self.assemble_process(
            &id,
            name,
            is_executable,
            &module_version,
            ContainerScope {
                container: p,
                scan,
                inherited_data: &HashMap::new(),
            },
        )?;
        // Path-coverage is a TOP-LEVEL process property — validate against this process's OWN
        // flow set (a callActivity/subProcess's inner flows are a separate process's coverage).
        let paths = scan
            .coverage_paths_by_process_id
            .get(&id)
            .cloned()
            .unwrap_or_default();
        let paths = validate_coverage_paths(&id, paths, &process)?;
        let process = if paths.is_empty() {
            process
        } else {
            process.with_coverage_paths(paths)
        };
        // The process-level `<q:audit>` declaration; `None` = the process is not audited. The
        // destination is filled at deploy from the package manifest.
        let audit = scan.audit_by_process_id.get(&id).cloned();
        // The process-level idempotency assertion (`<q:process idempotent>`); absent ⇒ false.
        let idempotent = scan
            .idempotent_by_process_id
            .get(&id)
            .copied()
            .unwrap_or(false);
        let receipts = scan
            .receipt_by_process_id
            .get(&id)
            .cloned()
            .unwrap_or_default();
        let shadowed = scan
            .shadowed_variables_by_process_id
            .get(&id)
            .cloned()
            .unwrap_or_default();
        Ok(process
            .with_audit(audit)
            .with_idempotent(idempotent)
            .with_receipt_attributes(receipts)
            .with_shadowed_bpmn_variables(shadowed))
    }

    /// Assemble a [`ProcessDefinition`] from a container's flow elements — shared by a
    /// top-level `<bpmn:process>` and an embedded sub-process (recursion, any depth).
    fn assemble_process(
        &self,
        id: &str,
        name: Option<String>,
        is_executable: bool,
        module_version: &str,
        scope: ContainerScope<'_>,
    ) -> Result<ProcessDefinition, SutraError> {
        let ContainerScope {
            container,
            scan,
            inherited_data,
        } = scope;
        let mut ignored_loop_markers: Vec<String> = Vec::new();
        let mut nodes: Vec<Node> = Vec::new();
        let mut flows: Vec<SequenceFlow> = Vec::new();
        let mut activity_ids: HashSet<String> = HashSet::new();
        let mut boundaries_pending: Vec<&XmlElement> = Vec::new();
        let mut associations: Vec<&XmlElement> = Vec::new();
        let mut marked_for_compensation: Vec<String> = Vec::new();

        // Index the data objects VISIBLE HERE by id → variable name: the enclosing container's
        // first, this container's own overlaid on top so a nested redeclaration shadows rather
        // than collides. Without the inherited half a sub-process could not resolve a
        // process-level `<dataObject>`, and `resolve_var` would fall back to the raw ELEMENT ID —
        // a name no variable answers to — so a store write silently wrote null.
        let mut var_name_by_data_id = inherited_data.clone();
        var_name_by_data_id.extend(index_data_elements(container));

        for fe in &container.children {
            if fe.ns.as_deref() != Some(BPMN_NS) {
                continue;
            }
            let before = nodes.len();
            match fe.local.as_str() {
                "startEvent" => {
                    let start_id = required(fe.attr_or_empty("id"), "startEvent", "id")?;
                    let channels = scan
                        .channels_by_event_id
                        .get(&start_id)
                        .cloned()
                        .unwrap_or_default();
                    // A start event carries exactly ONE trigger contract. A channel start is
                    // driven by an inbound message and projects its payload into variables; a
                    // timer start is driven by a durable schedule and carries NO payload. A
                    // model declaring both cannot be honoured either way, so fail closed and
                    // make the author pick.
                    let timer = build_start_timer(fe, &start_id)?;
                    if timer.is_some() && !channels.is_empty() {
                        return Err(err(
                            codes::CONFIG_BPMN_TIMER_START_SOURCE_CONFLICT,
                            format!(
                                "<startEvent> {start_id} declares BOTH a <q:source> (channels: \
                                 {}) and a <timerEventDefinition>. A start event has one trigger: \
                                 a channel start carries an inbound payload, a timer start carries \
                                 none. Split them into two start events, or drop one.",
                                channels.join(", ")
                            ),
                        ));
                    }
                    nodes.push(Node::StartEvent {
                        id: start_id,
                        name: non_blank(fe.attr_or_empty("name")),
                        channels,
                        timer,
                    });
                }
                "endEvent" => nodes.push(build_end_or_error_event(
                    fe,
                    &scan.error_code_by_id,
                    &scan.escalation_code_by_id,
                    &scan.signal_name_by_id,
                )?),
                // `<implicitThrowEvent>` is the same throw with the same payload shape; the
                // spec distinguishes how it is REACHED, not what it does.
                "intermediateThrowEvent" | "implicitThrowEvent" => {
                    nodes.push(build_intermediate_throw_event(
                        fe,
                        &scan.escalation_code_by_id,
                        &scan.signal_name_by_id,
                    )?)
                }
                "intermediateCatchEvent" => {
                    if has_event_definition(fe, "linkEventDefinition") {
                        nodes.push(build_link_catch_event(fe)?);
                    } else if has_event_definition(fe, "timerEventDefinition") {
                        nodes.push(build_timer_catch_event(fe)?);
                    } else {
                        nodes.push(build_message_catch_event(fe, &scan.channels_by_event_id)?);
                    }
                }
                // A receive task parks on a message like a catch event, but as an ACTIVITY it
                // can host boundary events — which is the whole reason to support it.
                "receiveTask" => {
                    let rt_id = required(fe.attr_or_empty("id"), "receiveTask", "id")?;
                    // `@instantiate="true"` makes a receive task a process-INSTANTIATION point,
                    // an alternative to a start event. That is a different contract (it needs
                    // the intake-selection surface a start event has), so it is refused
                    // explicitly rather than silently ignored — a model relying on it would
                    // otherwise never start.
                    if fe.attr_or_empty("instantiate").trim() == "true" {
                        return Err(err(
                            codes::CONFIG_BPMN_UNSUPPORTED_ELEMENT,
                            format!(
                                "<bpmn:receiveTask> '{rt_id}' in process '{id}' sets \
                                 @instantiate=\"true\", which makes it a process-instantiation \
                                 point rather than a mid-flow wait. Model the instantiating \
                                 receive as a <startEvent> with its <q:source>; a receive task \
                                 here parks an already-running instance."
                            ),
                        ));
                    }
                    let channels = scan
                        .channels_by_event_id
                        .get(&rt_id)
                        .cloned()
                        .unwrap_or_default();
                    if channels.is_empty() {
                        return Err(err(
                            codes::CONFIG_BPMN_UNSUPPORTED_ELEMENT,
                            format!(
                                "<bpmn:receiveTask> '{rt_id}' in process '{id}' declares no \
                                 <q:source channel>. A receive task parks until a correlated \
                                 inbound arrives, so it must name the channel it waits on."
                            ),
                        ));
                    }
                    nodes.push(Node::ReceiveTask {
                        id: rt_id,
                        name: non_blank(fe.attr_or_empty("name")),
                        channels,
                        message_ref: non_blank(fe.attr_or_empty("messageRef")),
                    });
                    activity_ids.insert(fe.attr_or_empty("id").to_string());
                }
                "boundaryEvent" => boundaries_pending.push(fe),
                // Read below, where it joins a compensation boundary to its handler.
                "association" => associations.push(fe),
                "serviceTask" => {
                    let node = build_service_task(fe, &var_name_by_data_id, scan)?;
                    nodes.push(wrap_maybe_loop(fe, node)?);
                    activity_ids.insert(fe.attr_or_empty("id").to_string());
                }
                "scriptTask" => {
                    reject_data_associations(fe, "scriptTask")?;
                    let node = build_script_task(fe, scan)?;
                    nodes.push(wrap_maybe_loop(fe, node)?);
                    activity_ids.insert(fe.attr_or_empty("id").to_string());
                }
                // `<task>` is BPMN's untyped task: concrete in the XSD, and with no type there
                // is no behaviour to run, so it executes as the pass-through `<manualTask>`
                // already is. Accepting it keeps a round trip from a modelling tool loadable.
                // It is NOT silent — `sutra lint` warns, because an author who meant a service
                // task and typed `<task>` wants to be told, and the loader has no warning
                // channel of its own (it fails closed or accepts).
                "manualTask" | "task" => {
                    let mt_id = required(fe.attr_or_empty("id"), &fe.local, "id")?;
                    nodes.push(wrap_maybe_loop(
                        fe,
                        Node::ManualTask {
                            id: mt_id,
                            name: non_blank(fe.attr_or_empty("name")),
                            untyped: fe.local == "task",
                        },
                    )?);
                    activity_ids.insert(fe.attr_or_empty("id").to_string());
                }
                "sendTask" => {
                    reject_data_associations(fe, "sendTask")?;
                    let snd_id = required(fe.attr_or_empty("id"), "sendTask", "id")?;
                    nodes.push(wrap_maybe_loop(
                        fe,
                        Node::SendTask {
                            id: snd_id,
                            name: non_blank(fe.attr_or_empty("name")),
                        },
                    )?);
                    activity_ids.insert(fe.attr_or_empty("id").to_string());
                }
                "businessRuleTask" => {
                    let brt_id = required(fe.attr_or_empty("id"), "businessRuleTask", "id")?;
                    reject_data_associations(fe, "businessRuleTask")?;
                    let decision_file = fe.attr_or_empty("implementation");
                    if decision_file.trim().is_empty() {
                        return Err(err(
                            codes::RESOLVE_TASK_UNKNOWN,
                            format!(
                                "<businessRuleTask> {brt_id} in process '{id}' has no implementation \
                                 naming a decision file in the module's rules/ folder."
                            ),
                        ));
                    }
                    nodes.push(wrap_maybe_loop(
                        fe,
                        Node::BusinessRuleTask {
                            id: brt_id.clone(),
                            name: non_blank(fe.attr_or_empty("name")),
                            decision_file: decision_file.to_string(),
                        },
                    )?);
                    activity_ids.insert(brt_id);
                }
                "userTask" => {
                    let ut_id = required(fe.attr_or_empty("id"), "userTask", "id")?;
                    let channels = scan
                        .channels_by_event_id
                        .get(&ut_id)
                        .cloned()
                        .unwrap_or_default();
                    nodes.push(Node::UserTask {
                        id: ut_id.clone(),
                        name: non_blank(fe.attr_or_empty("name")),
                        channels,
                    });
                    activity_ids.insert(ut_id);
                }
                "exclusiveGateway" => nodes.push(Node::ExclusiveGateway {
                    id: required(fe.attr_or_empty("id"), "exclusiveGateway", "id")?,
                    name: non_blank(fe.attr_or_empty("name")),
                    default_flow_id: non_blank(fe.attr_or_empty("default")),
                }),
                "inclusiveGateway" => nodes.push(Node::InclusiveGateway {
                    id: required(fe.attr_or_empty("id"), "inclusiveGateway", "id")?,
                    name: non_blank(fe.attr_or_empty("name")),
                    default_flow_id: non_blank(fe.attr_or_empty("default")),
                }),
                "parallelGateway" => nodes.push(Node::ParallelGateway {
                    id: required(fe.attr_or_empty("id"), "parallelGateway", "id")?,
                    name: non_blank(fe.attr_or_empty("name")),
                }),
                "complexGateway" => nodes.push(Node::ComplexGateway {
                    id: required(fe.attr_or_empty("id"), "complexGateway", "id")?,
                    name: non_blank(fe.attr_or_empty("name")),
                    default_flow_id: non_blank(fe.attr_or_empty("default")),
                    activation_condition: fe
                        .child_ns(BPMN_NS, "activationCondition")
                        .map(|c| c.trimmed_text().to_string())
                        .filter(|t| !t.is_empty()),
                }),
                "callActivity" => {
                    reject_data_associations(fe, "callActivity")?;
                    let node = build_call_activity(fe)?;
                    nodes.push(wrap_maybe_loop(fe, node)?);
                    activity_ids.insert(fe.attr_or_empty("id").to_string());
                }
                "subProcess" | "transaction" | "adHocSubProcess" => {
                    let node = self.build_sub_process(fe, id, scan, &var_name_by_data_id)?;
                    nodes.push(wrap_maybe_loop(fe, node)?);
                    activity_ids.insert(fe.attr_or_empty("id").to_string());
                }
                "sequenceFlow" => flows.push(build_sequence_flow(fe)?),
                // Non-flow-node flow elements do not participate in token flow — ignored.
                "dataObject" | "dataObjectReference" | "dataStoreReference" | "dataStore" => {}
                // Fail closed on a flow NODE the engine does not execute.
                // An event-based gateway races its outgoing catch events. BPMN requires every
                // outgoing flow to target a catch event or a receive task — enforced below,
                // because a race against a non-parking node would resolve instantly and
                // silently make the other branches unreachable.
                "eventBasedGateway" => {
                    let gw_id = required(fe.attr_or_empty("id"), "eventBasedGateway", "id")?;
                    if fe.attr_or_empty("instantiate").trim() == "true" {
                        return Err(err(
                            codes::CONFIG_BPMN_UNSUPPORTED_ELEMENT,
                            format!(
                                "<bpmn:eventBasedGateway> '{gw_id}' in process '{id}' sets \
                                 @instantiate=\"true\", making it a process-instantiation point \
                                 rather than a mid-flow race. Model the instantiating form as \
                                 <startEvent>s with their own <q:source>."
                            ),
                        ));
                    }
                    let gateway_type = fe.attr_or_empty("eventGatewayType").trim().to_string();
                    if !gateway_type.is_empty() && gateway_type != "Exclusive" {
                        return Err(err(
                            codes::CONFIG_BPMN_UNSUPPORTED_ELEMENT,
                            format!(
                                "<bpmn:eventBasedGateway> '{gw_id}' in process '{id}' declares \
                                 eventGatewayType=\"{gateway_type}\". Only \"Exclusive\" (the \
                                 BPMN default — first event wins, the rest are retired) is \
                                 supported; \"Parallel\" is meaningful only with \
                                 @instantiate=\"true\"."
                            ),
                        ));
                    }
                    nodes.push(Node::EventBasedGateway {
                        id: gw_id,
                        name: non_blank(fe.attr_or_empty("name")),
                    });
                }
                "event" => {
                    return Err(err(
                        codes::CONFIG_BPMN_UNSUPPORTED_ELEMENT,
                        format!(
                            "<bpmn:{}> '{}' in process '{}' is not a supported flow node. Supported: \
                             startEvent, endEvent (plain, terminate, error, cancel), \
                             intermediateCatchEvent (message, timer, link), \
                             intermediateThrowEvent / implicitThrowEvent (compensate, message, \
                             signal, escalation, link), \
                             boundaryEvent, serviceTask, scriptTask, sendTask, businessRuleTask, \
                             manualTask, task, receiveTask, userTask, exclusiveGateway, \
                             inclusiveGateway, eventBasedGateway, \
                             parallelGateway, complexGateway, callActivity, subProcess (embedded, \
                             transaction, adHoc, error-triggered event), sequenceFlow. Full matrix: \
                             crates/sutra-bpmn/bpmn-support.md.",
                            fe.local,
                            fe.attr_or_empty("id"),
                            id
                        ),
                    ));
                }
                // Non-flow-element process children (extensionElements, laneSet, artifacts,
                // documentation, …) are inert.
                _ => {}
            }
            // An arm that does not wrap its node drops the marker; remember it, so that lint and
            // a new deploy can refuse it.
            let wrapped = nodes[before..]
                .iter()
                .any(|n| matches!(n, Node::MultiInstance { .. } | Node::StandardLoop { .. }));
            if has_loop_marker(fe) && !wrapped {
                ignored_loop_markers.push(fe.attr_or_empty("id").to_string());
            }
            if fe.attr(None, "isForCompensation") == Some("true")
                && activity_ids.contains(fe.attr_or_empty("id"))
            {
                marked_for_compensation.push(fe.attr_or_empty("id").to_string());
            }
        }

        for be in boundaries_pending {
            nodes.push(build_boundary_event(
                be,
                id,
                &activity_ids,
                &scan.error_code_by_id,
                &scan.escalation_code_by_id,
            )?);
        }

        flows.extend(compensation_flows(
            &nodes,
            &activity_ids,
            &flows,
            &associations,
        ));

        // A `<q:timeout duration>` on a channel-call task is the
        // attribute form of an interrupting timer boundary: synthesize the boundary node
        // (`<taskId>#timeout`, no outgoing flows — its fire raises the timeout error) so
        // the executor sees exactly ONE timer-boundary shape.
        synthesize_timeout_boundaries(&mut nodes, &scan.bindings_by_node_id)?;

        // Project the document-wide bindings map down to only this process's nodes.
        let mut process_bindings = HashMap::new();
        for n in &nodes {
            if let Some(b) = scan.bindings_by_node_id.get(n.id()) {
                if !b.is_empty() {
                    process_bindings.insert(n.id().to_string(), b.clone());
                }
            }
        }

        validate_throw_targets(id, &nodes, &process_bindings)?;
        validate_channel_calls_and_timers(id, &nodes, &flows, &process_bindings)?;

        ProcessDefinition::of(
            id,
            name,
            is_executable,
            module_version,
            nodes,
            flows,
            process_bindings,
            scan.variables_by_process_id
                .get(id)
                .cloned()
                .unwrap_or_default(),
        )
        .map(|process| {
            process
                .with_ignored_loop_markers(ignored_loop_markers)
                .with_compensation_activities(marked_for_compensation)
        })
    }

    /// Build an embedded / transaction / ad-hoc / (error-triggered) event sub-process
    /// by recursively assembling its child flow elements.
    fn build_sub_process(
        &self,
        sp: &XmlElement,
        parent_id: &str,
        scan: &DocScan,
        inherited_data: &HashMap<String, String>,
    ) -> Result<Node, SutraError> {
        let sp_id = required(sp.attr_or_empty("id"), "subProcess", "id")?;
        let is_transaction = sp.local == "transaction";
        let is_ad_hoc = sp.local == "adHocSubProcess";
        let is_event_sub = !is_ad_hoc && sp.attr_or_empty("triggeredByEvent") == "true";
        let event_start = if is_event_sub {
            sp.children_ns(BPMN_NS, "startEvent").next()
        } else {
            None
        };
        if is_event_sub
            && !event_start
                .map(|s| has_event_definition(s, "errorEventDefinition"))
                .unwrap_or(false)
        {
            return Err(err(
                codes::PARSE_SUBPROCESS_UNSUPPORTED,
                format!(
                    "<subProcess> '{sp_id}' in process '{parent_id}' is an event sub-process whose \
                     start event is not error-triggered; only an error-triggered event sub-process \
                     is supported (Track H). Its non-error triggers (message/timer/signal) are wait \
                     states — model them on the stateful surface, or expand the flow inline."
                ),
            ));
        }
        let inner = self.assemble_process(
            &sp_id,
            non_blank(sp.attr_or_empty("name")),
            true,
            "1.0",
            // Rebuilt here rather than threaded: only `container` changes on the way down.
            ContainerScope {
                container: sp,
                scan,
                inherited_data,
            },
        )?;
        // Channel-call tasks and timer catch events park DURABLE wait states; the
        // inline sub-process runners cannot park mid-scope, so fail closed at load.
        for n in inner.nodes() {
            let unsupported = match n {
                Node::TimerCatchEvent { .. } => true,
                Node::ServiceTask { implementation, .. } => {
                    implementation.starts_with(CHANNEL_CALL_PREFIX)
                }
                _ => false,
            };
            if unsupported {
                return Err(err(
                    codes::DISPATCH_TIMER_UNSUPPORTED,
                    format!(
                        "<{}> '{sp_id}' in process '{parent_id}' contains '{}' — a \
                         channel-call task / timer catch event inside an embedded, \
                         transaction, ad-hoc or event sub-process is not supported: the \
                         inline sub-process runners cannot park a durable wait state \
                         mid-scope. Model it at the top level of the process.",
                        sp.local,
                        n.id()
                    ),
                ));
            }
            // Same inline-runner limitation, stated in the retry policy's own vocabulary: a
            // `<q:retry>` park is a durable timer, and the sub-process runners discard their
            // sub-state's wait frontier.
            if inner.bindings_for(n.id()).retry.is_some() {
                return Err(err(
                    codes::CONFIG_BPMN_RETRY_NOT_APPLICABLE,
                    format!(
                        "<{}> '{sp_id}' in process '{parent_id}' contains '{}', which declares \
                         <q:retry>; a retry parks a durable TIMER wait and the inline \
                         sub-process runners cannot park mid-scope. Model the retried task at \
                         the top level of the process.",
                        sp.local,
                        n.id()
                    ),
                ));
            }
        }
        if is_event_sub {
            let start = event_start.expect("event sub-process start checked above");
            let error_code = extract_error_code(start, &scan.error_code_by_id);
            let interrupting = start.attr_or_empty("isInterrupting") != "false";
            return Ok(Node::EventSubProcess {
                id: sp_id,
                name: non_blank(sp.attr_or_empty("name")),
                inner: Box::new(inner),
                error_code,
                interrupting,
            });
        }
        if is_ad_hoc {
            let completion_condition = sp
                .child_ns(BPMN_NS, "completionCondition")
                .map(|c| c.trimmed_text().to_string())
                .filter(|t| !t.is_empty());
            let parallel = sp.attr_or_empty("ordering") == "Parallel";
            return Ok(Node::AdHocSubProcess {
                id: sp_id,
                name: non_blank(sp.attr_or_empty("name")),
                inner: Box::new(inner),
                completion_condition,
                parallel,
            });
        }
        Ok(if is_transaction {
            Node::TransactionSubProcess {
                id: sp_id,
                name: non_blank(sp.attr_or_empty("name")),
                inner: Box::new(inner),
            }
        } else {
            Node::SubProcess {
                id: sp_id,
                name: non_blank(sp.attr_or_empty("name")),
                inner: Box::new(inner),
            }
        })
    }
}

// ---- flow-node builders ------------------------------------------------------

fn build_end_or_error_event(
    e: &XmlElement,
    error_code_by_id: &HashMap<String, String>,
    escalation_code_by_id: &HashMap<String, String>,
    signal_name_by_id: &HashMap<String, String>,
) -> Result<Node, SutraError> {
    let end_id = required(e.attr_or_empty("id"), "endEvent", "id")?;
    let name = non_blank(e.attr_or_empty("name"));
    let error_code = extract_error_code(e, error_code_by_id);
    if error_code.is_some() || has_event_definition(e, "errorEventDefinition") {
        return Ok(Node::ErrorEvent {
            id: end_id,
            name,
            error_code,
        });
    }
    if has_event_definition(e, "terminateEventDefinition") {
        return Ok(Node::TerminateEndEvent { id: end_id, name });
    }
    if has_event_definition(e, "cancelEventDefinition") {
        return Ok(Node::CancelEndEvent { id: end_id, name });
    }
    Ok(Node::EndEvent {
        id: end_id,
        name,
        throws: read_throw(e, escalation_code_by_id, signal_name_by_id)?,
    })
}

fn build_intermediate_throw_event(
    ite: &XmlElement,
    escalation_code_by_id: &HashMap<String, String>,
    signal_name_by_id: &HashMap<String, String>,
) -> Result<Node, SutraError> {
    let ite_id = required(ite.attr_or_empty("id"), "intermediateThrowEvent", "id")?;
    let (kind, activity_ref, reference) =
        match read_throw(ite, escalation_code_by_id, signal_name_by_id)? {
            Some(throw) => (throw.kind, throw.activity_ref, throw.reference),
            None => (ThrowKind::None, None, None),
        };
    Ok(Node::IntermediateThrowEvent {
        id: ite_id,
        name: non_blank(ite.attr_or_empty("name")),
        kind,
        activity_ref,
        reference,
    })
}

/// The throw definition of an intermediate throw or end event; of several the last counts.
fn read_throw(
    el: &XmlElement,
    escalation_code_by_id: &HashMap<String, String>,
    signal_name_by_id: &HashMap<String, String>,
) -> Result<Option<EndThrow>, SutraError> {
    let mut kind = ThrowKind::None;
    let mut activity_ref = None;
    let mut reference: Option<String> = None;
    for d in &el.children {
        if d.ns.as_deref() != Some(BPMN_NS) {
            continue;
        }
        match d.local.as_str() {
            "compensateEventDefinition" => {
                kind = ThrowKind::Compensate;
                let raw = d.attr_or_empty("activityRef");
                if !raw.trim().is_empty() {
                    let (_, local) = d.resolve_qname(raw);
                    if !local.trim().is_empty() {
                        activity_ref = Some(local);
                    }
                }
            }
            "messageEventDefinition" => kind = ThrowKind::Message,
            "signalEventDefinition" => {
                kind = ThrowKind::Signal;
                reference = resolve_ref(d, d.attr_or_empty("signalRef"), signal_name_by_id);
            }
            "escalationEventDefinition" => {
                kind = ThrowKind::Escalation;
                reference = resolve_ref(d, d.attr_or_empty("escalationRef"), escalation_code_by_id);
            }
            // BPMN has no link end event: the definition is ignored there.
            "linkEventDefinition" if el.local != "endEvent" => {
                kind = ThrowKind::Link;
                let id = el.attr_or_empty("id");
                let name = d.attr_or_empty("name").trim();
                if name.is_empty() {
                    return Err(err(
                        codes::PARSE_LINK_EVENT_NO_NAME,
                        format!(
                            "<intermediateThrowEvent> {id} has a <linkEventDefinition> with no \
                             @name; a link throw must name the link it jumps to."
                        ),
                    ));
                }
                reference = Some(name.to_string());
            }
            _ => {}
        }
    }
    Ok((kind != ThrowKind::None).then_some(EndThrow {
        kind,
        activity_ref,
        reference,
    }))
}

fn build_link_catch_event(ice: &XmlElement) -> Result<Node, SutraError> {
    let ice_id = required(ice.attr_or_empty("id"), "intermediateCatchEvent", "id")?;
    let mut link_name: Option<String> = None;
    for d in ice.children_ns(BPMN_NS, "linkEventDefinition") {
        let name = d.attr_or_empty("name").trim();
        if !name.is_empty() {
            link_name = Some(name.to_string());
        }
    }
    let link_name = link_name.ok_or_else(|| {
        err(
            codes::PARSE_LINK_EVENT_NO_NAME,
            format!(
                "<intermediateCatchEvent> {ice_id} has a <linkEventDefinition> with no @name; a \
                 link catch must name the link it receives."
            ),
        )
    })?;
    Ok(Node::LinkCatchEvent {
        id: ice_id,
        name: non_blank(ice.attr_or_empty("name")),
        link_name,
    })
}

fn build_message_catch_event(
    ice: &XmlElement,
    channels_by_event_id: &HashMap<String, Vec<String>>,
) -> Result<Node, SutraError> {
    let ice_id = required(ice.attr_or_empty("id"), "intermediateCatchEvent", "id")?;
    let message = ice.children_ns(BPMN_NS, "messageEventDefinition").last();
    let message = message.ok_or_else(|| {
        err(
            codes::PARSE_BPMN_UNSUPPORTED_CATCH_EVENT,
            format!(
                "<intermediateCatchEvent> {ice_id} must carry a <messageEventDefinition>, a \
                 <timerEventDefinition> or a <linkEventDefinition>; signal and conditional catch \
                 events are not supported"
            ),
        )
    })?;
    let message_ref = {
        let raw = message.attr_or_empty("messageRef");
        if raw.trim().is_empty() {
            None
        } else {
            let (_, local) = message.resolve_qname(raw);
            non_blank(&local)
        }
    };
    Ok(Node::MessageCatchEvent {
        id: ice_id.clone(),
        name: non_blank(ice.attr_or_empty("name")),
        channels: channels_by_event_id
            .get(&ice_id)
            .cloned()
            .unwrap_or_default(),
        message_ref,
    })
}

/// Rust-only: an `<intermediateCatchEvent>` carrying a `<timerEventDefinition>` becomes a
/// [`Node::TimerCatchEvent`] wait state. Both single-shot forms are supported —
/// `<timeDuration>` (park + duration) and `<timeDate>` (an absolute instant, possibly already
/// past). `<timeCycle>` is load-time-rejected: a token parks at this node exactly once, so a
/// repeating trigger has no meaning here (it belongs on a START event).
fn build_timer_catch_event(ice: &XmlElement) -> Result<Node, SutraError> {
    let ice_id = required(ice.attr_or_empty("id"), "intermediateCatchEvent", "id")?;
    let def = ice
        .children_ns(BPMN_NS, "timerEventDefinition")
        .last()
        .expect("caller checked timerEventDefinition presence");
    let timer = extract_timer_definition(def, &ice_id, "intermediateCatchEvent", false, false)?;
    Ok(Node::TimerCatchEvent {
        id: ice_id,
        name: non_blank(ice.attr_or_empty("name")),
        timer,
    })
}

/// The `<timerEventDefinition>` of a `<startEvent>`, when it has one. Start events admit the
/// FULL contract — duration, date and ISO-8601 repeating cycle — because a schedule row, unlike
/// a parked token, can legitimately fire more than once.
///
/// The forms that stay out of contract (cron-syntax cycles, calendar-length durations) fail
/// closed under [`codes::CONFIG_BPMN_TIMER_START_UNSUPPORTED`], whose message names exactly
/// what remains unsupported.
fn build_start_timer(
    fe: &XmlElement,
    start_id: &str,
) -> Result<Option<crate::timer::TimerDefinition>, SutraError> {
    let Some(def) = fe.children_ns(BPMN_NS, "timerEventDefinition").last() else {
        return Ok(None);
    };
    extract_timer_definition(def, start_id, "startEvent", true, false).map(Some)
}

/// Extract + validate the single time specification of one `<timerEventDefinition>`.
///
/// `allow_cycle` is the host's repeat capability: true on a START event (a durable schedule row
/// may fire many times), false on an intermediate catch (one park, one fire).
///
/// `allow_cycle_on_boundary` is the second repeat axis: true for a NON-interrupting timer
/// boundary, where each occurrence sends a token down the boundary while the host keeps waiting.
/// It is separate from `allow_cycle` because the two admit different FORMS — a start event takes
/// a bounded `R<n>`, a boundary takes only an unbounded `R/` (a budget would have to survive the
/// host's park, which needs durable per-instance state this engine does not keep).
///
/// Diagnostic split, deliberately three-way so an operator can act on it:
/// - out-of-contract FORM (cron cycle, calendar duration) → the host's unsupported-form code
///   ([`codes::CONFIG_BPMN_TIMER_START_UNSUPPORTED`] on a start,
///   [`codes::DISPATCH_TIMER_UNSUPPORTED`] elsewhere) — "we deliberately do not do that";
/// - right form written WRONG → the per-form invalid code (`…DURATION_INVALID`,
///   `…DATE_INVALID`, `…CYCLE_INVALID`) — "fix your text";
/// - a cycle on a non-repeating host, or more than one time child →
///   [`codes::DISPATCH_TIMER_UNSUPPORTED`] — "not here".
fn extract_timer_definition(
    timer: &XmlElement,
    host_id: &str,
    host_kind: &str,
    allow_cycle: bool,
    allow_cycle_on_boundary: bool,
) -> Result<crate::timer::TimerDefinition, SutraError> {
    // Only a START event routes out-of-contract FORMS to their own code — that is the P1-5a
    // narrowing. On a catch / boundary every bad spec keeps the per-form invalid code it has
    // always raised (a calendar duration there has reported DURATION_INVALID since the duration
    // contract shipped, and repurposing a stable code would break every consumer pinned to it).
    let is_start = host_kind == "startEvent";
    let text = |child: &str| -> Option<String> {
        timer
            .child_ns(BPMN_NS, child)
            .map(|d| d.trimmed_text().to_string())
    };
    let duration = text("timeDuration");
    let date = text("timeDate");
    let cycle = text("timeCycle");

    let declared: Vec<&str> = [
        duration.as_ref().map(|_| "timeDuration"),
        date.as_ref().map(|_| "timeDate"),
        cycle.as_ref().map(|_| "timeCycle"),
    ]
    .into_iter()
    .flatten()
    .collect();
    if declared.len() > 1 {
        return Err(err(
            codes::DISPATCH_TIMER_UNSUPPORTED,
            format!(
                "<{host_kind}> {host_id} declares {} time specifications ({}) on one \
                 <timerEventDefinition>; BPMN allows exactly one — pick the trigger you mean.",
                declared.len(),
                declared.join(" + ")
            ),
        ));
    }

    // Map a rejection onto the right code: on a start event an out-of-contract FORM is never
    // reported as a typo, so it gets the narrowed unsupported code instead.
    let classify = |rejection: crate::timer::TimerSpecRejection, invalid_code: &'static str| {
        let code = if is_start && rejection.is_unsupported_form() {
            codes::CONFIG_BPMN_TIMER_START_UNSUPPORTED
        } else {
            invalid_code
        };
        err(
            code,
            format!(
                "<{host_kind}> {host_id} timer is not schedulable: {}",
                rejection.reason()
            ),
        )
    };

    if let Some(cycle) = cycle {
        // A recurring NON-interrupting boundary is supported: the host keeps waiting and each
        // occurrence sends a token down the boundary's path (BPMN's escalate-while-waiting
        // shape). It is UNBOUNDED-only, and that restriction is real rather than fussy: an
        // `R<n>` budget would have to survive the host's park, which means durable
        // per-instance state and a snapshot format change. Rejecting it here keeps the engine
        // honest instead of silently firing forever on a bounded spec.
        if allow_cycle_on_boundary {
            // A recurring boundary re-arms itself from its spec on every fire, so an expression
            // there would be re-evaluated per fire against moving state: literal only.
            if crate::timer::classify_timer_text(crate::timer::TimerExpressionForm::Cycle, &cycle)
                == Ok(crate::timer::TimerTextClass::Expression)
            {
                return Err(err(
                    codes::DISPATCH_TIMER_UNSUPPORTED,
                    format!(
                        "<{host_kind}> {host_id} declares a FEEL expression ('{cycle}') as the \
                         <bpmn:timeCycle> of a non-interrupting boundary. A recurring boundary \
                         takes an unbounded literal cycle only (R/<interval>); expression-valued \
                         timers are supported on timeDuration and timeDate boundaries."
                    ),
                ));
            }
            let spec = crate::timer::parse_timer_cycle(&cycle)
                .map_err(|r| classify(r, codes::DISPATCH_TIMER_CYCLE_INVALID))?;
            if spec.repeats.is_some() {
                return Err(err(
                    codes::DISPATCH_TIMER_UNSUPPORTED,
                    format!(
                        "<{host_kind}> {host_id} declares a BOUNDED <bpmn:timeCycle> \
                         ('{cycle}') on a non-interrupting boundary. Only an unbounded cycle \
                         (R/<interval>) is supported there: a repeat budget would have to \
                         survive the host activity's park, which this engine does not yet \
                         persist per instance. Use R/<interval> and end the recurrence by \
                         completing the host, or model the count in the flow."
                    ),
                ));
            }
            return Ok(crate::timer::TimerDefinition::Cycle(spec));
        }
        if !allow_cycle {
            return Err(err(
                codes::DISPATCH_TIMER_UNSUPPORTED,
                format!(
                    "<{host_kind}> {host_id} declares a <bpmn:timeCycle> ('{cycle}'); a repeating \
                     timer is supported on a START event (where it arms a durable deployment \
                     schedule) and on a NON-interrupting boundary (where each occurrence sends a \
                     token down the boundary while the host keeps waiting). Not here: a token \
                     parks at an intermediate catch exactly once, and an INTERRUPTING boundary \
                     cancels its host on the first fire, so later occurrences could never be \
                     reached. Use <bpmn:timeDuration> or <bpmn:timeDate>."
                ),
            ));
        }
        if let Some(expression) = timer_expression(
            crate::timer::TimerExpressionForm::Cycle,
            &cycle,
            host_id,
            host_kind,
        )
        .map_err(|r| classify(r, codes::DISPATCH_TIMER_CYCLE_INVALID))?
        {
            return expression;
        }
        let spec = crate::timer::parse_timer_cycle(&cycle)
            .map_err(|r| classify(r, codes::DISPATCH_TIMER_CYCLE_INVALID))?;
        return Ok(crate::timer::TimerDefinition::Cycle(spec));
    }
    if let Some(date) = date {
        if let Some(expression) = timer_expression(
            crate::timer::TimerExpressionForm::Date,
            &date,
            host_id,
            host_kind,
        )
        .map_err(|r| classify(r, codes::DISPATCH_TIMER_DATE_INVALID))?
        {
            return expression;
        }
        crate::timer::parse_timer_instant(&date)
            .map_err(|r| classify(r, codes::DISPATCH_TIMER_DATE_INVALID))?;
        // A date in the PAST is legal by design — it is simply already due and fires on the
        // first tick that observes it. Rejecting it would make an archive's validity depend on
        // the wall clock, so a perfectly good deployment would stop being re-deployable.
        return Ok(crate::timer::TimerDefinition::Date(date));
    }
    let duration = duration.filter(|t| !t.is_empty()).ok_or_else(|| {
        err(
            codes::DISPATCH_TIMER_DURATION_INVALID,
            format!(
                "<{host_kind}> {host_id} has a <timerEventDefinition> with no time specification; \
                 declare a <bpmn:timeDuration> (e.g. PT30S){}.",
                if allow_cycle {
                    ", a <bpmn:timeDate> (e.g. 2026-03-01T09:00:00Z) or a <bpmn:timeCycle> (e.g. \
                     R/PT1H)"
                } else {
                    " or a <bpmn:timeDate> (e.g. 2026-03-01T09:00:00Z)"
                }
            ),
        )
    })?;
    if let Some(expression) = timer_expression(
        crate::timer::TimerExpressionForm::Duration,
        &duration,
        host_id,
        host_kind,
    )
    .map_err(|r| classify(r, codes::DISPATCH_TIMER_DURATION_INVALID))?
    {
        return expression;
    }
    crate::timer::parse_timer_duration(&duration)
        .map_err(|r| classify(r, codes::DISPATCH_TIMER_DURATION_INVALID))?;
    Ok(crate::timer::TimerDefinition::Duration(duration))
}

/// Literal first, else FEEL ([`crate::timer::classify_timer_text`]) for one timer body.
///
/// `Ok(None)`: a literal — the caller validates and builds it exactly as before.
/// `Ok(Some(..))`: an expression (or the start-scope error it violates).
/// `Err`: neither — the literal's own rejection, which the caller maps to its usual code.
#[allow(clippy::type_complexity)]
fn timer_expression(
    form: crate::timer::TimerExpressionForm,
    text: &str,
    host_id: &str,
    host_kind: &str,
) -> Result<
    Option<Result<crate::timer::TimerDefinition, SutraError>>,
    crate::timer::TimerSpecRejection,
> {
    match crate::timer::classify_timer_text(form, text)? {
        crate::timer::TimerTextClass::Literal => Ok(None),
        crate::timer::TimerTextClass::Expression => {
            if host_kind == "startEvent" {
                if let Err(e) = check_start_timer_scope(text, host_id) {
                    return Ok(Some(Err(e)));
                }
            }
            Ok(Some(Ok(crate::timer::TimerDefinition::Expression {
                form,
                expression: text.trim().to_string(),
            })))
        }
    }
}

/// A start-timer expression may read the deployment configuration only: no instance exists
/// when its schedule is armed.
fn check_start_timer_scope(text: &str, host_id: &str) -> Result<(), SutraError> {
    let roots = crate::timer::timer_expression_roots(text).unwrap_or_default();
    let foreign: Vec<&str> = roots
        .iter()
        .map(String::as_str)
        .filter(|r| *r != crate::timer::TIMER_CONFIG_ROOT)
        .collect();
    if foreign.is_empty() {
        return Ok(());
    }
    Err(err(
        codes::CONFIG_BPMN_TIMER_START_EXPRESSION_SCOPE,
        format!(
            "<startEvent> {host_id} timer expression '{}' reads {}. A start timer is armed when \
             the deployment activates, before any instance exists, so its expression may read \
             the deployment configuration only (config.<key>, declared under properties: in \
             package.yaml).",
            text.trim(),
            foreign
                .iter()
                .map(|r| format!("'{r}'"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    ))
}

fn validate_duration(duration: &str, host_id: &str, host_kind: &str) -> Result<(), SutraError> {
    parse_iso8601_duration(duration).map_err(|reason| {
        err(
            codes::DISPATCH_TIMER_DURATION_INVALID,
            format!("<{host_kind}> {host_id} timer duration is invalid: {reason}"),
        )
    })?;
    Ok(())
}

/// The flows an `<association>` stands for. BPMN joins a compensation boundary event to its
/// handler with one rather than with a sequence flow: for each compensation boundary without an
/// outgoing sequence flow, each association with that boundary at one end and an activity of the
/// same container at the other becomes a flow from the boundary to the activity. `#` cannot occur
/// in an XML id, so the ids made here collide with none of the model's.
fn compensation_flows(
    nodes: &[Node],
    activity_ids: &HashSet<String>,
    flows: &[SequenceFlow],
    associations: &[&XmlElement],
) -> Vec<SequenceFlow> {
    let mut out = Vec::new();
    for node in nodes {
        let Node::BoundaryEvent {
            id,
            kind: BoundaryKind::Compensation,
            ..
        } = node
        else {
            continue;
        };
        if flows.iter().any(|f| &f.source_ref == id) {
            continue;
        }
        let mut count = 0;
        for association in associations {
            let end = |name: &str| association.resolve_qname(association.attr_or_empty(name)).1;
            let (source, target) = (end("sourceRef"), end("targetRef"));
            let handler = if &source == id {
                target
            } else if &target == id {
                source
            } else {
                continue;
            };
            if !activity_ids.contains(&handler) {
                continue;
            }
            count += 1;
            out.push(SequenceFlow {
                id: if count == 1 {
                    format!("{id}#compensation")
                } else {
                    format!("{id}#compensation-{count}")
                },
                source_ref: id.clone(),
                target_ref: handler,
                condition: None,
            });
        }
    }
    out
}

fn build_boundary_event(
    be: &XmlElement,
    process_id: &str,
    activity_ids: &HashSet<String>,
    error_code_by_id: &HashMap<String, String>,
    escalation_code_by_id: &HashMap<String, String>,
) -> Result<Node, SutraError> {
    let be_id = required(be.attr_or_empty("id"), "boundaryEvent", "id")?;
    let attached_raw = be.attr_or_empty("attachedToRef");
    if attached_raw.trim().is_empty() {
        return Err(err(
            codes::PARSE_BOUNDARY_EVENT_INVALID_REF,
            format!("<boundaryEvent> {be_id} missing required @attachedToRef"),
        ));
    }
    let (_, attached_to) = be.resolve_qname(attached_raw);
    if !activity_ids.contains(&attached_to) {
        return Err(err(
            codes::PARSE_BOUNDARY_EVENT_INVALID_REF,
            format!(
                "<boundaryEvent> {be_id} attaches to {attached_to} but no matching activity \
                 exists in process {process_id}"
            ),
        ));
    }

    let mut kind: Option<BoundaryKind> = None;
    let mut error_code = None;
    let mut escalation_code = None;
    let mut timer = None;
    for d in &be.children {
        if d.ns.as_deref() != Some(BPMN_NS) {
            continue;
        }
        match d.local.as_str() {
            "errorEventDefinition" => {
                kind = Some(BoundaryKind::Error);
                error_code = resolve_ref(d, d.attr_or_empty("errorRef"), error_code_by_id);
            }
            "escalationEventDefinition" => {
                kind = Some(BoundaryKind::Escalation);
                escalation_code =
                    resolve_ref(d, d.attr_or_empty("escalationRef"), escalation_code_by_id);
            }
            "compensateEventDefinition" => kind = Some(BoundaryKind::Compensation),
            "cancelEventDefinition" => kind = Some(BoundaryKind::Cancel),
            "timerEventDefinition" => {
                kind = Some(BoundaryKind::Timer);
                // A timer boundary is interrupting by BPMN default, so "non-interrupting" is
                // exactly an explicit cancelActivity="false" — readable here, before the
                // kind-dependent `interrupting` below is resolved.
                let non_interrupting = be
                    .attr(None, "cancelActivity")
                    .is_some_and(|v| v == "false");
                timer = Some(extract_timer_definition(
                    d,
                    be_id.as_str(),
                    "boundaryEvent",
                    false,
                    non_interrupting,
                )?);
            }
            _ => {}
        }
    }
    let kind = kind.ok_or_else(|| {
        err(
            codes::PARSE_BOUNDARY_EVENT_INVALID_REF,
            format!(
                "<boundaryEvent> {be_id} requires an errorEventDefinition, \
                 escalationEventDefinition, compensateEventDefinition, \
                 cancelEventDefinition or timerEventDefinition"
            ),
        )
    })?;
    // BPMN @cancelActivity defaults to true (interrupting); a bare escalation boundary
    // defaults to NON-interrupting so the raising flow keeps running.
    let interrupting = match be.attr(None, "cancelActivity") {
        Some(v) => v == "true",
        None => kind != BoundaryKind::Escalation,
    };
    Ok(Node::BoundaryEvent {
        id: be_id,
        name: non_blank(be.attr_or_empty("name")),
        attached_to_ref: attached_to,
        kind,
        error_code,
        escalation_code,
        interrupting,
        timer,
    })
}

fn build_service_task(
    st: &XmlElement,
    var_name_by_data_id: &HashMap<String, String>,
    scan: &DocScan,
) -> Result<Node, SutraError> {
    let id = required(st.attr_or_empty("id"), "serviceTask", "id")?;
    let data_mapping =
        build_data_mapping(st, &id, var_name_by_data_id, &scan.store_bindings_by_ref_id)?;
    let implementation = st.attr_or_empty("implementation");
    if implementation.trim().is_empty() {
        // A serviceTask with data-store associations but NO @implementation is a
        // declarative DATA TASK: its store ops ARE its behaviour (no imperative body).
        if data_mapping.has_store_ops() {
            return Ok(Node::DataTask {
                id,
                name: non_blank(st.attr_or_empty("name")),
                data_mapping,
            });
        }
        return Err(err(
            codes::RESOLVE_TASK_UNKNOWN,
            format!("serviceTask {id} has no implementation attribute"),
        ));
    }
    // BPMN often uses ${beanName} form for implementation — strip the braces.
    let implementation = implementation
        .strip_prefix("${")
        .and_then(|s| s.strip_suffix('}'))
        .unwrap_or(implementation)
        .to_string();
    let stream = match st.attr(Some(Q_NS), "stream").map(str::trim) {
        None | Some("false" | "0") => false,
        Some("true" | "1") => true,
        Some(other) => {
            return Err(err(
                codes::CONFIG_BPMN_STREAM_INVALID,
                format!("serviceTask {id} q:stream '{other}' must be a boolean (true or false)"),
            ));
        }
    };
    if stream && !implementation.starts_with(CHANNEL_CALL_PREFIX) {
        return Err(err(
            codes::CONFIG_BPMN_STREAM_NOT_CHANNEL_CALL,
            format!(
                "serviceTask {id} declares q:stream=\"true\" but its implementation \
                 '{implementation}' is not a channel call (channel:<name>); only a channel-call \
                 task can stream its answer to the caller"
            ),
        ));
    }
    Ok(Node::ServiceTask {
        id: id.clone(),
        name: non_blank(st.attr_or_empty("name")),
        implementation,
        data_mapping,
        params: scan
            .params_by_service_task_id
            .get(&id)
            .cloned()
            .unwrap_or_default(),
        stream,
    })
}

fn build_script_task(sct: &XmlElement, scan: &DocScan) -> Result<Node, SutraError> {
    let id = required(sct.attr_or_empty("id"), "scriptTask", "id")?;
    let script_file = scan
        .script_file_by_task_id
        .get(&id)
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    if script_file.is_empty() {
        return Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!(
                "<scriptTask> {id} requires a <bpmn:script> naming a file in the module's \
                 scripts/ folder (e.g. <bpmn:script>derive-fee.hbs</bpmn:script>); the engine is \
                 chosen by the file extension, so no scriptFormat is needed."
            ),
        ));
    }
    Ok(Node::ScriptTask {
        id,
        name: non_blank(sct.attr_or_empty("name")),
        script_file,
    })
}

fn build_call_activity(ca: &XmlElement) -> Result<Node, SutraError> {
    let id = required(ca.attr_or_empty("id"), "callActivity", "id")?;
    let raw = ca.attr_or_empty("calledElement");
    if raw.trim().is_empty() {
        return Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!("<callActivity> {id} missing required @calledElement"),
        ));
    }
    // calledElement is a QName ("ns:proc" or just "proc"); the engine carries the local part
    // plus the namespace URI separately.
    let (ns, called_element) = ca.resolve_qname(raw);
    if called_element.trim().is_empty() {
        return Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!("<callActivity> {id} has empty @calledElement"),
        ));
    }
    let called_namespace = ns.filter(|n| !n.trim().is_empty());
    Ok(Node::CallActivity {
        id,
        name: non_blank(ca.attr_or_empty("name")),
        called_element,
        called_namespace,
    })
}

fn build_sequence_flow(sf: &XmlElement) -> Result<SequenceFlow, SutraError> {
    let id = required(sf.attr_or_empty("id"), "sequenceFlow", "id")?;
    let source = required(sf.attr_or_empty("sourceRef"), "sequenceFlow", "sourceRef")?;
    let target = required(sf.attr_or_empty("targetRef"), "sequenceFlow", "targetRef")?;
    let condition = sf
        .child_ns(BPMN_NS, "conditionExpression")
        .map(|c| c.trimmed_text().to_string())
        .filter(|t| !t.is_empty());
    Ok(SequenceFlow {
        id,
        source_ref: source,
        target_ref: target,
        condition,
    })
}

/// Whether the element carries a loop or multi-instance marker.
fn has_loop_marker(fe: &XmlElement) -> bool {
    fe.child_ns(BPMN_NS, "standardLoopCharacteristics")
        .is_some()
        || fe
            .child_ns(BPMN_NS, "multiInstanceLoopCharacteristics")
            .is_some()
}

/// Wrap an activity carrying loop characteristics in the matching marker node.
fn wrap_maybe_loop(activity: &XmlElement, inner: Node) -> Result<Node, SutraError> {
    if let Some(slc) = activity.child_ns(BPMN_NS, "standardLoopCharacteristics") {
        let loop_condition = slc
            .child_ns(BPMN_NS, "loopCondition")
            .map(|c| c.trimmed_text().to_string())
            .filter(|t| !t.is_empty());
        let test_before = slc.attr_or_empty("testBefore") == "true";
        let loop_maximum = slc
            .attr(None, "loopMaximum")
            .and_then(|v| v.trim().parse::<i64>().ok());
        let id = inner.id().to_string();
        let name = node_name(&inner);
        return Ok(Node::StandardLoop {
            id,
            name,
            inner: Box::new(inner),
            loop_condition,
            test_before,
            loop_maximum,
        });
    }
    let Some(mi) = activity.child_ns(BPMN_NS, "multiInstanceLoopCharacteristics") else {
        return Ok(inner);
    };
    let sequential = mi.attr_or_empty("isSequential") == "true";
    let loop_cardinality = mi
        .child_ns(BPMN_NS, "loopCardinality")
        .map(|c| c.trimmed_text().to_string())
        .filter(|t| !t.is_empty());
    let loop_data_input_ref = mi
        .child_ns(BPMN_NS, "loopDataInputRef")
        .map(|c| {
            // QName — the engine carries the local part.
            let t = c.trimmed_text();
            t.rsplit(':').next().unwrap_or(t).to_string()
        })
        .filter(|t| !t.is_empty());
    let input_data_item = mi
        .child_ns(BPMN_NS, "inputDataItem")
        .and_then(|c| c.attr(None, "name"))
        .map(|s| s.to_string())
        .filter(|t| !t.trim().is_empty());
    let completion_condition = mi
        .child_ns(BPMN_NS, "completionCondition")
        .map(|c| c.trimmed_text().to_string())
        .filter(|t| !t.is_empty());
    if loop_cardinality.is_none() && loop_data_input_ref.is_none() {
        return Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!(
                "MultiInstance {} requires loopCardinality or loopDataInputRef",
                inner.id()
            ),
        ));
    }
    let id = inner.id().to_string();
    let name = node_name(&inner);
    Ok(Node::MultiInstance {
        id,
        name,
        inner: Box::new(inner),
        sequential,
        loop_cardinality,
        loop_data_input_ref,
        input_data_item,
        completion_condition,
    })
}

fn node_name(n: &Node) -> Option<String> {
    match n {
        Node::ServiceTask { name, .. }
        | Node::DataTask { name, .. }
        | Node::ScriptTask { name, .. }
        | Node::ManualTask { name, .. }
        | Node::SendTask { name, .. }
        | Node::BusinessRuleTask { name, .. }
        | Node::CallActivity { name, .. }
        | Node::SubProcess { name, .. }
        | Node::TransactionSubProcess { name, .. }
        | Node::AdHocSubProcess { name, .. } => name.clone(),
        _ => None,
    }
}

// ---- BPMN's own data vocabulary -> declared variables --------------------------------------

/// One declared variable contributed by a BPMN spelling, with the element id an advisory would
/// have to name to be actionable (a `<property>` has no id of its own worth quoting, so it
/// reports the process).
struct BpmnDataDeclaration {
    var: DeclaredVariable,
    element_id: String,
    spelling: BpmnDataSpelling,
}

/// Index the document's root-level `<bpmn:itemDefinition>` by id, to the scalar type its
/// `@structureRef` names.
fn item_definition_types(root: &XmlElement) -> HashMap<String, FieldType> {
    let mut by_id = HashMap::new();
    for item in root.children_ns(BPMN_NS, "itemDefinition") {
        let id = item.attr_or_empty("id");
        if id.trim().is_empty() {
            continue;
        }
        // `@isCollection` says the item is a LIST of the structure, which no scalar `FieldType`
        // describes; leaving it unset is the honest answer and matches a `<q:variable>` that gives
        // no `@type`.
        let ty = if item
            .attr_or_empty("isCollection")
            .eq_ignore_ascii_case("true")
        {
            FieldType::Any
        } else {
            structure_scalar_type(item.attr_or_empty("structureRef"))
        };
        by_id.insert(id.to_string(), ty);
    }
    by_id
}

/// The scalar type an `@structureRef` QName names. Anything that is not a recognised XSD built-in
/// is a structure the engine cannot reduce to a scalar -- a WSDL message, a complex type, a class
/// name -- so it answers [`FieldType::Any`] rather than guessing.
fn structure_scalar_type(structure_ref: &str) -> FieldType {
    match local_part(structure_ref).to_lowercase().as_str() {
        "string" | "normalizedstring" | "token" | "anyuri" => FieldType::String,
        "boolean" => FieldType::Boolean,
        "number" | "decimal" | "double" | "float" | "int" | "integer" | "long" | "short"
        | "byte" | "unsignedint" | "unsignedlong" | "unsignedshort" | "nonnegativeinteger"
        | "positiveinteger" => FieldType::Number,
        _ => FieldType::Any,
    }
}

/// The local part of a QName (`xsd:string` -> `string`). An `@itemSubjectRef` is a QName whose
/// prefix depends on whatever the modelling tool bound, so only the local part is comparable to
/// an `itemDefinition`'s `@id`, which is an NCName and never prefixed.
fn local_part(qname: &str) -> &str {
    let q = qname.trim();
    match q.rfind(':') {
        Some(i) => &q[i + 1..],
        None => q,
    }
}

/// Every variable a process declares in BPMN's own vocabulary, in document order: its
/// `<bpmn:property>` children, then the `<bpmn:dataObject>` / `<bpmn:dataObjectReference>`
/// elements a data association names.
///
/// Scope is deliberately asymmetric. A `<property>` is read only from the process element itself,
/// because BPMN also allows one on an activity, where it is that activity's own scratch data and
/// not a process variable. A data object is read from anywhere in the process, because the engine
/// has one instance-scoped variable space and a data association inside a sub-process resolves
/// into it just the same; `index_data_elements` resolves the mapping side the same way, and the
/// two must agree or a mapping would write to a name no declaration covers.
///
/// Only a data object some association NAMES is declared. An unreferenced one stays inert by
/// decision -- it carries no token and participates in no flow -- and declaring a variable for it
/// would invent state the model never reads or writes.
fn bpmn_data_declarations(
    process: &XmlElement,
    item_types: &HashMap<String, FieldType>,
) -> Vec<BpmnDataDeclaration> {
    let process_id = process.attr_or_empty("id").to_string();
    let mut out: Vec<BpmnDataDeclaration> = Vec::new();

    for prop in process.children_ns(BPMN_NS, "property") {
        let name = prop.attr_or_empty("name");
        if name.trim().is_empty() {
            continue;
        }
        out.push(BpmnDataDeclaration {
            var: DeclaredVariable::scalar(name, item_type(prop, item_types)),
            element_id: process_id.clone(),
            spelling: BpmnDataSpelling::Property,
        });
    }

    let mut associated: HashSet<&str> = HashSet::new();
    for local in ["dataInputAssociation", "dataOutputAssociation"] {
        for a in process.collect_descendants_ns(BPMN_NS, local) {
            for end in ["sourceRef", "targetRef"] {
                for r in a.children_ns(BPMN_NS, end) {
                    let t = r.trimmed_text();
                    if !t.is_empty() {
                        associated.insert(t);
                    }
                }
            }
        }
    }
    if associated.is_empty() {
        return out;
    }

    let objects = process.collect_descendants_ns(BPMN_NS, "dataObject");
    for obj in &objects {
        let id = obj.attr_or_empty("id");
        if id.trim().is_empty() || !associated.contains(id) {
            continue;
        }
        out.push(data_declaration(
            data_element_name(obj.attr_or_empty("name"), id),
            item_type(obj, item_types),
            id,
        ));
    }
    for r in process.collect_descendants_ns(BPMN_NS, "dataObjectReference") {
        let id = r.attr_or_empty("id");
        if id.trim().is_empty() || !associated.contains(id) {
            continue;
        }
        // A reference may carry neither name nor type of its own, standing purely for the
        // `<dataObject>` it points at; both then come from the target, exactly as the data-mapping
        // side resolves them.
        let target = objects
            .iter()
            .find(|o| o.attr_or_empty("id") == r.attr_or_empty("dataObjectRef"));
        let name = if r.attr_or_empty("name").trim().is_empty() {
            target
                .map(|t| data_element_name(t.attr_or_empty("name"), t.attr_or_empty("id")))
                .unwrap_or_else(|| id.to_string())
        } else {
            r.attr_or_empty("name").to_string()
        };
        let ty = match item_type(r, item_types) {
            FieldType::Any => target
                .map(|t| item_type(t, item_types))
                .unwrap_or(FieldType::Any),
            resolved => resolved,
        };
        out.push(data_declaration(name, ty, id));
    }
    out
}

fn data_declaration(name: String, ty: FieldType, element_id: &str) -> BpmnDataDeclaration {
    BpmnDataDeclaration {
        var: DeclaredVariable::scalar(name, ty),
        element_id: element_id.to_string(),
        spelling: BpmnDataSpelling::DataObject,
    }
}

/// The variable name a data element denotes: its `@name`, falling back to its id -- the same
/// fallback `index_data_elements` applies, so a declaration always covers the name a mapping
/// resolves to.
fn data_element_name(name: &str, id: &str) -> String {
    if name.trim().is_empty() { id } else { name }.to_string()
}

/// The scalar type an element's `@itemSubjectRef` resolves to, or [`FieldType::Any`] when it names
/// no `itemDefinition` this document defines. An unresolvable reference leaves the type unsaid
/// rather than failing the load: the BPMN spelling is an additive front door, and an
/// `itemDefinition` may legitimately live in an imported file the engine does not read.
fn item_type(el: &XmlElement, item_types: &HashMap<String, FieldType>) -> FieldType {
    let r = el.attr_or_empty("itemSubjectRef");
    if r.trim().is_empty() {
        return FieldType::Any;
    }
    item_types
        .get(local_part(r))
        .copied()
        .unwrap_or(FieldType::Any)
}

// ---- data associations ---------------------------------------------------------

/// Index a container's `<bpmn:dataObject>` / `<bpmn:dataObjectReference>` by id → the
/// process-variable name it denotes (the element's `name`, falling back to its id).
fn index_data_elements(container: &XmlElement) -> HashMap<String, String> {
    let mut by_id = HashMap::new();
    for fe in container.children_ns(BPMN_NS, "dataObject") {
        let id = fe.attr_or_empty("id");
        if id.is_empty() {
            continue;
        }
        let name = fe.attr_or_empty("name");
        by_id.insert(
            id.to_string(),
            if name.trim().is_empty() { id } else { name }.to_string(),
        );
    }
    let refs: Vec<(&str, &str, &str)> = container
        .children_ns(BPMN_NS, "dataObjectReference")
        .filter(|r| !r.attr_or_empty("id").is_empty())
        .map(|r| {
            (
                r.attr_or_empty("id"),
                r.attr_or_empty("name"),
                r.attr_or_empty("dataObjectRef"),
            )
        })
        .collect();
    for (id, name, data_object_ref) in refs {
        let resolved = if !name.trim().is_empty() {
            name.to_string()
        } else {
            by_id
                .get(data_object_ref)
                .cloned()
                .unwrap_or_else(|| id.to_string())
        };
        by_id.insert(id.to_string(), resolved);
    }
    by_id
}

fn build_data_mapping(
    st: &XmlElement,
    id: &str,
    var_name_by_data_id: &HashMap<String, String>,
    store_bindings: &HashMap<String, StoreBinding>,
) -> Result<DataMapping, SutraError> {
    let ins: Vec<&XmlElement> = st.children_ns(BPMN_NS, "dataInputAssociation").collect();
    let outs: Vec<&XmlElement> = st.children_ns(BPMN_NS, "dataOutputAssociation").collect();
    let mut mapping = DataMapping {
        message_decodes: parse_message_decodes(st, id)?,
        ..DataMapping::default()
    };
    if ins.is_empty() && outs.is_empty() {
        return Ok(mapping);
    }

    for a in ins {
        if a.child_ns(BPMN_NS, "transformation").is_some() {
            return Err(data_association_unsupported(
                "serviceTask",
                id,
                "a <transformation> expression",
            ));
        }
        // FEEL <assignment><from>expr</from><to>var</to></assignment> — a data-assignment node.
        let assignments: Vec<&XmlElement> = a.children_ns(BPMN_NS, "assignment").collect();
        if !assignments.is_empty() {
            collect_assignments(&assignments, id, &mut mapping.assignments)?;
            continue;
        }
        // sourceRef → a <dataStoreReference> = a store READ into the targetRef variable.
        let source_ref = first_source_ref(a);
        let sb = source_ref.and_then(|r| store_bindings.get(r));
        if let Some(sb) = sb {
            let target_var = a
                .child_ns(BPMN_NS, "targetRef")
                .map(|t| t.trimmed_text())
                .filter(|t| !t.is_empty())
                .map(|r| resolve_var(r, var_name_by_data_id));
            let Some(target_var) = target_var else {
                return Err(data_association_unsupported(
                    "serviceTask",
                    id,
                    "a data-store read whose <targetRef> names no variable to load into",
                ));
            };
            validate_store(sb, id)?;
            match &sb.delete {
                Ok(false) => {}
                Ok(true) => {
                    return Err(store_delete_invalid(
                        id,
                        sb,
                        "a delete is a write; the reference cannot be the source of a data \
                         input association",
                    ))
                }
                Err(reason) => return Err(store_delete_invalid(id, sb, reason)),
            }
            let query = match &sb.query {
                None => None,
                Some(Ok(query)) => {
                    if sb.for_update {
                        return Err(store_query_invalid(
                            id,
                            sb,
                            "@query cannot be combined with @forUpdate (a query takes no locks)",
                        ));
                    }
                    Some(query.clone())
                }
                Some(Err(reason)) => return Err(store_query_invalid(id, sb, reason)),
            };
            mapping.store_reads.push(StoreRead {
                store: sb.store_name.clone().unwrap_or_default(),
                key_expression: sb.key.clone().unwrap_or_default(),
                for_update: sb.for_update,
                target_var,
                query,
            });
            continue;
        }
        // Plain variable scoping (dataObject refs).
        for r in a.children_ns(BPMN_NS, "sourceRef") {
            let t = r.trimmed_text();
            if !t.is_empty() {
                mapping.inputs.push(resolve_var(t, var_name_by_data_id));
            }
        }
    }
    for a in outs {
        if a.child_ns(BPMN_NS, "transformation").is_some() {
            return Err(data_association_unsupported(
                "serviceTask",
                id,
                "a <transformation> expression",
            ));
        }
        let assignments: Vec<&XmlElement> = a.children_ns(BPMN_NS, "assignment").collect();
        if !assignments.is_empty() {
            collect_assignments(&assignments, id, &mut mapping.assignments)?;
            continue;
        }
        // targetRef → a <dataStoreReference> = a store WRITE of the sourceRef variable.
        let target_ref = a
            .child_ns(BPMN_NS, "targetRef")
            .map(|t| t.trimmed_text())
            .filter(|t| !t.is_empty());
        let sb = target_ref.and_then(|r| store_bindings.get(r));
        if let Some(sb) = sb {
            let delete = match &sb.delete {
                Ok(delete) => *delete,
                Err(reason) => return Err(store_delete_invalid(id, sb, reason)),
            };
            let value_var = first_source_ref(a).map(|r| resolve_var(r, var_name_by_data_id));
            // A delete writes nothing, so its association needs no <sourceRef> (one given is
            // ignored).
            let value_var = match (value_var, delete) {
                (_, true) => String::new(),
                (Some(value_var), false) => value_var,
                (None, false) => {
                    return Err(data_association_unsupported(
                        "serviceTask",
                        id,
                        "a data-store write whose <sourceRef> names no variable to write",
                    ))
                }
            };
            validate_store(sb, id)?;
            if sb.query.is_some() {
                return Err(store_query_invalid(
                    id,
                    sb,
                    "a query is a read; it cannot be the target of a data output association",
                ));
            }
            mapping.store_writes.push(StoreWrite {
                store: sb.store_name.clone().unwrap_or_default(),
                key_expression: sb.key.clone().unwrap_or_default(),
                field: sb.field.clone(),
                value_var,
                expect_unchanged: sb.expect_unchanged,
                expect_absent: sb.expect_absent,
                delete,
            });
            continue;
        }
        if let Some(t) = target_ref {
            mapping.outputs.push(resolve_var(t, var_name_by_data_id));
        }
    }
    Ok(mapping)
}

/// The `<q:decode>` children of a serviceTask's extension elements, in document order.
fn parse_message_decodes(
    st: &XmlElement,
    id: &str,
) -> Result<Vec<crate::qbindings::MessageDecodeBinding>, SutraError> {
    let mut out = Vec::new();
    for ext in st.children_ns(BPMN_NS, "extensionElements") {
        for d in ext.children_ns(Q_NS, "decode") {
            let name = opt_attr(d, "name");
            let expression = opt_attr(d, "expression");
            let codec = opt_attr(d, "codec");
            let (Some(name), Some(expression), Some(codec)) = (name, expression, codec) else {
                return Err(err(
                    codes::PARSE_Q_DECODE_INCOMPLETE,
                    format!(
                        "<q:decode> on serviceTask '{id}' needs a name, an expression and a codec."
                    ),
                ));
            };
            let mut redactors = Vec::new();
            for container in d.children_ns(Q_NS, "redactors") {
                parse_redactors(container, &mut redactors);
            }
            out.push(crate::qbindings::MessageDecodeBinding {
                name: name.trim().to_string(),
                expression,
                codec: codec.trim().to_string(),
                content_type_expression: opt_attr(d, "contentType"),
                redactors,
            });
        }
    }
    Ok(out)
}

/// `<q:decode>` is a data-task step. Anywhere else (a serviceTask with an `@implementation`, or any
/// other element) it would silently do nothing, so it is refused.
fn refuse_misplaced_decodes(
    element: &XmlElement,
    parent: Option<&XmlElement>,
) -> Result<(), SutraError> {
    for child in &element.children {
        if child.is(Q_NS, "decode") {
            let on_data_task = element.is(BPMN_NS, "extensionElements")
                && parent.is_some_and(|task| {
                    task.is(BPMN_NS, "serviceTask")
                        && task.attr_or_empty("implementation").trim().is_empty()
                });
            if !on_data_task {
                return Err(err(
                    codes::PARSE_Q_DECODE_NOT_ON_DATA_TASK,
                    format!(
                        "<q:decode name='{}'> belongs on a data task: a serviceTask with no \
                         @implementation.",
                        child.attr_or_empty("name")
                    ),
                ));
            }
        }
        refuse_misplaced_decodes(child, Some(element))?;
    }
    Ok(())
}

fn collect_assignments(
    assignments: &[&XmlElement],
    node_id: &str,
    out: &mut Vec<Assignment>,
) -> Result<(), SutraError> {
    for a in assignments {
        let from = a
            .child_ns(BPMN_NS, "from")
            .map(|f| f.trimmed_text())
            .filter(|t| !t.is_empty());
        let to = a
            .child_ns(BPMN_NS, "to")
            .map(|t| t.trimmed_text())
            .filter(|t| !t.is_empty());
        let (Some(from), Some(to)) = (from, to) else {
            return Err(err(
                codes::PARSE_DATA_ASSOCIATION_UNSUPPORTED,
                format!(
                    "<serviceTask> '{node_id}' has an <assignment> missing a <from> FEEL \
                     expression or a <to> target variable."
                ),
            ));
        };
        out.push(Assignment {
            expression: from.to_string(),
            target_var: to.to_string(),
        });
    }
    Ok(())
}

/// A store association must name a real store and carry a `<q:store key>` to key it by.
fn validate_store(sb: &StoreBinding, node_id: &str) -> Result<(), SutraError> {
    if sb
        .store_name
        .as_deref()
        .map(|s| s.trim().is_empty())
        .unwrap_or(true)
    {
        return Err(err(
            codes::PARSE_STORE_KEY_REQUIRED,
            format!(
                "<serviceTask> '{node_id}' references a <bpmn:dataStoreReference> with no \
                 resolvable store (@dataStoreRef missing)."
            ),
        ));
    }
    if sb
        .key
        .as_deref()
        .map(|s| s.trim().is_empty())
        .unwrap_or(true)
    {
        return Err(err(
            codes::PARSE_STORE_KEY_REQUIRED,
            format!(
                "<serviceTask> '{node_id}' reads/writes data store '{}' but the \
                 <bpmn:dataStoreReference> declares no <q:store key=\"<feel>\"/>.",
                sb.store_name.as_deref().unwrap_or("")
            ),
        ));
    }
    Ok(())
}

fn store_delete_invalid(node_id: &str, sb: &StoreBinding, reason: &str) -> SutraError {
    err(
        codes::PARSE_STORE_DELETE_INVALID,
        format!(
            "<serviceTask> '{node_id}' declares a delete on data store '{}' that cannot run: \
             {reason}.",
            sb.store_name.as_deref().unwrap_or("")
        ),
    )
}

/// Parse `@delete` and refuse what makes no sense on a delete: `@field` (nothing is written),
/// `@forUpdate` (the DELETE takes the row lock itself), `@expect="absent"` (an absent row has
/// nothing to delete) and every key-query attribute (a query is a read).
fn parse_store_delete(q: &XmlElement) -> Result<bool, String> {
    match q.attr_or_empty("delete").trim() {
        "" | "false" | "0" => return Ok(false),
        "true" | "1" => {}
        other => return Err(format!("@delete=\"{other}\" is not a boolean")),
    }
    if trim_to_none(q.attr_or_empty("field")).is_some() {
        return Err("@field replaces one field of a written value; a delete writes nothing".into());
    }
    if q.attr_or_empty("forUpdate")
        .trim()
        .eq_ignore_ascii_case("true")
    {
        return Err(
            "@forUpdate locks a row for a read; a delete takes the row lock itself (lock it \
             with a forUpdate read through another reference)"
                .into(),
        );
    }
    if q.attr_or_empty("expect")
        .trim()
        .eq_ignore_ascii_case("absent")
    {
        return Err(
            "@expect=\"absent\" inserts a missing key; a delete of a missing key is already \
             a no-op (use expect=\"unchanged\" for a conditional delete)"
                .into(),
        );
    }
    for attribute in ["query", "to", "rows", "limit", "after"] {
        if trim_to_none(q.attr_or_empty(attribute)).is_some() {
            return Err(format!(
                "@{attribute} belongs to a key query, which is a read; a delete removes one key"
            ));
        }
    }
    if q.children_ns(Q_NS, "aggregate").next().is_some() {
        return Err("<q:aggregate> belongs to a key query; a delete removes one key".into());
    }
    Ok(true)
}

fn store_query_invalid(node_id: &str, sb: &StoreBinding, reason: &str) -> SutraError {
    err(
        codes::PARSE_STORE_QUERY_INVALID,
        format!(
            "<serviceTask> '{node_id}' declares a key query on data store '{}' that cannot run: \
             {reason}.",
            sb.store_name.as_deref().unwrap_or("")
        ),
    )
}

/// Parse the key query a `<q:store>` declares (`@query`), or `None` when it declares none.
fn parse_store_query(q: &XmlElement) -> Option<Result<StoreQuery, String>> {
    let mode = trim_to_none(q.attr_or_empty("query"))?;
    Some(parse_store_query_body(q, &mode))
}

fn parse_store_query_body(q: &XmlElement, mode: &str) -> Result<StoreQuery, String> {
    let to = trim_to_none(q.attr_or_empty("to"));
    let mode = match mode {
        "prefix" => {
            if to.is_some() {
                return Err(
                    "@to belongs to query=\"range\"; a prefix query has no upper bound".into(),
                );
            }
            StoreQueryMode::Prefix
        }
        "range" => StoreQueryMode::Range {
            to_expression: to.ok_or_else(|| {
                "query=\"range\" needs @to, the exclusive upper bound (@key is the inclusive \
                 lower bound)"
                    .to_string()
            })?,
        },
        other => {
            return Err(format!(
                "@query=\"{other}\" is not a query mode (expected \"prefix\" or \"range\")"
            ))
        }
    };
    let rows = match trim_to_none(q.attr_or_empty("rows")).as_deref() {
        None | Some("true") => true,
        Some("false") => false,
        Some(other) => return Err(format!("@rows=\"{other}\" is not a boolean")),
    };
    let limit = match trim_to_none(q.attr_or_empty("limit")) {
        None => STORE_QUERY_DEFAULT_LIMIT,
        Some(text) => match text.parse::<u32>() {
            Ok(n) if (1..=STORE_QUERY_MAX_LIMIT).contains(&n) => n,
            _ => {
                return Err(format!(
                    "@limit=\"{text}\" must be a whole number from 1 to {STORE_QUERY_MAX_LIMIT}"
                ))
            }
        },
    };
    let mut aggregates = Vec::new();
    for a in q.children_ns(Q_NS, "aggregate") {
        let function = match a.attr_or_empty("fn").trim() {
            "count" => StoreAggregateFunction::Count,
            "sum" => StoreAggregateFunction::Sum,
            other => {
                return Err(format!(
                    "<q:aggregate fn=\"{other}\"> is not an aggregate (expected \"count\" or \
                     \"sum\")"
                ))
            }
        };
        let field = trim_to_none(a.attr_or_empty("field"));
        let group_by = trim_to_none(a.attr_or_empty("groupBy"));
        match (function, &field) {
            (StoreAggregateFunction::Sum, None) => {
                return Err("<q:aggregate fn=\"sum\"> needs @field, the value path to sum".into())
            }
            (StoreAggregateFunction::Count, Some(_)) => {
                return Err(
                    "<q:aggregate fn=\"count\"> counts rows and takes no @field (use fn=\"sum\")"
                        .into(),
                )
            }
            _ => {}
        }
        for path in field.iter().chain(group_by.iter()) {
            if !is_value_path(path) {
                return Err(format!(
                    "\"{path}\" is not a value path (dot-separated names of letters, digits, \
                     '_' and '-')"
                ));
            }
        }
        aggregates.push(StoreQueryAggregate {
            function,
            field,
            group_by,
        });
    }
    if !rows && aggregates.is_empty() {
        return Err("@rows=\"false\" with no <q:aggregate> would return nothing".into());
    }
    Ok(StoreQuery {
        mode,
        rows,
        limit,
        after_expression: trim_to_none(q.attr_or_empty("after")),
        aggregates,
    })
}

/// A dotted path into a stored value: `amount`, `totals.credit`, `bk-tx-cd`.
fn is_value_path(path: &str) -> bool {
    path.split('.').all(|segment| {
        !segment.is_empty()
            && segment
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    })
}

fn first_source_ref(association: &XmlElement) -> Option<&str> {
    association
        .children_ns(BPMN_NS, "sourceRef")
        .map(|r| r.trimmed_text())
        .find(|t| !t.is_empty())
}

fn resolve_var(reference: &str, var_name_by_data_id: &HashMap<String, String>) -> String {
    var_name_by_data_id
        .get(reference)
        .cloned()
        .unwrap_or_else(|| reference.to_string())
}

/// Only a serviceTask carries data associations in this slice; reject elsewhere.
fn reject_data_associations(activity: &XmlElement, kind: &str) -> Result<(), SutraError> {
    let has_in = activity.child_ns(BPMN_NS, "dataInputAssociation").is_some();
    let has_out = activity
        .child_ns(BPMN_NS, "dataOutputAssociation")
        .is_some();
    if has_in || has_out {
        return Err(data_association_unsupported(
            kind,
            activity.attr_or_empty("id"),
            &format!(
                "a data association on a <{kind}>; only <serviceTask> data associations are \
                 supported"
            ),
        ));
    }
    Ok(())
}

fn data_association_unsupported(kind: &str, node_id: &str, detail: &str) -> SutraError {
    err(
        codes::PARSE_DATA_ASSOCIATION_UNSUPPORTED,
        format!(
            "<{kind}> '{node_id}' declares {detail}. Model the mapping with plain \
             <dataInputAssociation><sourceRef>/<dataOutputAssociation><targetRef> referencing \
             <dataObject>/<dataObjectReference> by id."
        ),
    )
}

/// Scan every `<bpmn:dataStoreReference>` into a [`StoreBinding`] keyed by its id.
fn collect_store_bindings(root: &XmlElement) -> HashMap<String, StoreBinding> {
    let mut store_name_by_id = HashMap::new();
    for ds in root.collect_descendants_ns(BPMN_NS, "dataStore") {
        let ds_id = ds.attr_or_empty("id");
        if ds_id.trim().is_empty() {
            continue;
        }
        let name = ds.attr_or_empty("name");
        store_name_by_id.insert(
            ds_id.to_string(),
            if name.trim().is_empty() { ds_id } else { name }.to_string(),
        );
    }
    let mut out = HashMap::new();
    for r in root.collect_descendants_ns(BPMN_NS, "dataStoreReference") {
        let ref_id = r.attr_or_empty("id");
        if ref_id.trim().is_empty() {
            continue;
        }
        let store_name = resolve_store_name(r.attr_or_empty("dataStoreRef"), &store_name_by_id);
        let mut key = None;
        let mut for_update = false;
        let mut field = None;
        let mut expect_unchanged = false;
        let mut expect_absent = false;
        let mut query = None;
        let mut delete = Ok(false);
        if let Some(q) = r.collect_descendants_ns(Q_NS, "store").first() {
            delete = parse_store_delete(q);
            key = trim_to_none(q.attr_or_empty("key"));
            for_update = q.attr_or_empty("forUpdate").eq_ignore_ascii_case("true");
            field = trim_to_none(q.attr_or_empty("field"));
            let expect = trim_to_none(q.attr_or_empty("expect"));
            expect_unchanged = expect
                .as_deref()
                .is_some_and(|v| v.eq_ignore_ascii_case("unchanged"));
            expect_absent = expect
                .as_deref()
                .is_some_and(|v| v.eq_ignore_ascii_case("absent"));
            query = parse_store_query(q);
        }
        out.insert(
            ref_id.to_string(),
            StoreBinding {
                store_name,
                key,
                for_update,
                field,
                expect_unchanged,
                expect_absent,
                query,
                delete,
            },
        );
    }
    out
}

fn resolve_store_name(
    data_store_ref: &str,
    store_name_by_id: &HashMap<String, String>,
) -> Option<String> {
    if data_store_ref.trim().is_empty() {
        return None;
    }
    let local = data_store_ref.rsplit(':').next().unwrap_or(data_store_ref);
    Some(
        store_name_by_id
            .get(local)
            .cloned()
            .unwrap_or_else(|| local.to_string()),
    )
}

// ---- q: bindings collection ----------------------------------------------------

/// Walk every flow element with a `<bpmn:extensionElements>` child (skipping `<bpmn:process>`
/// hosts) and harvest every recognised `<q:*>` extension into a per-node [`NodeBindings`].
fn collect_node_bindings(
    el: &XmlElement,
    out: &mut HashMap<String, NodeBindings>,
) -> Result<(), SutraError> {
    for child in &el.children {
        collect_node_bindings(child, out)?;
    }
    if el.is(BPMN_NS, "process") {
        return Ok(());
    }
    let host_id = el.attr_or_empty("id");
    if host_id.trim().is_empty() {
        return Ok(());
    }
    check_node_audit_points(el, host_id)?;
    for ext in el.children_ns(BPMN_NS, "extensionElements") {
        let b = NodeBindings {
            sources: parse_sources(ext, host_id)?,
            on_validation: parse_on_validation(ext, host_id)?,
            dispatch: parse_dispatch(ext, host_id)?,
            reply: parse_reply(ext, host_id)?,
            send: parse_send(ext, host_id)?,
            aliases: parse_aliases(ext, host_id)?,
            audit: parse_per_node_audit(ext, host_id)?,
            timeout: parse_timeout(ext, host_id)?,
            output: parse_output(ext, host_id)?,
            retry: parse_retry(ext, host_id)?,
        };
        if !b.is_empty() {
            out.insert(host_id.to_string(), b);
        }
    }
    Ok(())
}

/// `<q:timeout duration="PT30S"/>` — the attribute form of a channel-call
/// timer boundary). Duration is required and must be a parseable ISO-8601 duration.
fn parse_timeout(ext: &XmlElement, host_id: &str) -> Result<Option<TimeoutBinding>, SutraError> {
    let Some(t) = ext.children_ns(Q_NS, "timeout").next() else {
        return Ok(None);
    };
    let duration = t.attr_or_empty("duration").trim().to_string();
    if duration.is_empty() {
        return Err(err(
            codes::DISPATCH_TIMER_DURATION_INVALID,
            format!(
                "<q:timeout> on node {host_id} missing required @duration (an ISO-8601 \
                 duration, e.g. PT30S)."
            ),
        ));
    }
    let duration_expression = match crate::timer::classify_timer_text(
        crate::timer::TimerExpressionForm::Duration,
        &duration,
    ) {
        Ok(crate::timer::TimerTextClass::Expression) => true,
        Ok(crate::timer::TimerTextClass::Literal) => false,
        Err(rejection) => {
            return Err(err(
                codes::DISPATCH_TIMER_DURATION_INVALID,
                format!(
                    "<q:timeout> {host_id} timer duration is invalid: {}",
                    rejection.reason()
                ),
            ))
        }
    };
    if !duration_expression {
        validate_duration(&duration, host_id, "q:timeout")?;
    }
    Ok(Some(TimeoutBinding {
        duration,
        duration_expression,
    }))
}

/// The `<q:retry initialDelay>` default — one second before the second attempt.
const RETRY_DEFAULT_INITIAL_DELAY: &str = "PT1S";
/// The `<q:retry maxDelay>` default — the same five-minute horizon the outbox curve clamps at,
/// so a task retry and a delivery retry age at a comparable rate.
const RETRY_DEFAULT_MAX_DELAY: &str = "PT5M";
/// The `<q:retry backoffCoefficient>` default — plain exponential doubling.
const RETRY_DEFAULT_BACKOFF_COEFFICIENT: f64 = 2.0;

/// `<q:retry maxAttempts="…" initialDelay="PT1S" backoffCoefficient="2.0" maxDelay="PT5M"
/// nonRetryableCodes="A,B"/>` — the per-task retry policy (see [`RetryBinding`]).
///
/// Fail-closed on every attribute: `@maxAttempts` is required and must be a positive integer;
/// the two durations must be parseable ISO-8601 with `maxDelay >= initialDelay`; the coefficient
/// must be a finite number ≥ 1.0; and a `@nonRetryableCodes` that is present but names nothing
/// (`","`, whitespace) is rejected rather than silently read as "retry everything" — an author
/// who wrote the attribute meant something by it.
fn parse_retry(ext: &XmlElement, host_id: &str) -> Result<Option<RetryBinding>, SutraError> {
    let Some(r) = ext.children_ns(Q_NS, "retry").next() else {
        return Ok(None);
    };
    let raw_max_attempts = r.attr_or_empty("maxAttempts").trim().to_string();
    let max_attempts = match raw_max_attempts.parse::<u32>() {
        Ok(n) if n >= 1 => n,
        _ => {
            return Err(err(
                codes::CONFIG_BPMN_RETRY_MAX_ATTEMPTS_INVALID,
                format!(
                    "<q:retry> on node {host_id} needs @maxAttempts as a positive integer \
                     (total attempts INCLUDING the first; 1 means never retry), but found \
                     '{raw_max_attempts}'. It is required with no default: an unbounded task \
                     retry is the failure mode this policy exists to remove."
                ),
            ));
        }
    };

    let initial_delay =
        attr_trimmed(r, "initialDelay").unwrap_or_else(|| RETRY_DEFAULT_INITIAL_DELAY.to_string());
    let max_delay =
        attr_trimmed(r, "maxDelay").unwrap_or_else(|| RETRY_DEFAULT_MAX_DELAY.to_string());
    // Literal first, else FEEL: a literal is validated exactly as before; an expression is
    // evaluated each time a backoff is armed.
    let retry_delay = |raw: &str, which: &str| -> Result<Option<std::time::Duration>, SutraError> {
        let invalid = |reason: &str| {
            err(
                codes::CONFIG_BPMN_RETRY_POLICY_INVALID,
                format!(
                    "<q:retry> on node {host_id} @{which} '{raw}' is not a valid ISO-8601 \
                     duration: {reason}"
                ),
            )
        };
        let reason = match parse_iso8601_duration(raw) {
            Ok(d) => return Ok(Some(d)),
            Err(reason) => reason,
        };
        let form = crate::timer::TimerExpressionForm::Duration;
        if raw.trim().is_empty() || crate::timer::is_literal_shaped(form, raw) {
            return Err(invalid(&reason));
        }
        match crate::timer::parse_timer_expression(raw) {
            Ok(_) => Ok(None),
            Err(feel) => Err(invalid(&format!(
                "{reason}; it is not a FEEL expression either ({})",
                feel.message
            ))),
        }
    };
    let initial = retry_delay(&initial_delay, "initialDelay")?;
    let ceiling = retry_delay(&max_delay, "maxDelay")?;
    let initial_delay_expression = initial.is_none();
    let max_delay_expression = ceiling.is_none();
    if let (Some(initial), Some(ceiling)) = (initial, ceiling) {
        if ceiling < initial {
            return Err(err(
                codes::CONFIG_BPMN_RETRY_POLICY_INVALID,
                format!(
                    "<q:retry> on node {host_id} declares @maxDelay '{max_delay}' below \
                 @initialDelay '{initial_delay}'; the ceiling clamps the growing delay, so it \
                 can never be the smaller of the two."
                ),
            ));
        }
    }

    let backoff_coefficient = match attr_trimmed(r, "backoffCoefficient") {
        None => RETRY_DEFAULT_BACKOFF_COEFFICIENT,
        Some(raw) => match raw.parse::<f64>() {
            Ok(v) if v.is_finite() && v >= 1.0 => v,
            _ => {
                return Err(err(
                    codes::CONFIG_BPMN_RETRY_POLICY_INVALID,
                    format!(
                        "<q:retry> on node {host_id} @backoffCoefficient '{raw}' must be a \
                         finite number >= 1.0 (1.0 is a fixed delay; a coefficient below 1 \
                         would SHRINK the wait and re-hammer the failing dependency)."
                    ),
                ));
            }
        },
    };

    // Presence, not trimmed-value: a `nonRetryableCodes=" "` is a PRESENT attribute that names
    // nothing, and reading it as absent would silently discard whatever the author meant.
    let non_retryable_codes = match r.attr(None, "nonRetryableCodes") {
        None => Vec::new(),
        Some(raw) => {
            let raw = raw.to_string();
            let mut codes_list: Vec<String> = raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            codes_list.dedup();
            if codes_list.is_empty() {
                return Err(err(
                    codes::CONFIG_BPMN_RETRY_POLICY_INVALID,
                    format!(
                        "<q:retry> on node {host_id} declares @nonRetryableCodes='{raw}', which \
                         names no code. Remove the attribute to retry every uncaught failure."
                    ),
                ));
            }
            codes_list
        }
    };

    Ok(Some(RetryBinding {
        max_attempts,
        initial_delay,
        initial_delay_expression,
        backoff_coefficient,
        max_delay,
        max_delay_expression,
        non_retryable_codes,
    }))
}

/// `<q:output variable="…"/>` — the render capture.
fn parse_output(ext: &XmlElement, host_id: &str) -> Result<Option<OutputBinding>, SutraError> {
    let Some(o) = ext.children_ns(Q_NS, "output").next() else {
        return Ok(None);
    };
    let variable = o.attr_or_empty("variable").trim().to_string();
    if variable.is_empty() {
        return Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!(
                "<q:output> on node {host_id} missing required @variable (the process \
                 variable the render is captured into)."
            ),
        ));
    }
    Ok(Some(OutputBinding { variable }))
}

fn parse_sources(ext: &XmlElement, host_id: &str) -> Result<Vec<SourceBinding>, SutraError> {
    let mut out = Vec::new();
    for s in ext.children_ns(Q_NS, "source") {
        let channel = s.attr_or_empty("channel");
        if channel.trim().is_empty() {
            continue;
        }
        // Codec is YAML-authoritative — it is declared on the channel YAML, not the BPMN.
        if !s.attr_or_empty("codec").trim().is_empty() {
            return Err(err(
                codes::PARSE_Q_SOURCE_CODEC_NOT_ALLOWED,
                format!(
                    "<q:source> on node {host_id} declares @codec, but the codec is bound on the \
                     channel YAML (YAML-authoritative). Remove @codec from <q:source>."
                ),
            ));
        }
        // `idempotencyKey` was renamed to `dedupKey` (a dedup key detects redelivery; it is
        // NOT an idempotency assertion — that is the process-level `<q:process idempotent>`). The
        // old attribute is a hard deploy-time error (breaking rename, pre-GA).
        if s.attr(None, "idempotencyKey").is_some() {
            return Err(err(
                codes::PARSE_Q_SOURCE_IDEMPOTENCY_KEY_RENAMED,
                format!(
                    "<q:source> on node {host_id} declares the retired @idempotencyKey attribute. \
                     It was renamed to @dedupKey (a duplicate-detection value; it does not assert \
                     idempotency — declare `<q:process idempotent=\"true\">` for that). Rename \
                     idempotencyKey → dedupKey."
                ),
            ));
        }
        let name = s.attr_or_empty("name");
        let ack = parse_ack_mode(s.attr_or_empty("ack"))?;
        let data_class = parse_data_class(s.attr_or_empty("dataClass"))?;

        let mut complex_validators = Vec::new();
        let mut simple_validators = Vec::new();
        for container in s.children_ns(Q_NS, "validators") {
            parse_validators(
                container,
                host_id,
                &mut complex_validators,
                &mut simple_validators,
            )?;
        }

        let mut redactors = Vec::new();
        for container in s.children_ns(Q_NS, "redactors") {
            parse_redactors(container, &mut redactors);
        }

        let mt_value = attr_trimmed(s, "messageTypeValue");
        let mt_pattern = attr_trimmed(s, "messageTypePattern");
        if mt_value.is_some() && mt_pattern.is_some() {
            return Err(err(
                codes::PARSE_Q_SOURCE_MESSAGE_TYPE_CONFLICT,
                format!(
                    "<q:source> on node {host_id} declares both messageTypeValue and \
                     messageTypePattern; they are mutually exclusive"
                ),
            ));
        }
        out.push(SourceBinding {
            channel: channel.to_string(),
            name: if name.trim().is_empty() {
                "payload".to_string()
            } else {
                name.to_string()
            },
            ack,
            dedup_key: opt_attr(s, "dedupKey"),
            message_type: opt_attr(s, "type"),
            data_class,
            complex_validators,
            simple_validators,
            redactors,
            message_type_value: mt_value,
            message_type_pattern: mt_pattern,
            // Carried as text. Parsing, determinism and analysability are the deploy-time lint's
            // job and compilation is `sutra-channels`' — the same division this crate already
            // applies to `<q:case when>` and `<q:alias expression>`.
            filter_expression: attr_trimmed(s, "filterExpression"),
        });
    }
    if out.len() > 1 {
        return Err(err(
            codes::PARSE_Q_SOURCE_MULTIPLE,
            format!(
                "Node {host_id} declares {} <q:source> elements; at most one is allowed — a \
                 start event handles exactly one message type.",
                out.len()
            ),
        ));
    }
    Ok(out)
}

fn parse_validators(
    container: &XmlElement,
    host_id: &str,
    complex: &mut Vec<String>,
    simple: &mut Vec<SimpleValidator>,
) -> Result<(), SutraError> {
    for cv in container.children_ns(Q_NS, "complexValidator") {
        let src = cv.attr_or_empty("source");
        if !src.trim().is_empty() {
            complex.push(src.to_string());
        }
    }
    for sv in container.children_ns(Q_NS, "simpleValidator") {
        let reference = sv.attr_or_empty("ref");
        let path = sv.attr_or_empty("path");
        if reference.trim().is_empty() || path.trim().is_empty() {
            return Err(err(
                codes::PARSE_Q_SIMPLE_VALIDATOR_INCOMPLETE,
                format!("<q:simpleValidator> on node {host_id} requires both @ref and @path."),
            ));
        }
        simple.push(SimpleValidator {
            reference: reference.to_string(),
            path: path.to_string(),
        });
    }
    Ok(())
}

/// Parse a `<q:redactors>` container into the list of `<q:redactor ref="…">` names. An empty or
/// missing `ref` is skipped (mirrors `<q:complexValidator source>` handling). Shared by the
/// source-level and process-level parse paths.
fn parse_redactors(container: &XmlElement, out: &mut Vec<String>) {
    for r in container.children_ns(Q_NS, "redactor") {
        let reference = r.attr_or_empty("ref");
        if !reference.trim().is_empty() {
            out.push(reference.to_string());
        }
    }
}

fn parse_on_validation(
    ext: &XmlElement,
    host_id: &str,
) -> Result<Option<OnValidationBinding>, SutraError> {
    let Some(el) = ext.children_ns(Q_NS, "onValidation").next() else {
        return Ok(None);
    };
    let mode = el.attr_or_empty("mode");
    if mode.trim().is_empty() {
        return Err(err(
            codes::PARSE_Q_ON_VALIDATION_INVALID_MODE,
            format!("<q:onValidation> on node {host_id} missing required @mode attribute"),
        ));
    }
    let parsed = match mode {
        "route" => OnValidationMode::Route,
        "reject" => OnValidationMode::Reject,
        "error" => OnValidationMode::Error,
        _ => {
            return Err(err(
                codes::PARSE_Q_ON_VALIDATION_INVALID_MODE,
                format!(
                    "<q:onValidation mode={mode}> on node {host_id} is not one of route / \
                     reject / error"
                ),
            ))
        }
    };
    Ok(Some(OnValidationBinding {
        mode: parsed,
        error_code: opt_attr(el, "errorCode"),
    }))
}

fn parse_dispatch(ext: &XmlElement, host_id: &str) -> Result<Option<DispatchTable>, SutraError> {
    let Some(d) = ext.children_ns(Q_NS, "dispatch").next() else {
        return Ok(None);
    };
    let default_called = opt_attr(d, "default");
    let on_no_match = parse_on_no_match(d.attr_or_empty("onNoMatch"))?;
    let mut cases = Vec::new();
    for c in d.children_ns(Q_NS, "case") {
        let when = c.attr_or_empty("when");
        if when.trim().is_empty() {
            return Err(err(
                codes::PARSE_Q_CASE_MISSING_WHEN,
                format!("<q:case> on call activity {host_id} missing required @when attribute"),
            ));
        }
        let called_element = c.attr_or_empty("calledElement");
        if called_element.trim().is_empty() {
            return Err(err(
                codes::PARSE_Q_CASE_MISSING_CALLED_ELEMENT,
                format!(
                    "<q:case> on call activity {host_id} missing required @calledElement attribute"
                ),
            ));
        }
        cases.push(CaseEntry {
            when: when.to_string(),
            called_element: called_element.to_string(),
        });
    }
    if cases.is_empty() {
        return Err(err(
            codes::PARSE_Q_CASE_MISSING_WHEN,
            format!("<q:dispatch> on call activity {host_id} requires at least one <q:case> child"),
        ));
    }
    Ok(Some(DispatchTable {
        default_called_element: default_called,
        on_no_match,
        cases,
    }))
}

fn parse_aliases(ext: &XmlElement, host_id: &str) -> Result<Vec<AliasBinding>, SutraError> {
    let mut out = Vec::new();
    for a in ext.children_ns(Q_NS, "alias") {
        let name = a.attr_or_empty("name");
        if name.trim().is_empty() {
            return Err(err(
                codes::PARSE_Q_ALIAS_MISSING_NAME,
                format!("<q:alias> on node {host_id} missing required @name attribute"),
            ));
        }
        let expression = a.attr_or_empty("expression");
        if expression.trim().is_empty() {
            return Err(err(
                codes::PARSE_Q_ALIAS_MISSING_EXPRESSION,
                format!(
                    "<q:alias {name}> on node {host_id} missing required @expression attribute"
                ),
            ));
        }
        out.push(AliasBinding {
            name: name.to_string(),
            expression: expression.to_string(),
            unique: a.attr_or_empty("unique") == "true",
            on_conflict: parse_alias_conflict(a.attr_or_empty("onConflict"))?,
            multi: a.attr_or_empty("multi") == "true",
        });
    }
    Ok(out)
}

/// The `<q:attribute>` children of a process's `<q:receipt>`, in document order.
fn parse_receipt_attributes(
    process: &XmlElement,
    process_id: &str,
) -> Result<Vec<crate::qbindings::ReceiptAttribute>, SutraError> {
    let mut out = Vec::new();
    for ext in process.children_ns(BPMN_NS, "extensionElements") {
        for receipt in ext.children_ns(Q_NS, "receipt") {
            for a in receipt.children_ns(Q_NS, "attribute") {
                let name = a.attr_or_empty("name").trim();
                if name.is_empty() {
                    return Err(err(
                        codes::PARSE_Q_RECEIPT_ATTRIBUTE_MISSING_NAME,
                        format!(
                            "<q:receipt><q:attribute> on process {process_id} missing required \
                             @name attribute"
                        ),
                    ));
                }
                let expression = a.attr_or_empty("expression").trim();
                if expression.is_empty() {
                    return Err(err(
                        codes::PARSE_Q_RECEIPT_ATTRIBUTE_MISSING_EXPRESSION,
                        format!(
                            "<q:receipt><q:attribute {name}> on process {process_id} missing \
                             required @expression attribute"
                        ),
                    ));
                }
                out.push(crate::qbindings::ReceiptAttribute {
                    name: name.to_string(),
                    expression: expression.to_string(),
                });
            }
        }
    }
    Ok(out)
}

/// Parse the author-declared `<q:header name="…" value="<FEEL>"/>` children of
/// an outbound `<q:send>` / `<q:reply>`. `@name` and `@value` are both required; `@value` is a FEEL
/// expression evaluated against the sending process context at dispatch (not at parse). Domain-neutral:
/// the name is an opaque author string.
fn parse_headers(
    el: &XmlElement,
    host_id: &str,
    element: &str,
) -> Result<Vec<HeaderAttr>, SutraError> {
    let mut out = Vec::new();
    for h in el.children_ns(Q_NS, "header") {
        let name = h.attr_or_empty("name");
        if name.trim().is_empty() {
            return Err(err(
                codes::PARSE_Q_HEADER_INCOMPLETE,
                format!(
                    "<q:header> on {element} of node {host_id} missing required @name attribute"
                ),
            ));
        }
        let value = h.attr_or_empty("value");
        if value.trim().is_empty() {
            return Err(err(
                codes::PARSE_Q_HEADER_INCOMPLETE,
                format!(
                    "<q:header name={name}> on {element} of node {host_id} missing required @value \
                     attribute (a FEEL expression over the process context)"
                ),
            ));
        }
        out.push(HeaderAttr {
            name: name.to_string(),
            value: value.to_string(),
        });
    }
    Ok(out)
}

fn parse_reply(ext: &XmlElement, host_id: &str) -> Result<Option<ReplyBinding>, SutraError> {
    let Some(r) = ext.children_ns(Q_NS, "reply").next() else {
        return Ok(None);
    };
    let mode = parse_reply_mode(r.attr_or_empty("mode"), "q:reply", host_id)?;
    Ok(Some(ReplyBinding {
        mode,
        destination: opt_attr(r, "destination"),
        codec: opt_attr(r, "codec"),
        content_type: opt_attr(r, "contentType"),
        required: r.attr_or_empty("required") == "true",
        ce_type: opt_attr(r, "type"),
        ce_source: opt_attr(r, "source"),
        ce_subject: opt_attr(r, "subject"),
        ce_data_content_type: opt_attr(r, "datacontenttype"),
        auth: parse_auth_scheme(r.attr_or_empty("auth"))?,
        auth_secret_ref: opt_attr(r, "authSecretRef"),
        auth_header: opt_attr(r, "authHeader"),
        message_type: opt_attr(r, "messageType"),
        continue_after: r.attr_or_empty("continue") == "true",
        status: opt_attr(r, "status"),
        headers: parse_headers(r, host_id, "q:reply")?,
    }))
}

fn parse_send(ext: &XmlElement, host_id: &str) -> Result<Option<SendBinding>, SutraError> {
    let Some(s) = ext.children_ns(Q_NS, "send").next() else {
        return Ok(None);
    };
    let destination = s.attr_or_empty("destination").trim().to_string();
    let channel = s.attr_or_empty("channel").trim().to_string();
    let has_dest = !destination.is_empty();
    let has_channel = !channel.is_empty();
    if has_dest == has_channel {
        return Err(err(
            codes::PARSE_Q_SEND_CHANNEL_OR_DESTINATION,
            format!(
                "<q:send> on node {host_id} requires exactly one of @destination (an explicit \
                 endpoint URI) or @channel (a declared outbound channel); {}",
                if has_dest {
                    "both were set."
                } else {
                    "neither was set."
                }
            ),
        ));
    }
    let mode = parse_reply_mode(s.attr_or_empty("mode"), "q:send", host_id)?;
    Ok(Some(SendBinding {
        mode,
        destination: if has_dest { Some(destination) } else { None },
        channel: if has_channel { Some(channel) } else { None },
        codec: opt_attr(s, "codec"),
        content_type: opt_attr(s, "contentType"),
        ce_type: opt_attr(s, "type"),
        ce_source: opt_attr(s, "source"),
        ce_subject: opt_attr(s, "subject"),
        ce_data_content_type: opt_attr(s, "datacontenttype"),
        auth: parse_auth_scheme(s.attr_or_empty("auth"))?,
        auth_secret_ref: opt_attr(s, "authSecretRef"),
        auth_header: opt_attr(s, "authHeader"),
        message_type: opt_attr(s, "messageType"),
        headers: parse_headers(s, host_id, "q:send")?,
    }))
}

fn parse_per_node_audit(
    ext: &XmlElement,
    host_id: &str,
) -> Result<Option<AuditBinding>, SutraError> {
    let Some(a) = ext.children_ns(Q_NS, "audit").next() else {
        return Ok(None);
    };
    reject_audit_sink_attributes(a, host_id)?;
    Ok(Some(AuditBinding {
        capture: parse_audit_capture(a.attr_or_empty("capture"))?,
        point: parse_audit_point(a, host_id)?,
    }))
}

/// The most `<q:field>` children one audit point may declare.
const MAX_AUDIT_FIELDS: usize = 64;

/// Checks every `<q:audit>` of one flow node: each is well formed, and a node that has more than
/// one names no point, because only the first would be read.
fn check_node_audit_points(el: &XmlElement, host_id: &str) -> Result<(), SutraError> {
    let mut count = 0usize;
    let mut point = None;
    for ext in el.children_ns(BPMN_NS, "extensionElements") {
        for audit in ext.children_ns(Q_NS, "audit") {
            count += 1;
            let parsed = parse_audit_point(audit, host_id)?;
            point = point.or(parsed);
        }
    }
    match point {
        Some(point) if count > 1 => Err(err(
            codes::BPMN_AUDIT_POINT_INVALID,
            format!(
                "node '{host_id}': {count} q:audit elements, one of them naming the point \
                 '{}'; a node with an audit point has exactly one q:audit",
                point.name
            ),
        )),
        _ => Ok(()),
    }
}

/// The audit point of a node-level `<q:audit>`: `point`, `key` and the `<q:field>` children.
fn parse_audit_point(
    audit: &XmlElement,
    host_id: &str,
) -> Result<Option<AuditPointBinding>, SutraError> {
    let invalid = |detail: String| {
        err(
            codes::BPMN_AUDIT_POINT_INVALID,
            format!("node '{host_id}': {detail}"),
        )
    };
    let key = audit.attr(None, "key");
    let declared: Vec<&XmlElement> = audit.children_ns(Q_NS, "field").collect();
    let Some(name) = audit.attr(None, "point") else {
        if key.is_some() {
            return Err(invalid("q:audit key needs a point".to_string()));
        }
        if let Some(field) = declared.first() {
            return Err(invalid(format!(
                "q:field '{}' needs a point on its q:audit",
                field.attr_or_empty("name")
            )));
        }
        return Ok(None);
    };
    if !is_audit_name(name, 128, "._-") {
        return Err(invalid(format!(
            "q:audit point='{name}' is not a letter followed by at most 127 letters, digits, \
             '.', '_' or '-'"
        )));
    }
    if key.is_some_and(|k| k.trim().is_empty()) {
        return Err(invalid(format!(
            "the key of audit point '{name}' is a blank expression"
        )));
    }
    if declared.len() > MAX_AUDIT_FIELDS {
        return Err(invalid(format!(
            "audit point '{name}' declares {} fields; field '{}' is past the limit of \
             {MAX_AUDIT_FIELDS}",
            declared.len(),
            declared[MAX_AUDIT_FIELDS].attr_or_empty("name")
        )));
    }
    let mut seen = HashSet::new();
    let mut fields = Vec::with_capacity(declared.len());
    for field in declared {
        let field_name = field.attr_or_empty("name");
        if !is_audit_name(field_name, 64, "_") {
            return Err(invalid(format!(
                "audit point '{name}': field name '{field_name}' is not a letter followed by at \
                 most 63 letters, digits or '_'"
            )));
        }
        if !seen.insert(field_name) {
            return Err(invalid(format!(
                "audit point '{name}': field '{field_name}' is declared twice"
            )));
        }
        let expression = field.attr_or_empty("expression");
        if expression.trim().is_empty() {
            return Err(invalid(format!(
                "audit point '{name}': field '{field_name}' has a blank expression"
            )));
        }
        fields.push(AuditFieldBinding {
            name: field_name.to_string(),
            expression: expression.to_string(),
        });
    }
    Ok(Some(AuditPointBinding {
        name: name.to_string(),
        key: key.map(str::to_string),
        fields,
    }))
}

/// An ASCII letter followed by ASCII letters, digits or `punctuation`, `max` characters at most.
fn is_audit_name(name: &str, max: usize, punctuation: &str) -> bool {
    name.len() <= max
        && name.starts_with(|c: char| c.is_ascii_alphabetic())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || punctuation.contains(c))
}

/// An audit point belongs to a flow node: `point`, `key` and `<q:field>` on the process-level
/// `<q:audit>` are refused rather than ignored.
fn reject_process_audit_point(audit: &XmlElement, process_id: &str) -> Result<(), SutraError> {
    let refused = |what: String| {
        Err(err(
            codes::BPMN_AUDIT_POINT_INVALID,
            format!(
                "process '{process_id}': {what} on the process-level q:audit; an audit point is \
                 declared on a flow node"
            ),
        ))
    };
    for attr in ["point", "key"] {
        if audit.attr(None, attr).is_some() {
            return refused(format!("q:audit {attr}="));
        }
    }
    if let Some(field) = audit.children_ns(Q_NS, "field").next() {
        return refused(format!("q:field '{}'", field.attr_or_empty("name")));
    }
    Ok(())
}

/// `sink` and `target` on `<q:audit>` were removed in 0.9 (the storage choice is the
/// deployment's, never the BPMN's). Refused rather than ignored: ignoring them would silently
/// send the trail somewhere other than where the author wrote.
fn reject_audit_sink_attributes(audit: &XmlElement, host_id: &str) -> Result<(), SutraError> {
    for attr in ["sink", "target"] {
        if audit.attr(None, attr).is_some() {
            return Err(err(
                codes::BPMN_AUDIT_SINK_REMOVED,
                format!(
                    "'{host_id}': q:audit {attr}= was removed in 0.9; where audit is stored is \
                     set in the package manifest (audit.sink / audit.sinks). Run \
                     `sutra lint --fix audit` to move it there"
                ),
            ));
        }
    }
    Ok(())
}

// ---- process-level intake inheritance -------------------------------------------

struct ProcessContract {
    complex_validators: Vec<String>,
    simple_validators: Vec<SimpleValidator>,
    redactors: Vec<String>,
    on_validation: Option<OnValidationBinding>,
    aliases: Vec<AliasBinding>,
}

impl ProcessContract {
    fn is_empty(&self) -> bool {
        self.complex_validators.is_empty()
            && self.simple_validators.is_empty()
            && self.redactors.is_empty()
            && self.on_validation.is_none()
            && self.aliases.is_empty()
    }
    fn has_validators(&self) -> bool {
        !self.complex_validators.is_empty() || !self.simple_validators.is_empty()
    }
    fn has_redactors(&self) -> bool {
        !self.redactors.is_empty()
    }
}

/// Copy each process's shared intake contract down into the intake `<q:source>` bindings
/// that omit it. Scoped per `<bpmn:process>`.
fn apply_process_level_contracts(
    root: &XmlElement,
    bindings: &mut HashMap<String, NodeBindings>,
) -> Result<(), SutraError> {
    for proc in root.collect_descendants_ns(BPMN_NS, "process") {
        let proc_id = proc.attr_or_empty("id");
        let Some(proc_ext) = proc.child_ns(BPMN_NS, "extensionElements") else {
            continue;
        };
        let mut complex = Vec::new();
        let mut simple = Vec::new();
        for container in proc_ext.children_ns(Q_NS, "validators") {
            parse_process_validators(container, &mut complex, &mut simple)?;
        }
        let mut redactors = Vec::new();
        for container in proc_ext.children_ns(Q_NS, "redactors") {
            parse_redactors(container, &mut redactors);
        }
        let contract = ProcessContract {
            complex_validators: complex,
            simple_validators: simple,
            redactors,
            on_validation: parse_on_validation(proc_ext, proc_id)?,
            aliases: parse_aliases(proc_ext, proc_id)?,
        };
        if contract.is_empty() {
            continue;
        }
        // Apply to every intake <q:source> in the process (host = source's grandparent node).
        let mut hosts = Vec::new();
        collect_source_hosts(proc, &mut hosts);
        for host_id in hosts {
            let Some(nb) = bindings.get(&host_id) else {
                continue;
            };
            if nb.sources.is_empty() {
                continue;
            }
            let merged = merge_contract(nb.clone(), &contract);
            bindings.insert(host_id, merged);
        }
    }
    Ok(())
}

/// Parse a process-level `<q:validators>` container (direct child of the process ext).
fn parse_process_validators(
    container: &XmlElement,
    complex: &mut Vec<String>,
    simple: &mut Vec<SimpleValidator>,
) -> Result<(), SutraError> {
    for cv in container.children_ns(Q_NS, "complexValidator") {
        let src = cv.attr_or_empty("source");
        if !src.trim().is_empty() {
            complex.push(src.to_string());
        }
    }
    for sv in container.children_ns(Q_NS, "simpleValidator") {
        let reference = sv.attr_or_empty("ref");
        let path = sv.attr_or_empty("path");
        if reference.trim().is_empty() || path.trim().is_empty() {
            return Err(err(
                codes::PARSE_Q_SIMPLE_VALIDATOR_INCOMPLETE,
                "<q:simpleValidator> in a process-level <q:validators> requires both @ref and \
                 @path.",
            ));
        }
        simple.push(SimpleValidator {
            reference: reference.to_string(),
            path: path.to_string(),
        });
    }
    Ok(())
}

/// The ids of the flow nodes hosting a `<q:source>` (node → extensionElements → q:source).
fn collect_source_hosts(el: &XmlElement, out: &mut Vec<String>) {
    for ext in el.children_ns(BPMN_NS, "extensionElements") {
        if ext.children_ns(Q_NS, "source").next().is_some() {
            let id = el.attr_or_empty("id");
            if !id.trim().is_empty() {
                out.push(id.to_string());
            }
        }
    }
    for child in &el.children {
        collect_source_hosts(child, out);
    }
}

/// Merge the process contract into one intake node's bindings.
fn merge_contract(nb: NodeBindings, contract: &ProcessContract) -> NodeBindings {
    let mut sources = nb.sources;
    let src = &mut sources[0];
    let source_has_validators =
        !src.complex_validators.is_empty() || !src.simple_validators.is_empty();
    if contract.has_validators() && !source_has_validators {
        src.complex_validators = contract.complex_validators.clone();
        src.simple_validators = contract.simple_validators.clone();
    }
    if contract.has_redactors() && src.redactors.is_empty() {
        src.redactors = contract.redactors.clone();
    }
    let on_validation = nb.on_validation.or_else(|| contract.on_validation.clone());
    // Union of process + node aliases; the node's alias wins on a name collision.
    let mut aliases = nb.aliases;
    for a in &contract.aliases {
        if !aliases.iter().any(|own| own.name == a.name) {
            aliases.push(a.clone());
        }
    }
    NodeBindings {
        sources,
        on_validation,
        dispatch: nb.dispatch,
        reply: nb.reply,
        send: nb.send,
        aliases,
        audit: nb.audit,
        timeout: nb.timeout,
        output: nb.output,
        retry: nb.retry,
    }
}

// ---- load-time validations ------------------------------------------------------

/// Fail-closed validation of a process's `<q:coverage>` paths against its OWN flow set.
fn validate_coverage_paths(
    process_id: &str,
    paths: Vec<CoveragePath>,
    process: &ProcessDefinition,
) -> Result<Vec<CoveragePath>, SutraError> {
    if paths.is_empty() {
        return Ok(paths);
    }
    let by_id: HashMap<&str, &SequenceFlow> =
        process.flows().iter().map(|f| (f.id.as_str(), f)).collect();
    let mut seen_path_ids = HashSet::new();
    for p in &paths {
        if !seen_path_ids.insert(p.id.as_str()) {
            return Err(err(
                codes::CONFIG_COVERAGE_DUPLICATE_PATH,
                format!(
                    "<q:coverage path=\"{}\"> is declared more than once in process '{}'.",
                    p.id, process_id
                ),
            ));
        }
        if p.flows.is_empty() {
            return Err(err(
                codes::CONFIG_COVERAGE_INVALID_ROUTE,
                format!(
                    "<q:coverage path=\"{}\"> in process '{}' lists no flows.",
                    p.id, process_id
                ),
            ));
        }
        for fid in &p.flows {
            if !by_id.contains_key(fid.as_str()) {
                return Err(err(
                    codes::CONFIG_COVERAGE_UNKNOWN_FLOW,
                    format!(
                        "<q:coverage path=\"{}\"> in process '{}' references flow '{}', which is \
                         not a <bpmn:sequenceFlow> in the process.",
                        p.id, process_id, fid
                    ),
                ));
            }
        }
        for w in p.flows.windows(2) {
            let a = by_id[w[0].as_str()];
            let b = by_id[w[1].as_str()];
            if !process.flow_follows(a, b) {
                return Err(err(
                    codes::CONFIG_COVERAGE_INVALID_ROUTE,
                    format!(
                        "<q:coverage path=\"{}\"> in process '{}' is not a contiguous route: flow \
                         '{}' ends at '{}' but the next flow '{}' starts at '{}'.",
                        p.id, process_id, a.id, a.target_ref, b.id, b.source_ref
                    ),
                ));
            }
        }
    }
    Ok(paths)
}

/// T4-2 — validate every `<q:variable source="channel">` feed-off against the intake channels
/// the process actually subscribes to.
fn validate_variable_sources(root: &XmlElement) -> Result<(), SutraError> {
    for process in root.collect_descendants_ns(BPMN_NS, "process") {
        let pid = process.attr_or_empty("id");
        let mut intake_channels = HashSet::new();
        for s in process.collect_descendants_ns(Q_NS, "source") {
            let ch = s.attr_or_empty("channel");
            if !ch.trim().is_empty() {
                intake_channels.insert(ch.to_string());
            }
        }
        for var in process.collect_descendants_ns(Q_NS, "variable") {
            let source = var.attr_or_empty("source");
            if source.trim().is_empty() {
                continue; // an in-instance variable — no intake link
            }
            if !intake_channels.contains(source) {
                return Err(err(
                    codes::CONFIG_BPMN_VARIABLE_SOURCE_UNKNOWN,
                    format!(
                        "<q:variable name=\"{}\" source=\"{source}\"> in process '{pid}' feeds \
                         off channel '{source}', but no intake node in the process subscribes to \
                         it (no <q:source channel=\"{source}\">) — the variable could never be \
                         initialized. Bind it to a channel a start event / message catch / \
                         userTask consumes, or drop @source if it is in-instance state.",
                        var.attr_or_empty("name")
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Fail closed on unresolvable throw targets (message-send-required, link
/// throw↔catch pairing, sendTask-send-required).
fn validate_throw_targets(
    process_id: &str,
    nodes: &[Node],
    process_bindings: &HashMap<String, NodeBindings>,
) -> Result<(), SutraError> {
    let mut link_catch_by_name: HashMap<&str, &str> = HashMap::new();
    for n in nodes {
        if let Node::LinkCatchEvent { id, link_name, .. } = n {
            if let Some(prior) = link_catch_by_name.insert(link_name, id) {
                return Err(err(
                    codes::PARSE_LINK_CATCH_DUPLICATE,
                    format!(
                        "Process {process_id} has more than one <intermediateCatchEvent> for \
                         link '{link_name}' ({id} and {prior})."
                    ),
                ));
            }
        }
    }
    for n in nodes {
        if let Node::IntermediateThrowEvent {
            id,
            kind,
            reference,
            ..
        } = n
        {
            match kind {
                ThrowKind::Message => {
                    let has_send = process_bindings
                        .get(id)
                        .map(|b| b.send.is_some())
                        .unwrap_or(false);
                    if !has_send {
                        return Err(err(
                            codes::PARSE_THROW_SEND_REQUIRED,
                            format!(
                                "<intermediateThrowEvent> {id} in process {process_id} is a \
                                 message throw but carries no <q:send> — a message throw must \
                                 declare what it emits."
                            ),
                        ));
                    }
                }
                ThrowKind::Link => {
                    let link_name = reference.as_deref().unwrap_or("");
                    if !link_catch_by_name.contains_key(link_name) {
                        return Err(err(
                            codes::PARSE_LINK_CATCH_NOT_FOUND,
                            format!(
                                "<intermediateThrowEvent> {id} in process {process_id} throws \
                                 link '{link_name}' but no <intermediateCatchEvent> in the \
                                 process catches it — the jump would dead-end."
                            ),
                        ));
                    }
                }
                _ => {}
            }
        }
    }
    for n in nodes {
        if let Node::SendTask { id, .. } = n {
            let has_send = process_bindings
                .get(id)
                .map(|b| b.send.is_some())
                .unwrap_or(false);
            if !has_send {
                return Err(err(
                    codes::PARSE_THROW_SEND_REQUIRED,
                    format!(
                        "<sendTask> {id} in process {process_id} carries no <q:send> — a send \
                         task must declare what it emits (a <q:send channel=…> or destination=…)."
                    ),
                ));
            }
        }
    }
    Ok(())
}

// ---- channel-call / timer load-time validation (Rust-only) -------------------------

/// The suffix appended to a channel-call task id to name its `<q:timeout>`-synthesized
/// timer boundary (`<taskId>#timeout`). `#` cannot appear in an XML NCName, so the
/// synthetic id can never collide with an authored node id.
pub const SYNTHETIC_TIMEOUT_SUFFIX: &str = "#timeout";

/// Synthesize an interrupting timer boundary for every channel-call service task carrying
/// a `<q:timeout duration>` binding (the attribute form).
fn synthesize_timeout_boundaries(
    nodes: &mut Vec<Node>,
    bindings_by_node_id: &HashMap<String, NodeBindings>,
) -> Result<(), SutraError> {
    let mut synthesized: Vec<Node> = Vec::new();
    for n in nodes.iter() {
        let Node::ServiceTask {
            id, implementation, ..
        } = n
        else {
            continue;
        };
        if !implementation.starts_with(CHANNEL_CALL_PREFIX) {
            continue;
        }
        let Some(timeout) = bindings_by_node_id.get(id).and_then(|b| b.timeout.as_ref()) else {
            continue;
        };
        synthesized.push(Node::BoundaryEvent {
            id: format!("{id}{SYNTHETIC_TIMEOUT_SUFFIX}"),
            name: None,
            attached_to_ref: id.clone(),
            kind: BoundaryKind::Timer,
            error_code: None,
            escalation_code: None,
            interrupting: true,
            timer: Some(if timeout.duration_expression {
                crate::timer::TimerDefinition::Expression {
                    form: crate::timer::TimerExpressionForm::Duration,
                    expression: timeout.duration.clone(),
                }
            } else {
                crate::timer::TimerDefinition::Duration(timeout.duration.clone())
            }),
        });
    }
    nodes.extend(synthesized);
    Ok(())
}

/// Fail closed at load time on:
/// - a channel-call task without a timer boundary (BPMN or `<q:timeout>`-synthesized),
/// - a channel-call task wrapped in loop characteristics (cannot park mid-iteration),
/// - a timer boundary attached to a host that can never be parked when it fires,
/// - a `<q:timeout>` on anything but a channel-call service task,
/// - a `<q:retry>` on anything but a service task, or on a channel-call task whose timer
///   boundary carries outgoing flows (the modelled route would shadow the policy — see the
///   placement block below).
fn validate_channel_calls_and_timers(
    process_id: &str,
    nodes: &[Node],
    flows: &[SequenceFlow],
    process_bindings: &HashMap<String, NodeBindings>,
) -> Result<(), SutraError> {
    let is_channel_call = |node_id: &str| -> bool {
        nodes.iter().any(|n| {
            matches!(n, Node::ServiceTask { id, implementation, .. }
                if id == node_id && implementation.starts_with(CHANNEL_CALL_PREFIX))
        })
    };
    for n in nodes {
        match n {
            // Every outgoing flow of an event-based gateway must reach a node that PARKS.
            // BPMN requires catch events or receive tasks there, and the reason bites here
            // rather than being pedantry: a race whose arm does not park resolves instantly,
            // which silently makes every other arm unreachable. Fail closed on the model the
            // author cannot have meant.
            Node::EventBasedGateway { id, .. } => {
                let targets: Vec<&str> = flows
                    .iter()
                    .filter(|f| &f.source_ref == id)
                    .map(|f| f.target_ref.as_str())
                    .collect();
                if targets.len() < 2 {
                    return Err(err(
                        codes::CONFIG_BPMN_UNSUPPORTED_ELEMENT,
                        format!(
                            "<eventBasedGateway> '{id}' in process '{process_id}' has \
                             {} outgoing flow(s). A race needs at least two arms; with one, \
                             park on that catch event directly.",
                            targets.len()
                        ),
                    ));
                }
                for t in targets {
                    let parks = nodes
                        .iter()
                        .find(|n| n.id() == t)
                        .is_some_and(|n| n.is_wait_state());
                    if !parks {
                        return Err(err(
                            codes::CONFIG_BPMN_UNSUPPORTED_ELEMENT,
                            format!(
                                "<eventBasedGateway> '{id}' in process '{process_id}' has an \
                                 outgoing flow to '{t}', which does not park. Every arm of a \
                                 race must be a catch event or a receiveTask: an arm that does \
                                 not wait resolves immediately and makes the other arms \
                                 unreachable."
                            ),
                        ));
                    }
                }
            }
            Node::ServiceTask {
                id, implementation, ..
            } if implementation.starts_with(CHANNEL_CALL_PREFIX) => {
                let has_timer_boundary = nodes.iter().any(|b| {
                    matches!(b, Node::BoundaryEvent { kind: BoundaryKind::Timer, attached_to_ref, .. }
                        if attached_to_ref == id)
                });
                if !has_timer_boundary {
                    return Err(err(
                        codes::DISPATCH_CHANNEL_CALL_TIMEOUT_REQUIRED,
                        format!(
                            "<serviceTask> '{id}' in process '{process_id}' is a channel-call \
                             task (implementation=\"{implementation}\") but declares neither a \
                             timer boundary event nor a <q:timeout duration=…>; every \
                             channel-call task REQUIRES one so a lost response \
                             can never park an instance forever."
                        ),
                    ));
                }
                // No `<q:alias>` requirement here: whether the call needs one depends on its
                // channel (a synchronous call is answered on its own connection, an async one
                // by correlation), which this loader cannot see — the deploy-time lint rules
                // on it with the channels in hand.
            }
            Node::MultiInstance { id, inner, .. } | Node::StandardLoop { id, inner, .. } => {
                if let Node::ServiceTask {
                    id: inner_id,
                    implementation,
                    ..
                } = inner.as_ref()
                {
                    if implementation.starts_with(CHANNEL_CALL_PREFIX) {
                        return Err(err(
                            codes::DISPATCH_TIMER_UNSUPPORTED,
                            format!(
                                "Activity '{id}' in process '{process_id}' wraps a \
                                 channel-call task in loop characteristics; a channel-call \
                                 cannot park a durable wait state mid-iteration."
                            ),
                        ));
                    }
                    // Same reason, different wait: a `<q:retry>` park is a durable TIMER, and
                    // a loop iteration is not a token position the engine can re-enter.
                    if process_bindings
                        .get(inner_id)
                        .map(|b| b.retry.is_some())
                        .unwrap_or(false)
                    {
                        return Err(err(
                            codes::CONFIG_BPMN_RETRY_NOT_APPLICABLE,
                            format!(
                                "Activity '{id}' in process '{process_id}' wraps service task \
                                 '{inner_id}', which declares <q:retry>, in loop \
                                 characteristics; a retry parks a durable timer and the engine \
                                 cannot re-enter a single loop iteration. Move the retry policy \
                                 to an un-looped task."
                            ),
                        ));
                    }
                }
            }
            Node::BoundaryEvent {
                id,
                kind: BoundaryKind::Timer,
                attached_to_ref,
                ..
            } => {
                let host_is_wait_capable = is_channel_call(attached_to_ref)
                    || nodes.iter().any(|h| {
                        matches!(h, Node::UserTask { id, .. } if id == attached_to_ref)
                            || matches!(h, Node::ReceiveTask { id, .. } if id == attached_to_ref)
                    });
                if !host_is_wait_capable {
                    return Err(err(
                        codes::DISPATCH_TIMER_UNSUPPORTED,
                        format!(
                            "<boundaryEvent> '{id}' in process '{process_id}' is a timer \
                             boundary attached to '{attached_to_ref}', which is not a \
                             wait-capable activity; a timer boundary is supported on a \
                             channel-call service task, a receiveTask or a userTask (the \
                             activities that \
                             PARK — a synchronous activity can never be interrupted by a \
                             timer in this engine)."
                        ),
                    ));
                }
            }
            _ => {}
        }
    }
    // `<q:retry>` placement: a `<serviceTask>` — registered-task OR channel-call — can honour
    // it; anything else is a structured load ERROR, never a silent no-op. The
    // registered-task-vs-template/decision distinction is a RUNTIME registry question the loader
    // cannot answer, so for non-channel-call tasks the load gate is the syntactic one — the node
    // kind — and the executor's failure arm applies the policy only to an uncaught
    // registered-task failure.
    //
    // On a CHANNEL-CALL task (F1 — retry reachability) the policy governs the task-level
    // failure set: the route-less timeout firing, and a terminally-poisoned request delivery.
    // One extra shape rule applies there: every timer boundary on the task must be the
    // ROUTE-LESS (`<q:timeout>`) form. A timer boundary WITH outgoing flows is an AUTHORED
    // timeout outcome, and a modelled outcome always wins over a retry policy (exactly as a
    // BPMN error does on a registered task) — so combining the two would leave the retry
    // policy structurally unable to ever fire on a timeout. That near-inert combination is
    // refused fail-closed rather than loaded silently.
    for (node_id, b) in process_bindings {
        if b.retry.is_none() {
            continue;
        }
        // Bindings are document-scanned; only flag nodes that live in THIS container.
        let Some(node) = nodes.iter().find(|n| n.id() == node_id) else {
            continue;
        };
        let reason = match node {
            Node::ServiceTask { implementation, .. }
                if implementation.starts_with(CHANNEL_CALL_PREFIX) =>
            {
                let routed_boundary = nodes.iter().find_map(|bnode| match bnode {
                    Node::BoundaryEvent {
                        id: boundary_id,
                        kind: BoundaryKind::Timer,
                        attached_to_ref,
                        ..
                    } if attached_to_ref == node_id
                        && flows.iter().any(|f| &f.source_ref == boundary_id) =>
                    {
                        Some(boundary_id.clone())
                    }
                    _ => None,
                });
                routed_boundary.map(|boundary_id| {
                    format!(
                        "a channel-call task whose timer boundary '{boundary_id}' has outgoing \
                         flows (a MODELLED timeout route); a modelled outcome always wins over \
                         a retry policy, so <q:retry> could never fire on a timeout here. \
                         Declare the route-less <q:timeout duration=…> form instead, or drop \
                         the retry policy and keep the modelled route"
                    )
                })
            }
            Node::ServiceTask { .. } => None,
            _ => Some(
                "not a <serviceTask>; only a service task has an invocation to repeat — a \
                 registered task function to re-run, or a channel-call request to re-emit"
                    .to_string(),
            ),
        };
        if let Some(reason) = reason {
            return Err(err(
                codes::CONFIG_BPMN_RETRY_NOT_APPLICABLE,
                format!(
                    "<q:retry> on node '{node_id}' in process '{process_id}' is not applicable: \
                     the node is {reason}."
                ),
            ));
        }
    }
    for (node_id, b) in process_bindings {
        if b.timeout.is_some() && !is_channel_call(node_id) {
            // Only flag nodes that exist in THIS container (bindings are doc-scanned).
            if nodes.iter().any(|n| n.id() == node_id) {
                return Err(err(
                    codes::DISPATCH_TIMER_UNSUPPORTED,
                    format!(
                        "<q:timeout> on node '{node_id}' in process '{process_id}' is only \
                         valid on a channel-call service task \
                         (implementation=\"channel:<name>\"); use a BPMN timer boundary / \
                         timer catch event elsewhere."
                    ),
                ));
            }
        }
    }
    Ok(())
}

// ---- attribute / enum helpers ---------------------------------------------------

fn extract_error_code(
    event: &XmlElement,
    error_code_by_id: &HashMap<String, String>,
) -> Option<String> {
    for d in event.children_ns(BPMN_NS, "errorEventDefinition") {
        let raw = d.attr_or_empty("errorRef");
        if raw.trim().is_empty() {
            continue;
        }
        let (_, local) = d.resolve_qname(raw);
        if let Some(code) = error_code_by_id.get(&local) {
            if !code.trim().is_empty() {
                return Some(code.clone());
            }
        }
        if !local.trim().is_empty() {
            return Some(local);
        }
    }
    None
}

/// Resolve a `signalRef` / `escalationRef` / `errorRef` QName to the indexed code/name,
/// falling back to the raw local part (None when the ref is absent/blank).
fn resolve_ref(el: &XmlElement, raw: &str, by_id: &HashMap<String, String>) -> Option<String> {
    if raw.trim().is_empty() {
        return None;
    }
    let (_, local) = el.resolve_qname(raw);
    if local.trim().is_empty() {
        return None;
    }
    match by_id.get(&local) {
        Some(resolved) if !resolved.trim().is_empty() => Some(resolved.clone()),
        _ => Some(local),
    }
}

fn has_event_definition(event: &XmlElement, local: &str) -> bool {
    event.children_ns(BPMN_NS, local).next().is_some()
}

fn parse_ack_mode(s: &str) -> Result<AckMode, SutraError> {
    match s {
        "" | "on-persist" => Ok(AckMode::OnPersist),
        "on-complete" => Ok(AckMode::OnComplete),
        _ => Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!("Unknown q:source ack mode: {s}"),
        )),
    }
}

fn parse_data_class(s: &str) -> Result<DataClass, SutraError> {
    match s {
        "" | "none" => Ok(DataClass::None),
        "pii" => Ok(DataClass::Pii),
        "pci" => Ok(DataClass::Pci),
        "phi" => Ok(DataClass::Phi),
        "financial" => Ok(DataClass::Financial),
        _ => Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!("Unknown q:source dataClass: {s}"),
        )),
    }
}

fn parse_on_no_match(s: &str) -> Result<OnNoMatch, SutraError> {
    match s {
        "" | "error" => Ok(OnNoMatch::Error),
        "skip" => Ok(OnNoMatch::Skip),
        _ => Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!("Unknown q:dispatch onNoMatch: {s}"),
        )),
    }
}

fn parse_alias_conflict(s: &str) -> Result<Option<AliasConflict>, SutraError> {
    match s {
        "" => Ok(None),
        "reject" => Ok(Some(AliasConflict::Reject)),
        "correlate" => Ok(Some(AliasConflict::Correlate)),
        _ => Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!("Unknown q:alias onConflict: {s}"),
        )),
    }
}

/// An absent or empty `capture` is `metadata`, the documented default (`xsd/q.xsd#AuditType`):
/// payload capture is always an explicit opt-in.
fn parse_audit_capture(s: &str) -> Result<AuditCapture, SutraError> {
    match s.trim() {
        "" | "metadata" => Ok(AuditCapture::Metadata),
        "payload" => Ok(AuditCapture::Payload),
        "none" => Ok(AuditCapture::None),
        "media" => Ok(AuditCapture::Media),
        _ => Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!("Unknown q:audit capture: {s}"),
        )),
    }
}

fn parse_auth_scheme(s: &str) -> Result<Option<OutboundAuthScheme>, SutraError> {
    match s {
        "" => Ok(None),
        "mtls" => Ok(Some(OutboundAuthScheme::Mtls)),
        "bearer" => Ok(Some(OutboundAuthScheme::Bearer)),
        "apikey" => Ok(Some(OutboundAuthScheme::Apikey)),
        _ => Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!("Unknown q:reply auth scheme: {s}"),
        )),
    }
}

fn parse_reply_mode(s: &str, element: &str, host_id: &str) -> Result<ReplyMode, SutraError> {
    match s {
        "" | "native" => Ok(ReplyMode::Native),
        "cloudevent-binary" => Ok(ReplyMode::CloudeventBinary),
        "cloudevent-structured" => Ok(ReplyMode::CloudeventStructured),
        "match-inbound" => Ok(ReplyMode::MatchInbound),
        _ => Err(err(
            codes::PARSE_Q_REPLY_INVALID_MODE,
            format!(
                "<{element} mode={s}> on node {host_id} is not one of native / \
                 cloudevent-binary / cloudevent-structured / match-inbound"
            ),
        )),
    }
}

fn scalar_type(t: &str) -> FieldType {
    match t.trim().to_lowercase().as_str() {
        "string" => FieldType::String,
        "number" => FieldType::Number,
        "boolean" => FieldType::Boolean,
        _ => FieldType::Any,
    }
}

/// A non-trimmed attribute value as Option, empty when absent/blank.
fn opt_attr(el: &XmlElement, name: &str) -> Option<String> {
    let v = el.attr_or_empty(name);
    if v.trim().is_empty() {
        None
    } else {
        Some(v.to_string())
    }
}

/// A trimmed attribute value as Option, empty when absent/blank.
fn attr_trimmed(el: &XmlElement, name: &str) -> Option<String> {
    let v = el.attr_or_empty(name).trim();
    if v.is_empty() {
        None
    } else {
        Some(v.to_string())
    }
}

fn trim_to_none(s: &str) -> Option<String> {
    let t = s.trim();
    if t.is_empty() {
        None
    } else {
        Some(t.to_string())
    }
}

fn non_blank(s: &str) -> Option<String> {
    if s.trim().is_empty() {
        None
    } else {
        Some(s.to_string())
    }
}

fn required(value: &str, element: &str, attr: &str) -> Result<String, SutraError> {
    if value.trim().is_empty() {
        return Err(err(
            codes::PARSE_QXSD_INVALID_SOURCE,
            format!("<{element}> missing required @{attr}"),
        ));
    }
    Ok(value.to_string())
}

fn err(code: &str, message: impl Into<String>) -> SutraError {
    SutraError::new(code, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MODEL: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
  <bpmn:process id="p">
    <bpmn:startEvent id="S"/>
    <bpmn:manualTask id="A"/>
    <bpmn:boundaryEvent id="BA" attachedToRef="A"><bpmn:compensateEventDefinition/></bpmn:boundaryEvent>
    <bpmn:manualTask id="UndoA" isForCompensation="true"/>
    <bpmn:manualTask id="AlsoA" isForCompensation="true"/>
    <bpmn:association id="a1" sourceRef="BA" targetRef="UndoA"/>
    <bpmn:association id="a2" sourceRef="AlsoA" targetRef="BA"/>
    <bpmn:manualTask id="B"/>
    <bpmn:boundaryEvent id="BB" attachedToRef="B"><bpmn:compensateEventDefinition/></bpmn:boundaryEvent>
    <bpmn:manualTask id="UndoB"/>
    <bpmn:sequenceFlow id="drawn" sourceRef="BB" targetRef="UndoB"/>
    <bpmn:association id="a3" sourceRef="BB" targetRef="UndoA"/>
    <bpmn:manualTask id="C"/>
    <bpmn:boundaryEvent id="BC" attachedToRef="C"><bpmn:compensateEventDefinition/></bpmn:boundaryEvent>
    <bpmn:textAnnotation id="Note"><bpmn:text>undo</bpmn:text></bpmn:textAnnotation>
    <bpmn:association id="a4" sourceRef="BC" targetRef="Note"/>
    <bpmn:association id="a5" sourceRef="BC" targetRef="Inner"/>
    <bpmn:subProcess id="Sub">
      <bpmn:startEvent id="InS"/>
      <bpmn:manualTask id="Inner"/>
      <bpmn:sequenceFlow id="i1" sourceRef="InS" targetRef="Inner"/>
    </bpmn:subProcess>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="A"/>
    <bpmn:sequenceFlow id="f2" sourceRef="A" targetRef="B"/>
    <bpmn:sequenceFlow id="f3" sourceRef="B" targetRef="C"/>
    <bpmn:sequenceFlow id="f4" sourceRef="C" targetRef="Sub"/>
    <bpmn:sequenceFlow id="f5" sourceRef="Sub" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

    #[test]
    fn a_compensation_flow_is_added_only_where_one_is_missing() {
        let module = BpmnModelLoader::new()
            .load(MODEL.as_bytes())
            .expect("loads");
        let process = module.process("p").expect("process");
        let behind = |boundary: &str| -> Vec<(String, String)> {
            process
                .outgoing(boundary)
                .iter()
                .map(|f| (f.id.clone(), f.target_ref.clone()))
                .collect()
        };
        let pair = |id: &str, target: &str| (id.to_string(), target.to_string());
        assert_eq!(
            behind("BA"),
            [
                pair("BA#compensation", "UndoA"),
                pair("BA#compensation-2", "AlsoA")
            ]
        );
        assert_eq!(behind("BB"), [pair("drawn", "UndoB")]);
        assert!(behind("BC").is_empty());
        assert_eq!(process.compensation_activities, ["UndoA", "AlsoA"]);
    }
}
