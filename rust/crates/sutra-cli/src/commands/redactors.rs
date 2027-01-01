//! `redactors` — list the content redactors and the classes of content each declares, and, with
//! a package, what that package masks.
//!
//! Like `codecs`, the list of redactors is a property of the running binary: a redactor
//! registers itself at link time, so this asks the registry the engine resolves through. A
//! package brings its own redactors as templates under `redactors/`; with `--package` those are
//! listed too, followed by what each process of the package masks: every `<q:redactors>` chain
//! and every variable declared sensitive.
//!
//! A class is what a redactor says it can report. A redactor that declares none still masks what
//! it locates; only the description of it is missing.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use sutra_bpmn::model::{Node, ProcessDefinition};
use sutra_bpmn::BpmnModelLoader;
use sutra_channels::RedactorRegistry;
use sutra_executor::{archive_key, logical_urn, DeploymentId, BUILTIN_SCOPE};
use sutra_redactor_spi::RedactionClass;
use sutra_redactor_template::HbsContentRedactor;

use crate::commands::lint_audit::read_package;
use crate::exit;
use crate::output::{report_format, Io, ReportFormat};
use crate::GlobalArgs;

#[derive(Debug, Default, clap::Args)]
pub struct RedactorsArgs {
    /// List only the redactors whose reference name contains this string.
    #[arg(long, value_name = "TEXT")]
    pub filter: Option<String>,

    /// Also list the redactor templates of this deployment package, and what each of its
    /// processes masks.
    #[arg(long, value_name = "DIR")]
    pub package: Option<PathBuf>,
}

/// One class a redactor declares, ready to print.
struct ShownClass {
    code: String,
    description: String,
    paths: Vec<String>,
}

/// One `<q:redactor ref="…">` chain and the variable it masks.
struct MaskingSite {
    node: String,
    /// `q:source` or `q:decode`.
    element: &'static str,
    variable: String,
    references: Vec<String>,
}

/// What one process of a package masks.
struct ProcessMasking {
    process: String,
    file: String,
    sites: Vec<MaskingSite>,
    sensitive: BTreeSet<String>,
}

pub fn execute(args: RedactorsArgs, global: &GlobalArgs, io: &mut Io<'_>) -> i32 {
    let format = match report_format(global.format.as_deref()) {
        Ok(f) => f,
        Err(msg) => {
            let _ = writeln!(io.err, "redactors: {msg}");
            return exit::USAGE;
        }
    };
    let mut registry = RedactorRegistry::with_builtins();
    let processes = match &args.package {
        Some(dir) => match read_masking(dir, &mut registry) {
            Ok(processes) => Some(processes),
            Err(msg) => {
                let _ = writeln!(io.err, "redactors: {msg}");
                return exit::USAGE;
            }
        },
        None => None,
    };
    let listed: Vec<_> = registry
        .describe()
        .into_iter()
        .filter(|d| {
            args.filter
                .as_ref()
                .is_none_or(|f| d.reference.contains(f.as_str()))
        })
        .map(|d| {
            let origin = if d.scope == BUILTIN_SCOPE {
                "linked"
            } else {
                "package"
            };
            let classes: Vec<ShownClass> = d.classes.into_iter().map(shown).collect();
            (d.reference, origin, classes)
        })
        .collect();
    // What a `<q:redactor ref>` of the package resolves to, as the engine resolves it.
    let resolve = |reference: &str| -> Option<Vec<ShownClass>> {
        registry
            .resolve(reference, &DeploymentId::unresolved())
            .map(|r| r.classes().into_iter().map(shown).collect())
    };

    match format {
        ReportFormat::Text => {
            let _ = writeln!(
                io.out,
                "{} {} — {} redactor(s)\n",
                crate::program_name(),
                crate::product_version(),
                listed.len()
            );
            for (reference, origin, classes) in &listed {
                let _ = writeln!(io.out, "  {reference}  ({origin})");
                write_classes(io, "    ", classes);
            }
            for process in processes.iter().flatten() {
                let _ = writeln!(io.out, "\n{}  process {}", process.file, process.process);
                if process.sites.is_empty() {
                    let _ = writeln!(io.out, "  no <q:redactors>");
                }
                for site in &process.sites {
                    let _ = writeln!(
                        io.out,
                        "  {} <{}> masks '{}'",
                        site.node, site.element, site.variable
                    );
                    for reference in &site.references {
                        match resolve(reference) {
                            Some(classes) => {
                                let _ = writeln!(io.out, "    {reference}");
                                write_classes(io, "      ", &classes);
                            }
                            None => {
                                let _ = writeln!(
                                    io.out,
                                    "    {reference}  (not in this binary or package)"
                                );
                            }
                        }
                    }
                }
                let sensitive: Vec<&str> = process.sensitive.iter().map(String::as_str).collect();
                let _ = writeln!(
                    io.out,
                    "  sensitive variables: {}",
                    if sensitive.is_empty() {
                        "none".to_string()
                    } else {
                        sensitive.join(", ")
                    }
                );
            }
        }
        ReportFormat::Json => {
            let classes_json = |classes: &[ShownClass]| {
                classes
                    .iter()
                    .map(|c| {
                        serde_json::json!({
                            "code": c.code,
                            "description": c.description,
                            "paths": c.paths,
                        })
                    })
                    .collect::<Vec<_>>()
            };
            let mut payload = serde_json::json!({
                "binary": crate::program_name(),
                "version": crate::product_version(),
                "redactors": listed.iter().map(|(reference, origin, classes)| serde_json::json!({
                    "reference": reference,
                    "origin": origin,
                    "classes": classes_json(classes),
                })).collect::<Vec<_>>(),
            });
            if let Some(processes) = &processes {
                payload["processes"] = processes
                    .iter()
                    .map(|p| {
                        serde_json::json!({
                            "process": p.process,
                            "file": p.file,
                            "masks": p.sites.iter().map(|site| serde_json::json!({
                                "node": site.node,
                                "element": site.element,
                                "variable": site.variable,
                                "redactors": site.references.iter().map(|reference| {
                                    let classes = resolve(reference);
                                    serde_json::json!({
                                        "reference": reference,
                                        "found": classes.is_some(),
                                        "classes": classes_json(&classes.unwrap_or_default()),
                                    })
                                }).collect::<Vec<_>>(),
                            })).collect::<Vec<_>>(),
                            "sensitiveVariables": p.sensitive,
                        })
                    })
                    .collect::<Vec<_>>()
                    .into();
            }
            let _ = writeln!(io.out, "{payload}");
        }
    }
    exit::OK
}

fn shown(class: RedactionClass) -> ShownClass {
    ShownClass {
        code: class.code.into_owned(),
        description: class.description.into_owned(),
        paths: class.paths,
    }
}

fn write_classes(io: &mut Io<'_>, indent: &str, classes: &[ShownClass]) {
    if classes.is_empty() {
        let _ = writeln!(io.out, "{indent}declares no class");
    }
    for class in classes {
        let _ = writeln!(io.out, "{indent}{}  {}", class.code, class.description);
        let paths = if class.paths.is_empty() {
            "found by content".to_string()
        } else {
            class.paths.join(", ")
        };
        let _ = writeln!(io.out, "{indent}  paths: {paths}");
    }
}

/// Register the package's redactor templates in `registry`, under the keys a deployment gives
/// them, and read what each of its processes masks.
fn read_masking(
    dir: &Path,
    registry: &mut RedactorRegistry,
) -> Result<Vec<ProcessMasking>, String> {
    if !dir.is_dir() {
        return Err(format!("{}: not a directory", dir.display()));
    }
    register_templates(&dir.join("redactors"), "", registry)?;
    let mut processes = Vec::new();
    for (file, text) in read_package(dir)?.bpmn {
        let module = BpmnModelLoader::new()
            .load(text.as_bytes())
            .map_err(|e| format!("{file}: {e}"))?;
        for process in module.processes() {
            let mut masking = ProcessMasking {
                process: process.id.clone(),
                file: file.clone(),
                sites: Vec::new(),
                sensitive: BTreeSet::new(),
            };
            collect_definition(process, &mut masking);
            processes.push(masking);
        }
    }
    Ok(processes)
}

/// The `.hbs` files under `folder`; `prefix` is the folder's part of the local id.
fn register_templates(
    folder: &Path,
    prefix: &str,
    registry: &mut RedactorRegistry,
) -> Result<(), String> {
    let Ok(entries) = std::fs::read_dir(folder) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if path.is_dir() {
            register_templates(&path, &format!("{prefix}{name}:"), registry)?;
        } else if let Some(stem) = name.strip_suffix(".hbs") {
            let text =
                std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            let redactor =
                HbsContentRedactor::new(&text).map_err(|e| format!("{}: {e}", path.display()))?;
            let logical = logical_urn("redactor", &format!("{prefix}{stem}"));
            registry.register_under(
                &archive_key(&logical, &DeploymentId::unresolved()),
                redactor,
            );
        }
    }
    Ok(())
}

fn collect_definition(definition: &ProcessDefinition, masking: &mut ProcessMasking) {
    masking.sensitive.extend(
        definition
            .declared_variables
            .iter()
            .filter(|v| v.sensitive)
            .map(|v| v.name.clone()),
    );
    for node in definition.nodes() {
        collect_node(definition, node, masking);
    }
}

fn collect_node(owner: &ProcessDefinition, node: &Node, masking: &mut ProcessMasking) {
    for source in &owner.bindings_for(node.id()).sources {
        if !source.redactors.is_empty() {
            masking.sites.push(MaskingSite {
                node: node.id().to_string(),
                element: "q:source",
                variable: source.name.clone(),
                references: source.redactors.clone(),
            });
        }
    }
    match node {
        Node::DataTask { data_mapping, .. } => {
            for decode in &data_mapping.message_decodes {
                if !decode.redactors.is_empty() {
                    masking.sites.push(MaskingSite {
                        node: node.id().to_string(),
                        element: "q:decode",
                        variable: decode.name.clone(),
                        references: decode.redactors.clone(),
                    });
                }
            }
        }
        Node::SubProcess { inner, .. }
        | Node::TransactionSubProcess { inner, .. }
        | Node::EventSubProcess { inner, .. } => collect_definition(inner, masking),
        Node::AdHocSubProcess { inner, .. } => collect_definition(inner, masking),
        Node::MultiInstance { inner, .. } | Node::StandardLoop { inner, .. } => {
            collect_node(owner, inner, masking)
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::run_captured;

    const PROCESS: &str = r#"<?xml version="1.0"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0">
  <bpmn:process id="echo">
    <bpmn:extensionElements>
      <q:variables><q:variable name="holder" type="string" sensitive="true"/></q:variables>
    </bpmn:extensionElements>
    <bpmn:startEvent id="S">
      <bpmn:extensionElements>
        <q:source channel="orders-in" name="payload">
          <q:redactors><q:redactor ref="ids"/><q:redactor ref="absent"/></q:redactors>
        </q:source>
      </bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:endEvent id="E"/>
    <bpmn:sequenceFlow id="f1" sourceRef="S" targetRef="E"/>
  </bpmn:process>
</bpmn:definitions>"#;

    fn package() -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("sutra-redactors-cli-{}", uuid::Uuid::new_v4()));
        for folder in ["bpmn", "redactors"] {
            std::fs::create_dir_all(dir.join(folder)).expect("folder");
        }
        std::fs::write(dir.join("bpmn/echo.bpmn"), PROCESS).expect("process");
        std::fs::write(dir.join("redactors/ids.hbs"), "/party/id\n").expect("template");
        dir
    }

    fn run(args: RedactorsArgs, format: Option<&str>) -> (i32, String) {
        let global = GlobalArgs {
            format: format.map(str::to_owned),
            verbose: 0,
        };
        let (code, out, _) = run_captured("", |io| execute(args, &global, io));
        (code, out)
    }

    #[test]
    fn redactors_lists_classes_and_a_packages_bindings() {
        let dir = package();
        let args = || RedactorsArgs {
            filter: None,
            package: Some(dir.clone()),
        };

        let (code, out) = run(args(), None);
        assert_eq!(code, exit::OK, "{out}");
        for expected in [
            "ids  (package)",
            "SUTRA.REDACT.TEMPLATE",
            "paths: /party/id",
            "bpmn/echo.bpmn  process echo",
            "S <q:source> masks 'payload'",
            "absent  (not in this binary or package)",
            "sensitive variables: holder",
        ] {
            assert!(out.contains(expected), "{expected}: {out}");
        }

        let (code, out) = run(args(), Some("json"));
        assert_eq!(code, exit::OK, "{out}");
        let v: serde_json::Value = serde_json::from_str(&out).expect("valid json");
        assert_eq!(v["redactors"][0]["reference"], "ids");
        assert_eq!(v["redactors"][0]["classes"][0]["paths"][0], "/party/id");
        let masks = &v["processes"][0]["masks"][0];
        assert_eq!(masks["variable"], "payload");
        assert_eq!(masks["redactors"][0]["found"], true);
        assert_eq!(masks["redactors"][1]["found"], false);
        assert_eq!(v["processes"][0]["sensitiveVariables"][0], "holder");

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_package_directory_that_is_not_there_is_a_usage_error() {
        let args = RedactorsArgs {
            filter: None,
            package: Some(PathBuf::from("no-such-package")),
        };
        assert_eq!(run(args, None).0, exit::USAGE);
    }
}
