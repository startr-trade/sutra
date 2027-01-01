//! The text edit `sutra coverage init` makes to a BPMN file: its `<q:coverage>` declarations,
//! and nothing else. The file is the author's, so it is not re-serialised. The parts to edit are
//! found as byte ranges by an XML reader, never by lines, and every byte outside them stays.

use std::ops::Range;

use quick_xml::events::Event;
use quick_xml::name::ResolveResult;
use quick_xml::reader::NsReader;

use crate::routes::Route;

const BPMN_NS: &str = "http://www.omg.org/spec/BPMN/20100524/MODEL";
const Q_NS: &str = "urn:sutra:q:1.0";
const BOM: &str = "\u{feff}";

/// Where the parts of one process stand in the text.
pub(crate) struct ProcessSpans {
    /// The prefix of the process element, `"bpmn:"` or `""`.
    pub prefix: String,
    /// Between the process tags.
    pub content: Range<usize>,
    /// After the last `<documentation>` child.
    pub documentation_end: Option<usize>,
    /// The process's own `<extensionElements>`.
    pub extension: Option<ExtensionSpan>,
    /// Each `<coverage>` element of the `q:` namespace that is a child of the process or of its
    /// `<extensionElements>`, in document order.
    pub coverage: Vec<Range<usize>>,
}

/// The `<extensionElements>` of a process.
pub(crate) enum ExtensionSpan {
    /// A self-closing element, whole.
    Empty(Range<usize>),
    /// An element with a closing tag, which starts at `close_start`.
    Filled { close_start: usize },
}

/// One tag of the document, with where it stands.
struct Tag {
    namespace: Option<String>,
    local: String,
    /// The process id, for an element that carries an `id`.
    id: Option<String>,
    declares_q: bool,
    span: Range<usize>,
    empty: bool,
}

impl Tag {
    fn is(&self, namespace: &str, local: &str) -> bool {
        self.namespace.as_deref() == Some(namespace) && self.local == local
    }
}

enum Step {
    Open(Tag),
    /// The closing tag of the innermost open element.
    Close(Range<usize>),
}

/// The tags of `xml` in document order, as byte ranges of `xml`.
fn tags(xml: &str) -> Result<Vec<Step>, String> {
    let body = xml.strip_prefix(BOM).unwrap_or(xml);
    let skipped = xml.len() - body.len();
    let mut reader = NsReader::from_reader(body.as_bytes());
    reader.config_mut().expand_empty_elements = false;
    let mut out = Vec::new();
    loop {
        let start = skipped + reader.buffer_position() as usize;
        let event = reader
            .read_event()
            .map_err(|e| format!("BPMN does not parse: {e}"))?;
        let span = start..skipped + reader.buffer_position() as usize;
        match event {
            Event::Start(ref e) | Event::Empty(ref e) => {
                let namespace = match reader.resolver().resolve_element(e.name()).0 {
                    ResolveResult::Bound(ns) => {
                        Some(String::from_utf8_lossy(ns.as_ref()).into_owned())
                    }
                    _ => None,
                };
                let attribute = |name: &str| {
                    e.try_get_attribute(name)
                        .ok()
                        .flatten()
                        .map(|a| String::from_utf8_lossy(&a.value).into_owned())
                };
                out.push(Step::Open(Tag {
                    namespace,
                    local: String::from_utf8_lossy(e.local_name().as_ref()).into_owned(),
                    id: attribute("id"),
                    declares_q: attribute("xmlns:q").is_some(),
                    span,
                    empty: matches!(event, Event::Empty(_)),
                }));
            }
            Event::End(_) => out.push(Step::Close(span)),
            Event::Eof => return Ok(out),
            _ => {}
        }
    }
}

/// The parts of the process `process_id`. Only direct children of the process count. The
/// namespace decides, not the prefix.
pub(crate) fn locate(xml: &str, process_id: &str) -> Result<ProcessSpans, String> {
    let mut found: Option<ProcessSpans> = None;
    // The open elements, each with its start offset.
    let mut open: Vec<(Tag, usize)> = Vec::new();
    // The depth of the process element, once it is open.
    let mut process: Option<usize> = None;
    // The depth of its own extensionElements, while that is open.
    let mut extension: Option<usize> = None;
    for step in tags(xml)? {
        match step {
            Step::Open(tag) => {
                let depth = open.len();
                let start = tag.span.start;
                match (process, found.as_mut()) {
                    (None, _) => {
                        if tag.is(BPMN_NS, "process") && tag.id.as_deref() == Some(process_id) {
                            if tag.empty {
                                return Err(format!("process '{process_id}' is empty"));
                            }
                            let name = element_name(&xml[tag.span.clone()]);
                            let prefix = name
                                .split_once(':')
                                .map(|(p, _)| format!("{p}:"))
                                .unwrap_or_default();
                            found = Some(ProcessSpans {
                                prefix,
                                content: tag.span.end..tag.span.end,
                                documentation_end: None,
                                extension: None,
                                coverage: Vec::new(),
                            });
                            process = Some(depth);
                        }
                    }
                    (Some(at), Some(spans)) => {
                        let child = depth == at + 1;
                        if child
                            && tag.is(BPMN_NS, "extensionElements")
                            && spans.extension.is_none()
                        {
                            if tag.empty {
                                spans.extension = Some(ExtensionSpan::Empty(tag.span.clone()));
                            } else {
                                extension = Some(depth);
                            }
                        }
                        if tag.empty {
                            if child && tag.is(BPMN_NS, "documentation") {
                                spans.documentation_end = Some(tag.span.end);
                            }
                            let declared = child || extension == Some(depth - 1);
                            if declared && tag.is(Q_NS, "coverage") {
                                spans.coverage.push(tag.span.clone());
                            }
                        }
                    }
                    (Some(_), None) => {}
                }
                if !tag.empty {
                    open.push((tag, start));
                }
            }
            Step::Close(span) => {
                let Some((tag, start)) = open.pop() else {
                    continue;
                };
                let depth = open.len();
                let (Some(at), Some(spans)) = (process, found.as_mut()) else {
                    continue;
                };
                if depth == at {
                    spans.content.end = span.start;
                    break;
                }
                let child = depth == at + 1;
                if child && tag.is(BPMN_NS, "documentation") {
                    spans.documentation_end = Some(span.end);
                }
                if extension == Some(depth) {
                    spans.extension = Some(ExtensionSpan::Filled {
                        close_start: span.start,
                    });
                    extension = None;
                }
                let declared = child || extension == Some(depth - 1);
                if declared && tag.is(Q_NS, "coverage") {
                    spans.coverage.push(start..span.end);
                }
            }
        }
    }
    found.ok_or_else(|| format!("process '{process_id}' not found in the file"))
}

/// The text with `paths` declared; `replace` first removes the declarations that are there.
pub(crate) fn seed_coverage(
    xml: &str,
    process_id: &str,
    paths: &[(String, Route)],
    replace: bool,
) -> Result<String, String> {
    let mut xml = ensure_q_namespace(xml)?;
    if replace {
        // From the last to the first, so that the ranges still to come stay valid.
        for range in locate(&xml, process_id)?.coverage.into_iter().rev() {
            remove(&mut xml, range);
        }
    }
    let spans = locate(&xml, process_id)?;
    // A `<` cannot stand inside an attribute value, so the last one opens the process tag.
    let process_start = xml[..spans.content.start]
        .rfind('<')
        .ok_or("malformed process open tag")?;
    let process_indent = indent_of(&xml, process_start);
    let ext_indent = format!("{process_indent}  ");
    let name = format!("{}extensionElements", spans.prefix);

    match spans.extension {
        Some(ExtensionSpan::Filled { close_start }) => {
            let line_start = line_start(&xml, close_start);
            let before = &xml[line_start..close_start];
            if before.trim().is_empty() {
                let lines = coverage_lines(paths, &format!("{before}  "));
                xml.insert_str(line_start, &format!("{lines}\n"));
            } else {
                let lines = coverage_lines(paths, &format!("{ext_indent}  "));
                xml.insert_str(close_start, &format!("\n{lines}\n{ext_indent}"));
            }
        }
        Some(ExtensionSpan::Empty(range)) => {
            let element = &xml[range.clone()];
            let open = element
                .strip_suffix("/>")
                .ok_or("malformed extensionElements tag")?
                .trim_end();
            let name = element_name(element);
            let own = &xml[line_start(&xml, range.start)..range.start];
            let indent = if own.trim().is_empty() {
                own.to_string()
            } else {
                ext_indent
            };
            let lines = coverage_lines(paths, &format!("{indent}  "));
            let filled = format!("{open}>\n{lines}\n{indent}</{name}>");
            xml.replace_range(range, &filled);
        }
        None => {
            let at = spans.documentation_end.unwrap_or(spans.content.start);
            let lines = coverage_lines(paths, &format!("{ext_indent}  "));
            xml.insert_str(
                at,
                &format!("\n{ext_indent}<{name}>\n{lines}\n{ext_indent}</{name}>"),
            );
        }
    }
    Ok(xml)
}

/// Remove `range`, and its line when nothing else is left on it.
fn remove(xml: &mut String, range: Range<usize>) {
    let start = line_start(xml, range.start);
    let (end, after) = match xml[range.end..].find('\n') {
        Some(i) => (range.end + i, range.end + i + 1),
        None => (xml.len(), xml.len()),
    };
    if xml[start..range.start].trim().is_empty() && xml[range.end..end].trim().is_empty() {
        xml.replace_range(start..after, "");
    } else {
        xml.replace_range(range, "");
    }
}

fn line_start(xml: &str, at: usize) -> usize {
    xml[..at].rfind('\n').map(|i| i + 1).unwrap_or(0)
}

/// The leading blanks of the line `at` stands on.
fn indent_of(xml: &str, at: usize) -> String {
    xml[line_start(xml, at)..at]
        .chars()
        .take_while(|c| *c == ' ' || *c == '\t')
        .collect()
}

/// The qualified name of the element whose tag `tag` is.
fn element_name(tag: &str) -> &str {
    tag.trim_start_matches('<')
        .split(|c: char| c.is_whitespace() || c == '/' || c == '>')
        .next()
        .unwrap_or_default()
}

fn coverage_lines(paths: &[(String, Route)], indent: &str) -> String {
    paths
        .iter()
        .map(|(id, flows)| {
            format!(
                r#"{indent}<q:coverage path="{id}" flows="{}"/>"#,
                flows.join(" ")
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Add `xmlns:q` to the document element when missing (the declarations need it).
fn ensure_q_namespace(xml: &str) -> Result<String, String> {
    let root = tags(xml)?.into_iter().find_map(|step| match step {
        Step::Open(tag) => Some(tag),
        Step::Close(_) => None,
    });
    let root = root
        .filter(|tag| tag.local == "definitions")
        .ok_or("no <definitions> document element")?;
    let mut out = xml.to_string();
    if !root.declares_q {
        let close = if root.empty { 2 } else { 1 };
        out.insert_str(root.span.end - close, &format!(r#" xmlns:q="{Q_NS}""#));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locate_reads_the_namespace_not_the_prefix() {
        let xml = r#"<?xml version="1.0"?>
<m:definitions xmlns:m="http://www.omg.org/spec/BPMN/20100524/MODEL"
               xmlns:s="urn:sutra:q:1.0" xmlns:q="urn:other">
  <!-- <m:process id="p"></m:process> -->
  <m:process id="p" name="a > b">
    <m:documentation><![CDATA[</m:documentation></m:process>]]></m:documentation>
    <!-- <m:extensionElements/> -->
    <m:extensionElements>
      <s:coverage path="one" flows="f"/>
      <q:coverage path="foreign" flows="f"/>
    </m:extensionElements>
    <m:subProcess id="Sub">
      <m:extensionElements><s:coverage path="inner" flows="g"/></m:extensionElements>
    </m:subProcess>
  </m:process>
</m:definitions>"#;
        let spans = locate(xml, "p").expect("located");

        assert_eq!(spans.prefix, "m:");
        assert!(xml[spans.content.end..].starts_with("</m:process>\n</m:definitions>"));
        let documentation_end = spans.documentation_end.expect("documentation");
        assert!(xml[..documentation_end].ends_with("]]></m:documentation>"));
        let Some(ExtensionSpan::Filled { close_start }) = spans.extension else {
            panic!("expected a filled extensionElements");
        };
        assert!(xml[close_start..].starts_with("</m:extensionElements>\n    <m:subProcess"));
        let declared: Vec<&str> = spans.coverage.iter().map(|r| &xml[r.clone()]).collect();
        assert_eq!(declared, [r#"<s:coverage path="one" flows="f"/>"#]);
    }
}
