//! The container tests give an engine its settings in its configuration. A variable of the
//! process is read by every engine of the test binary, so a test that sets one of the engine's
//! changes what its neighbours do.

use std::path::Path;

/// Where `text` sets or removes a variable whose name begins with the engine's prefix: line and
/// name.
fn engine_settings(text: &str) -> Vec<(usize, String)> {
    let prefix = ["SUTRA", "_"].concat();
    // The transport reads these two itself, and every broker of its kind in the binary has the
    // one user they name.
    let allowed = ["USERNAME", "PASSWORD"].map(|field| format!("{prefix}SINK_AMQP_{field}"));
    let mut found = Vec::new();
    for call in [["set", "_var("].concat(), ["remove", "_var("].concat()] {
        for (at, _) in text.match_indices(&call) {
            let argument = text[at + call.len()..].trim_start();
            let Some(name) = argument.strip_prefix('"').and_then(|a| a.split('"').next()) else {
                continue;
            };
            if name.starts_with(&prefix) && !allowed.iter().any(|a| a == name) {
                let line = text[..at].matches('\n').count() + 1;
                found.push((line, name.to_string()));
            }
        }
    }
    found
}

#[test]
fn no_test_sets_an_engine_setting_of_the_process() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/all");
    let mut found = Vec::new();
    for entry in std::fs::read_dir(&dir).expect("the tests") {
        let path = entry.expect("entry").path();
        if path.extension().is_some_and(|e| e == "rs") {
            let text = std::fs::read_to_string(&path).expect("a test module");
            let file = path.file_name().expect("name").to_string_lossy();
            for (line, name) in engine_settings(&text) {
                found.push(format!("{file}:{line} {name}"));
            }
        }
    }
    found.sort();
    assert!(found.is_empty(), "{}", found.join("\n"));
}
