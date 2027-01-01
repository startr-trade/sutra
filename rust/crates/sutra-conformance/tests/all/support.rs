//! The conformance harness, re-exported under the name the suites have always used.
//!
//! The harness itself was promoted into `sutra-testkit` (`sutra_testkit::conformance`, behind
//! its `conformance` feature) so a suite crate in ANOTHER workspace can drive the same
//! fixtures — postgres/broker/engine containers, the DRY-variant composer, the host + broker
//! recorders, the tier-3 k8s plumbing — instead of copying six test-internal modules. This
//! module is the thin alias that keeps every `crate::support::<m>` path in the suites intact;
//! nothing suite-specific lives here.

// `compose` (the `shared/` + `variants/` composer, the same `sutra_loader::overlay` path as
// `sutra package --overlay`) is used by `tc_ai_examples`, whose examples keep one shared layer
// plus one small layer per provider. `callback` (the host recorder an outbound HTTP channel posts
// to) is used by `tc_outbox_relay`.
pub use sutra_testkit::conformance::{broker, callback, compose, engine, k8s, observability, util};

/// The API key of the channels of `fixtures/audit-sinks`.
pub const AUDITED_API_KEY: &str = "audit-sinks-test-key";
/// The sensitive alias's raw value: it must never reach an audit store.
pub const AUDITED_HOLDER: &str = "Jane Example";

/// Seal the package of `fixtures/audit-sinks`: the directory of archives an engine mounts.
pub fn audit_sinks_archives() -> std::path::PathBuf {
    let package = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/audit-sinks/default--audited--1.0.0");
    let out = util::world_readable_temp_dir("sutra-archives");
    sutra_loader::package::assemble_dir(&package, &out, &sutra_loader::PackageOptions::default())
        .unwrap_or_else(|e| panic!("assemble {}: {e}", package.display()));
    util::make_world_readable(&out);
    out
}

/// Start one instance on `<kind>-start`, then answer its receive task so it resumes and completes.
pub async fn run_one(client: &reqwest::Client, http_port: u16, kind: &str, reference: &str) {
    let (status, body) = post(
        client,
        http_port,
        &format!("/channels/audited/{kind}"),
        &format!("{{\"ref\":\"{reference}\",\"holder\":\"{AUDITED_HOLDER}\"}}"),
    )
    .await;
    assert_eq!(status, 200, "the start parks at the receive task: {body}");
    let (status, body) = post(
        client,
        http_port,
        &format!("/channels/audited/{kind}/status"),
        &format!("{{\"ref\":\"{reference}\"}}"),
    )
    .await;
    assert_eq!(status, 200, "the status resumes the instance: {body}");
}

async fn post(client: &reqwest::Client, http_port: u16, path: &str, body: &str) -> (u16, String) {
    let resp = client
        .post(format!("http://127.0.0.1:{http_port}{path}"))
        .header("Content-Type", "application/json")
        .header("X-Api-Key", AUDITED_API_KEY)
        .body(body.to_string())
        .send()
        .await
        .expect("engine request");
    let status = resp.status().as_u16();
    (status, resp.text().await.unwrap_or_default())
}
