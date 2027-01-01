//! Consolidated conformance-test binary.
//!
//! Each suite is a module under `tests/all/`, referenced here via an explicit `#[path]` so
//! cargo compiles ONE test binary. Tier markers: every tier-2 test fn name starts `tc_` and
//! carries `#[ignore = "docker"]`; every tier-3 test fn name starts `k8s_` and carries
//! `#[ignore = "k8s"]`. The Makefile filters key off those prefixes (tier-2 runs `tc_` with
//! `--skip k8s_`; tier-3 runs `k8s_` serially).
//!
//! The harness the suites share lives in `sutra_testkit::conformance`; `all/support.rs`
//! re-exports it under the `crate::support::*` paths the suites use.

// Force-link the builtin payload codecs so their `inventory::submit!` registrations are present in
// THIS test binary. `support::engine::assemble_example` calls `sutra_loader`'s `assemble_dir`,
// which lints each example archive against `sutra_codec_spi::builtin_codecs()`/`builtin_formats()`;
// a package binding a codec this binary did not link fails the lint CODEC_NOT_FOUND. Same pattern
// as sutra-loader/tests/all.rs. The public suites' packages bind path-derived XSD codecs plus the
// formats — nothing message-standard.
use sutra_formats as _;

#[path = "all/support.rs"]
mod support;

#[path = "all/suite_guard_coverage.rs"]
mod suite_guard_coverage;
#[path = "all/tc_acceptance_receipt.rs"]
mod tc_acceptance_receipt;
#[path = "all/tc_ai_examples.rs"]
mod tc_ai_examples;
#[path = "all/tc_approval_hold.rs"]
mod tc_approval_hold;
#[path = "all/tc_audit_sinks.rs"]
mod tc_audit_sinks;
#[path = "all/tc_broker_tls.rs"]
mod tc_broker_tls;
#[path = "all/tc_coverage_cycles.rs"]
mod tc_coverage_cycles;
#[path = "all/tc_db_restart.rs"]
mod tc_db_restart;
#[path = "all/tc_dedup_refusal.rs"]
mod tc_dedup_refusal;
#[path = "all/tc_early_reply_refused.rs"]
mod tc_early_reply_refused;
#[path = "all/tc_lane_leak.rs"]
mod tc_lane_leak;
#[path = "all/tc_listen_window.rs"]
mod tc_listen_window;
#[path = "all/tc_masking.rs"]
mod tc_masking;
#[path = "all/tc_money_transfer.rs"]
mod tc_money_transfer;
#[path = "all/tc_multi_replica.rs"]
mod tc_multi_replica;
#[path = "all/tc_observability.rs"]
mod tc_observability;
#[path = "all/tc_outbox_relay.rs"]
mod tc_outbox_relay;
#[path = "all/tc_password_sign_in.rs"]
mod tc_password_sign_in;
#[path = "all/tc_raw_message.rs"]
mod tc_raw_message;
#[path = "all/tc_reply_status.rs"]
mod tc_reply_status;
#[path = "all/tc_shard_lanes.rs"]
mod tc_shard_lanes;
#[path = "all/tc_shared_host_name.rs"]
mod tc_shared_host_name;
#[path = "all/tc_snapshot_upgrade.rs"]
mod tc_snapshot_upgrade;
#[path = "all/tc_store_features.rs"]
mod tc_store_features;
#[path = "all/tc_suite_release.rs"]
mod tc_suite_release;
#[path = "all/tc_timer_expressions.rs"]
mod tc_timer_expressions;
#[path = "all/tc_uncorrelated_relay.rs"]
mod tc_uncorrelated_relay;
#[path = "all/tc_wait_race.rs"]
mod tc_wait_race;

// Tier-3. Both k8s suites deploy the SAME slot (`default--money-transfer--1.0.0`) — the richest
// public example the shared scenario can host unchanged. That is safe because tier-3 runs serially
// (`--test-threads=1`) in name order and each suite's fixture is built lazily by its own first
// test: the `_zz_teardown` of one suite always precedes the provisioning of the next, and
// `undeploy_api_quiet` tolerates an already-absent slot in either direction.
#[path = "all/k8s_money_transfer.rs"]
mod k8s_money_transfer;
#[path = "all/k8s_observability.rs"]
mod k8s_observability;
