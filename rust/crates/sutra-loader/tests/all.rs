//! Consolidated integration-test binary for sutra-loader (one link unit; modules preserve the original file names as filter paths).

// Force-link the builtin payload codecs so their `inventory::submit!` registrations are present in
// THIS test binary — the example-package lint pulls the builtin set from
// `sutra_codec_spi::builtin_codecs()`/`builtin_formats()`, so without these a package binding one
// fails the lint as CODEC_NOT_FOUND. The CLI/engine binaries force-link them the same way. The
// public examples bind path-derived XSD codecs plus the formats; message-standard codecs live in
// proprietary extension crates, and their packaging cases are linted in the repository that owns
// them.
use sutra_formats as _;

#[path = "all/archive_negative.rs"]
mod archive_negative;
#[path = "all/codec_identity_test.rs"]
mod codec_identity_test;
#[path = "all/lint_audit_point_test.rs"]
mod lint_audit_point_test;
#[path = "all/lint_broadcast_dedup_test.rs"]
mod lint_broadcast_dedup_test;
#[path = "all/lint_channel_call_alias_test.rs"]
mod lint_channel_call_alias_test;
#[path = "all/lint_feel_assignment_and_loop_test.rs"]
mod lint_feel_assignment_and_loop_test;
#[path = "all/lint_local_send_test.rs"]
mod lint_local_send_test;
#[path = "all/lint_navigation_test.rs"]
mod lint_navigation_test;
#[path = "all/lint_never_init_test.rs"]
mod lint_never_init_test;
#[path = "all/lint_output_conformance_test.rs"]
mod lint_output_conformance_test;
#[path = "all/lint_queue_dedup_test.rs"]
mod lint_queue_dedup_test;
#[path = "all/lint_raw_body_test.rs"]
mod lint_raw_body_test;
#[path = "all/lint_receipt_attribute_test.rs"]
mod lint_receipt_attribute_test;
#[path = "all/lint_redactor_test.rs"]
mod lint_redactor_test;
#[path = "all/lint_relay_channel_test.rs"]
mod lint_relay_channel_test;
#[path = "all/lint_reply_head_test.rs"]
mod lint_reply_head_test;
#[path = "all/lint_scope_and_loop_test.rs"]
mod lint_scope_and_loop_test;
#[path = "all/lint_selector_test.rs"]
mod lint_selector_test;
#[path = "all/lint_start_and_wait_test.rs"]
mod lint_start_and_wait_test;
#[path = "all/lint_store_structure_test.rs"]
mod lint_store_structure_test;
#[path = "all/lint_stream_test.rs"]
mod lint_stream_test;
#[path = "all/lint_template_compile_once_test.rs"]
mod lint_template_compile_once_test;
#[path = "all/lint_template_fields_test.rs"]
mod lint_template_fields_test;
#[path = "all/lint_timer_config_test.rs"]
mod lint_timer_config_test;
#[path = "all/lint_timer_names_test.rs"]
mod lint_timer_names_test;
#[path = "all/lint_transient_test.rs"]
mod lint_transient_test;
#[path = "all/lint_uncorrelated_test.rs"]
mod lint_uncorrelated_test;
#[path = "all/lint_variable_nav_test.rs"]
mod lint_variable_nav_test;
#[path = "all/lint_variable_schema_test.rs"]
mod lint_variable_schema_test;
#[path = "all/lint_variable_spelling_test.rs"]
mod lint_variable_spelling_test;
#[path = "all/manifest_audit.rs"]
mod manifest_audit;
#[path = "all/package_examples.rs"]
mod package_examples;
#[path = "all/package_overlay_test.rs"]
mod package_overlay_test;
#[path = "all/schema_folder_rule_files_test.rs"]
mod schema_folder_rule_files_test;
