//! Consolidated integration-test binary for sutra-bpmn (one link unit; modules preserve the original file names as filter paths).

#[path = "all/audit_points.rs"]
mod audit_points;
#[path = "all/audit_points_test.rs"]
mod audit_points_test;
#[path = "all/bpmn_data_declarations_test.rs"]
mod bpmn_data_declarations_test;
#[path = "all/bpmn_support_doc.rs"]
mod bpmn_support_doc;
#[path = "all/contract_and_selection_test.rs"]
mod contract_and_selection_test;
#[path = "all/coverage_path_test.rs"]
mod coverage_path_test;
#[path = "all/loader_test.rs"]
mod loader_test;
#[path = "all/q_extensions_test.rs"]
mod q_extensions_test;
#[path = "all/retry_policy_test.rs"]
mod retry_policy_test;
#[path = "all/timer_channel_call_test.rs"]
mod timer_channel_call_test;
#[path = "all/timer_expression_test.rs"]
mod timer_expression_test;
