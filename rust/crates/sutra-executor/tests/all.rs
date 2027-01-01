//! Consolidated integration-test binary for sutra-executor (one link unit; modules preserve the original file names as filter paths).

#[path = "all/common/mod.rs"]
mod common;

#[path = "all/audit_plan_runtime.rs"]
mod audit_plan_runtime;
#[path = "all/audit_point_budget.rs"]
mod audit_point_budget;
#[path = "all/audit_point_runtime.rs"]
mod audit_point_runtime;
#[path = "all/channel_call_retry_test.rs"]
mod channel_call_retry_test;
#[path = "all/channel_call_timer_test.rs"]
mod channel_call_timer_test;
#[path = "all/continue_reply_test.rs"]
mod continue_reply_test;
#[path = "all/coverage_test.rs"]
mod coverage_test;
#[path = "all/data_store_delete_test.rs"]
mod data_store_delete_test;
#[path = "all/data_store_query_test.rs"]
mod data_store_query_test;
#[path = "all/data_tasks_test.rs"]
mod data_tasks_test;
#[path = "all/dispatch_and_params_test.rs"]
mod dispatch_and_params_test;
#[path = "all/emissions_test.rs"]
mod emissions_test;
#[path = "all/errors_and_scopes_test.rs"]
mod errors_and_scopes_test;
#[path = "all/event_gateway_resume_test.rs"]
mod event_gateway_resume_test;
#[path = "all/gateways_test.rs"]
mod gateways_test;
#[path = "all/inline_scope_waits_test.rs"]
mod inline_scope_waits_test;
#[path = "all/integration_examples_test.rs"]
mod integration_examples_test;
#[path = "all/message_decode_test.rs"]
mod message_decode_test;
#[path = "all/message_variables_test.rs"]
mod message_variables_test;
#[path = "all/render_model_test.rs"]
mod render_model_test;
#[path = "all/retry_policy_test.rs"]
mod retry_policy_test;
#[path = "all/sent_view_test.rs"]
mod sent_view_test;
#[path = "all/task_kinds_test.rs"]
mod task_kinds_test;
#[path = "all/time_skipping_retry_test.rs"]
mod time_skipping_retry_test;
#[path = "all/timer_expression_exec_test.rs"]
mod timer_expression_exec_test;
#[path = "all/token_executor_test.rs"]
mod token_executor_test;
#[path = "all/wait_loop_test.rs"]
mod wait_loop_test;
