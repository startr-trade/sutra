//! Consolidated integration-test binary for sutra-channels (one link unit; modules preserve the original file names as filter paths).

use sutra_formats as _;

#[path = "all/support/mod.rs"]
mod support;

#[path = "all/async_lane_loop_test.rs"]
mod async_lane_loop_test;
#[path = "all/audit_files.rs"]
mod audit_files;
#[path = "all/audit_hand_over.rs"]
mod audit_hand_over;
#[path = "all/audit_point_listener.rs"]
mod audit_point_listener;
#[path = "all/audit_points.rs"]
mod audit_points;
#[path = "all/audit_shipper.rs"]
mod audit_shipper;
#[path = "all/audit_spool.rs"]
mod audit_spool;
#[path = "all/capacity_pool_test.rs"]
mod capacity_pool_test;
#[path = "all/channel_call_retry_dispatch_test.rs"]
mod channel_call_retry_dispatch_test;
#[path = "all/codec_seal_test.rs"]
mod codec_seal_test;
#[path = "all/config_test.rs"]
mod config_test;
#[path = "all/declared_dedup_test.rs"]
mod declared_dedup_test;
#[path = "all/deferred_ack_test.rs"]
mod deferred_ack_test;
#[path = "all/dispatcher_policy_test.rs"]
mod dispatcher_policy_test;
#[path = "all/failed_step_emission_test.rs"]
mod failed_step_emission_test;
#[path = "all/http_body_limit_test.rs"]
mod http_body_limit_test;
#[path = "all/http_it_test.rs"]
mod http_it_test;
#[path = "all/inline_call_test.rs"]
mod inline_call_test;
#[path = "all/intake_test.rs"]
mod intake_test;
#[path = "all/intake_window_test.rs"]
mod intake_window_test;
#[path = "all/message_decode_test.rs"]
mod message_decode_test;
#[path = "all/outbound_validation_test.rs"]
mod outbound_validation_test;
#[path = "all/outbox_pool_test.rs"]
mod outbox_pool_test;
#[path = "all/outbox_scheduler_test.rs"]
mod outbox_scheduler_test;
#[path = "all/relay_resume_test.rs"]
mod relay_resume_test;
#[path = "all/reply_encode_test.rs"]
mod reply_encode_test;
#[path = "all/reply_head_test.rs"]
mod reply_head_test;
#[path = "all/resume_commit_refusal_test.rs"]
mod resume_commit_refusal_test;
#[path = "all/retry_redrive_test.rs"]
mod retry_redrive_test;
#[path = "all/same_decoder_test.rs"]
mod same_decoder_test;
#[path = "all/select_predicate_test.rs"]
mod select_predicate_test;
#[path = "all/shard_router_pin_test.rs"]
mod shard_router_pin_test;
#[path = "all/shard_scale_out_test.rs"]
mod shard_scale_out_test;
#[path = "all/uncorrelated_relay_test.rs"]
mod uncorrelated_relay_test;
#[path = "all/wait_index_test.rs"]
mod wait_index_test;
#[path = "all/wait_loop_dispatch_test.rs"]
mod wait_loop_dispatch_test;
#[path = "all/waits_first_test.rs"]
mod waits_first_test;
