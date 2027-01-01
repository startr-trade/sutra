//! PostgreSQL integration suite — hermetic container-per-suite (postgres:16-alpine via
//! testcontainers), one fresh database per test, migrated with the shipped migration SQL.
//! One module per store, plus the row-level-security policy checks in `rls`.

mod alias;
mod audit_event;
mod audit_hand_over;
mod audit_isolation;
mod audit_points;
mod audit_scale;
mod capacity;
mod channel;
mod data_key;
mod dead_letter;
mod deployment_archive;
mod engine_identity;
mod external_task;
mod fixture;
mod inbox;
mod inflight;
mod instance;
mod instance_migration;
mod lease;
mod migrations;
mod open_work;
mod outbox;
mod rls;
mod shipping_rate;
mod step;
mod subject_index;
mod timer_schedule;
mod timer_wait;
mod wait_state;
