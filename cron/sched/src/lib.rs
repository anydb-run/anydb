//! Shard-local Epoch-fenced distributed cron scheduler.

#![forbid(unsafe_code)]

mod codec;
mod discovery;
mod kv_store;
mod sched;

pub use codec::validate_cron_job_row;
pub use kv_store::KvCronStore;
pub use sched::{CronWake, CronWakeSource, ShardCronSched, TickStats};
