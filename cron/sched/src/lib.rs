//! Shard-local Epoch-fenced distributed cron scheduler.

#![forbid(unsafe_code)]

mod clock;
mod codec;
mod discovery;
mod kv_rel;
mod kv_store;
mod router;
mod sched;
mod service;
mod service_loop;

pub use kv_store::{KvCronClaim, KvCronStore};
pub use router::CronDispatchRouter;
pub use sched::{CronWake, CronWakeSource, ShardCronSched, TickStats};
