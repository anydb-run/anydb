//! Region discovery, change feeds and transactional retry over real TCP.

#[path = "../support/batch_h2.rs"]
pub mod batch_h2;
#[path = "../support/mod.rs"]
pub mod support;

mod cdc;
mod cdc_ingest_split;
mod cdc_recovery;
mod cdc_region_leader;
mod cdc_resilience;
mod cdc_source;
mod cdc_source_failure;
mod r10k4_route_budget;
mod r7k5_region_refresh;
mod r31_kv_lane;
mod r7k5_retry_undetermined;
mod script;
