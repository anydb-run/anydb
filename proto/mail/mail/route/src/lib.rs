//! Mail node IP reporting, IPv6 lease management, source selection, bounce
//! classification, MX rollup shaping, and CAS-fenced sharded outbox scheduling.

mod bounce;
mod config;
mod error;
mod lease;
mod report;
mod scheduler;
mod select;
mod shaping;

pub use bounce::{
  BounceAction, BounceClass, BounceVerdict, classify_bounce, parse_enhanced_code,
  should_cooldown_v6, should_retire_v6,
};
pub use config::{Ipv6PrefixCfg, MailIpConfig, load_ip_config, parse_ip_config};
pub use error::{Error, Result};
pub use lease::{ensure_v6_lease, lease_recover, lease_retire, lease_soft_fail};
pub use report::{apply_ip_config, complete_recovery, mark_host_offline};
pub use scheduler::{
  AttemptOutcome, AttemptReport, CompleteOutcome, LeasedOutbox, MailOutboxScheduler, SchedulerCfg,
  TickBatch,
};
pub use select::{
  DEFAULT_V6_COOLDOWN_MS, SourceChoice, SourceOutcome, SourceOutcomeAction, SourceReq,
  SourceRouter, report_source_outcome, select_source, warmup_daily_cap,
};
pub use shaping::{
  ProviderKind, ProviderRule, ProviderShaper, ShapingHold, duration_ms_u64, jittered_backoff_ms,
  rollup_provider,
};
