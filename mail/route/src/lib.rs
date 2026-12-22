//! Mail node IP reporting, IPv6 lease management, source selection and sharded
//! outbox scheduling runtime.

mod config;
mod error;
mod lease;
mod report;
mod scheduler;
mod select;

pub use config::{Ipv6PrefixCfg, MailIpConfig, load_ip_config, parse_ip_config};
pub use error::{Error, Result};
pub use lease::{ensure_v6_lease, lease_recover, lease_retire, lease_soft_fail};
pub use report::{apply_ip_config, complete_recovery, mark_host_offline};
pub use scheduler::{AttemptOutcome, AttemptReport, MailOutboxScheduler, SchedulerCfg};
pub use select::{SourceChoice, SourceReq, select_source};
