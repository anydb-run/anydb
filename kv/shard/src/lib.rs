//! Shard ownership lease, `EpochFence` takeover, graceful drain, and hot-prefix split planner.

mod error;
mod hot;
mod lease_codec;
mod mgr;
mod spi;

pub use error::{ShardErr, ShardResult};
pub use hot::{HotCfg, HotPrefix, HotTracker};
pub use mgr::{ShardLease, ShardMgr, SplitPlan};
pub use spi::{ShardAuthView, ShardLeaseClient};
