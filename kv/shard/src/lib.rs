//! Shard ownership lease, `EpochFence` takeover, graceful drain, and hot-prefix split planner.

mod error;
mod hot;
mod mgr;

pub use error::{ShardErr, ShardResult};
pub use hot::{HotCfg, HotPrefix, HotTracker};
pub use mgr::{ShardLease, ShardMgr, SplitPlan};
