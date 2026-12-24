//! Shard ownership lease, `EpochFence` takeover, graceful drain, and hot-prefix split planner.

mod error;
mod hot;
mod mgr;
mod spi;

pub use anydb_cluster_consensus::lease_sm::rpc as lease_rpc;
pub use error::{ShardErr, ShardResult};
pub use hot::{HotCfg, HotPrefix, HotTracker};
pub use mgr::{ShardLease, ShardMgr, SplitPlan};
pub use spi::{LeaseAuthority, RemoteLeaseClient, ShardAuthView, ShardLeaseClient};
