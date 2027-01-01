//! Shard ownership lease, `EpochFence` takeover, graceful drain, and hot-prefix split planner.

mod error;
mod hot;
mod mgr;
mod read;
mod spi;

pub use anydb_cluster_consensus::lease_sm::{ShardAuthView, rpc as lease_rpc};
pub use error::{ReadProtectionKind, ShardErr, ShardResult};
pub use hot::{HotCfg, HotPrefix, HotTracker};
pub use mgr::{ShardLease, ShardMgr, SplitPlan};
pub use read::{
  CoverageMember, CoverageRoster, GcFloorProof, KeepaliveStep, MemberSafeReport, READ_RESERVE_MS,
  READ_RESERVE_PREFETCH_LEAD_MS, ReadGuard, ReadGuardLoss, ReadGuardPhase, ReadGuardState,
  ReaderLease, ReaderRegReq,
};
pub use spi::{LeaseAuthority, RemoteLeaseClient, ShardLeaseClient};
