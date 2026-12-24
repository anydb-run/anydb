#![forbid(unsafe_code)]
//! Cluster membership view and hot/failover override delta state.

mod error;
mod snapshot;
mod types;
mod view;

pub use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
pub use error::{TopoErr, TopoResult};
pub use snapshot::{
  SnapPrefixOverride, SnapPrefixTombstone, SnapShardOverride, SnapShardTombstone, TopoSnapshot,
};
pub use types::{OverrideReason, OwnerOverride, TopoDelta, TopoOp};
pub use view::{
  ApplyOutcome, CatchUpOutcome, DEFAULT_MAX_DELTA_LOG, MAX_DELTA_BATCH_BYTES, TopoView,
};
