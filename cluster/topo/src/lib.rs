#![forbid(unsafe_code)]
//! Cluster membership view and hot/failover override delta state.

mod error;
mod snapshot;
mod types;
mod view;

pub use error::{TopoErr, TopoResult};
pub use snapshot::{
  SnapPrefixOverride, SnapPrefixTombstone, SnapShardOverride, SnapShardTombstone, TopoSnapshot,
};
pub use types::{
  OverrideReason, OwnerOverride, TopoDelta, TopoOp, decode_endpoint_set, encode_endpoint_set,
  single_endpoint_set,
};
pub use view::{
  ApplyOutcome, CatchUpOutcome, DEFAULT_MAX_DELTA_LOG, MAX_DELTA_BATCH_BYTES,
  MAX_PENDING_DELTA_BYTES, MAX_SHARD_HINTS, TopoView, map_topo_err,
};
