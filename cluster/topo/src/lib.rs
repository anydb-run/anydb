#![forbid(unsafe_code)]
//! Cluster membership view and hot/failover override delta state.

mod error;
mod snapshot;
mod types;
mod view;

pub use error::{TopoErr, TopoResult};
pub use snapshot::{
  SnapPrefixOverride, SnapPrefixTombstone, SnapShardOverride, SnapShardTombstone, TopoSnapshot,
  WirePrefixOverride, WirePrefixTombstone, WireShardMaxEpoch, WireShardOverride,
  WireShardTombstone, WireSnapshotMember, WireTopoSnapshot,
};
pub use types::{
  OverrideReason, OwnerOverride, TopoDelta, TopoOp, WireEndpoint, WireIp, WireLocality, WireMember,
  WireOverride, WireTopoDelta, WireTopoOp, decode_endpoint_set, encode_endpoint_set,
  from_wire_endpoint_li, from_wire_locality, single_endpoint_set, to_wire_endpoint_li,
  to_wire_locality,
};
pub use view::{
  ApplyOutcome, CatchUpOutcome, DEFAULT_MAX_DELTA_LOG, MAX_DELTA_BATCH_BYTES,
  MAX_PENDING_DELTA_BYTES, MAX_RETIRED_SHARD_EPOCHS, MAX_SHARD_HINTS, TopoView, map_topo_err,
};
