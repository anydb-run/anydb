#![forbid(unsafe_code)]
//! Cluster membership view and hot/failover override delta state.

mod endpoint_v2;
mod error;
mod shard_fmt;
mod snapshot;
mod types;
mod view;

pub use endpoint_v2::{
  DUAL_STACK_ENDPOINT_LEN, DualStackEndpoint, TOPO_WITNESS_BLOB_MAGIC, TOPO_WITNESS_BLOB_VER,
  TopoDrainMember, TopoDrainPhase, TopoDrainSnapshot, TopoIncarnationHwm, TopoWitnessBlob,
  decode_endpoint_set_v2, encode_endpoint_set_v2, from_dual_stack_endpoint_li,
  normalize_socket_addr, to_dual_stack_endpoint_li,
};
pub use error::{TopoErr, TopoResult};
pub use shard_fmt::{
  ADSF_INCOMPAT_KNOWN_MASK, ADSF_INCOMPAT_TWO_LEVEL_BUCKET_MAP, ADSF_MAGIC,
  ADSF_V2_DEFAULT_BUCKET_BITS, ADSF_V2_DEFAULT_BUCKETS, ADSF_V2_HEADER_LEN,
  ADSF_V2_MAX_BUCKET_BITS, ADSF_V2_MAX_SHARDS, ADSF_V2_VER, AdsfV2Header,
  DEFAULT_VIRTUAL_SHARD_CNT, HashAlgId, ROUTE_ALG_ADSF_V2, ROUTE_ALG_MEMENTO_V1, VirtualBucketMap,
  hash64_seeded, validate_shard_format,
};
pub use snapshot::{
  SnapPrefixOverride, SnapPrefixTombstone, SnapShardOverride, SnapShardTombstone, TopoSnapshot,
  WirePrefixOverride, WirePrefixTombstone, WireShardMaxEpoch, WireShardOverride,
  WireShardTombstone, WireSnapshotMember, WireTopoSnapshot,
};
pub use types::{
  OverrideReason, OwnerOverride, TopoDelta, TopoOp, WireEndpoint, WireIp, WireLocality, WireMember,
  WireOverride, WireTopoDelta, WireTopoOp, from_wire_endpoint_li, from_wire_locality,
  single_endpoint_set, to_wire_endpoint_li, to_wire_locality,
};
pub use view::{
  ApplyOutcome, DEFAULT_MAX_DELTA_LOG, MAX_DELTA_BATCH_BYTES, MAX_DELTA_LOG_BYTES,
  MAX_PENDING_DELTA_BYTES, MAX_RETIRED_SHARD_EPOCHS, MAX_SHARD_HINTS, TopoView, map_topo_err,
};
