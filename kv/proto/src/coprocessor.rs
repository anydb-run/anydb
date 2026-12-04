//! Coprocessor messages mirrored from `coprocessor.proto` of kvproto
//! `08fddd37b0f5526219ac9730c51d4689cf3b6d33`.

use std::string::String;

use prost::Message;

use crate::{errorpb, kvrpcpb, metapb};

/// Request type of a DAG coprocessor call.
pub const REQ_TYPE_DAG: i64 = 103;
/// Request type of an `ANALYZE` call.
pub const REQ_TYPE_ANALYZE: i64 = 104;
/// Request type of a checksum call.
pub const REQ_TYPE_CHECKSUM: i64 = 105;

/// Half-open key range `[start, end)`.
#[derive(Clone, PartialEq, Message)]
pub struct KeyRange {
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "1")]
  pub start: Vec<u8>,
  /// Exclusive end key.
  #[prost(bytes = "vec", tag = "2")]
  pub end: Vec<u8>,
}

/// One coprocessor task bound to a region.
#[derive(Clone, PartialEq, Message)]
pub struct StoreBatchTask {
  /// Target region.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
  /// Region metadata version.
  #[prost(message, optional, tag = "2")]
  pub region_epoch: Option<metapb::RegionEpoch>,
  /// Target peer.
  #[prost(message, optional, tag = "3")]
  pub peer: Option<metapb::Peer>,
  /// Key ranges of the task.
  #[prost(message, repeated, tag = "4")]
  pub range_li: Vec<KeyRange>,
  /// Task identifier echoed by the response.
  #[prost(uint64, tag = "5")]
  pub task_id: u64,
}

/// Result of one [`StoreBatchTask`].
#[derive(Clone, PartialEq, Message)]
pub struct StoreBatchTaskResponse {
  /// Encoded coprocessor response.
  #[prost(bytes = "vec", tag = "1")]
  pub data: Vec<u8>,
  /// Region error.
  #[prost(message, optional, tag = "2")]
  pub region_error: Option<errorpb::Error>,
  /// Blocking lock.
  #[prost(message, optional, tag = "3")]
  pub locked: Option<kvrpcpb::LockInfo>,
  /// Human readable error.
  #[prost(string, tag = "4")]
  pub other_error: String,
  /// Task identifier from the request.
  #[prost(uint64, tag = "5")]
  pub task_id: u64,
  /// Execution details.
  #[prost(message, optional, tag = "6")]
  pub exec_details_v2: Option<kvrpcpb::ExecDetailsV2>,
}

/// A DAG or batch coprocessor request.
#[derive(Clone, PartialEq, Message)]
pub struct Request {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<kvrpcpb::Context>,
  /// Request kind.
  #[prost(int64, tag = "2")]
  pub tp: i64,
  /// Encoded `tipb` request payload.
  #[prost(bytes = "vec", tag = "3")]
  pub data: Vec<u8>,
  /// Requested key ranges.
  #[prost(message, repeated, tag = "4")]
  pub range_li: Vec<KeyRange>,
  /// Whether cached results may be returned.
  #[prost(bool, tag = "5")]
  pub is_cache_enabled: bool,
  /// Cached result version must match this value.
  #[prost(uint64, tag = "6")]
  pub cache_if_match_version: u64,
  /// Snapshot timestamp.
  #[prost(uint64, tag = "7")]
  pub start_ts: u64,
  /// Schema version used for validation.
  #[prost(int64, tag = "8")]
  pub schema_ver: i64,
  /// Record a trace.
  #[prost(bool, tag = "9")]
  pub is_trace_enabled: bool,
  /// Paging size; zero disables paging.
  #[prost(uint64, tag = "10")]
  pub paging_size: u64,
  /// Batched tasks sent to the same store.
  #[prost(message, repeated, tag = "11")]
  pub task_li: Vec<StoreBatchTask>,
  /// Session identifier.
  #[prost(uint64, tag = "12")]
  pub connection_id: u64,
  /// Session alias.
  #[prost(string, tag = "13")]
  pub connection_alias: String,
}

/// Result of a [`Request`].
#[derive(Clone, PartialEq, Message)]
pub struct Response {
  /// Encoded coprocessor response.
  #[prost(bytes = "vec", tag = "1")]
  pub data: Vec<u8>,
  /// Region error.
  #[prost(message, optional, tag = "2")]
  pub region_error: Option<errorpb::Error>,
  /// Blocking lock.
  #[prost(message, optional, tag = "3")]
  pub locked: Option<kvrpcpb::LockInfo>,
  /// Human readable error.
  #[prost(string, tag = "4")]
  pub other_error: String,
  /// Range the response covers.
  #[prost(message, optional, tag = "5")]
  pub range: Option<KeyRange>,
  /// Whether the result came from the cache.
  #[prost(bool, tag = "7")]
  pub is_cache_hit: bool,
  /// Version of the cached result.
  #[prost(uint64, tag = "8")]
  pub cache_last_version: u64,
  /// Whether the result may be cached.
  #[prost(bool, tag = "9")]
  pub can_be_cached: bool,
  /// Execution details.
  #[prost(message, optional, tag = "11")]
  pub exec_details_v2: Option<kvrpcpb::ExecDetailsV2>,
  /// Latest bucket version of the region.
  #[prost(uint64, tag = "12")]
  pub latest_buckets_version: u64,
  /// Responses of the batched tasks.
  #[prost(message, repeated, tag = "13")]
  pub batch_response_li: Vec<StoreBatchTaskResponse>,
}
