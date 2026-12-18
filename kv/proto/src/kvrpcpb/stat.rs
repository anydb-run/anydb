//! Execution statistics and store safe-timestamp messages of `kvrpcpb`.

use prost::Message;

/// Nanosecond wall clock breakdown of a request.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct TimeDetailV2 {
  /// Off-CPU wait time.
  #[prost(uint64, tag = "1")]
  pub wait_wall_time_ns: u64,
  /// Processing time.
  #[prost(uint64, tag = "2")]
  pub process_wall_time_ns: u64,
  /// Time waiting in a queue.
  #[prost(uint64, tag = "3")]
  pub process_suspend_wall_time_ns: u64,
  /// KV read time.
  #[prost(uint64, tag = "4")]
  pub kv_read_wall_time_ns: u64,
  /// Total RPC time.
  #[prost(uint64, tag = "5")]
  pub total_rpc_wall_time_ns: u64,
  /// Time spent in the gRPC layer.
  #[prost(uint64, tag = "6")]
  pub kv_grpc_process_time_ns: u64,
  /// Time spent waiting for a gRPC executor.
  #[prost(uint64, tag = "7")]
  pub kv_grpc_wait_time_ns: u64,
}

/// Detailed scan counters.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct ScanDetailV2 {
  /// Versions processed.
  #[prost(uint64, tag = "1")]
  pub processed_version: u64,
  /// Total versions seen.
  #[prost(uint64, tag = "2")]
  pub total_version: u64,
  /// RocksDB tombstones skipped.
  #[prost(uint64, tag = "3")]
  pub rocksdb_delete_skipped_count: u64,
  /// Internal keys skipped.
  #[prost(uint64, tag = "4")]
  pub rocksdb_key_skipped_count: u64,
  /// Block cache hits.
  #[prost(uint64, tag = "5")]
  pub rocksdb_block_cache_hit_count: u64,
  /// Block reads.
  #[prost(uint64, tag = "6")]
  pub rocksdb_block_read_count: u64,
  /// Bytes read in blocks.
  #[prost(uint64, tag = "7")]
  pub rocksdb_block_read_byte: u64,
  /// Bytes of processed versions.
  #[prost(uint64, tag = "8")]
  pub processed_version_size: u64,
  /// Time spent reading blocks.
  #[prost(uint64, tag = "9")]
  pub rocksdb_block_read_nano: u64,
  /// Time spent taking a snapshot.
  #[prost(uint64, tag = "10")]
  pub get_snapshot_nano: u64,
  /// Time proposing the read index.
  #[prost(uint64, tag = "11")]
  pub read_index_propose_wait_nano: u64,
  /// Time confirming the read index.
  #[prost(uint64, tag = "12")]
  pub read_index_confirm_wait_nano: u64,
  /// Time waiting for a read pool worker.
  #[prost(uint64, tag = "13")]
  pub read_pool_schedule_wait_nano: u64,
}

/// Raftstore write breakdown.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct WriteDetail {
  /// Store loop batch wait.
  #[prost(uint64, tag = "1")]
  pub store_batch_wait_nano: u64,
  /// Proposal send wait.
  #[prost(uint64, tag = "2")]
  pub propose_send_wait_nano: u64,
  /// Log persistence time.
  #[prost(uint64, tag = "3")]
  pub persist_log_nano: u64,
  /// Wait for the log write leader.
  #[prost(uint64, tag = "4")]
  pub raft_db_write_leader_wait_nano: u64,
  /// Log fsync time.
  #[prost(uint64, tag = "5")]
  pub raft_db_sync_log_nano: u64,
  /// Log memtable write time.
  #[prost(uint64, tag = "6")]
  pub raft_db_write_memtable_nano: u64,
  /// Time waiting for peers to confirm.
  #[prost(uint64, tag = "7")]
  pub commit_log_nano: u64,
  /// Apply loop batch wait.
  #[prost(uint64, tag = "8")]
  pub apply_batch_wait_nano: u64,
  /// Apply time.
  #[prost(uint64, tag = "9")]
  pub apply_log_nano: u64,
  /// KV RocksDB lock wait.
  #[prost(uint64, tag = "10")]
  pub apply_mutex_lock_nano: u64,
  /// Wait for the KV write leader.
  #[prost(uint64, tag = "11")]
  pub apply_write_leader_wait_nano: u64,
  /// KV WAL write time.
  #[prost(uint64, tag = "12")]
  pub apply_write_wal_nano: u64,
  /// KV memtable write time.
  #[prost(uint64, tag = "13")]
  pub apply_write_memtable_nano: u64,
  /// Latch wait.
  #[prost(uint64, tag = "14")]
  pub latch_wait_nano: u64,
  /// Transaction layer processing.
  #[prost(uint64, tag = "15")]
  pub process_nano: u64,
  /// Scheduler throttling.
  #[prost(uint64, tag = "16")]
  pub throttle_nano: u64,
  /// Pessimistic lock wait.
  #[prost(uint64, tag = "17")]
  pub pessimistic_lock_wait_nano: u64,
}

/// Key range `[start_key, end_key)` carried by store safe-ts queries.
#[derive(Clone, PartialEq, Message)]
pub struct KeyRange {
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "1")]
  pub start_key: Vec<u8>,
  /// Exclusive end key.
  #[prost(bytes = "vec", tag = "2")]
  pub end_key: Vec<u8>,
}

/// Request of `tikvpb.Tikv/GetStoreSafeTS`.
#[derive(Clone, PartialEq, Message)]
pub struct StoreSafeTsRequest {
  /// Overlapping physical key range; empty means all regions on the store.
  #[prost(message, optional, tag = "1")]
  pub key_range: Option<KeyRange>,
}

/// Response of `tikvpb.Tikv/GetStoreSafeTS`.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct StoreSafeTsResponse {
  /// Minimal safe timestamp across matching regions on the store.
  #[prost(uint64, tag = "1")]
  pub safe_ts: u64,
}

/// Execution details shared by write responses.
#[derive(Clone, PartialEq, Message)]
pub struct ExecDetailsV2 {
  /// Scan detail.
  #[prost(message, optional, tag = "2")]
  pub scan_detail_v2: Option<ScanDetailV2>,
  /// Raftstore write detail.
  #[prost(message, optional, tag = "3")]
  pub write_detail: Option<WriteDetail>,
  /// Nanosecond time detail.
  #[prost(message, optional, tag = "4")]
  pub time_detail_v2: Option<TimeDetailV2>,
}
