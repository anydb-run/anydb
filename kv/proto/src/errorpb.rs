//! Region errors mirrored from `errorpb.proto` of kvproto
//! `08fddd37b0f5526219ac9730c51d4689cf3b6d33`.

use std::string::String;

use prost::Message;

use crate::metapb::{Peer, Region};

/// Request reached a store that does not own the region leader.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct NotLeader {
  /// Requested region.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
  /// Current leader when known.
  #[prost(message, optional, tag = "2")]
  pub leader: Option<Peer>,
}

/// Region is served by a witness that rejects the request.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct IsWitness {
  /// Requested region.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
}

/// Client bucket version is stale.
#[derive(Clone, PartialEq, Message)]
pub struct BucketVersionNotMatch {
  /// Server bucket version.
  #[prost(uint64, tag = "1")]
  pub version: u64,
  /// Bucket keys of the current version.
  #[prost(bytes = "vec", repeated, tag = "2")]
  pub key_li: Vec<Vec<u8>>,
}

/// Store has no room for the write.
#[derive(Clone, PartialEq, Message)]
pub struct DiskFull {
  /// Stores under pressure.
  #[prost(uint64, repeated, tag = "1")]
  pub store_id_li: Vec<u64>,
  /// Human readable detail.
  #[prost(string, tag = "2")]
  pub reason: String,
}

/// Request reached the wrong store.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct StoreNotMatch {
  /// Store id carried by the request.
  #[prost(uint64, tag = "1")]
  pub request_store_id: u64,
  /// Store id of the receiver.
  #[prost(uint64, tag = "2")]
  pub actual_store_id: u64,
}

/// No region matches the request.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct RegionNotFound {
  /// Requested region.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
}

/// Region has no initialized peer yet.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct RegionNotInitialized {
  /// Requested region.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
}

/// Key is outside the region range.
#[derive(Clone, PartialEq, Message)]
pub struct KeyNotInRegion {
  /// Requested key.
  #[prost(bytes = "vec", tag = "1")]
  pub key: Vec<u8>,
  /// Requested region.
  #[prost(uint64, tag = "2")]
  pub region_id: u64,
  /// Region start key.
  #[prost(bytes = "vec", tag = "3")]
  pub start_key: Vec<u8>,
  /// Region end key.
  #[prost(bytes = "vec", tag = "4")]
  pub end_key: Vec<u8>,
}

/// Region metadata changed since the request was built.
#[derive(Clone, PartialEq, Message)]
pub struct EpochNotMatch {
  /// Regions that may now cover the requested range.
  #[prost(message, repeated, tag = "1")]
  pub current_region_li: Vec<Region>,
}

/// Store is too busy to serve the request now.
#[derive(Clone, PartialEq, Message)]
pub struct ServerIsBusy {
  /// Human readable reason.
  #[prost(string, tag = "1")]
  pub reason: String,
  /// Suggested backoff.
  #[prost(uint64, tag = "2")]
  pub backoff_ms: u64,
  /// Estimated wait before the store can serve.
  #[prost(uint32, tag = "3")]
  pub estimated_wait_ms: u32,
  /// Applied index observed by the leader.
  #[prost(uint64, tag = "4")]
  pub applied_index: u64,
}

/// Raft term advanced past the request term.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct StaleCommand {}

/// Entry is larger than the raft limit.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct RaftEntryTooLarge {
  /// Requested region.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
  /// Serialized entry size.
  #[prost(uint64, tag = "2")]
  pub entry_size: u64,
}

/// Leader has not synced its max timestamp from PD yet.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct MaxTimestampNotSynced {}

/// Read index is not ready yet.
#[derive(Clone, PartialEq, Message)]
pub struct ReadIndexNotReady {
  /// Human readable reason.
  #[prost(string, tag = "1")]
  pub reason: String,
  /// Requested region.
  #[prost(uint64, tag = "2")]
  pub region_id: u64,
}

/// Region is merging and rejects proposals.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct ProposalInMergingMode {
  /// Requested region.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
}

/// Replica has not caught up enough to serve a stale read.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct DataIsNotReady {
  /// Requested region.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
  /// Requested peer.
  #[prost(uint64, tag = "2")]
  pub peer_id: u64,
  /// Safe timestamp of the peer.
  #[prost(uint64, tag = "3")]
  pub safe_ts: u64,
}

/// Online recovery is running.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct RecoveryInProgress {
  /// Requested region.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
}

/// Flashback is running and rejects reads and writes.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct FlashbackInProgress {
  /// Requested region.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
  /// Start timestamp of the flashback.
  #[prost(uint64, tag = "2")]
  pub flashback_start_ts: u64,
}

/// Second flashback phase reached a region that was never prepared.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct FlashbackNotPrepared {
  /// Requested region.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
}

/// Request was routed to the wrong peer.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct MismatchPeerId {
  /// Peer id carried by the request.
  #[prost(uint64, tag = "1")]
  pub request_peer_id: u64,
  /// Peer id of the receiver.
  #[prost(uint64, tag = "2")]
  pub store_peer_id: u64,
}

/// Apply result is unknown and must be resolved before retrying.
#[derive(Clone, PartialEq, Message)]
pub struct UndeterminedResult {
  /// Human readable detail.
  #[prost(string, tag = "1")]
  pub message: String,
}

/// Region level error attached to any response.
#[derive(Clone, PartialEq, Message)]
pub struct Error {
  /// Human readable detail.
  #[prost(string, tag = "1")]
  pub message: String,
  /// Leadership moved.
  #[prost(message, optional, tag = "2")]
  pub not_leader: Option<NotLeader>,
  /// Region disappeared.
  #[prost(message, optional, tag = "3")]
  pub region_not_found: Option<RegionNotFound>,
  /// Key outside the region range.
  #[prost(message, optional, tag = "4")]
  pub key_not_in_region: Option<KeyNotInRegion>,
  /// Stale region metadata.
  #[prost(message, optional, tag = "5")]
  pub epoch_not_match: Option<EpochNotMatch>,
  /// Store overloaded.
  #[prost(message, optional, tag = "6")]
  pub server_is_busy: Option<ServerIsBusy>,
  /// Stale raft term.
  #[prost(message, optional, tag = "7")]
  pub stale_command: Option<StaleCommand>,
  /// Wrong store.
  #[prost(message, optional, tag = "8")]
  pub store_not_match: Option<StoreNotMatch>,
  /// Entry above the raft limit.
  #[prost(message, optional, tag = "9")]
  pub raft_entry_too_large: Option<RaftEntryTooLarge>,
  /// Max timestamp not synced.
  #[prost(message, optional, tag = "10")]
  pub max_timestamp_not_synced: Option<MaxTimestampNotSynced>,
  /// Read index not ready.
  #[prost(message, optional, tag = "11")]
  pub read_index_not_ready: Option<ReadIndexNotReady>,
  /// Region merging.
  #[prost(message, optional, tag = "12")]
  pub proposal_in_merging_mode: Option<ProposalInMergingMode>,
  /// Replica not caught up.
  #[prost(message, optional, tag = "13")]
  pub data_is_not_ready: Option<DataIsNotReady>,
  /// Region not initialized.
  #[prost(message, optional, tag = "14")]
  pub region_not_initialized: Option<RegionNotInitialized>,
  /// Disk full.
  #[prost(message, optional, tag = "15")]
  pub disk_full: Option<DiskFull>,
  /// Online recovery running.
  #[prost(message, optional, tag = "16")]
  pub recovery_in_progress: Option<RecoveryInProgress>,
  /// Flashback running.
  #[prost(message, optional, tag = "17")]
  pub flashback_in_progress: Option<FlashbackInProgress>,
  /// Flashback not prepared.
  #[prost(message, optional, tag = "18")]
  pub flashback_not_prepared: Option<FlashbackNotPrepared>,
  /// Region served by a witness.
  #[prost(message, optional, tag = "19")]
  pub is_witness: Option<IsWitness>,
  /// Wrong peer.
  #[prost(message, optional, tag = "20")]
  pub mismatch_peer_id: Option<MismatchPeerId>,
  /// Bucket version mismatch.
  #[prost(message, optional, tag = "21")]
  pub bucket_version_not_match: Option<BucketVersionNotMatch>,
  /// Undetermined apply result.
  #[prost(message, optional, tag = "22")]
  pub undetermined_result: Option<UndeterminedResult>,
}
