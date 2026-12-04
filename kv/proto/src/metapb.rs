//! Cluster metadata mirrored from `metapb.proto` of kvproto
//! `08fddd37b0f5526219ac9730c51d4689cf3b6d33`.

use std::string::String;

use prost::Message;

/// Lifecycle state of a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum StoreState {
  /// Store is serving.
  Up = 0,
  /// Store is being drained.
  Offline = 1,
  /// Store is gone for good.
  Tombstone = 2,
}

/// Whether a store is preparing, serving or being removed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum NodeState {
  /// Preparing to serve.
  Preparing = 0,
  /// Serving requests.
  Serving = 1,
  /// Being removed.
  Removing = 2,
  /// Removed.
  Removed = 3,
}

/// Raft role of a peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum PeerRole {
  /// Regular voter.
  Voter = 0,
  /// Learner that receives log entries without voting.
  Learner = 1,
  /// Learner being promoted to voter.
  IncomingVoter = 2,
  /// Voter being demoted to learner.
  DemotingVoter = 3,
}

/// One key/value label attached to a store.
#[derive(Clone, PartialEq, Eq, Hash, Message)]
pub struct StoreLabel {
  /// Label key.
  #[prost(string, tag = "1")]
  pub key: String,
  /// Label value.
  #[prost(string, tag = "2")]
  pub value: String,
}

/// A TiKV store and its advertised addresses.
#[derive(Clone, PartialEq, Message)]
pub struct Store {
  /// Store identifier.
  #[prost(uint64, tag = "1")]
  pub id: u64,
  /// Address serving client requests.
  #[prost(string, tag = "2")]
  pub address: String,
  /// Lifecycle state.
  #[prost(enumeration = "StoreState", tag = "3")]
  pub state: i32,
  /// Labels used by placement rules.
  #[prost(message, repeated, tag = "4")]
  pub label_li: Vec<StoreLabel>,
  /// TiKV version string.
  #[prost(string, tag = "5")]
  pub version: String,
  /// Address serving peer traffic; empty means [`Store::address`].
  #[prost(string, tag = "6")]
  pub peer_address: String,
  /// Address of the status HTTP service.
  #[prost(string, tag = "7")]
  pub status_address: String,
  /// Git commit the binary was built from.
  #[prost(string, tag = "8")]
  pub git_hash: String,
  /// Start timestamp of the current process.
  #[prost(int64, tag = "9")]
  pub start_timestamp: i64,
  /// Deployment path reported by the store.
  #[prost(string, tag = "10")]
  pub deploy_path: String,
  /// Last heartbeat timestamp.
  #[prost(int64, tag = "11")]
  pub last_heartbeat: i64,
  /// Whether the store is physically destroyed.
  #[prost(bool, tag = "12")]
  pub physically_destroyed: bool,
  /// Newer lifecycle state replacing [`Store::state`].
  #[prost(enumeration = "NodeState", tag = "13")]
  pub node_state: i32,
}

/// Configuration and data version of a region.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Message)]
pub struct RegionEpoch {
  /// Incremented on every configuration change.
  #[prost(uint64, tag = "1")]
  pub conf_ver: u64,
  /// Incremented on split or merge.
  #[prost(uint64, tag = "2")]
  pub version: u64,
}

/// One replica of a region.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Message)]
pub struct Peer {
  /// Peer identifier unique inside its region.
  #[prost(uint64, tag = "1")]
  pub id: u64,
  /// Store holding this peer.
  #[prost(uint64, tag = "2")]
  pub store_id: u64,
  /// Raft role.
  #[prost(enumeration = "PeerRole", tag = "3")]
  pub role: i32,
  /// Whether this peer is a witness.
  #[prost(bool, tag = "4")]
  pub is_witness: bool,
}

/// A region and the key range it owns.
#[derive(Clone, PartialEq, Message)]
pub struct Region {
  /// Region identifier.
  #[prost(uint64, tag = "1")]
  pub id: u64,
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "2")]
  pub start_key: Vec<u8>,
  /// Exclusive end key.
  #[prost(bytes = "vec", tag = "3")]
  pub end_key: Vec<u8>,
  /// Region version.
  #[prost(message, optional, tag = "4")]
  pub region_epoch: Option<RegionEpoch>,
  /// Replicas of the region.
  #[prost(message, repeated, tag = "5")]
  pub peer_li: Vec<Peer>,
  /// Encryption metadata; opaque to the client.
  #[prost(bytes = "vec", tag = "6")]
  pub encryption_meta: Vec<u8>,
  /// Whether the region is being flashed back.
  #[prost(bool, tag = "7")]
  pub is_in_flashback: bool,
  /// Start timestamp of the running flashback.
  #[prost(uint64, tag = "8")]
  pub flashback_start_ts: u64,
}

/// Per-bucket statistics carried by [`Buckets`].
#[derive(Clone, PartialEq, Message)]
pub struct BucketStats {
  /// Bytes read per bucket.
  #[prost(uint64, repeated, tag = "1")]
  pub read_byte_li: Vec<u64>,
  /// Bytes written per bucket.
  #[prost(uint64, repeated, tag = "2")]
  pub write_byte_li: Vec<u64>,
  /// Read QPS per bucket.
  #[prost(uint64, repeated, tag = "3")]
  pub read_qps_li: Vec<u64>,
  /// Write QPS per bucket.
  #[prost(uint64, repeated, tag = "4")]
  pub write_qps_li: Vec<u64>,
  /// Keys read per bucket.
  #[prost(uint64, repeated, tag = "5")]
  pub read_key_li: Vec<u64>,
  /// Keys written per bucket.
  #[prost(uint64, repeated, tag = "6")]
  pub write_key_li: Vec<u64>,
}

/// Bucket boundaries of a region used for load-based splitting.
#[derive(Clone, PartialEq, Message)]
pub struct Buckets {
  /// Region the buckets belong to.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
  /// Version bumped when the boundaries change.
  #[prost(uint64, tag = "2")]
  pub version: u64,
  /// Bucket boundaries including the region start and end key.
  #[prost(bytes = "vec", repeated, tag = "3")]
  pub key_li: Vec<Vec<u8>>,
  /// Per-bucket statistics.
  #[prost(message, optional, tag = "4")]
  pub stat: Option<BucketStats>,
  /// Statistics collection period in milliseconds.
  #[prost(uint64, tag = "5")]
  pub period_in_ms: u64,
}
