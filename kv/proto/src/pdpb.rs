//! Placement driver messages mirrored from `pdpb.proto` of kvproto
//! `08fddd37b0f5526219ac9730c51d4689cf3b6d33`.
//!
//! GC safe points expose only the PD 9 GC barrier API; the removed v1 and v2
//! safe-point messages are intentionally absent.

use std::collections::BTreeMap;

use prost::Message;

use crate::metapb;

/// Request metadata sent to PD.
#[derive(Clone, PartialEq, Message)]
pub struct RequestHeader {
  /// Target cluster.
  #[prost(uint64, tag = "1")]
  pub cluster_id: u64,
  /// Sender member id.
  #[prost(uint64, tag = "2")]
  pub sender_id: u64,
  /// Caller identifier such as `tikv` or `tidb`.
  #[prost(string, tag = "3")]
  pub caller_id: String,
  /// Caller component such as `ddl` or `optimizer`.
  #[prost(string, tag = "4")]
  pub caller_component: String,
}

/// Status codes carried by [`ResponseHeader`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ErrorType {
  /// No error.
  Ok = 0,
  /// Unknown failure.
  Unknown = 1,
  /// Cluster is not bootstrapped.
  NotBootstrapped = 2,
  /// Store is a tombstone.
  StoreTombstone = 3,
  /// Cluster is already bootstrapped.
  AlreadyBootstrapped = 4,
  /// Client and server versions are incompatible.
  IncompatibleVersion = 5,
  /// Region was not found.
  RegionNotFound = 6,
  /// Global configuration was not found.
  GlobalConfigNotFound = 7,
  /// Entry already exists.
  DuplicatedEntry = 8,
  /// Entry does not exist.
  EntryNotFound = 9,
  /// Value is invalid.
  InvalidValue = 10,
  /// Required revision was compacted.
  DataCompacted = 11,
  /// Returned regions do not cover the requested range.
  RegionsNotContainAllKeyRange = 12,
}

/// PD response error.
#[derive(Clone, PartialEq, Message)]
pub struct Error {
  /// Status code.
  #[prost(enumeration = "ErrorType", tag = "1")]
  pub r#type: i32,
  /// Human readable detail.
  #[prost(string, tag = "2")]
  pub message: String,
}

/// Response metadata returned by PD.
#[derive(Clone, PartialEq, Message)]
pub struct ResponseHeader {
  /// Cluster identifier.
  #[prost(uint64, tag = "1")]
  pub cluster_id: u64,
  /// Error carried by the response.
  #[prost(message, optional, tag = "2")]
  pub error: Option<Error>,
}

/// Physical and logical timestamp allocated by PD.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct Timestamp {
  /// Physical milliseconds.
  #[prost(int64, tag = "1")]
  pub physical: i64,
  /// Logical counter.
  #[prost(int64, tag = "2")]
  pub logical: i64,
  /// Suffix bits reserved for global distinction.
  #[prost(uint32, tag = "3")]
  pub suffix_bit: u32,
}

/// Request a batch of timestamps over the TSO stream.
#[derive(Clone, PartialEq, Message)]
pub struct TsoRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Number of timestamps requested.
  #[prost(uint32, tag = "2")]
  pub count: u32,
  /// Data center location hint.
  #[prost(string, tag = "3")]
  pub dc_location: String,
}

/// Timestamps returned for one [`TsoRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct TsoResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Number of timestamps in this response.
  #[prost(uint32, tag = "2")]
  pub count: u32,
  /// Latest timestamp of the batch.
  #[prost(message, optional, tag = "3")]
  pub timestamp: Option<Timestamp>,
}

/// PD member metadata.
#[derive(Clone, PartialEq, Message)]
pub struct Member {
  /// Member name.
  #[prost(string, tag = "1")]
  pub name: String,
  /// Member identifier.
  #[prost(uint64, tag = "2")]
  pub member_id: u64,
  /// Peer URLs.
  #[prost(string, repeated, tag = "3")]
  pub peer_url_li: Vec<String>,
  /// Client URLs.
  #[prost(string, repeated, tag = "4")]
  pub client_url_li: Vec<String>,
  /// Leader election priority.
  #[prost(int32, tag = "5")]
  pub leader_priority: i32,
  /// Deployment path.
  #[prost(string, tag = "6")]
  pub deploy_path: String,
  /// Binary version.
  #[prost(string, tag = "7")]
  pub binary_version: String,
  /// Git commit.
  #[prost(string, tag = "8")]
  pub git_hash: String,
  /// Data center location.
  #[prost(string, tag = "9")]
  pub dc_location: String,
}

/// Ask PD for its members.
#[derive(Clone, PartialEq, Message)]
pub struct GetMembersRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
}

/// Result of [`GetMembersRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct GetMembersResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Known members.
  #[prost(message, repeated, tag = "2")]
  pub member_li: Vec<Member>,
  /// Current leader.
  #[prost(message, optional, tag = "3")]
  pub leader: Option<Member>,
  /// Current etcd leader.
  #[prost(message, optional, tag = "4")]
  pub etcd_leader: Option<Member>,
  /// TSO allocator leaders keyed by group name.
  #[prost(btree_map = "string, message", tag = "5")]
  pub tso_allocator_leader: BTreeMap<String, Member>,
}

/// Service mode reported by PD 9.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ServiceMode {
  /// No service mode was reported.
  UnknownSvcMode = 0,
  /// PD serves every control-plane endpoint itself.
  PdSvcMode = 1,
  /// Region routing and TSO are served by independent microservices.
  ApiSvcMode = 2,
}

/// Ask one PD member for its service mode and advertised microservice URLs.
#[derive(Clone, PartialEq, Message)]
pub struct GetClusterInfoRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
}

/// Result of [`GetClusterInfoRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct GetClusterInfoResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Service modes in preference order.
  #[prost(enumeration = "ServiceMode", repeated, tag = "2")]
  pub service_mode_li: Vec<i32>,
  /// TSO microservice endpoints registered with this PD cluster.
  #[prost(string, repeated, tag = "3")]
  pub tso_url_li: Vec<String>,
}

/// Region metadata and health returned by `QueryRegion`.
#[derive(Clone, PartialEq, Message)]
pub struct RegionResponse {
  /// Region metadata.
  #[prost(message, optional, tag = "1")]
  pub region: Option<metapb::Region>,
  /// Current leader.
  #[prost(message, optional, tag = "2")]
  pub leader: Option<metapb::Peer>,
  /// Peers the leader considers down.
  #[prost(message, repeated, tag = "3")]
  pub down_peer_li: Vec<PeerStats>,
  /// Peers that are not working followers.
  #[prost(message, repeated, tag = "4")]
  pub pending_peer_li: Vec<metapb::Peer>,
  /// Bucket boundaries when requested.
  #[prost(message, optional, tag = "5")]
  pub bucket: Option<metapb::Buckets>,
}

/// One bidirectional `QueryRegion` request frame.
#[derive(Clone, PartialEq, Message)]
pub struct QueryRegionRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Include bucket boundaries in the response.
  #[prost(bool, tag = "2")]
  pub need_bucket: bool,
  /// Region identifiers to query.
  #[prost(uint64, repeated, tag = "3")]
  pub id_li: Vec<u64>,
  /// Encoded physical keys to locate.
  #[prost(bytes = "vec", repeated, tag = "4")]
  pub key_li: Vec<Vec<u8>>,
  /// Encoded physical keys whose predecessor region is requested.
  #[prost(bytes = "vec", repeated, tag = "5")]
  pub prev_key_li: Vec<Vec<u8>>,
}

/// Result of one [`QueryRegionRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct QueryRegionResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Region identifiers corresponding to `key_li`.
  #[prost(uint64, repeated, tag = "2")]
  pub key_id_map: Vec<u64>,
  /// Region identifiers corresponding to `prev_key_li`.
  #[prost(uint64, repeated, tag = "3")]
  pub prev_key_id_map: Vec<u64>,
  /// Regions keyed by identifier.
  #[prost(btree_map = "uint64, message", tag = "4")]
  pub regions_by_id: BTreeMap<u64, RegionResponse>,
}

/// Look a region up by key.
#[derive(Clone, PartialEq, Message)]
pub struct GetRegionRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Key to locate.
  #[prost(bytes = "vec", tag = "2")]
  pub region_key: Vec<u8>,
  /// Include bucket boundaries.
  #[prost(bool, tag = "3")]
  pub need_bucket: bool,
}

/// One peer and how long it has been down.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct PeerStats {
  /// Peer metadata.
  #[prost(message, optional, tag = "1")]
  pub peer: Option<metapb::Peer>,
  /// Seconds the peer has been unreachable.
  #[prost(uint64, tag = "2")]
  pub down_second: u64,
}

/// Result of a region lookup.
#[derive(Clone, PartialEq, Message)]
pub struct GetRegionResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Region metadata.
  #[prost(message, optional, tag = "2")]
  pub region: Option<metapb::Region>,
  /// Current leader.
  #[prost(message, optional, tag = "3")]
  pub leader: Option<metapb::Peer>,
  /// Peers the leader considers down.
  #[prost(message, repeated, tag = "5")]
  pub down_peer_li: Vec<PeerStats>,
  /// Peers that are not working followers.
  #[prost(message, repeated, tag = "6")]
  pub pending_peer_li: Vec<metapb::Peer>,
  /// Bucket boundaries when requested.
  #[prost(message, optional, tag = "7")]
  pub bucket: Option<metapb::Buckets>,
}

/// One region with leader and peer health.
#[derive(Clone, PartialEq, Message)]
pub struct PdRegion {
  /// Region metadata.
  #[prost(message, optional, tag = "1")]
  pub region: Option<metapb::Region>,
  /// Current leader.
  #[prost(message, optional, tag = "2")]
  pub leader: Option<metapb::Peer>,
  /// Peers the leader considers down.
  #[prost(message, repeated, tag = "3")]
  pub down_peer_li: Vec<PeerStats>,
  /// Peers that are not working followers.
  #[prost(message, repeated, tag = "4")]
  pub pending_peer_li: Vec<metapb::Peer>,
  /// Bucket boundaries when requested.
  #[prost(message, optional, tag = "5")]
  pub bucket: Option<metapb::Buckets>,
}

/// Key range of a batch scan.
#[derive(Clone, PartialEq, Message)]
pub struct PdKeyRange {
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "1")]
  pub start_key: Vec<u8>,
  /// Exclusive end key; empty means positive infinity.
  #[prost(bytes = "vec", tag = "2")]
  pub end_key: Vec<u8>,
}

/// Scan several ranges in one round trip.
#[derive(Clone, PartialEq, Message)]
pub struct BatchScanRegionsRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Include bucket boundaries.
  #[prost(bool, tag = "2")]
  pub need_bucket: bool,
  /// Ordered key ranges.
  #[prost(message, repeated, tag = "3")]
  pub range_li: Vec<PdKeyRange>,
  /// Maximum number of regions.
  #[prost(int32, tag = "4")]
  pub limit: i32,
  /// Require the response to cover every requested range.
  #[prost(bool, tag = "5")]
  pub contain_all_key_range: bool,
}

/// Result of [`BatchScanRegionsRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct BatchScanRegionsResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Regions covering the requested ranges.
  #[prost(message, repeated, tag = "2")]
  pub region_li: Vec<PdRegion>,
}

/// Look a store up by identifier.
#[derive(Clone, PartialEq, Message)]
pub struct GetStoreRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Store identifier.
  #[prost(uint64, tag = "2")]
  pub store_id: u64,
}

/// Result of [`GetStoreRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct GetStoreResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Store metadata.
  #[prost(message, optional, tag = "2")]
  pub store: Option<metapb::Store>,
}

/// List every store.
#[derive(Clone, PartialEq, Message)]
pub struct GetAllStoresRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Omit tombstone stores.
  #[prost(bool, tag = "2")]
  pub exclude_tombstone_store: bool,
}

/// Result of [`GetAllStoresRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct GetAllStoresResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Known stores.
  #[prost(message, repeated, tag = "2")]
  pub store_li: Vec<metapb::Store>,
}

/// Keyspace a GC request applies to.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct KeyspaceScope {
  /// Keyspace identifier; zero addresses the default keyspace.
  #[prost(uint32, optional, tag = "1")]
  pub keyspace_id: Option<u32>,
}

/// One GC barrier installed on a keyspace.
#[derive(Clone, PartialEq, Message)]
pub struct GcBarrierInfo {
  /// Caller chosen barrier identifier.
  #[prost(string, tag = "1")]
  pub barrier_id: String,
  /// Safe point the barrier protects.
  #[prost(uint64, tag = "2")]
  pub barrier_ts: u64,
  /// Seconds before the barrier expires.
  #[prost(int64, tag = "3")]
  pub ttl_second: i64,
}

/// GC state of one keyspace.
#[derive(Clone, PartialEq, Message)]
pub struct GcState {
  /// Keyspace the state belongs to.
  #[prost(message, optional, tag = "1")]
  pub keyspace_scope: Option<KeyspaceScope>,
  /// Whether the keyspace has its own GC safe point.
  #[prost(bool, tag = "2")]
  pub is_keyspace_level_gc: bool,
  /// Transaction safe point.
  #[prost(uint64, tag = "3")]
  pub txn_safe_point: u64,
  /// GC safe point.
  #[prost(uint64, tag = "4")]
  pub gc_safe_point: u64,
  /// Installed barriers.
  #[prost(message, repeated, tag = "5")]
  pub gc_barrier_li: Vec<GcBarrierInfo>,
}

/// Read the GC state of one keyspace.
#[derive(Clone, PartialEq, Message)]
pub struct GetGcStateRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Keyspace scope.
  #[prost(message, optional, tag = "2")]
  pub keyspace_scope: Option<KeyspaceScope>,
}

/// Result of [`GetGcStateRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct GetGcStateResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// GC state of the keyspace.
  #[prost(message, optional, tag = "2")]
  pub gc_state: Option<GcState>,
}

/// Install or replace one GC barrier.
#[derive(Clone, PartialEq, Message)]
pub struct SetGcBarrierRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Keyspace scope.
  #[prost(message, optional, tag = "2")]
  pub keyspace_scope: Option<KeyspaceScope>,
  /// Barrier identifier.
  #[prost(string, tag = "3")]
  pub barrier_id: String,
  /// Safe point the barrier protects.
  #[prost(uint64, tag = "4")]
  pub barrier_ts: u64,
  /// Seconds before the barrier expires.
  #[prost(int64, tag = "5")]
  pub ttl_second: i64,
}

/// Result of [`SetGcBarrierRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct SetGcBarrierResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Barrier after the update.
  #[prost(message, optional, tag = "2")]
  pub new_barrier_info: Option<GcBarrierInfo>,
}

/// Remove one GC barrier.
#[derive(Clone, PartialEq, Message)]
pub struct DeleteGcBarrierRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Keyspace scope.
  #[prost(message, optional, tag = "2")]
  pub keyspace_scope: Option<KeyspaceScope>,
  /// Barrier identifier.
  #[prost(string, tag = "3")]
  pub barrier_id: String,
}

/// Result of [`DeleteGcBarrierRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct DeleteGcBarrierResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Barrier that was removed.
  #[prost(message, optional, tag = "2")]
  pub deleted_barrier_info: Option<GcBarrierInfo>,
}

/// Advance the transaction safe point of a keyspace.
#[derive(Clone, PartialEq, Message)]
pub struct AdvanceTxnSafePointRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Keyspace scope.
  #[prost(message, optional, tag = "2")]
  pub keyspace_scope: Option<KeyspaceScope>,
  /// Requested safe point.
  #[prost(uint64, tag = "3")]
  pub target: u64,
}

/// Result of [`AdvanceTxnSafePointRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct AdvanceTxnSafePointResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Safe point before the update.
  #[prost(uint64, tag = "2")]
  pub old_txn_safe_point: u64,
  /// Safe point after the update.
  #[prost(uint64, tag = "3")]
  pub new_txn_safe_point: u64,
  /// Human readable reason when the safe point was not advanced.
  #[prost(string, tag = "4")]
  pub blocker_description: String,
}

/// Advance the physical GC safe point of a keyspace.
#[derive(Clone, PartialEq, Message)]
pub struct AdvanceGcSafePointRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Keyspace scope.
  #[prost(message, optional, tag = "2")]
  pub keyspace_scope: Option<KeyspaceScope>,
  /// Requested physical GC safe point.
  #[prost(uint64, tag = "3")]
  pub target: u64,
}

/// Result of [`AdvanceGcSafePointRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct AdvanceGcSafePointResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Physical GC safe point before the update.
  #[prost(uint64, tag = "2")]
  pub old_gc_safe_point: u64,
  /// Physical GC safe point after the update.
  #[prost(uint64, tag = "3")]
  pub new_gc_safe_point: u64,
}
