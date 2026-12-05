//! Placement driver messages mirrored from `pdpb.proto` of kvproto
//! `08fddd37b0f5526219ac9730c51d4689cf3b6d33`.
//!
//! GC safe points expose the PD 9 barrier API alongside the legacy API v2
//! calls; the removed v1 messages are intentionally absent.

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
  pub suffix_bits: u32,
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
  pub need_buckets: bool,
}

/// Look a region up by identifier.
#[derive(Clone, PartialEq, Message)]
pub struct GetRegionByIdRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Region identifier.
  #[prost(uint64, tag = "2")]
  pub region_id: u64,
  /// Include bucket boundaries.
  #[prost(bool, tag = "3")]
  pub need_buckets: bool,
}

/// One peer and how long it has been down.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct PeerStats {
  /// Peer metadata.
  #[prost(message, optional, tag = "1")]
  pub peer: Option<metapb::Peer>,
  /// Seconds the peer has been unreachable.
  #[prost(uint64, tag = "2")]
  pub down_seconds: u64,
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
  pub buckets: Option<metapb::Buckets>,
}

/// Scan regions in key order.
#[derive(Clone, PartialEq, Message)]
pub struct ScanRegionsRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "2")]
  pub start_key: Vec<u8>,
  /// Maximum number of regions; non-positive means no limit.
  #[prost(int32, tag = "3")]
  pub limit: i32,
  /// Exclusive end key; empty means positive infinity.
  #[prost(bytes = "vec", tag = "4")]
  pub end_key: Vec<u8>,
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
  pub buckets: Option<metapb::Buckets>,
}

/// Result of [`ScanRegionsRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct ScanRegionsResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Region metadata kept for older clients.
  #[prost(message, repeated, tag = "2")]
  pub region_meta_li: Vec<metapb::Region>,
  /// Leaders kept for older clients.
  #[prost(message, repeated, tag = "3")]
  pub leader_li: Vec<metapb::Peer>,
  /// Extended region entries.
  #[prost(message, repeated, tag = "4")]
  pub region_li: Vec<PdRegion>,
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
  pub need_buckets: bool,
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
  pub exclude_tombstone_stores: bool,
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

/// Read the GC safe point of a keyspace.
#[derive(Clone, PartialEq, Message)]
pub struct GetGcSafePointV2Request {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Keyspace identifier.
  #[prost(uint32, tag = "2")]
  pub keyspace_id: u32,
}

/// Result of [`GetGcSafePointV2Request`].
#[derive(Clone, PartialEq, Message)]
pub struct GetGcSafePointV2Response {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Current safe point.
  #[prost(uint64, tag = "2")]
  pub safe_point: u64,
}

/// Advance the GC safe point of a keyspace.
#[derive(Clone, PartialEq, Message)]
pub struct UpdateGcSafePointV2Request {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Keyspace identifier.
  #[prost(uint32, tag = "2")]
  pub keyspace_id: u32,
  /// New safe point.
  #[prost(uint64, tag = "3")]
  pub safe_point: u64,
}

/// Result of [`UpdateGcSafePointV2Request`].
#[derive(Clone, PartialEq, Message)]
pub struct UpdateGcSafePointV2Response {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Safe point after the update.
  #[prost(uint64, tag = "2")]
  pub new_safe_point: u64,
}

/// Register a service safe point with a TTL.
#[derive(Clone, PartialEq, Message)]
pub struct UpdateServiceSafePointV2Request {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Keyspace identifier.
  #[prost(uint32, tag = "2")]
  pub keyspace_id: u32,
  /// Service identifier, for example `ks7_backup`.
  #[prost(bytes = "vec", tag = "3")]
  pub service_id: Vec<u8>,
  /// Requested safe point.
  #[prost(uint64, tag = "4")]
  pub safe_point: u64,
  /// Seconds before the entry expires; negative removes it.
  #[prost(int64, tag = "5")]
  pub ttl: i64,
}

/// Result of [`UpdateServiceSafePointV2Request`].
#[derive(Clone, PartialEq, Message)]
pub struct UpdateServiceSafePointV2Response {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Service identifier.
  #[prost(bytes = "vec", tag = "2")]
  pub service_id: Vec<u8>,
  /// TTL actually stored.
  #[prost(int64, tag = "3")]
  pub ttl: i64,
  /// Minimum safe point across every service.
  #[prost(uint64, tag = "4")]
  pub min_safe_point: u64,
}

/// Keyspace a GC request applies to.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct KeyspaceScope {
  /// Keyspace identifier.
  #[prost(uint32, tag = "1")]
  pub keyspace_id: u32,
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

/// Advance the GC safe point of a keyspace.
#[derive(Clone, PartialEq, Message)]
pub struct AdvanceGcSafePointRequest {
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

/// Result of [`AdvanceGcSafePointRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct AdvanceGcSafePointResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Safe point before the update.
  #[prost(uint64, tag = "2")]
  pub old_gc_safe_point: u64,
  /// Safe point after the update.
  #[prost(uint64, tag = "3")]
  pub new_gc_safe_point: u64,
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

/// Read the GC state of every keyspace.
#[derive(Clone, PartialEq, Message)]
pub struct GetAllKeyspacesGcStatesRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
}

/// Result of [`GetAllKeyspacesGcStatesRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct GetAllKeyspacesGcStatesResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// GC states in keyspace order.
  #[prost(message, repeated, tag = "2")]
  pub gc_state_li: Vec<GcState>,
}

/// Ask for the minimum timestamp of the cluster.
#[derive(Clone, PartialEq, Message)]
pub struct GetMinTsRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
}

/// Result of [`GetMinTsRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct GetMinTsResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Minimum timestamp of the cluster.
  #[prost(message, optional, tag = "2")]
  pub timestamp: Option<Timestamp>,
}
