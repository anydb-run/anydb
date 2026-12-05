//! Change data capture messages mirrored from `cdcpb.proto` of kvproto
//! `08fddd37b0f5526219ac9730c51d4689cf3b6d33`.

use prost::Message;

use crate::{errorpb, kvrpcpb, metapb};

/// Identifier of the client in a CDC stream.
#[derive(Clone, PartialEq, Message)]
pub struct Header {
  /// TiKV cluster identifier.
  #[prost(uint64, tag = "1")]
  pub cluster_id: u64,
  /// TiCDC version, for example `9.0.0`.
  #[prost(string, tag = "2")]
  pub ticdc_version: String,
}

/// Key/value API family of a feed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum KvApi {
  /// TiDB transactional encoding.
  TiDb = 0,
  /// Raw KV encoding.
  RawKv = 1,
  /// Transactional KV encoding.
  TxnKv = 2,
}

/// Log entry kind of a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum EventType {
  /// Unknown entry kind.
  Unknown = 0,
  /// Prewrite lock.
  Prewrite = 1,
  /// Commit record.
  Commit = 2,
  /// Rollback record.
  Rollback = 3,
  /// Region initialized with committed data.
  Committed = 4,
  /// Region initialization marker.
  Initialized = 5,
}

/// Mutation kind of a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum OpType {
  /// Unknown mutation.
  Unknown = 0,
  /// Put or update.
  Put = 1,
  /// Delete.
  Delete = 2,
}

/// Transaction reference used by a long transaction event.
#[derive(Clone, PartialEq, Message)]
pub struct TxnInfo {
  /// Transaction start timestamp.
  #[prost(uint64, tag = "1")]
  pub start_ts: u64,
  /// Primary key of the transaction.
  #[prost(bytes = "vec", tag = "2")]
  pub primary: Vec<u8>,
}

/// Status of one transaction in a registration request.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct TxnStatus {
  /// Transaction start timestamp.
  #[prost(uint64, tag = "1")]
  pub start_ts: u64,
  /// Minimum commit timestamp.
  #[prost(uint64, tag = "2")]
  pub min_commit_ts: u64,
  /// Commit timestamp when committed.
  #[prost(uint64, tag = "3")]
  pub commit_ts: u64,
  /// Whether the transaction was rolled back.
  #[prost(bool, tag = "4")]
  pub is_rolled_back: bool,
}

/// One changed row.
#[derive(Clone, PartialEq, Message)]
pub struct EventRow {
  /// Transaction start timestamp.
  #[prost(uint64, tag = "1")]
  pub start_ts: u64,
  /// Commit timestamp.
  #[prost(uint64, tag = "2")]
  pub commit_ts: u64,
  /// Log entry kind.
  #[prost(enumeration = "EventType", tag = "3")]
  pub r#type: i32,
  /// Mutation kind.
  #[prost(enumeration = "OpType", tag = "4")]
  pub op_type: i32,
  /// Key bytes.
  #[prost(bytes = "vec", tag = "5")]
  pub key: Vec<u8>,
  /// Value bytes.
  #[prost(bytes = "vec", tag = "6")]
  pub value: Vec<u8>,
  /// Previous value bytes.
  #[prost(bytes = "vec", tag = "7")]
  pub old_value: Vec<u8>,
  /// Absolute expiry in Unix seconds for raw KV.
  #[prost(uint64, tag = "8")]
  pub expire_ts_unix_secs: u64,
  /// Source of the row.
  #[prost(uint64, tag = "9")]
  pub txn_source: u64,
  /// Pipelined DML generation.
  #[prost(uint64, tag = "10")]
  pub generation: u64,
}

/// Rows produced by one region observation.
#[derive(Clone, PartialEq, Message)]
pub struct EventEntries {
  /// Changed rows.
  #[prost(message, repeated, tag = "1")]
  pub entry_li: Vec<EventRow>,
}

/// Transactions involved in a long running event.
#[derive(Clone, PartialEq, Message)]
pub struct EventLongTxn {
  /// Referenced transactions.
  #[prost(message, repeated, tag = "1")]
  pub txn_info_li: Vec<TxnInfo>,
}

/// A duplicate registration request reached the same region.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct DuplicateRequest {
  /// Region that rejected the duplicate registration.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
}

/// The client and server protocol versions are incompatible.
#[derive(Clone, PartialEq, Message)]
pub struct Compatibility {
  /// Version the server requires.
  #[prost(string, tag = "1")]
  pub required_version: String,
}

/// The requested cluster identifier does not match the server cluster.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct ClusterIdMismatch {
  /// Cluster identifier of the server.
  #[prost(uint64, tag = "1")]
  pub current: u64,
  /// Cluster identifier carried by the request.
  #[prost(uint64, tag = "2")]
  pub request: u64,
}

/// A region feed is congested and drops events.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct Congested {
  /// Region that triggered the congestion.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
}

/// Region level failure delivered on an event feed.
#[derive(Clone, PartialEq, Message)]
pub struct Error {
  /// Leadership moved.
  #[prost(message, optional, boxed, tag = "1")]
  pub not_leader: Option<Box<errorpb::NotLeader>>,
  /// Region disappeared.
  #[prost(message, optional, boxed, tag = "2")]
  pub region_not_found: Option<Box<errorpb::RegionNotFound>>,
  /// Region metadata changed.
  #[prost(message, optional, boxed, tag = "3")]
  pub epoch_not_match: Option<Box<errorpb::EpochNotMatch>>,
  /// Registration was already served by this region.
  #[prost(message, optional, boxed, tag = "4")]
  pub duplicate_request: Option<Box<DuplicateRequest>>,
  /// Protocol version mismatch.
  #[prost(message, optional, boxed, tag = "5")]
  pub compatibility: Option<Box<Compatibility>>,
  /// Cluster identifier mismatch.
  #[prost(message, optional, boxed, tag = "6")]
  pub cluster_id_mismatch: Option<Box<ClusterIdMismatch>>,
  /// Store overloaded.
  #[prost(message, optional, boxed, tag = "7")]
  pub server_is_busy: Option<Box<errorpb::ServerIsBusy>>,
  /// Feed congestion.
  #[prost(message, optional, boxed, tag = "8")]
  pub congested: Option<Box<Congested>>,
}

/// Event delivered by a region feed.
#[derive(Clone, PartialEq, Message)]
pub struct Event {
  /// Region that produced the event.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
  /// Raft index of the event.
  #[prost(uint64, tag = "2")]
  pub index: u64,
  /// Registration the event belongs to.
  #[prost(uint64, tag = "7")]
  pub request_id: u64,
  /// Event payload.
  #[prost(oneof = "event::Body", tags = "3, 5, 6, 8")]
  pub body: Option<event::Body>,
}

/// Payload variants of [`Event`].
pub mod event {
  use prost::Oneof;

  use super::{Error, EventEntries, EventLongTxn};

  /// Event body.
  #[derive(Clone, PartialEq, Oneof)]
  pub enum Body {
    /// Changed rows.
    #[prost(message, tag = "3")]
    Entries(EventEntries),
    /// Region level failure.
    #[prost(message, tag = "5")]
    Error(Box<Error>),
    /// Deprecated resolved timestamp.
    #[prost(uint64, tag = "6")]
    ResolvedTs(u64),
    /// Long transaction references.
    #[prost(message, tag = "8")]
    LongTxn(EventLongTxn),
  }
}

/// Store level resolved timestamp.
#[derive(Clone, PartialEq, Message)]
pub struct ResolvedTs {
  /// Regions covered by this timestamp.
  #[prost(uint64, repeated, tag = "1")]
  pub region_li: Vec<u64>,
  /// Resolved timestamp.
  #[prost(uint64, tag = "2")]
  pub ts: u64,
  /// Registration the event belongs to.
  #[prost(uint64, tag = "3")]
  pub request_id: u64,
}

/// One message of a change data stream.
#[derive(Clone, PartialEq, Message)]
pub struct ChangeDataEvent {
  /// Region events.
  #[prost(message, repeated, tag = "1")]
  pub event_li: Vec<Event>,
  /// Store level resolved timestamp.
  #[prost(message, optional, tag = "2")]
  pub resolved_ts: Option<ResolvedTs>,
}

/// Empty registration marker.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct Register {}

/// Empty deregistration marker.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct Deregister {}

/// Transaction status notifications for a registration.
#[derive(Clone, PartialEq, Message)]
pub struct NotifyTxnStatus {
  /// Transaction statuses.
  #[prost(message, repeated, tag = "1")]
  pub txn_status_li: Vec<TxnStatus>,
}

/// One registration, deregistration or status notification.
#[derive(Clone, PartialEq, Message)]
pub struct ChangeDataRequest {
  /// Client identity.
  #[prost(message, optional, tag = "1")]
  pub header: Option<Header>,
  /// Subscribed region.
  #[prost(uint64, tag = "2")]
  pub region_id: u64,
  /// Region metadata version.
  #[prost(message, optional, tag = "3")]
  pub region_epoch: Option<metapb::RegionEpoch>,
  /// Start of the requested change stream.
  #[prost(uint64, tag = "4")]
  pub checkpoint_ts: u64,
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "5")]
  pub start_key: Vec<u8>,
  /// Exclusive end key.
  #[prost(bytes = "vec", tag = "6")]
  pub end_key: Vec<u8>,
  /// Registration identifier unique within the stream.
  #[prost(uint64, tag = "7")]
  pub request_id: u64,
  /// Extra operation requested from the feed.
  #[prost(enumeration = "kvrpcpb::ExtraOp", tag = "8")]
  pub extra_op: i32,
  /// Key/value API family.
  #[prost(enumeration = "KvApi", tag = "11")]
  pub kv_api: i32,
  /// Filter values written by CDC itself.
  #[prost(bool, tag = "12")]
  pub filter_loop: bool,
  /// Request payload.
  #[prost(oneof = "change_data_request::Request", tags = "9, 10, 13")]
  pub request: Option<change_data_request::Request>,
}

/// Payload variants of [`ChangeDataRequest`].
pub mod change_data_request {
  use prost::Oneof;

  use super::{Deregister, NotifyTxnStatus, Register};

  /// Registration command.
  #[derive(Clone, PartialEq, Oneof)]
  pub enum Request {
    /// Register a region feed.
    #[prost(message, tag = "9")]
    Register(Register),
    /// Notify pushed transaction statuses.
    #[prost(message, tag = "10")]
    NotifyTxnStatus(NotifyTxnStatus),
    /// Stop a region feed.
    #[prost(message, tag = "13")]
    Deregister(Deregister),
  }
}
