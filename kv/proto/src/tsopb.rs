//! Timestamp oracle microservice messages mirrored from `tsopb.proto`.

use prost::Message;

use crate::pdpb;

/// Request metadata sent to a TSO microservice.
#[derive(Clone, PartialEq, Message)]
pub struct RequestHeader {
  /// Target cluster.
  #[prost(uint64, tag = "1")]
  pub cluster_id: u64,
  /// Sender identifier.
  #[prost(uint64, tag = "2")]
  pub sender_id: u64,
  /// Keyspace identifier when present.
  #[prost(uint32, optional, tag = "3")]
  pub keyspace_id: Option<u32>,
  /// Keyspace group identifier.
  #[prost(uint32, tag = "4")]
  pub keyspace_group_id: u32,
  /// Expected serving node identifier.
  #[prost(string, tag = "5")]
  pub callee_id: String,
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
  /// Cluster is already bootstrapped.
  AlreadyBootstrapped = 3,
  /// Value is invalid.
  InvalidValue = 4,
  /// Client and server cluster identifiers differ.
  ClusterMismatched = 5,
}

/// TSO microservice error payload.
#[derive(Clone, PartialEq, Message)]
pub struct Error {
  /// Status code.
  #[prost(enumeration = "ErrorType", tag = "1")]
  pub r#type: i32,
  /// Human readable detail.
  #[prost(string, tag = "2")]
  pub message: String,
}

/// Response metadata returned by a TSO microservice.
#[derive(Clone, PartialEq, Message)]
pub struct ResponseHeader {
  /// Cluster identifier.
  #[prost(uint64, tag = "1")]
  pub cluster_id: u64,
  /// Error carried by the response.
  #[prost(message, optional, tag = "2")]
  pub error: Option<Error>,
  /// Keyspace identifier when present.
  #[prost(uint32, optional, tag = "3")]
  pub keyspace_id: Option<u32>,
  /// Keyspace group identifier.
  #[prost(uint32, tag = "4")]
  pub keyspace_group_id: u32,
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
  pub timestamp: Option<pdpb::Timestamp>,
}

/// One TSO participant endpoint.
#[derive(Clone, PartialEq, Message)]
pub struct Participant {
  /// Participant name.
  #[prost(string, tag = "1")]
  pub name: String,
  /// Participant identifier.
  #[prost(uint64, tag = "2")]
  pub id: u64,
  /// Advertised listen URLs.
  #[prost(string, repeated, tag = "3")]
  pub listen_url_li: Vec<String>,
}

/// One member of a keyspace group.
#[derive(Clone, PartialEq, Message)]
pub struct KeyspaceGroupMember {
  /// Serving gRPC address.
  #[prost(string, tag = "1")]
  pub address: String,
  /// Whether this member currently serves as primary.
  #[prost(bool, tag = "2")]
  pub is_primary: bool,
}

/// Split state of a keyspace group.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct SplitState {
  /// Source group of an in-progress split.
  #[prost(uint32, tag = "1")]
  pub split_source: u32,
}

/// Keyspace group metadata.
#[derive(Clone, PartialEq, Message)]
pub struct KeyspaceGroup {
  /// Group identifier.
  #[prost(uint32, tag = "1")]
  pub id: u32,
  /// User kind tag.
  #[prost(string, tag = "2")]
  pub user_kind: String,
  /// Split state when the group is splitting.
  #[prost(message, optional, tag = "3")]
  pub split_state: Option<SplitState>,
  /// Serving members.
  #[prost(message, repeated, tag = "4")]
  pub member_li: Vec<KeyspaceGroupMember>,
}

/// Ask a TSO server which keyspace group serves one keyspace.
#[derive(Clone, PartialEq, Message)]
pub struct FindGroupByKeyspaceIDRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Keyspace identifier.
  #[prost(uint32, optional, tag = "2")]
  pub keyspace_id: Option<u32>,
  /// Last observed keyspace group metadata revision.
  #[prost(uint64, tag = "3")]
  pub mod_revision: u64,
}

/// Result of [`FindGroupByKeyspaceIDRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct FindGroupByKeyspaceIDResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Keyspace group serving the keyspace.
  #[prost(message, optional, tag = "2")]
  pub keyspace_group: Option<KeyspaceGroup>,
  /// Current keyspace group metadata revision.
  #[prost(uint64, tag = "3")]
  pub mod_revision: u64,
}

/// Ask one TSO server for its minimum timestamp.
#[derive(Clone, PartialEq, Message)]
pub struct GetMinTsRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Data center location hint.
  #[prost(string, tag = "2")]
  pub dc_location: String,
}

/// Result of [`GetMinTsRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct GetMinTsResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Minimum timestamp served by this node.
  #[prost(message, optional, tag = "2")]
  pub timestamp: Option<pdpb::Timestamp>,
  /// Number of keyspace groups served as primary by this node.
  #[prost(uint32, tag = "3")]
  pub keyspace_groups_serving: u32,
  /// Total number of keyspace groups.
  #[prost(uint32, tag = "4")]
  pub keyspace_groups_total: u32,
}
