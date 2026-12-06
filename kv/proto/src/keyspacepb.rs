//! Keyspace messages mirrored from `keyspacepb.proto` of kvproto
//! `08fddd37b0f5526219ac9730c51d4689cf3b6d33`.
//!
//! Keyspaces are an independent service: creation happens through the PD HTTP
//! API v2, so this module exposes only the `LoadKeyspace` gRPC call.

use std::collections::BTreeMap;

use prost::Message;

use crate::pdpb::{RequestHeader, ResponseHeader};

/// Lifecycle state of a keyspace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum KeyspaceState {
  /// Keyspace accepts requests.
  Enabled = 0,
  /// Keyspace is disabled.
  Disabled = 1,
  /// Keyspace is archived and read only.
  Archived = 2,
  /// Keyspace was removed.
  Tombstone = 3,
}

/// Metadata of one keyspace.
#[derive(Clone, PartialEq, Message)]
pub struct KeyspaceMeta {
  /// Keyspace identifier; zero addresses the default keyspace.
  #[prost(uint32, optional, tag = "1")]
  pub id: Option<u32>,
  /// Keyspace name.
  #[prost(string, tag = "2")]
  pub name: String,
  /// Lifecycle state.
  #[prost(enumeration = "KeyspaceState", tag = "3")]
  pub state: i32,
  /// Creation timestamp.
  #[prost(int64, tag = "4")]
  pub created_at: i64,
  /// Timestamp of the last state change.
  #[prost(int64, tag = "5")]
  pub state_changed_at: i64,
  /// Per-keyspace configuration.
  #[prost(btree_map = "string, string", tag = "7")]
  pub config: BTreeMap<String, String>,
}

/// Load one keyspace by name.
#[derive(Clone, PartialEq, Message)]
pub struct LoadKeyspaceRequest {
  /// Request header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<RequestHeader>,
  /// Keyspace name.
  #[prost(string, tag = "2")]
  pub name: String,
}

/// Result of [`LoadKeyspaceRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct LoadKeyspaceResponse {
  /// Response header.
  #[prost(message, optional, tag = "1")]
  pub header: Option<ResponseHeader>,
  /// Loaded keyspace.
  #[prost(message, optional, tag = "2")]
  pub keyspace: Option<KeyspaceMeta>,
}
