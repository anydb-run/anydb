//! Resource manager messages mirrored from `resource_manager.proto` of kvproto
//! `08fddd37b0f5526219ac9730c51d4689cf3b6d33`.
//!
//! Only the read contract used to verify that a configured TiKV resource group
//! exists is modelled. Unknown response fields are ignored by `prost`, so the
//! omitted statistics and settings fields never affect this call.

use prost::Message;

/// Versioned keyspace identifier wrapper.
///
/// Omitting the wrapper targets the null keyspace, which is where cluster-wide
/// resource groups live.
#[derive(Clone, PartialEq, Message)]
pub struct KeyspaceIdValue {
  /// API v2 keyspace identifier; zero is a valid identifier.
  #[prost(uint32, optional, tag = "1")]
  pub value: Option<u32>,
}

/// Resource group summary.
#[derive(Clone, PartialEq, Message)]
pub struct ResourceGroup {
  /// Resource group name.
  #[prost(string, tag = "1")]
  pub name: String,
}

/// Business error returned inside a resource manager response.
#[derive(Clone, PartialEq, Message)]
pub struct Error {
  /// Human readable diagnostic.
  #[prost(string, tag = "1")]
  pub message: String,
}

/// Query one resource group by name.
#[derive(Clone, PartialEq, Message)]
pub struct GetResourceGroupRequest {
  /// Resource group name.
  #[prost(string, tag = "1")]
  pub resource_group_name: String,
  /// Whether RU statistics are requested.
  #[prost(bool, tag = "2")]
  pub with_ru_stats: bool,
  /// Optional keyspace scope.
  #[prost(message, optional, tag = "3")]
  pub keyspace_id: Option<KeyspaceIdValue>,
}

/// Result of [`GetResourceGroupRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct GetResourceGroupResponse {
  /// Business error.
  #[prost(message, optional, tag = "1")]
  pub error: Option<Error>,
  /// Requested resource group.
  #[prost(message, optional, tag = "2")]
  pub group: Option<ResourceGroup>,
}
