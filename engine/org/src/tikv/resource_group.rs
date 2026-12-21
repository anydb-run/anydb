//! Resource group binding of the org control-plane store.
//!
//! The org control plane is internal maintenance traffic, so a caller may pin
//! its client to the configured internal resource group. There is deliberately
//! no per-request override: only server configuration selects the group.

use anydb_kv::{KvClient, TiKvClient};

use super::{OrgMetaRecorder, TiKvOrgStore};

/// Client that can be rebound to one default TiKV resource group.
pub trait ResourceGroupClient: KvClient {
  /// Returns an equivalent client whose requests carry `resource_group`.
  fn with_resource_group(self, resource_group: &str) -> Self;
}

impl ResourceGroupClient for TiKvClient {
  fn with_resource_group(self, resource_group: &str) -> Self {
    TiKvClient::with_resource_group(self, resource_group)
  }
}

impl<B: ResourceGroupClient, R: OrgMetaRecorder> TiKvOrgStore<B, R> {
  /// Pins every request of this store to `resource_group`.
  ///
  /// Empty names are normalized by the underlying client; callers pass the
  /// already validated internal resource group of the server configuration.
  #[must_use]
  pub fn with_resource_group(self, resource_group: &str) -> Self {
    let Self {
      backend,
      meta_usage,
    } = self;
    Self {
      backend: backend.with_resource_group(resource_group),
      meta_usage,
    }
  }
}
