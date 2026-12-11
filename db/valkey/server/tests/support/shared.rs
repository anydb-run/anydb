//! One deterministic simulation cluster shared by several Valkey peers.

use std::rc::Rc;

use anydb_base::KeyspaceId;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tenant::TiKvTenantStore;
use anydb_valkey_server::{ValkeyAuthPlane, ValkeyServer, ValkeyTenantStore};
use anydb_valkey_store::ValkeyKeyspace;

/// Process-local shared simulator storage handle for multi-peer HA suites.
#[derive(Clone)]
pub struct SharedMockValkey {
  cluster: MockCluster,
  keyspace_id: KeyspaceId,
}

impl Default for SharedMockValkey {
  fn default() -> Self {
    Self::new()
  }
}

impl SharedMockValkey {
  /// Allocates a fresh in-memory cluster holding a default Valkey keyspace.
  #[must_use]
  pub fn new() -> Self {
    let cluster = MockCluster::new();
    let meta = cluster.add_keyspace("valkey");
    let raw_id = meta.id.unwrap_or(1).max(1);
    let keyspace_id = KeyspaceId::new(raw_id.min(0x00FF_FFFF)).unwrap_or_default();
    Self {
      cluster,
      keyspace_id,
    }
  }

  /// Borrows the underlying shared simulator cluster.
  #[must_use]
  pub fn cluster(&self) -> &MockCluster {
    &self.cluster
  }

  /// Builds one data client over this shared cluster.
  #[must_use]
  pub fn data_client(&self, prefix: &str) -> MockTiKvClient {
    MockTiKvClient::new(
      self.cluster.clone(),
      KeyspaceCodec::new(self.keyspace_id, prefix),
    )
  }

  /// Builds the tenant control-plane store over this shared cluster.
  #[must_use]
  pub fn tenant_store(&self, prefix: &str) -> ValkeyTenantStore<MockTiKvClient> {
    TiKvTenantStore::new(MockTiKvClient::new(
      self.cluster.clone(),
      KeyspaceCodec::new(self.keyspace_id, prefix),
    ))
  }

  /// Builds a server over `auth` bound to this shared data keyspace.
  #[must_use]
  pub fn attach(
    &self,
    auth: Rc<ValkeyAuthPlane<MockTiKvClient>>,
    prefix: &str,
  ) -> ValkeyServer<MockTiKvClient> {
    ValkeyServer::new(
      auth,
      MockTiKvClient::new(
        self.cluster.clone(),
        KeyspaceCodec::new(self.keyspace_id, prefix),
      ),
      ValkeyKeyspace::new(self.keyspace_id, prefix),
    )
  }
}
