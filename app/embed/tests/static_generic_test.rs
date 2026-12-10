//! Static generic exports of the embedded assembly.
//!
//! The suite builds a MariaDB listener over `MockTiKvClient` through the
//! `anydb` facade and verifies the static CDC and runtime aliases are exported.

use std::{any::type_name, rc::Rc};

use anydb::{
  AnyDbInstance, CdcFactory, CdcFeedSpi, ClusterRuntimeOf, EmbedReplBackend, EmbedSqlSession,
  KeyspaceSetOf, PgTenantAuth, mariadb_server, runtime::FeedKind,
};
use anydb_kv::{MockCluster, MockTiKvClient, TikvCluster};
use anydb_mariadb_server::{MariaDbAuth, MariaDbServer, MariaDbTenantStore, engine::MariaDbEngine};
use anydb_tenant::TiKvTenantStore;

/// Compile-time proof that a feed body satisfies the exported seam.
fn assert_feed<S: CdcFeedSpi>() {}

#[test]
fn facade_exports_static_generic_seams() {
  let _ = type_name::<ClusterRuntimeOf<TikvCluster>>();
  let _ = type_name::<KeyspaceSetOf<TikvCluster>>();
  let _: Option<CdcFactory<MockTiKvClient>> = None;
  let _ = assert_feed::<FeedKind> as fn();
}

#[test]
fn facade_builds_mariadb_server_over_the_simulator() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace");
  let catalog_client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let auto_client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let engine: MariaDbEngine<MockTiKvClient> =
    MariaDbEngine::try_from_backend(catalog_client, auto_client).expect("static generic engine");
  let tenant_store: MariaDbTenantStore<MockTiKvClient> =
    TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
  let auth = MariaDbAuth::with_tikv_node(4, tenant_store, 1, 0).expect("static generic auth");
  let server: MariaDbServer<MockTiKvClient> = mariadb_server(auth).with_engine(Rc::new(engine));
  let _ = server.hook();
}

#[test]
fn facade_exports_generic_engine_handles() {
  let _: Option<EmbedSqlSession<MockTiKvClient>> = None;
  let _: Option<PgTenantAuth<MockTiKvClient>> = None;
  let _: Option<EmbedReplBackend<MockTiKvClient>> = None;
  let _: Option<AnyDbInstance<MockTiKvClient, FeedKind>> = None;
}
