//! Simulator fixtures shared by the daemon suites.
//!
//! Every helper builds a real, statically dispatched engine over
//! [`anydb_kv_mock::MockTiKvClient`] and installs the simulator CDC body, so the
//! suites exercise the same generic listeners as production without a PD
//! connection.

use std::rc::Rc;

use anydb::{
  AnyDbBuilder, AnyDbInstance, EmbedReplBackend, EmbedSqlSession, EngineCtx, Error, PgTenantAuth,
  TikvOpener, cluster::EmbedClusterHook,
};
use anydb_base::{KeyspaceId, Tso};
use anydb_catalog::MeshLockWake;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_repl::PgReplService;
use anydb_pg_server::Server;
use anydb_runtime_mock::MockCdcFeed;
use anydb_srv::{
  error::Result as SvcResult,
  server::{ListenerHandle, ModuleCoreCtx, ModuleListener},
};

/// Engine context over the simulator client.
pub type MockEngine = EngineCtx<MockTiKvClient>;

/// Embedded instance over the simulator client and its CDC body.
pub type MockInstance = AnyDbInstance<MockTiKvClient, MockCdcFeed, MockCluster>;

/// Session opener over the simulator client.
pub type MockOpener = TikvOpener<MockTiKvClient, MockCdcFeed, MockCluster>;

/// Cluster hook over the simulator client.
pub type MockHook = EmbedClusterHook<MockTiKvClient, MockCdcFeed>;

/// PostgreSQL session server over the simulator client.
pub type MockServer = Server<
  EmbedSqlSession<MockTiKvClient>,
  PgReplService<EmbedReplBackend<MockTiKvClient, MockCdcFeed, MockCluster>>,
  PgTenantAuth<MockTiKvClient>,
  MockHook,
>;

/// Module listener that binds no additional engine.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoModuleListener;

impl ModuleListener for NoModuleListener {
  async fn spawn_li(&self, _ctx: ModuleCoreCtx<'_>) -> SvcResult<Vec<ListenerHandle>> {
    Ok(Vec::new())
  }
}

/// Resolves the configured keyspace, auto-creating it when requested.
fn resolve_keyspace(
  cluster: &MockCluster,
  name: &str,
  auto_create: bool,
) -> anydb::Result<KeyspaceCodec> {
  match cluster.codec(name) {
    Ok(codec) => Ok(codec),
    Err(err) if auto_create => {
      let meta = cluster.add_keyspace(name);
      let raw = meta.id.unwrap_or(1).max(1);
      let id = KeyspaceId::new(raw.min(0x00FF_FFFF))
        .map_err(|err| Error::Config(format!("invalid simulator keyspace id: {err}")))?;
      let _ = err;
      Ok(KeyspaceCodec::new(id, &meta.name))
    }
    Err(err) => Err(Error::Kv(err)),
  }
}

/// Builds one engine and its backing cluster.
pub fn engine_parts(cfg: &anydb::AnyDbConfig) -> anydb::Result<(MockEngine, MockCluster)> {
  let cluster = MockCluster::new();
  let codec = resolve_keyspace(&cluster, &cfg.keyspace, cfg.auto_create_keyspace)?;
  let engine = EngineCtx::from_backend(MockTiKvClient::new(cluster.clone(), codec), cfg)?;
  Ok((engine, cluster))
}

/// Builds one engine over a fresh simulator cluster.
pub fn mock_engine(cfg: &anydb::AnyDbConfig) -> anydb::Result<MockEngine> {
  engine_parts(cfg).map(|(engine, _)| engine)
}

/// Builds one embedded instance over a fresh simulator cluster.
///
/// # Errors
///
/// Returns a configuration, topology, catalog, plugin or watcher failure.
pub async fn new_instance(cfg: anydb::AnyDbConfig) -> anydb::Result<(MockInstance, MockCluster)> {
  let (engine, cluster) = engine_parts(&cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO, Rc::new(cluster.clone()))
    .await?;
  Ok((instance, cluster))
}

/// Builds the production-shaped opener over one simulator cluster.
#[must_use]
pub fn opener(engine: Rc<MockEngine>, cluster: MockCluster) -> MockOpener {
  TikvOpener::with_gc(engine, Some(Rc::new(cluster)))
}

/// Builds the production-shaped cluster hook over one simulator engine.
#[must_use]
pub fn hook(engine: Rc<MockEngine>) -> MockHook {
  EmbedClusterHook::<_, MockCdcFeed>::with_feed(engine)
}

/// Builds an independent node sharing `engine`'s cluster with its own wake handle.
pub fn clone_node(
  engine: &MockEngine,
  cfg: &anydb::AnyDbConfig,
  node_id: u32,
) -> anydb::Result<MockEngine> {
  let wake = Rc::new(MeshLockWake::new()?);
  let mut node = EngineCtx::from_backend_with_wake(engine.backend.clone(), cfg, node_id, wake)?;
  node.node_id = anydb_base::NodeId::new(u64::from(node_id))
    .ok_or_else(|| Error::Config(String::from("node id must be non-zero")))?;
  node.set_core_id(0);
  Ok(node)
}

/// Compile-time references keeping every helper reachable from any suite.
const _: () = {
  let _ = engine_parts;
  let _ = new_instance;
  let _ = mock_engine;
  let _ = clone_node;
  let _ = opener;
  let _ = hook;
  let _ = NoModuleListener;
  let _: Option<MockEngine> = None;
  let _: Option<MockInstance> = None;
  let _: Option<MockOpener> = None;
  let _: Option<MockHook> = None;
  let _: Option<MockServer> = None;
};
