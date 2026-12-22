//! Simulator fixtures shared by the daemon suites.
//!
//! Every helper builds a real, statically dispatched engine over
//! [`anydb_kv_mock::spi::ScopedMemKvStore`] and installs the simulator CDC body,
//! so the suites exercise the same generic listeners as production.

use std::rc::Rc;

use anydb_base::{KeyspaceCodec, NodeId, Tso};
use anydb_catalog::MeshLockWake;
use anydb_kv_mock::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbInstance, EmbedReplBackend, EmbedSqlSession, EngineCtx, KvOpener, PgOrgAuth,
  cluster::EmbedClusterHook,
};
use anydb_pg_repl::PgReplService;
use anydb_pg_server::Server;
use anydb_runtime::Error;
use anydb_runtime_mock::MockCdcFeed;
use anydb_srv::{
  error::Result as SvcResult,
  server::{ListenerHandle, ModuleCoreCtx, ModuleListener},
};

/// Engine context over the simulator store.
pub type MockEngine = EngineCtx<ScopedMemKvStore>;

/// Embedded instance over the simulator store and its CDC body.
pub type MockInstance = AnyDbInstance<ScopedMemKvStore, MockCdcFeed>;

/// Session opener over the simulator store.
pub type MockOpener = KvOpener<ScopedMemKvStore, MockCdcFeed>;

/// Cluster hook over the simulator store.
pub type MockHook = EmbedClusterHook<ScopedMemKvStore, MockCdcFeed>;

/// PostgreSQL session server over the simulator store.
pub type MockServer = Server<
  EmbedSqlSession<ScopedMemKvStore>,
  PgReplService<EmbedReplBackend<ScopedMemKvStore, MockCdcFeed>>,
  PgOrgAuth<ScopedMemKvStore>,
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
  cluster: &MockKvCluster,
  name: &str,
  auto_create: bool,
) -> anydb_runtime::Result<KeyspaceCodec> {
  if auto_create {
    cluster
      .register_keyspace(name)
      .map_err(|err| Error::Kv(Box::new(err)))
  } else {
    cluster
      .codec(name)
      .map_err(|err| Error::Kv(Box::new(err)))
  }
}

/// Builds one engine and its backing cluster.
pub fn engine_parts(cfg: &anydb_runtime::AnyDbConfig) -> anydb_runtime::Result<(MockEngine, MockKvCluster)> {
  let cluster = MockKvCluster::new();
  let codec = resolve_keyspace(&cluster, &cfg.keyspace, cfg.auto_create_keyspace)?;
  let engine = EngineCtx::from_backend(cluster.scoped(codec), cfg)?;
  Ok((engine, cluster))
}

/// Builds one engine over a fresh simulator cluster.
pub fn mock_engine(cfg: &anydb_runtime::AnyDbConfig) -> anydb_runtime::Result<MockEngine> {
  engine_parts(cfg).map(|(engine, _)| engine)
}

/// Builds one embedded instance over a fresh simulator cluster.
///
/// # Errors
///
/// Returns a configuration, topology, catalog, plugin or watcher failure.
pub async fn new_instance(cfg: anydb_runtime::AnyDbConfig) -> anydb_runtime::Result<(MockInstance, MockKvCluster)> {
  let (engine, cluster) = engine_parts(&cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  Ok((instance, cluster))
}

/// Builds the production-shaped opener over one simulator engine.
#[must_use]
pub fn opener(engine: Rc<MockEngine>, _cluster: MockKvCluster) -> MockOpener {
  KvOpener::new(engine).expect("simulator opener")
}

/// Builds the production-shaped cluster hook over one simulator engine.
#[must_use]
pub fn hook(engine: Rc<MockEngine>) -> MockHook {
  EmbedClusterHook::<_, MockCdcFeed>::with_feed(engine)
}

/// Builds an independent node sharing `engine`'s cluster with its own wake handle.
pub fn clone_node(
  engine: &MockEngine,
  cfg: &anydb_runtime::AnyDbConfig,
  node_id: u32,
) -> anydb_runtime::Result<MockEngine> {
  let wake = Rc::new(MeshLockWake::new()?);
  let mut node = EngineCtx::from_backend_with_wake(engine.backend.clone(), cfg, node_id, wake)?;
  node.node_id =
    NodeId::new(u64::from(node_id)).ok_or_else(|| Error::config("node id must be non-zero"))?;
  node.set_core_id(0)?;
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
