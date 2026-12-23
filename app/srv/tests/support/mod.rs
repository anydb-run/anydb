//! Simulator fixtures shared by the daemon suites.
//!
//! Every helper builds a real, statically dispatched engine over
//! [`anydb_mock_kv::spi::ScopedMemKvStore`] and installs the simulator CDC body,
//! so the suites exercise the same generic listeners as production.

use std::rc::Rc;

use anydb_base::{NodeId, Tso};
use anydb_catalog::MeshLockWake;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedReplBackend, EmbedSqlSession, EngineCtx, Error,
  KvOpener, PgOrgAuth, Result, cdc_feed::BackgroundCdcFeed, cluster::EmbedClusterHook,
};
use anydb_pg_repl::PgReplService;
use anydb_pg_server::Server;
use anydb_spi_kv::KvStore;
use anydb_spi_type::KeyspaceCodec;
use anydb_srv::{
  error::Result as SvcResult,
  server::{ListenerHandle, ModuleCoreCtx, ModuleListener},
};

/// Engine context over the simulator store.
pub type MockEngine = EngineCtx<ScopedMemKvStore>;

/// Embedded instance over the simulator store and its CDC body.
pub type MockInstance = AnyDbInstance<ScopedMemKvStore, BackgroundCdcFeed>;

/// Session opener over the simulator store.
pub type MockOpener = KvOpener<ScopedMemKvStore, BackgroundCdcFeed>;

/// Cluster hook over the simulator store.
pub type MockHook = EmbedClusterHook<ScopedMemKvStore, BackgroundCdcFeed>;

/// PostgreSQL session server over the simulator store.
pub type MockServer = Server<
  EmbedSqlSession<ScopedMemKvStore>,
  PgReplService<EmbedReplBackend<ScopedMemKvStore, BackgroundCdcFeed>>,
  PgOrgAuth<ScopedMemKvStore>,
  MockHook,
>;

/// Module listener that binds no additional engine.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoModuleListener;

impl ModuleListener for NoModuleListener {
  async fn spawn_li<'a, B: KvStore + Clone + 'static>(
    &'a self,
    _ctx: ModuleCoreCtx<'a, B>,
  ) -> SvcResult<Vec<ListenerHandle>> {
    Ok(Vec::new())
  }
}

/// Resolves the configured keyspace, auto-creating it when requested.
fn resolve_keyspace(
  cluster: &MockKvCluster,
  name: &str,
  auto_create: bool,
) -> Result<KeyspaceCodec> {
  if auto_create {
    cluster
      .register_keyspace(name)
      .map_err(|err| Error::Kv(Box::new(err)))
  } else {
    cluster.codec(name).map_err(|err| Error::Kv(Box::new(err)))
  }
}

/// Builds one engine and its backing cluster.
pub fn engine_parts(cfg: &AnyDbConfig) -> Result<(MockEngine, MockKvCluster)> {
  engine_parts_with_node(cfg, cfg.node_id.unwrap_or(1))
}

/// Builds one engine with an explicit node identity and its backing cluster.
pub fn engine_parts_with_node(
  cfg: &AnyDbConfig,
  node_id: u32,
) -> Result<(MockEngine, MockKvCluster)> {
  let cluster = MockKvCluster::new();
  let codec = resolve_keyspace(&cluster, &cfg.keyspace, cfg.auto_create_keyspace)?;
  let wake = Rc::new(MeshLockWake::new()?);
  let engine = EngineCtx::from_backend_with_wake(cluster.scoped(codec), cfg, node_id, wake)?;
  Ok((engine, cluster))
}

/// Builds one engine over a fresh simulator cluster.
pub fn mock_engine(cfg: &AnyDbConfig) -> Result<MockEngine> {
  engine_parts(cfg).map(|(engine, _)| engine)
}

/// Builds one embedded instance over a fresh simulator cluster.
///
/// # Errors
///
/// Returns a configuration, topology, catalog, plugin or watcher failure.
pub async fn new_instance(cfg: AnyDbConfig) -> Result<(MockInstance, MockKvCluster)> {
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
  EmbedClusterHook::<_, BackgroundCdcFeed>::with_feed(engine)
}

/// Builds an independent node sharing `engine`'s cluster with its own wake handle.
pub fn clone_node(
  engine: &MockEngine,
  cfg: &AnyDbConfig,
  node_id: u32,
) -> Result<MockEngine> {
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
