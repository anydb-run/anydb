//! Simulator fixtures shared by the PostgreSQL engine suites.
//!
//! Every helper builds a real, statically dispatched engine over
//! [`anydb_mock_kv::spi::ScopedMemKvStore`] and installs the simulator CDC body, so a
//! suite exercises the same generic code paths as production without external storage.

use core::{cell::Cell, future::Future};
use std::rc::Rc;

use anydb_base::Tso;
use anydb_catalog::MeshLockWake;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, Error, Result,
  cdc_feed::BackgroundCdcFeed,
};
use anydb_spi_type::KeyspaceCodec;
use anydb_tenant::TenantPlane;

thread_local! {
  static NEXT_NODE_ID: Cell<u32> = const { Cell::new(2) };
}

pub fn unique_node_id() -> Result<u32> {
  Ok(NEXT_NODE_ID.with(|slot| {
    let next = slot.get();
    slot.set(next.saturating_add(1));
    next
  }))
}

/// Tenant control plane over the simulator store.
pub type TestPlane = TenantPlane<ScopedMemKvStore>;

/// Engine context over the simulator store.
pub type MockEngine = EngineCtx<ScopedMemKvStore, TestPlane>;

/// Embedded instance over the simulator store and its CDC body.
pub type MockInstance = AnyDbInstance<ScopedMemKvStore, TestPlane, BackgroundCdcFeed>;

/// Embedded SQL session over the simulator store.
pub type MockSession = EmbedSqlSession<ScopedMemKvStore, TestPlane>;

/// Resolves or registers the configured keyspace against a simulator cluster.
pub fn resolve_keyspace(cluster: &MockKvCluster, cfg: &AnyDbConfig) -> Result<KeyspaceCodec> {
  cluster
    .register_keyspace(&cfg.shared.keyspace)
    .map_err(|err| Error::Config(Box::new(err.to_string())))
}

/// Builds one engine and its backing cluster.
pub fn engine_parts(cfg: &AnyDbConfig) -> Result<(MockEngine, MockKvCluster)> {
  let cluster = MockKvCluster::new();
  let keyspace = resolve_keyspace(&cluster, cfg)?;
  let store = cluster.scoped(keyspace.clone());
  let plane =
    Rc::new(TestPlane::new(store.clone()).map_err(|err| Error::runtime(err.to_string()))?);
  let engine = EngineCtx::from_backend_with_keyspace_and_plane(store, keyspace, plane, cfg)?;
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
pub async fn new_instance(cfg: AnyDbConfig) -> Result<MockInstance> {
  boot(AnyDbBuilder::new(cfg)).await
}

/// Boots a configured builder over a fresh simulator cluster.
///
/// # Errors
///
/// Returns a configuration, topology, catalog, plugin or watcher failure.
pub async fn boot(builder: AnyDbBuilder) -> Result<MockInstance> {
  let cfg = builder.cfg().clone();
  let (engine, _cluster) = engine_parts(&cfg)?;
  builder.build_with_engine(engine, Tso::ZERO).await
}

/// Simulator boot of a configured builder.
pub trait BuildMock {
  /// Boots the instance over a fresh simulator cluster.
  fn build_mock(self) -> impl Future<Output = Result<MockInstance>>;
}

impl BuildMock for AnyDbBuilder {
  fn build_mock(self) -> impl Future<Output = Result<MockInstance>> {
    boot(self)
  }
}

/// Simulator-only helpers of an engine context.
pub trait SimEngine {
  /// Backing simulator cluster of this engine.
  fn sim_cluster(&self) -> Option<MockKvCluster>;

  /// Creates a sibling core sharing this cluster and advisory signal.
  ///
  /// # Errors
  ///
  /// Returns a catalog or auto-increment configuration failure.
  fn clone_core(&self, cfg: &AnyDbConfig) -> Result<MockEngine>;

  /// Creates an independent node sharing this cluster but owning its own
  /// advisory signal.
  ///
  /// # Errors
  ///
  /// Returns a catalog or auto-increment configuration failure.
  fn clone_node(&self, cfg: &AnyDbConfig) -> Result<MockEngine>;
}

/// Compile-time references that keep every helper reachable from any suite,
/// so a test crate including the module never reports an unused item.
const _: () = {
  let _ = mock_engine;
  let _ = new_instance;
  let _ = boot;
  let _ = <AnyDbBuilder as BuildMock>::build_mock;
  let _: Option<MockEngine> = None;
  let _: Option<MockInstance> = None;
  let _: Option<MockSession> = None;
  let _: Option<TestPlane> = None;
  let _ = <EngineCtx<ScopedMemKvStore, TestPlane> as SimEngine>::sim_cluster;
  let _ = <EngineCtx<ScopedMemKvStore, TestPlane> as SimEngine>::clone_core;
  let _ = <EngineCtx<ScopedMemKvStore, TestPlane> as SimEngine>::clone_node;
};

impl SimEngine for EngineCtx<ScopedMemKvStore, TestPlane> {
  fn sim_cluster(&self) -> Option<MockKvCluster> {
    Some(MockKvCluster::with_store(
      self.backend.inner_store().clone(),
    ))
  }

  fn clone_core(&self, cfg: &AnyDbConfig) -> Result<MockEngine> {
    let backend = self.backend.clone();
    EngineCtx::from_backend_with_wake_and_plane(
      backend,
      Rc::clone(self.tenant_plane()),
      cfg,
      unique_node_id()?,
      self.lock_wake(),
    )
  }

  fn clone_node(&self, cfg: &AnyDbConfig) -> Result<MockEngine> {
    let backend = self.backend.clone();
    EngineCtx::from_backend_with_wake_and_plane(
      backend,
      Rc::clone(self.tenant_plane()),
      cfg,
      unique_node_id()?,
      Rc::new(MeshLockWake::new()?),
    )
  }
}
