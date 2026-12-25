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
  config::RetryCfg,
};
use anydb_pg_repl::PgReplService;
use anydb_pg_server::Server;
use anydb_runtime::AnyDbConfig as RuntimeAnyDbConfig;
use anydb_spi_kv::{CdcSource, KvStore};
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
  async fn spawn_li<'a, B: KvStore + CdcSource + Clone + 'static>(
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

/// Converts runtime or PG config values into `anydb_pg_engine::AnyDbConfig`.
pub trait IntoPgCfg {
  /// Produces an `anydb_pg_engine::AnyDbConfig`.
  fn into_pg_cfg(self) -> AnyDbConfig;
}

impl IntoPgCfg for AnyDbConfig {
  fn into_pg_cfg(self) -> AnyDbConfig {
    self
  }
}

impl IntoPgCfg for &AnyDbConfig {
  fn into_pg_cfg(self) -> AnyDbConfig {
    self.clone()
  }
}

impl IntoPgCfg for &RuntimeAnyDbConfig {
  fn into_pg_cfg(self) -> AnyDbConfig {
    AnyDbConfig {
      data_dir: self.data_dir.clone(),
      peer_endpoint_li: self.peer_endpoint_li.clone(),
      keyspace: self.keyspace.clone(),
      auto_create_keyspace: self.auto_create_keyspace,
      node_id: self.node_id,
      worker_core_cnt: self.worker_core_cnt,
      pin_cpu_li: self.pin_cpu_li.clone(),
      work_mem: self.work_mem,
      ime_preferred: self.ime_preferred,
      paging_min: self.paging_min,
      paging_max: self.paging_max,
      enable_rc_check_ts: self.enable_rc_check_ts,
      resource_group_external: self.resource_group_external.clone(),
      resource_group_oltp_high: self.resource_group_oltp_high.clone(),
      resource_group_olap_batch: self.resource_group_olap_batch.clone(),
      resource_group_throttled: self.resource_group_throttled.clone(),
      resource_group_internal: self.resource_group_internal.clone(),
      resource_group_internal_bg: self.resource_group_internal_bg.clone(),
      backoff_cfg: RetryCfg {
        base_delay: self.backoff_cfg.base_delay,
        max_delay: self.backoff_cfg.max_delay,
        max_attempt: self.backoff_cfg.max_attempt,
        jitter_pct: self.backoff_cfg.jitter_pct,
      },
      default_org_timeout: self.default_org_timeout,
      autoid: self.autoid,
      on_conflict_defer_autoid: self.on_conflict_defer_autoid,
      tls_mode: self.tls_mode,
      tls_cert: self.tls_cert.clone(),
      tls_key: self.tls_key.clone(),
      plain_listen: self.plain_listen,
      tls_listen: self.tls_listen,
      usage_flush_interval_ms: self.usage_flush_interval_ms,
      usage_hourly_retention_day: self.usage_hourly_retention_day,
      ..AnyDbConfig::default()
    }
  }
}

impl IntoPgCfg for RuntimeAnyDbConfig {
  fn into_pg_cfg(self) -> AnyDbConfig {
    (&self).into_pg_cfg()
  }
}

/// Builds one engine and its backing cluster.
pub fn engine_parts<C: IntoPgCfg>(cfg: C) -> Result<(MockEngine, MockKvCluster)> {
  let pg_cfg = cfg.into_pg_cfg();
  engine_parts_with_node(&pg_cfg, pg_cfg.node_id.unwrap_or(1))
}

/// Builds one engine with an explicit node identity and its backing cluster.
pub fn engine_parts_with_node<C: IntoPgCfg>(
  cfg: C,
  node_id: u32,
) -> Result<(MockEngine, MockKvCluster)> {
  let cfg = cfg.into_pg_cfg();
  let cluster = MockKvCluster::new();
  let codec = resolve_keyspace(&cluster, &cfg.keyspace, cfg.auto_create_keyspace)?;
  let wake = Rc::new(MeshLockWake::new()?);
  let engine = EngineCtx::from_backend_with_wake(cluster.scoped(codec), &cfg, node_id, wake)?;
  Ok((engine, cluster))
}

/// Builds one engine over a fresh simulator cluster.
pub fn mock_engine<C: IntoPgCfg>(cfg: C) -> Result<MockEngine> {
  engine_parts(cfg).map(|(engine, _)| engine)
}

/// Builds one embedded instance over a fresh simulator cluster.
///
/// # Errors
///
/// Returns a configuration, topology, catalog, plugin or watcher failure.
pub async fn new_instance<C: IntoPgCfg>(cfg: C) -> Result<(MockInstance, MockKvCluster)> {
  let cfg = cfg.into_pg_cfg();
  let (engine, cluster) = engine_parts(&cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  Ok((instance, cluster))
}

/// Builds the production-shaped opener over one simulator engine.
#[must_use]
pub fn opener(engine: Rc<MockEngine>, _cluster: MockKvCluster) -> MockOpener {
  KvOpener::new(engine)
}

/// Builds the production-shaped cluster hook over one simulator engine.
#[must_use]
pub fn hook(engine: Rc<MockEngine>) -> MockHook {
  EmbedClusterHook::<_, BackgroundCdcFeed>::with_feed(engine)
}

/// Builds an independent node sharing `engine`'s cluster with its own wake handle.
pub fn clone_node(engine: &MockEngine, cfg: &AnyDbConfig, node_id: u32) -> Result<MockEngine> {
  let wake = Rc::new(MeshLockWake::new()?);
  let mut node = EngineCtx::from_backend_with_wake(engine.backend.clone(), cfg, node_id, wake)?;
  node.node_id =
    NodeId::new(u64::from(node_id)).ok_or_else(|| Error::config("node id must be non-zero"))?;
  node.set_core_id(0)?;
  Ok(node)
}

/// Compile-time references keeping every helper reachable from any suite.
const _: () = {
  let _ = engine_parts::<AnyDbConfig>;
  let _ = new_instance::<AnyDbConfig>;
  let _ = mock_engine::<AnyDbConfig>;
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
