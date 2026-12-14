//! Deterministic cluster assembly shared by every enabled engine.

use std::rc::Rc;

use anydb::{
  AnyDbBuilder, AnyDbInstance, EngineCtx, Error as AnydbError, TikvOpener,
  cluster::EmbedClusterHook,
};
use anydb_base::Tso;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::Shutdown;
use anydb_runtime_mock::MockCdcFeed;
use anydb_srv::{
  DaemonCfg,
  error::{Error, Result},
  server::serve_instance,
};

use crate::{
  module::{MockModuleListener, mock_keyspace_codec},
  pg,
};

/// Runs every enabled engine on one in-process cluster until a signal arrives.
///
/// # Errors
///
/// Returns a keyspace, instance, listener, admin or drain failure.
pub async fn run(cfg: DaemonCfg) -> Result<()> {
  let stop = Shutdown::new();
  if let Err(err) = stop.arm() {
    log::warn!("anydbd-mock: SIGTERM handling is unavailable: {err}");
  }
  run_until(cfg, stop).await
}

/// Runs every enabled engine until `stop` latches.
///
/// The caller owns the shutdown latch, so an in-process test can drive the
/// same topology the binary serves without spawning another process.
///
/// # Errors
///
/// Returns a keyspace, instance, listener, admin or drain failure.
pub async fn run_until(cfg: DaemonCfg, stop: Shutdown) -> Result<()> {
  if !cfg.engine.pd_endpoint_li.is_empty() {
    log::warn!("anydbd-mock: ignoring --pd-endpoint-li and using the in-process simulator");
  }
  let cluster = MockCluster::new();
  let codec = resolve_keyspace(&cluster, &cfg)?;
  let engine = EngineCtx::from_backend(MockTiKvClient::new(cluster.clone(), codec), &cfg.engine)?;
  let instance: AnyDbInstance<MockTiKvClient, MockCdcFeed, MockCluster> =
    AnyDbBuilder::new(cfg.engine.clone())
      .build_with_engine(engine, Tso::ZERO, Rc::new(cluster.clone()))
      .await?;
  pg::seed_default_password(&instance.engine_handle()).await?;
  let opener_cluster = cluster.clone();
  serve_instance(
    cfg,
    instance,
    stop,
    move |engine: Rc<EngineCtx<MockTiKvClient>>| Ok(opener(&engine, opener_cluster.clone())),
    |engine: Rc<EngineCtx<MockTiKvClient>>| {
      EmbedClusterHook::<MockTiKvClient, MockCdcFeed>::with_feed(engine)
    },
    MockModuleListener::new(cluster.clone()),
  )
  .await
}

/// Resolves the configured keyspace, auto-creating it when requested.
fn resolve_keyspace(cluster: &MockCluster, cfg: &DaemonCfg) -> Result<KeyspaceCodec> {
  if let Some(id) = cfg.engine.keyspace_id {
    return mock_keyspace_codec(cluster, &cfg.engine.keyspace, Some(id));
  }
  match cluster.codec(&cfg.engine.keyspace) {
    Ok(codec) => Ok(codec),
    Err(_) if cfg.engine.auto_create_keyspace => {
      mock_keyspace_codec(cluster, &cfg.engine.keyspace, None)
    }
    Err(err) => Err(Error::Engine(AnydbError::from(err))),
  }
}

/// Builds the session opener of one worker core over the shared simulator.
fn opener(
  engine: &Rc<EngineCtx<MockTiKvClient>>,
  cluster: MockCluster,
) -> anydb::TikvOpener<MockTiKvClient, MockCdcFeed, MockCluster> {
  TikvOpener::with_gc(Rc::clone(engine), Rc::new(cluster))
}
