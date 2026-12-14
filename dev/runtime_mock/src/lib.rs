//! Deterministic simulator assembly for the protocol-neutral cluster runtime.
//!
//! The crate binds the in-memory TiKV, PD and CDC simulator to the static
//! generics of [`anydb_runtime`], and hosts the shared [`mock`] doubles the
//! dialect integration suites parameterize with their SPI traits (the
//! trigger suite keeps its local `TriggerHost` double). Production crates
//! never depend on it, so the runtime keeps only its real TiKV, PD and
//! gRPC defaults while a test or an embedded development binary injects this
//! assembly instead.

pub mod mock;

use anydb_base::{EngineKind, KeyspaceLayout, KeyspaceSlot, RootScope};
use anydb_cdc::{CdcChangeBatch, CdcPipeline, PipelineCfg};
use anydb_kv::{KeyspaceCodec, resolve_keyspace, resolve_keyspace_layout};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_runtime::{
  AnyDbConfig, CdcFeedSpi, CdcOpen, CoreClusterRuntime, CoreKeyspaceSet, Error, Result,
  RuntimeCdcFeed,
};
pub use mock::{MockCursor, MockFailure, MockHost, MockOutcome, MockPacketIo, MockWriteLog};

/// Mock CDC feed body polled synchronously for deterministic tests.
pub struct MockCdcFeed {
  pipeline: Box<CdcPipeline<MockCluster>>,
}

impl MockCdcFeed {
  /// Subscribes one mock cluster to one keyspace view.
  #[must_use]
  pub fn new(cluster: MockCluster, keyspace: KeyspaceCodec, cfg: PipelineCfg) -> Self {
    Self {
      pipeline: Box::new(CdcPipeline::new(cluster, keyspace, cfg)),
    }
  }
}

impl CdcFeedSpi for MockCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    Box::pin(self.pipeline.poll()).await.map(Some)
  }

  fn abort(&mut self) {
    self.pipeline.abort();
  }
}

impl Drop for MockCdcFeed {
  fn drop(&mut self) {
    self.pipeline.abort();
  }
}

impl CdcOpen<MockTiKvClient> for MockCdcFeed {
  fn open(
    client: &MockTiKvClient,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
  ) -> Result<RuntimeCdcFeed<Self>> {
    // The in-memory pipeline has no construction failure.
    Ok(RuntimeCdcFeed::new(MockCdcFeed::new(
      client.cluster().clone(),
      keyspace.clone(),
      cfg,
    )))
  }
}

/// Resolves every enabled keyspace of `cfg` against one mock cluster.
///
/// # Errors
///
/// Returns an invalid prefix, a disabled or missing keyspace, or a
/// configuration failure.
pub async fn mock_keyspace_set(
  cfg: &AnyDbConfig,
  enabled_li: &[EngineKind],
  cluster: &MockCluster,
) -> Result<CoreKeyspaceSet<MockTiKvClient>> {
  let layout = KeyspaceLayout::new(cfg.keyspace_prefix())
    .map_err(|err| Error::Config(Box::new(format!("invalid keyspace prefix: {err}"))))?;
  let mut view_li = Vec::with_capacity(enabled_li.len().saturating_add(1));
  match cfg.keyspace_id {
    Some(id) => {
      let codec = resolve_keyspace(cluster, &RootScope::Id(id), cfg.auto_create_keyspace)
        .await
        .map_err(|err| Error::Kv(Box::new(err)))?;
      for slot in slot_li(enabled_li) {
        view_li.push((
          slot,
          codec.clone(),
          MockTiKvClient::new(cluster.clone(), codec.clone()),
        ));
      }
    }
    None => {
      let resolved = resolve_keyspace_layout(
        cluster,
        &layout,
        &slot_li(enabled_li),
        cfg.auto_create_keyspace,
      )
      .await
      .map_err(|err| Error::Kv(Box::new(err)))?;
      for (slot, codec) in resolved {
        let client = MockTiKvClient::new(cluster.clone(), codec.clone());
        view_li.push((slot, codec, client));
      }
    }
  }
  CoreKeyspaceSet::from_view_li(layout, view_li)
}

/// Builds a simulator runtime over a fresh mock cluster.
///
/// # Errors
///
/// Returns a keyspace or catalog construction failure.
pub async fn mock_cluster_runtime(
  cfg: &AnyDbConfig,
  enabled_li: &[EngineKind],
) -> Result<CoreClusterRuntime<MockTiKvClient, MockCluster, MockCdcFeed>> {
  mock_cluster_runtime_with(cfg, enabled_li, MockCluster::new()).await
}

/// Builds a simulator runtime over an existing mock cluster.
///
/// A caller that owns the cluster can seed keyspace lifecycle states before
/// the runtime resolves them, so a disabled or archived keyspace surfaces as
/// an error instead of being re-created.
///
/// # Errors
///
/// Returns a keyspace or catalog construction failure.
pub async fn mock_cluster_runtime_with(
  cfg: &AnyDbConfig,
  enabled_li: &[EngineKind],
  cluster: MockCluster,
) -> Result<CoreClusterRuntime<MockTiKvClient, MockCluster, MockCdcFeed>> {
  let keyspace = mock_keyspace_set(cfg, enabled_li, &cluster).await?;
  CoreClusterRuntime::from_part(cfg.node_id.unwrap_or(1), keyspace, cluster)
}

/// Slots resolved for one enabled engine list: the control plane first.
fn slot_li(enabled_li: &[EngineKind]) -> Vec<KeyspaceSlot> {
  let mut out = Vec::with_capacity(enabled_li.len().saturating_add(1));
  out.push(KeyspaceSlot::Sys);
  for &engine in enabled_li {
    if !out.contains(&KeyspaceSlot::Engine(engine)) {
      out.push(KeyspaceSlot::Engine(engine));
    }
  }
  out
}
