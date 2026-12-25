//! Deterministic simulator assembly for the protocol-neutral cluster runtime.
//!
//! The crate binds [`MockKvCluster`] and [`ScopedMemKvStore`] to the static
//! generics of [`anydb_runtime`] for deterministic testing and embedded runs.

use anydb_cdc::{CdcChangeBatch, CdcPipeline, PipelineCfg};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_runtime::{
  AnyDbConfig, CdcFeedSpi, CdcOpen, CoreClusterRuntime, CoreKeyspaceSet, Error, Result,
  RuntimeCdcFeed,
  runtime::{pid_node_field, slot_li, unique_node_id},
};
use anydb_spi_kv::KvErr;
use anydb_spi_type::{EngineId, KeyspaceCodec, KeyspaceLayout};

/// Mock CDC feed body polled synchronously for deterministic tests.
pub struct MockCdcFeed {
  pipeline: Box<CdcPipeline<ScopedMemKvStore>>,
}

impl MockCdcFeed {
  /// Subscribes one scoped in-memory store to a keyspace view.
  #[must_use]
  pub fn new(store: ScopedMemKvStore, keyspace: KeyspaceCodec, cfg: PipelineCfg) -> Self {
    Self {
      pipeline: Box::new(CdcPipeline::new(store, keyspace, cfg)),
    }
  }
}

impl CdcFeedSpi for MockCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    self.pipeline.poll().await.map(Some)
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

impl CdcOpen<ScopedMemKvStore> for MockCdcFeed {
  fn open(
    store: &ScopedMemKvStore,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
  ) -> Result<RuntimeCdcFeed<Self>> {
    // The in-memory pipeline has no construction failure.
    Ok(RuntimeCdcFeed::new(MockCdcFeed::new(
      store.clone(),
      keyspace.clone(),
      cfg,
    )))
  }
}

/// Resolves every enabled keyspace of `cfg` against one mock cluster.
///
/// # Errors
///
/// Returns an invalid prefix, missing keyspace, or configuration failure.
pub fn mock_keyspace_set(
  cfg: &AnyDbConfig,
  enabled_li: &[EngineId],
  cluster: &MockKvCluster,
) -> Result<CoreKeyspaceSet<ScopedMemKvStore>> {
  let layout = KeyspaceLayout::new(cfg.keyspace_prefix())
    .map_err(|err| Error::Config(Box::new(format!("invalid keyspace prefix: {err}"))))?;
  let mut view_li = Vec::with_capacity(enabled_li.len().saturating_add(1));
  for slot in slot_li(enabled_li) {
    let name = layout.name_for(slot);
    let codec = if cfg.auto_create_keyspace {
      cluster.register_keyspace(&name).map_err(map_kv_err)?
    } else {
      cluster.codec(&name).map_err(map_kv_err)?
    };
    let store = cluster.scoped(codec.clone());
    view_li.push((slot, codec, store));
  }
  CoreKeyspaceSet::from_view_li(layout, view_li)
}

/// Builds a simulator runtime over a fresh mock cluster.
///
/// # Errors
///
/// Returns a keyspace or catalog construction failure.
pub fn mock_cluster_runtime(
  cfg: &AnyDbConfig,
  enabled_li: &[EngineId],
) -> Result<CoreClusterRuntime<ScopedMemKvStore, MockCdcFeed>> {
  mock_cluster_runtime_with(cfg, enabled_li, MockKvCluster::new())
}

/// Builds a simulator runtime over an existing mock cluster.
///
/// # Errors
///
/// Returns a keyspace or catalog construction failure.
pub fn mock_cluster_runtime_with(
  cfg: &AnyDbConfig,
  enabled_li: &[EngineId],
  cluster: MockKvCluster,
) -> Result<CoreClusterRuntime<ScopedMemKvStore, MockCdcFeed>> {
  let node_id = resolve_node_id(cfg)?;
  let keyspace = mock_keyspace_set(cfg, enabled_li, &cluster)?;
  CoreClusterRuntime::new(node_id, keyspace)
}

fn resolve_node_id(cfg: &AnyDbConfig) -> Result<u32> {
  match cfg.node_id {
    Some(node_id) if node_id != 0 && pid_node_field(node_id) != 0 => Ok(node_id),
    Some(node_id) => Err(Error::Config(Box::new(format!(
      "invalid node_id {node_id}: must be non-zero with a non-zero pid projection"
    )))),
    None => unique_node_id(),
  }
}

fn map_kv_err(err: KvErr) -> Error {
  Error::Kv(Box::new(err))
}
