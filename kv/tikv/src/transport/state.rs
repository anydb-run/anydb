//! Shared transport state types.

use super::*;
/// Per-store connection pool entry.
pub(crate) struct StoreConn {
  /// Channel of the store.
  pub(crate) channel: Rc<GrpcChannel>,
  /// Multiplexed small-RPC stream of the store.
  pub(crate) mux: Rc<BatchCmdMux>,
}

/// Pool of per-store connections resolved lazily from PD or the local list.
pub(super) type StoreMap = HashMap<u64, Rc<StoreConn>>;

/// Adaptive per-store concurrency windows.
pub(super) type WindowMap = HashMap<u64, Rc<AdaptiveWindow>>;

/// TSO source owned by one transport: direct for the single-core path or the
/// lock-free worker endpoint for a node-level mesh worker core.
pub(super) enum TsoSourceKind {
  Direct(Rc<PdClient>),
  Mesh(TsoMeshSource),
}

impl TsoSource for TsoSourceKind {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    match self {
      Self::Direct(pd) => pd.tso_batch(count).await,
      Self::Mesh(source) => source.tso_batch(count).await,
    }
  }

  fn try_enqueue_tso_batch(
    &self,
    count: u32,
  ) -> Option<KvResult<mpsc::Receiver<KvResult<TsoAlloc>>>> {
    match self {
      Self::Direct(pd) => TsoSource::try_enqueue_tso_batch(pd, count),
      Self::Mesh(_) => None,
    }
  }

  fn try_enqueue_tso_batch_oneshot(&self, count: u32) -> Option<OneshotRx<KvResult<TsoAlloc>>> {
    match self {
      Self::Direct(_) => None,
      Self::Mesh(source) => source.try_enqueue_tso_batch_oneshot(count),
    }
  }
}

