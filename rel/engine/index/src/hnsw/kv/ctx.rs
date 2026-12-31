//! Shared read context of one HNSW snapshot traversal.

use anydb_base::TimeoutBudget;
use hlc_clock::HlcTs;

use super::{AdjMap, ObservedBytes};

/// One read snapshot plus the in-batch adjacency overlay of a merge.
#[derive(Clone, Copy)]
pub(super) struct ReadCtx<'a> {
  pub(super) ts: HlcTs,
  pub(super) budget: TimeoutBudget,
  pub(super) overlay: Option<&'a AdjMap>,
  /// Bypass the read-through caches so a merge observes the snapshot exactly.
  pub(super) refresh: bool,
  /// `(graph_epoch, delete_epoch)` validated by `load_meta` at this snapshot;
  /// cache publication after an awaited read requires both to still match.
  pub(super) cache_epoch: Option<(u64, u64)>,
  /// Write-attempt width recorder, absent on the read-only query path.
  pub(super) observed: Option<&'a ObservedBytes>,
}

impl ReadCtx<'_> {
  /// A plain read with no pending merge writes.
  pub(super) const fn read(ts: HlcTs, budget: TimeoutBudget) -> ReadCtx<'static> {
    ReadCtx {
      ts,
      budget,
      overlay: None,
      refresh: false,
      cache_epoch: None,
      observed: None,
    }
  }
}
