//! Shared inputs and validation of one online index build.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{ColId, TimeoutBudget};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_index::IndexSpec;
use anydb_store::TableStore;
use hio_sync::AbortToken;

use super::{HnswBuildTarget, same_index_definition};
use crate::{
  error::{Error, Result},
  gc::{NoSafePoint, SafePointPlane},
};

/// Signed HNSW graph byte deltas with their commit timestamps.
pub(super) type HnswUsageLog = Rc<RefCell<Vec<(i64, u64)>>>;

/// Inputs of one online index build.
pub(super) struct IndexBuild<'a, P: SafePointPlane = NoSafePoint> {
  pub(super) meta: &'a TableMeta,
  pub(super) index: &'a IndexMeta,
  pub(super) handle_col: ColId,
  pub(super) batch: u32,
  /// Explicit HNSW physical target, overriding the descriptor's own identity.
  pub(super) hnsw_target: Option<HnswBuildTarget>,
  /// Optional safe-point handle that pins history for the backfill.
  pub(super) safe_point: Option<&'a P>,
  /// Optional collector receiving committed HNSW graph byte deltas.
  pub(super) usage_log: Option<&'a HnswUsageLog>,
}

/// Borrowed inputs of one backfill batch.
pub(super) struct BackfillCtx<'a> {
  pub(super) store: &'a TableStore,
  pub(super) index: &'a IndexMeta,
  pub(super) spec: &'a IndexSpec,
  pub(super) projection: &'a [ColId],
}

/// One bounded index backfill run: page size, deadline, cancellation and the
/// optional safe-point plane that pins history.
pub(super) struct BackfillRun<'a, P: SafePointPlane = NoSafePoint> {
  pub(super) batch: u32,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
  pub(super) safe_point: Option<&'a P>,
}

/// Validates one requested index build against its descriptor.
pub(super) fn validate_build(
  meta: &TableMeta,
  index: &IndexMeta,
  handle_col: ColId,
  batch: u32,
) -> Result<()> {
  if batch == 0 {
    return Err(Error::InvalidTable("backfill batch must be non-zero"));
  }
  if let Some(existing) = meta.index(index.index_id) {
    if existing.state.is_public() {
      return Err(Error::InvalidTable("index already exists"));
    }
    if !same_index_definition(existing, index) {
      return Err(Error::InvalidTable(
        "index definition differs from the in-progress build",
      ));
    }
  }
  let _ = meta.handle_layout()?;
  if meta.column(handle_col).is_none() {
    return Err(Error::InvalidTable(
      "handle column is not part of the table",
    ));
  }
  Ok(())
}

/// Projection a backfill actually needs.
pub(super) fn backfill_projection(
  meta: &TableMeta,
  index: &IndexMeta,
  store: &TableStore,
) -> Result<Vec<ColId>> {
  if index.expr_raw.is_some() || index.pred_raw.is_some() {
    return Ok(store.full_projection());
  }
  let mut out = Vec::with_capacity(index.key_col_li.len() + index.include_col_li.len());
  for column in index.key_col_li.iter().chain(index.include_col_li.iter()) {
    if meta.column(*column).is_none() {
      return Err(Error::InvalidTable("index column is not part of the table"));
    }
    if !out.contains(column) {
      out.push(*column);
    }
  }
  out.sort_unstable_by_key(|column| column.get());
  Ok(out)
}
