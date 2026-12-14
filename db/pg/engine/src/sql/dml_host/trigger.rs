//! Row-level trigger bookkeeping shared by the DML executors.

use anydb_kv::KvClient;

use super::*;

/// One AFTER ROW trigger pending until the statement-level phase completes.
pub(super) struct AfterRowPending {
  pub(super) event: Event,
  pub(super) old: Option<RowImage>,
  pub(super) new: Option<RowImage>,
  pub(super) target_col_li: Vec<ColId>,
}

/// Fires every pending AFTER ROW trigger against the statement transition state.
pub(super) async fn flush_after_row_li<B: KvClient>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  pending_li: &[AfterRowPending],
  pl_host: &mut EmbedRoutineHost<B>,
  capture: &mut TransitionCapture,
  spill: &mut HioSpill,
) -> PgResult<()> {
  for item in pending_li {
    bridge
      .engine
      .tier2
      .fire_after_row(AfterRowReq {
        table_id: table.table_id.get(),
        meta: table,
        event: item.event,
        old: item.old.as_ref(),
        new: item.new.as_ref(),
        target_col_li: &item.target_col_li,
        host: pl_host,
        capture: Some(capture),
        spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(tier2_diag)?;
  }
  Ok(())
}
