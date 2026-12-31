//! Historical row checks for foreign-key DDL.

use super::{resolve::collect_target_meta_li, *};

pub(super) async fn validate_fk_existing_rows_for_ddl<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  req: FkExistingReq<'_, '_, B, P>,
) -> PgResult<()> {
  with_fk_read(req.engine, req.auth, req.bridge, req.budget, async |txn| {
    validate_fk_leaf_li(req, txn).await
  })
  .await
}

async fn validate_fk_leaf_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  req: FkExistingReq<'_, '_, B, P>,
  txn: &mut SqlTxn<B>,
) -> PgResult<()> {
  let FkExistingReq {
    engine,
    auth,
    parent_meta,
    fk,
    ref_meta,
    ref_col_li,
    is_partitioned,
    ..
  } = req;
  let mut history = FkHistory::new(engine, auth, ref_meta, ref_col_li)?;
  for target in collect_target_meta_li(engine, auth, parent_meta, is_partitioned) {
    let store = TableStore::new(target.clone(), handle_col(&target)).map_err(store_diag)?;
    let projection: Vec<_> = fk
      .col_li
      .iter()
      .map(|&id| map_parent_col_id(parent_meta, &target, id))
      .collect();
    let mut cursor = TablePageCursor::new();
    while let Some(page) = cursor.next_values(txn, &store, &projection).await? {
      history.validate_page(txn, &target, fk, page).await?;
    }
  }
  Ok(())
}

/// Keep child scans and parent probes on the statement transaction. Standalone
/// DDL has no bridge and must publish the read-only outcome itself.
pub(in super::super) async fn with_fk_read<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  T,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  bridge: Option<&BridgeCtx<'_, B, P>>,
  budget: TimeoutBudget,
  read: impl AsyncFnOnce(&mut SqlTxn<B>) -> PgResult<T>,
) -> PgResult<T> {
  if let Some(bridge) = bridge {
    let mut txn = bridge.txn.lease().map_err(store_diag)?;
    return read(&mut txn.meter_reads()).await;
  }
  let mut aux = engine.begin_aux_txn(budget).await.map_err(engine_diag)?;
  let result = read(&mut aux.meter_reads()).await;
  match result {
    Ok(value) => {
      let outcome = aux.commit().await.map_err(store_diag)?;
      engine.record_txn_usage(&outcome.usage, auth, outcome.commit_ts);
      Ok(value)
    }
    Err(err) => {
      let _ = aux.rollback().await;
      Err(err)
    }
  }
}
