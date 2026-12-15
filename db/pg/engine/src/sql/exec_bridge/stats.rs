//! `SYS_STATS` loading and join-order optimization bridge.

use std::rc::Rc;

use anydb_exec::{TABLE_STAT_COL, stats_key};
use anydb_kv::KvClient;
use anydb_plan::{StatsCatalog, StatsCatalogSpi, opt::ReorderReport};

use super::{prelude::*, *};

/// Pending per-column `SYS_STATS` fetch entry `(table_idx, col_id, key)`.
type MissingColKey = (usize, ColId, Vec<u8>);

/// Loads persisted `ANALYZE` statistics from `SYS_STATS` into [`StatsCatalog`]
/// for every table referenced by `plan`.
///
/// Missing or malformed rows are skipped so queries always fall back to default
/// optimizer estimates without failing.
pub(super) async fn load_stats_catalog<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
) -> StatsCatalog {
  let mut table_id_li: Vec<TableId> = Vec::new();
  for node in &plan.node_li {
    let tid = match node {
      PlanNode::Scan(scan) => Some(scan.table_id),
      PlanNode::IndexScan(scan) => Some(scan.table_id),
      _ => None,
    };
    if let Some(tid) = tid
      && !table_id_li.contains(&tid)
    {
      table_id_li.push(tid);
    }
  }
  if table_id_li.is_empty() {
    return StatsCatalog::new();
  }

  let meta_li: Vec<TableMeta> = {
    let dir = ctx.engine.catalog.dir.borrow();
    table_id_li
      .iter()
      .filter_map(|&tid| {
        dir
          .table_by_id(ctx.auth.tenant_id, ctx.auth.db_id, tid)
          .map(|entry| entry.meta.clone())
      })
      .collect()
  };
  if meta_li.is_empty() {
    return StatsCatalog::new();
  }

  let table_key_li: Vec<Vec<u8>> = meta_li
    .iter()
    .map(|meta| stats_key(meta.tenant_id, meta.db_id, meta.phys_table_id, TABLE_STAT_COL))
    .collect();
  let val_li = {
    let mut txn = ctx.txn.lock().await;
    match txn.batch_get(&table_key_li).await {
      Ok(li) => li,
      Err(_) => return StatsCatalog::new(),
    }
  };

  let mut catalog = StatsCatalog::new();
  let mut missing_col_req: Vec<MissingColKey> = Vec::new();
  let mut table_raw_li: Vec<Option<Vec<u8>>> = vec![None; meta_li.len()];

  for (idx, (meta, val_opt)) in meta_li.iter().zip(val_li).enumerate() {
    let Some(raw) = val_opt else {
      continue;
    };
    if matches!(
      catalog.decode_sys_stats(meta.table_id, Some(meta), &[raw.as_slice()]),
      Ok(true)
    ) {
      for col in meta.column_li.iter().filter(|c| !c.dropped) {
        if catalog.col_stat(meta.table_id, col.col_id).is_none() {
          let key = stats_key(
            meta.tenant_id,
            meta.db_id,
            meta.phys_table_id,
            i64::from(col.col_id.get()),
          );
          missing_col_req.push((idx, col.col_id, key));
        }
      }
      table_raw_li[idx] = Some(raw);
    }
  }

  // When partial `ANALYZE t(c)` updated `TABLE_STAT_COL` with a subset of
  // columns, pull any remaining columns from their per-column `SYS_STATS` keys.
  if !missing_col_req.is_empty() {
    let col_key_li: Vec<Vec<u8>> = missing_col_req
      .iter()
      .map(|(_, _, key)| key.clone())
      .collect();
    if let Ok(col_val_li) = {
      let mut txn = ctx.txn.lock().await;
      txn.batch_get(&col_key_li).await
    } {
      let mut extra_by_table: Vec<Vec<Vec<u8>>> = vec![Vec::new(); meta_li.len()];
      for ((idx, _, _), val_opt) in missing_col_req.into_iter().zip(col_val_li) {
        if let Some(raw) = val_opt {
          extra_by_table[idx].push(raw);
        }
      }
      for (idx, extra_li) in extra_by_table.into_iter().enumerate() {
        if extra_li.is_empty() {
          continue;
        }
        if let Some(table_raw) = &table_raw_li[idx] {
          let meta = &meta_li[idx];
          let mut slice_li: Vec<&[u8]> = Vec::with_capacity(1 + extra_li.len());
          slice_li.push(table_raw.as_slice());
          for raw in &extra_li {
            slice_li.push(raw.as_slice());
          }
          let _ = catalog.decode_sys_stats(meta.table_id, Some(meta), &slice_li);
        }
      }
    }
  }

  catalog
}

/// Optimizes join order for `plan_rc` using persisted `SYS_STATS` when present.
///
/// Plans without a `Join` node skip both `SYS_STATS` reads and plan cloning.
pub(super) async fn optimize_query_plan<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: Rc<PlanIr>,
) -> (Rc<PlanIr>, ReorderReport) {
  let has_join = plan_rc
    .node_li
    .iter()
    .any(|node| matches!(node, PlanNode::Join(_)));
  if !has_join {
    return (plan_rc, ReorderReport::default());
  }
  let stats = load_stats_catalog(ctx, &plan_rc).await;
  let mut opt_plan = (*plan_rc).clone();
  let report = OptimizerPipeline::reorder_join(&mut opt_plan, &stats);
  if report.changed {
    (Rc::new(opt_plan), report)
  } else {
    (plan_rc, report)
  }
}
