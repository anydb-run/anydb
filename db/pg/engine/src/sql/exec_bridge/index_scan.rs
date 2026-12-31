//! Secondary-index covering plan resolution, execution assembly and `EXPLAIN` annotation.

use std::rc::Rc;

use anydb_plan::{
  IndexScanNode,
  ir::HnswAnnPlan,
  opt::{
    index::{CoveringCheck, build_covering_scan_plan},
    order::index_order_li,
  },
};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::PluginHost;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_store::SqlTxnHandle;

use super::{
  plugin_host::ExecPluginHost, prelude::*, range::SecondaryIndexPick, stats::LoadedStats, *,
};
use crate::tier2::{HnswIterativeMode, HnswSearchReq, HnswSearchState};

/// Runtime inputs for one HNSW ANN scan.
pub(super) struct HnswExecCfg<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(super) ann: HnswAnnPlan,
  pub(super) plan: Rc<PlanIr>,
  pub(super) engine: Rc<EngineCtx<B, P>>,
  pub(super) sys_host: Option<Rc<PgQueryHost<B, P>>>,
  pub(super) guc: Option<Rc<HashMap<String, String>>>,
  pub(super) guc_update_li: Option<super::GucUpdateLi>,
  pub(super) param_li: Vec<OwnedDatum>,
  pub(super) effect: Rc<RefCell<EvalEffect>>,
  pub(super) now_micro: Option<i64>,
  pub(super) budget: TimeoutBudget,
}

/// Inputs for building a secondary-index executor in covering or lookup mode.
pub(super) struct SecondaryIndexExecCfg<
  'a,
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
> {
  pub(super) store: TableStore,
  pub(super) txn: SqlTxnHandle<B>,
  pub(super) meta: &'a TableMeta,
  pub(super) index: IndexMeta,
  pub(super) projection: Vec<ColId>,
  pub(super) used_slot_li: Option<&'a [usize]>,
  pub(super) out_ty: Vec<SqlType>,
  pub(super) sys_col_li: &'a [SystemColumn],
  pub(super) has_lock: bool,
  pub(super) allow_covering: bool,
  pub(super) hint: Option<SecondaryIndexPick>,
  pub(super) residual: Option<Predicate>,
  pub(super) hnsw: Option<HnswExecCfg<B, P>>,
}

/// Extracts pessimistic lock strength and wait policy for `id` when present.
pub(super) fn scan_lock_of(
  plan: &PlanRef<'_>,
  id: PlanId,
) -> Option<(StoreLockStrength, LockWait)> {
  plan
    .lock_li
    .iter()
    .find(|spec| spec.plan == id)
    .map(|spec| {
      let strength = match spec.strength {
        AstLockStrength::Update => StoreLockStrength::Update,
        AstLockStrength::NoKeyUpdate => StoreLockStrength::NoKeyUpdate,
        AstLockStrength::Share => StoreLockStrength::Share,
        AstLockStrength::KeyShare => StoreLockStrength::KeyShare,
      };
      let policy = match spec.wait {
        AstLockWait::Block => LockWait::Block,
        AstLockWait::NoWait => LockWait::NoWait,
        AstLockWait::SkipLocked => LockWait::SkipLocked,
      };
      (strength, policy)
    })
}

/// Builds a secondary-index executor, attaching a covering projection when eligible.
pub(super) fn build_secondary_index_exec<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  cfg: SecondaryIndexExecCfg<'_, B, P>,
) -> Result<Box<PhysExec<B>>, ExecError> {
  let SecondaryIndexExecCfg {
    store,
    txn,
    meta,
    index,
    projection,
    used_slot_li,
    out_ty,
    sys_col_li,
    has_lock,
    allow_covering,
    hint,
    residual,
    hnsw,
  } = cfg;
  if let Some(hnsw) = hnsw {
    return build_hnsw_exec(HnswBuildArgs {
      store,
      txn,
      meta,
      index,
      projection,
      out_ty,
      sys_col_li,
      residual,
      hnsw,
    });
  }
  let covering = allow_covering.then(|| {
    build_covering_scan_plan(&CoveringCheck {
      table: meta,
      index: &index,
      projection_li: &projection,
      used_slot_li,
      sys_col_li,
      has_lock,
    })
  });
  let covering = covering.flatten();
  let mut lookup = IndexLookUpExec::from_index(store, txn, index, projection, out_ty)?;
  if let Some(pick) = hint {
    lookup = lookup.with_range(pick.start, pick.stop);
    if pick.reverse {
      lookup = lookup.with_reverse(true);
    }
    if let Some(lim) = pick.limit {
      lookup = lookup.with_limit(lim);
    }
  }
  if let Some(pred) = residual {
    lookup = lookup.with_residual(pred);
  }
  if let Some(cov) = covering {
    lookup = lookup.with_covering(cov);
  }
  Ok(Box::new(PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
    lookup,
  )))))
}

/// Inputs for building an HNSW ANN executor.
struct HnswBuildArgs<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  store: TableStore,
  txn: SqlTxnHandle<B>,
  meta: &'a TableMeta,
  index: IndexMeta,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  sys_col_li: &'a [SystemColumn],
  residual: Option<Predicate>,
  hnsw: HnswExecCfg<B, P>,
}

fn build_hnsw_exec<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  args: HnswBuildArgs<'_, B, P>,
) -> Result<Box<PhysExec<B>>, ExecError> {
  let HnswBuildArgs {
    store,
    txn,
    meta,
    index,
    projection,
    out_ty,
    sys_col_li,
    residual,
    hnsw,
  } = args;
  let HnswExecCfg {
    ann,
    plan,
    engine,
    sys_host,
    guc,
    guc_update_li,
    param_li,
    effect,
    now_micro,
    budget,
  } = hnsw;
  if !sys_col_li.is_empty() {
    return Ok(build_table_scan_fallback(
      store, txn, projection, out_ty, sys_col_li, residual,
    ));
  }
  let table_id = meta.table_id.get();
  let index_id = index.index_id.get();
  let entry = {
    let map = engine.tier2.hnsw_map.borrow();
    map.get(&(table_id, index_id)).and_then(|entry| {
      entry.public.then(|| {
        (
          Rc::clone(&entry.query),
          entry.org_id,
          entry.db_id,
          entry.phys_table_id,
          entry.col_id,
          entry.metric,
        )
      })
    })
  };
  let Some((index_rc, org_id, db_id, phys_table_id, col_id, metric)) = entry else {
    return Ok(build_table_scan_fallback(
      store, txn, projection, out_ty, sys_col_li, residual,
    ));
  };
  if col_id != ann.vector_col || metric != ann.metric {
    return Ok(build_table_scan_fallback(
      store, txn, projection, out_ty, sys_col_li, residual,
    ));
  }
  let query = {
    let plan_ref = PlanIr::as_ref(&plan);
    let eval_slot = SlotValue {
      param_li: param_li.clone(),
      effect: Some(Rc::clone(&effect)),
      ..SlotValue::default()
    };
    match eval_const_expr(&plan_ref, ann.query_expr, &eval_slot, now_micro) {
      Some(OwnedDatum::Vector(vector))
        if !vector.is_empty() && vector.iter().all(|value| value.is_finite()) =>
      {
        vector
      }
      _ => {
        return Ok(build_table_scan_fallback(
          store, txn, projection, out_ty, sys_col_li, residual,
        ));
      }
    }
  };
  let (ef_search, iterative, max_scan_tuples, mem_multiplier) = {
    let read_guc = |name: &str| {
      read_hnsw_guc_text(
        &engine,
        sys_host.as_deref(),
        guc.as_deref(),
        guc_update_li.as_ref(),
        meta,
        name,
      )
    };
    let read_guc_f32 = |name: &str| {
      read_hnsw_guc_f32(
        &engine,
        sys_host.as_deref(),
        guc.as_deref(),
        guc_update_li.as_ref(),
        meta,
        name,
      )
    };
    let ef_search = read_guc_f32("hnsw.ef_search")?
      .unwrap_or(40.0)
      .round()
      .clamp(1.0, 1000.0) as usize;
    let iterative = match read_guc("hnsw.iterative_scan")?.as_deref().map(str::trim) {
      Some("off") => HnswIterativeMode::Off,
      Some("relaxed_order") => HnswIterativeMode::RelaxedOrder,
      _ => HnswIterativeMode::StrictOrder,
    };
    let max_scan_tuples = read_guc("hnsw.max_scan_tuples")?
      .and_then(|value| {
        value.trim().parse::<usize>().ok().or_else(|| {
          value
            .trim()
            .parse::<f32>()
            .ok()
            .map(|v| v.round().max(1.0) as usize)
        })
      })
      .unwrap_or(20_000)
      .max(1);
    let mem_multiplier = read_guc_f32("hnsw.scan_mem_multiplier")?
      .unwrap_or(1.0)
      .clamp(1.0, 1000.0);
    (ef_search, iterative, max_scan_tuples, mem_multiplier)
  };
  let work_mem = engine.runtime.work_mem.max(1);
  let per_tuple = query.len().saturating_mul(4).saturating_add(32).max(1);
  let mem_limit = ((work_mem as f64 * f64::from(mem_multiplier)) / per_tuple as f64).floor();
  let mem_limit = if mem_limit.is_finite() && mem_limit >= 1.0 {
    mem_limit.min(usize::MAX as f64) as usize
  } else {
    1
  };
  let limit = usize::try_from(ann.limit).unwrap_or(usize::MAX);
  let offset = usize::try_from(ann.offset).unwrap_or(usize::MAX);
  let vector_slot = usize::try_from(ann.vector_slot).unwrap_or(usize::MAX);
  let state = HnswSearchState::new(HnswSearchReq {
    engine,
    index: index_rc,
    store,
    txn,
    projection,
    residual,
    metric,
    query,
    vector_slot,
    limit,
    offset,
    ef_search,
    iterative,
    max_scan_tuples,
    mem_limit,
    budget,
    org_id,
    db_id,
    phys_table_id,
  });
  let chunk_ty = out_ty.clone();
  Ok(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
    ChunkRowsExec::new_async(
      chunk_ty,
      state,
      HnswSearchState::next_rows,
      HnswSearchState::reset,
    ),
  )))))
}

fn build_table_scan_fallback<B: KvStore + Clone + 'static>(
  store: TableStore,
  txn: SqlTxnHandle<B>,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  sys_col_li: &[SystemColumn],
  residual: Option<Predicate>,
) -> Box<PhysExec<B>> {
  let mut scan =
    TableScanExec::new(store, txn, projection, out_ty).with_sys_col_li(sys_col_li.to_vec());
  if let Some(pred) = residual {
    scan = scan.with_residual(pred);
  }
  Box::new(PhysExec::Scan(Box::new(ScanExec::Table(scan))))
}

fn read_hnsw_guc_text<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  sys_host: Option<&PgQueryHost<B, P>>,
  guc: Option<&HashMap<String, String>>,
  staged: Option<&super::GucUpdateLi>,
  meta: &TableMeta,
  name: &str,
) -> Result<Option<String>, ExecError> {
  let scope = plugin_scope_of(engine, sys_host, meta)?;
  if let Some(host) = sys_host {
    let plugin_host = ExecPluginHost {
      provider: &host.provider,
      scope,
    };
    if let Some(value) = PluginHost::get_guc(&plugin_host, name) {
      return Ok(Some(value.into_owned()));
    }
  }
  if let Some(staged) = staged {
    for write in staged.borrow().iter().rev() {
      if write.key.eq_ignore_ascii_case(name) {
        return Ok(write.value.clone());
      }
    }
  }
  if let Some(guc) = guc
    && let Some(value) = guc.get(name)
  {
    return Ok(Some(value.clone()));
  }
  Ok(
    engine
      .plugin_reg()
      .borrow()
      .get_guc_in(scope, name)
      .map(str::to_owned),
  )
}

fn read_hnsw_guc_f32<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  sys_host: Option<&PgQueryHost<B, P>>,
  guc: Option<&HashMap<String, String>>,
  staged: Option<&super::GucUpdateLi>,
  meta: &TableMeta,
  name: &str,
) -> Result<Option<f32>, ExecError> {
  if let Some(host) = sys_host {
    let scope = plugin_scope_of(engine, sys_host, meta)?;
    let plugin_host = ExecPluginHost {
      provider: &host.provider,
      scope,
    };
    if let Some(value) = PluginHost::get_guc_f32(&plugin_host, name) {
      return Ok(Some(value));
    }
  }
  Ok(
    read_hnsw_guc_text(engine, None, guc, staged, meta, name)?
      .and_then(|value| value.trim().parse::<f32>().ok()),
  )
}

fn plugin_scope_of<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  sys_host: Option<&PgQueryHost<B, P>>,
  meta: &TableMeta,
) -> Result<PluginScope, ExecError> {
  if let Some(host) = sys_host
    && let Some(reg) = host.provider.plugin_reg.as_ref()
  {
    return Ok(reg.borrow().active_scope());
  }
  engine
    .try_plugin_scope(meta.org_id, meta.db_id)
    .map_err(|err| ExecError::Diag(engine_diag(err)))
}

/// Annotates `plan` with the secondary-index and covering-scan choices that
/// execution will take so `EXPLAIN` matches runtime behaviour.
pub(super) fn annotate_explain_index_scans<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &BridgeCtx<'_, B, P>,
  plan: &mut PlanIr,
  param_li: &[OwnedDatum],
  stats: Option<&LoadedStats>,
) {
  let snapshot = plan.clone();
  let plan_ref = PlanIr::as_ref(&snapshot);
  let gin_active = plan_has_tsvector_match(&plan_ref);
  let eval_slot = SlotValue {
    param_li: param_li.to_vec(),
    effect: Some(Rc::clone(&ctx.effect)),
    ..SlotValue::default()
  };

  for (idx, dst_node) in plan
    .node_li
    .iter_mut()
    .enumerate()
    .take(snapshot.node_li.len())
  {
    let Ok(raw_id) = u32::try_from(idx) else {
      continue;
    };
    let id = PlanId(raw_id);
    match snapshot.node(id) {
      Some(PlanNode::Scan(scan)) => {
        if gin_active || !scan.sys_col_li.is_empty() || scan_lock_of(&plan_ref, id).is_some() {
          continue;
        }
        let Ok(meta) = ctx.table_meta(scan.table_id) else {
          continue;
        };
        if ctx
          .engine
          .tier2
          .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
        {
          continue;
        }
        let Ok(projection) = extract_col_ref_li(&plan_ref, scan.col_li.clone()) else {
          continue;
        };
        let pred_ctx = collect_scan_context_pred(&ScanPredReq {
          plan: &plan_ref,
          scan_id: id,
          scan_filter: scan.filter,
          meta: &meta,
          projection: &projection,
          slot: &eval_slot,
          now_micro: Some(ctx.stmt_now_micro),
        });
        if extract_pk_point_handle_li_with_prefix(
          &plan_ref,
          &pred_ctx.direct_pred_li,
          &PkPointCtx {
            meta: &meta,
            projection: Some(&projection),
            now_micro: Some(ctx.stmt_now_micro),
          },
          &eval_slot,
          &pred_ctx.eq_li,
        )
        .is_some()
        {
          continue;
        }
        let used_slot_li = compute_scan_used_slot_li(&plan_ref, id, projection.len());
        let hint_ctx = ScanHintCtx {
          plan: &plan_ref,
          scan_id: id,
          pred_ctx: &pred_ctx,
          meta: &meta,
          projection: &projection,
          used_slot_li: used_slot_li.as_deref(),
          slot: &eval_slot,
          now_micro: Some(ctx.stmt_now_micro),
        };
        let range_hint = extract_pk_range_and_limit_ctx(&hint_ctx);
        if range_hint.limit == Some(0) {
          continue;
        }
        let Some(idx_pick) = select_best_secondary_index_with_stats(&hint_ctx, &range_hint, stats)
        else {
          continue;
        };
        let index_only = build_covering_scan_plan(&CoveringCheck {
          table: &meta,
          index: &idx_pick.index,
          projection_li: &projection,
          used_slot_li: used_slot_li.as_deref(),
          sys_col_li: &scan.sys_col_li,
          has_lock: false,
        })
        .is_some();
        let key_slot = idx_pick
          .index
          .key_col_li
          .first()
          .and_then(|cid| projection.iter().position(|col| col == cid))
          .and_then(|pos| u32::try_from(pos).ok());
        *dst_node = PlanNode::IndexScan(Box::new(IndexScanNode {
          table_id: scan.table_id,
          index_id: idx_pick.index.index_id,
          schema_sig: scan.schema_sig,
          col_li: scan.col_li.clone(),
          key_slot,
          sys_col_li: scan.sys_col_li.clone(),
          index_only,
          filter: scan.filter,
          tier_policy: scan.tier_policy,
          order_li: index_order_li(&meta, &idx_pick.index),
        }));
      }
      Some(PlanNode::IndexScan(scan)) if scan.index_only => {
        let Ok(meta) = ctx.table_meta(scan.table_id) else {
          continue;
        };
        let Some(index) = meta
          .index_li
          .iter()
          .find(|item| item.index_id == scan.index_id)
        else {
          continue;
        };
        let Ok(projection) = extract_col_ref_li(&plan_ref, scan.col_li.clone()) else {
          continue;
        };
        let used_slot_li = compute_scan_used_slot_li(&plan_ref, id, projection.len());
        let has_lock = scan_lock_of(&plan_ref, id).is_some();
        let covered = scan
          .covering_scan_plan(&meta, index, &projection, used_slot_li.as_deref(), has_lock)
          .is_some();
        if !covered && let PlanNode::IndexScan(node) = dst_node {
          node.index_only = false;
        }
      }
      _ => {}
    }
  }
}
