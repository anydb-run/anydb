//! Cached primary-key point read fast path.
//!
//! A point select is fully described by the bound plan and the catalog snapshot
//! it was prepared against. Resolving the store and the projection slots once
//! lets a cache hit skip the splitter, the compiler and the generic row
//! pipeline. An autocommit statement can even skip the transaction entirely.
use anydb_exec::predicate_holds_env;
use anydb_kv::{GetReq, KvClient};
use anydb_plan::{CatalogView, StmtKind};
use anydb_sql_dialect::NoSysView;

use super::{prelude::*, *};
use crate::{engine::PRIV_SELECT, sql::diag::store_error_diag};

/// Pre-resolved executor metadata of a single-table primary-key point select.
///
/// The binder output of `SELECT ... WHERE pk = ...` is stable for the whole
/// catalog epoch, so the table store, the scan projection and the predicate
/// list are resolved once at prepare time. A cache hit then reads the row and
/// projects it without running the splitter, the compiler or a `PhysExec<B>` tree.
pub(crate) struct PointSelectFastPlan {
  /// Store bound to the pinned table descriptor.
  pub store: TableStore,
  /// Scan and post-scan predicates, all of which must hold for the row.
  pub pred_li: Vec<ExprId>,
  /// Columns decoded from the stored row.
  pub projection: Vec<ColId>,
  /// Scan slots of the final projection, in output order.
  pub project_slot_li: Vec<usize>,
  /// Whether the final projection is the decoded row in scan order.
  pub is_identity_project: bool,
}

impl fmt::Debug for PointSelectFastPlan {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PointSelectFastPlan")
      .field("table", &self.store.meta().name.as_str())
      .field("col_cnt", &self.projection.len())
      .finish_non_exhaustive()
  }
}

/// Whether `expr` only uses operators a host-free evaluator can run.
pub(super) fn plain_pred(ir: &ExprIr<'_>, expr: ExprId, depth: u32) -> bool {
  if depth > 64 {
    return false;
  }
  match ir.node(expr) {
    Some(
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::Column(_)
      | ExprNode::Param(_),
    ) => true,
    Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
      plain_pred(ir, *arg, depth.saturating_add(1))
    }
    Some(
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. },
    ) => {
      plain_pred(ir, *left, depth.saturating_add(1))
        && plain_pred(ir, *right, depth.saturating_add(1))
    }
    _ => false,
  }
}

/// Whether every column reference of `expr` addresses the decoded row.
pub(super) fn slots_within(ir: &ExprIr<'_>, expr: ExprId, col_cnt: usize, depth: u32) -> bool {
  if depth > 64 {
    return false;
  }
  match ir.node(expr) {
    Some(ExprNode::Column(slot)) => (*slot as usize) < col_cnt,
    Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
      slots_within(ir, *arg, col_cnt, depth.saturating_add(1))
    }
    Some(
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. },
    ) => {
      slots_within(ir, *left, col_cnt, depth.saturating_add(1))
        && slots_within(ir, *right, col_cnt, depth.saturating_add(1))
    }
    _ => true,
  }
}

impl PointSelectFastPlan {
  /// Recognizes the single-table point-select shape and resolves its metadata.
  pub(crate) fn build<B: KvClient>(
    plan: &Rc<PlanIr>,
    catalog: &EmbedCatalog,
    engine: &EngineCtx<B>,
  ) -> Option<Rc<Self>> {
    if plan.stmt_kind() != StmtKind::Select
      || !plan.dml_cte_li.is_empty()
      || !plan.lock_li.is_empty()
      || !plan.rls_scan_li.is_empty()
      || !plan.recursive_cte_li.is_empty()
      || !plan.hierarchy_li.is_empty()
      || !plan.sequence_li.is_empty()
      || plan.node_li.len() != 3
    {
      return None;
    }
    let plan_ref = PlanIr::as_ref(plan);
    let PlanNode::Project {
      input: filter_id,
      item_li,
    } = plan.node(plan.root())?
    else {
      return None;
    };
    let PlanNode::Filter {
      input: scan_id,
      pred,
    } = plan.node(*filter_id)?
    else {
      return None;
    };
    let PlanNode::Scan(scan) = plan.node(*scan_id)? else {
      return None;
    };
    if !scan.sys_col_li.is_empty()
      || scan.tier_policy != TierPolicy::HOT_ONLY
      || plan_has_tsvector_match(&plan_ref)
      || plan_uses_ext(&plan_ref)
    {
      return None;
    }
    let projection = extract_col_ref_li(&plan_ref, scan.col_li.clone()).ok()?;
    let col_cnt = projection.len();
    let item_li = plan
      .project_item_li
      .get(item_li.start as usize..item_li.end as usize)?;
    let mut project_slot_li = Vec::with_capacity(item_li.len());
    for item in item_li {
      // Restrict the projection to plain columns so expression semantics stay
      // with the generic compiler.
      let Some(ExprNode::Column(slot)) = plan_ref.expr.node(item.expr) else {
        return None;
      };
      let slot = *slot as usize;
      if slot >= col_cnt {
        return None;
      }
      project_slot_li.push(slot);
    }
    if project_slot_li.is_empty() {
      return None;
    }
    let mut pred_li = vec![*pred];
    if let Some(extra) = scan.filter {
      pred_li.push(extra);
    }
    // A function call could read session or cluster state that only the full
    // executor binds; keep those predicates on the generic path.
    if !pred_li
      .iter()
      .all(|expr| plain_pred(&plan_ref.expr, *expr, 0))
    {
      return None;
    }
    if !pred_li
      .iter()
      .all(|expr| slots_within(&plan_ref.expr, *expr, col_cnt, 0))
    {
      return None;
    }
    let meta = &catalog.table_by_id(scan.table_id)?.meta;
    // A partitioned table stores its rows in child tables, so a point read of
    // the parent's store would miss them; the generic path routes the key.
    if meta.tier_policy != TierPolicy::HOT_ONLY
      || engine
        .tier2
        .is_partitioned(meta.tenant_id, meta.db_id, meta.name.as_str())
    {
      return None;
    }
    pk_col_li(meta)?;
    let store = TableStore::new(meta.clone(), handle_col(meta)).ok()?;
    let is_identity_project = project_slot_li.len() == col_cnt
      && project_slot_li
        .iter()
        .enumerate()
        .all(|(slot, &project)| slot == project);
    Some(Rc::new(Self {
      store,
      pred_li,
      projection,
      project_slot_li,
      is_identity_project,
    }))
  }
}

/// Projects a decoded row into output order without cloning untouched columns.
///
/// An identity projection moves the row through; distinct slots move each value
/// out of the row; a repeated slot falls back to cloning because the earlier
/// occurrence already consumed its value.
fn project_row(fast: &PointSelectFastPlan, row: DataRow) -> DataRow {
  if fast.is_identity_project {
    return row;
  }
  let mut seen = vec![false; row.len()];
  let mut distinct = true;
  for &slot in &fast.project_slot_li {
    match seen.get_mut(slot) {
      Some(flag) if !*flag => *flag = true,
      _ => {
        distinct = false;
        break;
      }
    }
  }
  if distinct {
    let mut value_li: Vec<Option<OwnedDatum>> = row.into_iter().map(Some).collect();
    fast
      .project_slot_li
      .iter()
      .map(|&slot| {
        value_li
          .get_mut(slot)
          .and_then(Option::take)
          .unwrap_or(OwnedDatum::Null)
      })
      .collect()
  } else {
    fast
      .project_slot_li
      .iter()
      .map(|&slot| row.get(slot).cloned().unwrap_or(OwnedDatum::Null))
      .collect()
  }
}

/// Executes a cached point select, or returns `None` when its parameters do
/// not resolve to exactly one primary key.
pub(crate) async fn execute_point_select_fast<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
) -> PgResult<Option<Vec<DataRow>>> {
  super::analyze::check_one_table_priv(
    ctx.engine,
    ctx.auth,
    ctx.catalog.as_deref(),
    fast.store.meta(),
    PRIV_SELECT,
  )?;
  let plan_ref = PlanIr::as_ref(plan);
  // The key predicate may cast a calendar value, so constant folding needs the
  // session effect that carries the statement time zone.
  let slot = SlotValue {
    param_li: param_li.to_vec(),
    effect: Some(Rc::clone(&ctx.effect)),
    ..SlotValue::default()
  };
  let Some(handle_li) = extract_pk_point_handle_li(
    &plan_ref,
    &fast.pred_li,
    fast.store.meta(),
    Some(&fast.projection),
    &slot,
    Some(ctx.stmt_now_micro),
  ) else {
    return Ok(None);
  };
  let [handle] = handle_li.as_slice() else {
    return Ok(None);
  };
  let row = {
    let mut txn = ctx.txn.lock().await;
    fast
      .store
      .get_projected_row(&mut txn, handle, &fast.projection)
      .await
      .map_err(store_error_diag)?
  };
  let Some(row) = row else {
    return Ok(Some(Vec::new()));
  };
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.stmt_now_micro),
    effect: Some(ctx.effect.as_ref()),
  };
  for pred in &fast.pred_li {
    if !predicate_holds_env(&plan_ref, *pred, &row, &slot, env).map_err(exec_diag)? {
      return Ok(Some(Vec::new()));
    }
  }
  Ok(Some(vec![project_row(fast, row)]))
}

/// Session facts the autocommit fast path needs before the bridge exists.
pub(crate) struct AutocommitSelectCtx<'a, B: KvClient = anydb_kv::TiKvClient> {
  /// Engine owning the storage backend.
  pub engine: &'a EngineCtx<B>,
  /// Effective session `timezone`, used by calendar predicates.
  pub time_zone: &'a str,
}

/// Executes a cached point select without opening a transaction.
///
/// Autocommit has no overlay and no commit, so one snapshot read at a fresh
/// timestamp answers the statement. Every part of the fast plan was checked to
/// be host-free at build time, so no session transaction is observable.
pub(crate) async fn execute_point_select_autocommit<B: KvClient>(
  ctx: AutocommitSelectCtx<'_, B>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
  stmt_now_micro: i64,
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<DataRow>>> {
  let AutocommitSelectCtx { engine, time_zone } = ctx;
  let plan_ref = PlanIr::as_ref(plan);
  // The autocommit fast path runs before the bridge exists, so it rebuilds the
  // session effect from the effective `timezone` for calendar predicates.
  let mut effect = EvalEffect::default();
  effect.set_time_zone_name(time_zone);
  let effect_cell = Rc::new(RefCell::new(effect));
  let slot = SlotValue {
    param_li: param_li.to_vec(),
    effect: Some(Rc::clone(&effect_cell)),
    ..SlotValue::default()
  };
  let Some(handle_li) = extract_pk_point_handle_li(
    &plan_ref,
    &fast.pred_li,
    fast.store.meta(),
    Some(&fast.projection),
    &slot,
    Some(stmt_now_micro),
  ) else {
    return Ok(None);
  };
  let [handle] = handle_li.as_slice() else {
    return Ok(None);
  };
  let backend = engine.kv_backend();
  let ts = backend
    .tso()
    .await
    .map_err(|err| store_error_diag(err.into()))?;
  let raw = backend
    .get(GetReq {
      key_li: vec![fast.store.row_key(handle)],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: None,
    })
    .await
    .map_err(|err| store_error_diag(err.into()))?
    .into_iter()
    .next()
    .flatten();
  let Some(raw) = raw else {
    return Ok(Some(Vec::new()));
  };
  let row = fast
    .store
    .decode_projected(&raw, &fast.projection)
    .map_err(store_error_diag)?;
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(stmt_now_micro),
    effect: Some(&effect_cell),
  };
  for pred in &fast.pred_li {
    if !predicate_holds_env(&plan_ref, *pred, &row, &slot, env).map_err(exec_diag)? {
      return Ok(Some(Vec::new()));
    }
  }
  Ok(Some(vec![project_row(fast, row)]))
}
