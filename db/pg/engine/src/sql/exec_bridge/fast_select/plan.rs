//! Plan recognition, limit resolution, and point-probe extraction.

use anydb_catalog::IndexMeta;
use anydb_exec::default_null_order;
use anydb_index::index_key_order_preserving;
use anydb_plan::{BoundValue, CatalogView, ProjectItem, SortKey, StmtKind};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::IndexState;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_sql_ir::NullOrder;

use super::super::{prelude::*, *};

/// Constant or bound-parameter `LIMIT`/`OFFSET` operand.
#[derive(Debug, Clone, Copy)]
pub(crate) enum LimitArg {
  Const(usize),
  Param(usize),
}

/// Pre-resolved executor metadata of a single-table point select.
pub(crate) struct PointSelectFastPlan {
  pub store: TableStore,
  pub lock: Option<(StoreLockStrength, LockWait)>,
  pub pred_li: Vec<ExprId>,
  pub projection: Vec<ColId>,
  pub project_slot_li: Vec<usize>,
  pub item_expr_li: Option<Vec<ExprId>>,
  pub is_identity_project: bool,
  pub pred_covered_by_pk: bool,
  pub(super) pk_probe: Option<super::pk_probe::PkProbePlan>,
  pub(super) unique_probe_li: Vec<super::pk_probe::UniqueProbePlan>,
  pub(super) direct_flat: Option<super::autocommit::DirectFlatPlan>,
  pub(crate) pk_sort_desc: Option<bool>,
  pub limit: Option<LimitArg>,
  pub inner_limit: Option<LimitArg>,
  pub offset: Option<LimitArg>,
  pub needs_effect: bool,
  pub has_param: bool,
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
///
/// A `Param` leaf may only reference a bound literal or query parameter. A
/// subquery, outer, aggregate or window slot is produced by the executor and
/// reads as `NULL` when evaluated without its runtime host.
pub(crate) fn plain_pred(plan: &PlanRef<'_>, expr: ExprId) -> bool {
  let mut cur = Some(expr);
  let mut stack = Vec::new();
  while let Some(id) = cur.take().or_else(|| stack.pop()) {
    match plan.expr.node(id) {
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
        | ExprNode::Column(_),
      ) => {}
      Some(ExprNode::Param(slot)) => {
        if !matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Literal(_) | Slot::Param(_))
        ) {
          return false;
        }
      }
      Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
        cur = Some(*arg);
      }
      Some(
        ExprNode::Binary { left, right, .. }
        | ExprNode::And(left, right)
        | ExprNode::Or(left, right)
        | ExprNode::IsDistinct { left, right, .. },
      ) => {
        cur = Some(*left);
        stack.push(*right);
      }
      Some(ExprNode::Coalesce(range)) => {
        let Some(arg_li) = plan.expr.arg_slice(range.clone()) else {
          return false;
        };
        stack.extend(arg_li.iter().copied().rev());
      }
      Some(ExprNode::FuncCall { id, arg_li }) => {
        let Some(arg_li) = plan.expr.arg_slice(arg_li.clone()) else {
          return false;
        };
        let shape_ok = match id {
          FuncId::ArrayAnyOp => {
            arg_li.len() == 3 && matches!(plan.expr.node(arg_li[2]), Some(ExprNode::Int4(0)))
          }
          FuncId::ArrayAnyEq => arg_li.len() == 2,
          FuncId::ArrayMake => true,
          _ => false,
        };
        if !shape_ok {
          return false;
        }
        stack.extend(arg_li.iter().copied().rev());
      }
      _ => return false,
    }
  }
  true
}

const fn is_calendar_ty(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Date
      | SqlType::Time
      | SqlType::TimeTz
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Interval
  )
}

/// Whether evaluating `expr` can consult session time-zone or side effects.
pub(crate) fn expr_needs_effect(plan: &PlanRef<'_>, expr: ExprId) -> bool {
  let mut cur = Some(expr);
  let mut stack = Vec::new();
  while let Some(id) = cur.take().or_else(|| stack.pop()) {
    if is_calendar_ty(plan.expr_ty(id).sql_type) {
      return true;
    }
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Cast { arg, to, .. } => {
        if is_calendar_ty(*to) {
          return true;
        }
        cur = Some(*arg);
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) => cur = Some(*arg),
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. } => {
        cur = Some(*left);
        stack.push(*right);
      }
      ExprNode::Param(slot) => {
        if matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Literal(
            BoundValue::Date(_) | BoundValue::Timestamp(_) | BoundValue::Interval(_)
          ))
        ) {
          return true;
        }
      }
      ExprNode::Coalesce(range)
      | ExprNode::FuncCall {
        id: FuncId::ArrayAnyOp | FuncId::ArrayAnyEq | FuncId::ArrayMake,
        arg_li: range,
      } => {
        if let Some(arg_li) = plan.expr.arg_slice(range.clone()) {
          stack.extend(arg_li.iter().copied().rev());
        }
      }
      ExprNode::FuncCall { .. } => return true,
      _ => {}
    }
  }
  false
}

/// Whether `plan` references any positional or named query parameter slot.
pub(crate) fn has_slot_param(plan: &PlanRef<'_>) -> bool {
  plan
    .slot_li
    .iter()
    .any(|slot| matches!(slot, Slot::Param(_)))
}

/// Whether every column reference of `expr` addresses the decoded row.
pub(crate) fn slots_within(ir: &ExprIr<'_>, expr: ExprId, col_cnt: usize) -> bool {
  let mut cur = Some(expr);
  let mut stack = Vec::new();
  while let Some(id) = cur.take().or_else(|| stack.pop()) {
    match ir.node(id) {
      Some(ExprNode::Column(slot)) => {
        if (*slot as usize) >= col_cnt {
          return false;
        }
      }
      Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
        cur = Some(*arg);
      }
      Some(
        ExprNode::Binary { left, right, .. }
        | ExprNode::And(left, right)
        | ExprNode::Or(left, right)
        | ExprNode::IsDistinct { left, right, .. },
      ) => {
        cur = Some(*left);
        stack.push(*right);
      }
      Some(ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. }) => {
        let Some(arg_li) = ir.arg_slice(range.clone()) else {
          return false;
        };
        stack.extend(arg_li.iter().copied().rev());
      }
      _ => {}
    }
  }
  true
}

fn parse_limit_arg(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<LimitArg> {
  for _ in 0..8 {
    match plan.expr.node(expr)? {
      ExprNode::Cast { arg, .. } => expr = *arg,
      ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
        Slot::Param(idx) => return Some(LimitArg::Param(*idx as usize)),
        _ => return None,
      },
      ExprNode::Int1(v) => return usize::try_from(*v).ok().map(LimitArg::Const),
      ExprNode::Int2(v) => return usize::try_from(*v).ok().map(LimitArg::Const),
      ExprNode::Int4(v) => return usize::try_from(*v).ok().map(LimitArg::Const),
      ExprNode::Int8(v) => return usize::try_from(*v).ok().map(LimitArg::Const),
      ExprNode::Uint1(v) => return Some(LimitArg::Const(usize::from(*v))),
      ExprNode::Uint2(v) => return Some(LimitArg::Const(usize::from(*v))),
      ExprNode::Uint4(v) => return usize::try_from(*v).ok().map(LimitArg::Const),
      ExprNode::Uint8(v) => return usize::try_from(*v).ok().map(LimitArg::Const),
      _ => return None,
    }
  }
  None
}

fn datum_nonneg_limit(datum: &OwnedDatum) -> Option<Option<usize>> {
  let n = match datum {
    OwnedDatum::Null => return Some(None),
    OwnedDatum::Int1(v) => usize::try_from(*v).ok()?,
    OwnedDatum::Int2(v) => usize::try_from(*v).ok()?,
    OwnedDatum::Int4(v) => usize::try_from(*v).ok()?,
    OwnedDatum::Int8(v) => usize::try_from(*v).ok()?,
    OwnedDatum::Uint1(v) => usize::from(*v),
    OwnedDatum::Uint2(v) => usize::from(*v),
    OwnedDatum::Uint4(v) => usize::try_from(*v).ok()?,
    OwnedDatum::Uint8(v) => usize::try_from(*v).ok()?,
    _ => return None,
  };
  Some(Some(n))
}

fn resolve_limit_arg(arg: LimitArg, param_li: &[OwnedDatum]) -> Option<Option<usize>> {
  match arg {
    LimitArg::Const(n) => Some(Some(n)),
    LimitArg::Param(i) => datum_nonneg_limit(param_li.get(i)?),
  }
}

pub(super) fn resolve_fast_limit(
  fast: &PointSelectFastPlan,
  param_li: &[OwnedDatum],
) -> Option<Option<usize>> {
  if let Some(off) = fast.offset
    && !matches!(resolve_limit_arg(off, param_li)?, None | Some(0))
  {
    return None;
  }
  let outer = match fast.limit {
    Some(lim) => resolve_limit_arg(lim, param_li)?,
    None => None,
  };
  let inner = match fast.inner_limit {
    Some(lim) => resolve_limit_arg(lim, param_li)?,
    None => None,
  };
  Some(match (outer, inner) {
    (Some(a), Some(b)) => Some(a.min(b)),
    (a, b) => a.or(b),
  })
}

pub(super) const fn is_point_unique_key_type(ty: SqlType) -> bool {
  use SqlType as T;
  matches!(
    ty,
    T::Bool
      | T::Int1
      | T::Int2
      | T::Int4
      | T::Int8
      | T::Uint1
      | T::Uint2
      | T::Uint4
      | T::Uint8
      | T::Text
      | T::Varchar
      | T::Bytea
      | T::Uuid
      | T::Date
      | T::Time
      | T::Timestamp
      | T::TimestampTz
      | T::Oid
  )
}

fn eligible_unique_index_li(meta: &TableMeta) -> Vec<IndexMeta> {
  meta
    .index_li
    .iter()
    .filter(|idx| {
      idx.unique
        && idx.is_btree()
        && idx.state == IndexState::Public
        && idx.expr_raw.is_none()
        && idx.pred_raw.is_none()
        && idx.key_attr_li.is_empty()
        && !idx.key_col_li.is_empty()
        && idx.key_col_li.iter().all(|cid| {
          meta
            .column(*cid)
            .is_some_and(|col| !col.dropped && is_point_unique_key_type(col.pg_type))
        })
    })
    .cloned()
    .collect()
}

/// Resolved point probe target for one execution of a cached fast plan.
pub(super) enum PointProbe<'a> {
  Pk(super::probe_key::PointKeySet),
  UniqueIndex {
    index_name: &'a str,
    keys: super::probe_key::PointKeySet,
    covered: bool,
  },
}

struct PkSortCheckCtx<'a> {
  plan: &'a PlanRef<'a>,
  catalog: &'a EmbedCatalog,
  meta: &'a TableMeta,
  projection: &'a [ColId],
  pk_li: &'a [ColId],
}

fn is_binary_compatible_collation(collate: &str) -> bool {
  collate.is_empty()
    || collate.eq_ignore_ascii_case("C")
    || collate.eq_ignore_ascii_case("POSIX")
    || collate.eq_ignore_ascii_case("default")
}

fn validate_pk_sort_keys(
  ctx: &PkSortCheckCtx<'_>,
  key_li: &[SortKey],
  project_item_li: Option<&[ProjectItem]>,
) -> Option<(usize, bool)> {
  if key_li.is_empty() || key_li.len() > ctx.pk_li.len() {
    return None;
  }
  let mut first_desc: Option<bool> = None;
  let mut sort_col_li = Vec::with_capacity(key_li.len());
  for key in key_li {
    let cid = match project_item_li {
      Some(item_li) => {
        let (slot, _) = unwrap_same_family_slot(ctx.plan, key.expr)?;
        let item = item_li.get(slot)?;
        unwrap_same_family_col(ctx.plan, item.expr, ctx.meta, Some(ctx.projection))?
      }
      None => unwrap_same_family_col(ctx.plan, key.expr, ctx.meta, Some(ctx.projection))?,
    };
    let col_meta = ctx.meta.column(cid)?;
    if !is_point_unique_key_type(col_meta.pg_type) || !index_key_order_preserving(col_meta.pg_type)
    {
      return None;
    }
    if matches!(col_meta.pg_type, SqlType::Text | SqlType::Varchar) {
      let db_meta = ctx.catalog.database_by_id(ctx.meta.db_id)?;
      if !is_binary_compatible_collation(db_meta.collate.as_str()) {
        return None;
      }
    }
    if key.null_order != NullOrder::Default
      && key.null_order != default_null_order::<PgDialect>(key.dir)
    {
      return None;
    }
    let desc = key.dir == SortDir::Desc;
    match first_desc {
      Some(expected) if expected != desc => return None,
      Some(_) => {}
      None => first_desc = Some(desc),
    }
    sort_col_li.push(cid);
  }
  if !ctx
    .pk_li
    .iter()
    .take(sort_col_li.len())
    .eq(sort_col_li.iter())
  {
    return None;
  }
  first_desc.map(|desc| (sort_col_li.len(), desc))
}

pub(super) fn resolve_point_probe<'a>(
  plan_ref: &PlanRef<'_>,
  fast: &'a PointSelectFastPlan,
  slot: &SlotValue,
  now_micro: i64,
) -> Option<PointProbe<'a>> {
  if let Some(pk_probe) = &fast.pk_probe {
    let mut keys = pk_probe.resolve(plan_ref, slot, now_micro)?;
    if let Some(desc) = fast.pk_sort_desc {
      keys.sort(desc);
    }
    return Some(PointProbe::Pk(keys));
  }
  for probe in &fast.unique_probe_li {
    let Some(keys) = probe.resolve(plan_ref, slot, now_micro) else {
      continue;
    };
    return Some(PointProbe::UniqueIndex {
      index_name: probe.index_name(),
      keys,
      covered: probe.is_covered(),
    });
  }
  None
}

impl PointSelectFastPlan {
  /// Recognizes the reachable single-table point-select shape regardless of dead nodes.
  pub(crate) fn build<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    plan: &Rc<PlanIr>,
    catalog: &EmbedCatalog,
    engine: &EngineCtx<B, P>,
  ) -> Option<Rc<Self>> {
    if plan.stmt_kind() != StmtKind::Select
      || !plan.dml_cte_li.is_empty()
      || !plan.rls_scan_li.is_empty()
      || !plan.recursive_cte_li.is_empty()
      || !plan.hierarchy_li.is_empty()
      || !plan.sequence_li.is_empty()
      || plan.has_materialized_cte()
    {
      return None;
    }
    let plan_ref = PlanIr::as_ref(plan);
    let root = plan.root();
    // Walk only the reachable root chain so unreachable dead nodes never
    // disqualify a valid point lookup.
    let (after_limit_id, limit, offset) = match plan.node(root)? {
      PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      } => {
        if ties.is_some() {
          return None;
        }
        let offset = match offset {
          Some(e) => Some(parse_limit_arg(&plan_ref, *e)?),
          None => None,
        };
        let limit = match limit {
          Some(e) => Some(parse_limit_arg(&plan_ref, *e)?),
          None => None,
        };
        (*input, limit, offset)
      }
      _ => (root, None, None),
    };
    let (project_id, outer_sort_keys) = match plan.node(after_limit_id)? {
      PlanNode::Sort { input, key_li } => (*input, Some(key_li.clone())),
      _ => (after_limit_id, None),
    };
    let PlanNode::Project { input, item_li } = plan.node(project_id)? else {
      return None;
    };
    let (after_inner_limit_id, inner_limit) = match plan.node(*input)? {
      PlanNode::Limit {
        input: next,
        limit: lim,
        offset: off,
        ties,
      } => {
        if ties.is_some() {
          return None;
        }
        if let Some(e) = off
          && !matches!(parse_limit_arg(&plan_ref, *e)?, LimitArg::Const(0))
        {
          return None;
        }
        let inner = match lim {
          Some(e) => Some(parse_limit_arg(&plan_ref, *e)?),
          None => None,
        };
        (*next, inner)
      }
      _ => (*input, None),
    };
    let (mut cur_id, inner_sort_keys) = match plan.node(after_inner_limit_id)? {
      PlanNode::Sort {
        input: next,
        key_li,
      } => (*next, Some(key_li.clone())),
      _ => (after_inner_limit_id, None),
    };
    let mut pred_li = Vec::new();
    let mut depth = 0_u32;
    let (scan_id, scan) = loop {
      if depth > 64 {
        return None;
      }
      depth = depth.saturating_add(1);
      match plan.node(cur_id)? {
        PlanNode::Filter { input: next, pred } => {
          pred_li.push(*pred);
          cur_id = *next;
        }
        PlanNode::Scan(scan) => break (cur_id, scan),
        _ => return None,
      }
    };
    let lock = match plan.lock_li.as_slice() {
      [] => None,
      [spec] if spec.plan == scan_id => {
        let strength = match spec.strength {
          AstLockStrength::Update => StoreLockStrength::Update,
          AstLockStrength::NoKeyUpdate => StoreLockStrength::NoKeyUpdate,
          AstLockStrength::Share => StoreLockStrength::Share,
          AstLockStrength::KeyShare => StoreLockStrength::KeyShare,
        };
        let wait = match spec.wait {
          AstLockWait::Block => LockWait::Block,
          AstLockWait::NoWait => LockWait::NoWait,
          AstLockWait::SkipLocked => LockWait::SkipLocked,
        };
        Some((strength, wait))
      }
      _ => return None,
    };
    if scan.tier_policy != TierPolicy::HOT_ONLY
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
    let visible_cnt = plan.output_li().len();
    if visible_cnt == 0 || visible_cnt > item_li.len() {
      return None;
    }
    let visible_item_li = &item_li[..visible_cnt];
    let mut project_slot_li = Vec::with_capacity(visible_item_li.len());
    let mut all_column = true;
    for item in visible_item_li {
      match plan_ref.expr.node(item.expr) {
        Some(ExprNode::Column(slot)) => {
          let slot = *slot as usize;
          if slot >= col_cnt {
            return None;
          }
          project_slot_li.push(slot);
        }
        Some(_)
          if plain_pred(&plan_ref, item.expr)
            && slots_within(&plan_ref.expr, item.expr, col_cnt) =>
        {
          all_column = false;
        }
        _ => return None,
      }
    }
    let item_expr_li: Option<Vec<ExprId>> = if all_column {
      None
    } else {
      Some(visible_item_li.iter().map(|item| item.expr).collect())
    };
    if all_column {
      project_slot_li.shrink_to_fit();
    } else {
      project_slot_li.clear();
    }
    if let Some(extra) = scan.filter {
      pred_li.push(extra);
    }
    if pred_li.is_empty()
      || !pred_li.iter().all(|expr| plain_pred(&plan_ref, *expr))
      || !pred_li
        .iter()
        .all(|expr| slots_within(&plan_ref.expr, *expr, col_cnt))
    {
      return None;
    }
    let meta = &catalog.table_by_id(scan.table_id)?.meta;
    if meta.tier_policy != TierPolicy::HOT_ONLY
      || engine
        .tier2
        .is_partitioned(meta.org_id, meta.db_id, meta.table_id)
    {
      return None;
    }
    let pk_li = pk_col_li(meta);
    let outer_sort = match outer_sort_keys {
      Some(range) => {
        let pk_li = pk_li?;
        let key_slice = plan
          .sort_key_li
          .get(range.start as usize..range.end as usize)?;
        let sort_ctx = PkSortCheckCtx {
          plan: &plan_ref,
          catalog,
          meta,
          projection: &projection,
          pk_li,
        };
        Some(validate_pk_sort_keys(&sort_ctx, key_slice, Some(item_li))?)
      }
      None => None,
    };
    let inner_sort = match inner_sort_keys {
      Some(range) => {
        let pk_li = pk_li?;
        let key_slice = plan
          .sort_key_li
          .get(range.start as usize..range.end as usize)?;
        let sort_ctx = PkSortCheckCtx {
          plan: &plan_ref,
          catalog,
          meta,
          projection: &projection,
          pk_li,
        };
        Some(validate_pk_sort_keys(&sort_ctx, key_slice, None)?)
      }
      None => None,
    };
    // An inner LIMIT below an outer SORT is only equivalent to sorting before
    // limiting when the inner side carries a matching-or-finer PK SORT.
    if let Some((outer_len, outer_desc)) = outer_sort
      && inner_limit.is_some()
      && !matches!(
        inner_sort,
        Some((inner_len, inner_desc)) if inner_desc == outer_desc && inner_len >= outer_len
      )
    {
      return None;
    }
    let pk_sort_desc = match (outer_sort, inner_sort) {
      (Some((_, outer)), Some((_, inner))) => {
        if outer != inner {
          return None;
        }
        Some(outer)
      }
      (Some((_, desc)), None) | (None, Some((_, desc))) => Some(desc),
      (None, None) => None,
    };
    let has_pk = pk_li.is_some();
    let unique_index_li = eligible_unique_index_li(meta);
    if !has_pk && unique_index_li.is_empty() {
      return None;
    }
    let needs_effect = pred_li
      .iter()
      .any(|expr| expr_needs_effect(&plan_ref, *expr))
      || item_expr_li
        .as_ref()
        .is_some_and(|li| li.iter().any(|expr| expr_needs_effect(&plan_ref, *expr)));
    let has_param = has_slot_param(&plan_ref);
    let store = TableStore::new(meta.clone(), handle_col(meta)).ok()?;
    let is_identity_project = project_slot_li.len() == col_cnt
      && project_slot_li
        .iter()
        .enumerate()
        .all(|(slot, &project)| slot == project);
    let pk_probe = if has_pk {
      super::pk_probe::PkProbePlan::build(&plan_ref, &pred_li, meta, &projection)
    } else {
      None
    };
    if pk_sort_desc.is_some() && pk_probe.is_none() {
      return None;
    }
    let unique_probe_li = if pk_sort_desc.is_some() {
      Vec::new()
    } else {
      unique_index_li
        .iter()
        .filter_map(|idx| {
          super::pk_probe::UniqueProbePlan::build(&plan_ref, &pred_li, meta, &projection, idx)
        })
        .collect::<Vec<_>>()
    };
    let pred_covered_by_pk = has_pk
      && pk_probe
        .as_ref()
        .is_some_and(super::pk_probe::PkProbePlan::is_covered);
    let probe_covered = pred_covered_by_pk
      || unique_probe_li
        .iter()
        .any(super::pk_probe::UniqueProbePlan::is_covered);
    let direct_flat = if probe_covered && item_expr_li.is_none() {
      super::autocommit::DirectFlatPlan::build(meta, &projection, &project_slot_li)
    } else {
      None
    };
    Some(Rc::new(Self {
      store,
      lock,
      pred_li,
      projection,
      project_slot_li,
      item_expr_li,
      is_identity_project,
      pred_covered_by_pk,
      pk_probe,
      unique_probe_li,
      direct_flat,
      pk_sort_desc,
      limit,
      inner_limit,
      offset,
      needs_effect,
      has_param,
    }))
  }
}
