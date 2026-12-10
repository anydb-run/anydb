//! `EXPLAIN` rendering and runtime statistics.

use anydb_kv::KvClient;

use super::{prelude::*, *};

pub(super) type ExplainOptionItem = (Box<str>, Box<str>);

/// Renders `EXPLAIN` / `EXPLAIN (TIKV)` / `EXPLAIN ANALYZE` using real splitter metadata.
pub(crate) async fn execute_explain<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
  option_li: &[ExplainOptionItem],
  inner_root: PlanId,
  param_li: Vec<OwnedDatum>,
) -> PgResult<String> {
  Box::pin(async move {
    let mapped: Vec<(String, String)> = option_li
      .iter()
      .map(|(name, value)| (name.to_string(), value.to_string()))
      .collect();
    let option = ExplainOption::from_option_li(mapped)
      .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;

    check_billing_privilege(plan, ctx.auth)?;
    let mut inner_plan = plan.clone().with_root(inner_root);
    let _ = prune_columns(&mut inner_plan);
    let inner_ref = PlanIr::as_ref(&inner_plan);
    let split_ctx = build_splitter_ctx_for_leaf(ctx, &inner_ref, inner_root);
    let pushdown = TiKvPushdownSplitter::<PgDialect>::new(inner_ref, split_ctx)
      .split(inner_root)
      .map_err(plan_diag_err)?;
    let dag_stat =
      (option.analyze && option.tikv).then(|| Rc::new(RefCell::new(DagRuntimeStat::default())));

    let stat_src = if option.analyze {
      let started = Instant::now();
      let row_li = execute_query_plan(ctx, &inner_plan, param_li, None, dag_stat.clone()).await?;
      let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
      AnalyzeStatSrc {
        stat: Some(NodeStat {
          startup_ms: 0.0,
          total_ms: elapsed_ms,
          row_cnt: u64::try_from(row_li.len()).unwrap_or(u64::MAX),
          loop_cnt: 1,
          ..NodeStat::default()
        }),
        root: inner_root,
      }
    } else {
      AnalyzeStatSrc {
        stat: None,
        root: inner_root,
      }
    };

    let stat_guard = dag_stat.as_ref().map(|stat| stat.borrow());
    let tikv_dag = TiKvDag::from_pushdown(&pushdown, stat_guard.as_deref());
    let name_src = build_explain_name_src(ctx.engine, ctx.auth);
    let plan_ref = PlanIr::as_ref(plan);
    explain::<PgDialect>(
      &plan_ref,
      &option,
      &name_src,
      &stat_src,
      option.tikv.then_some(&tikv_dag),
    )
    .map_err(|err| pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err.to_string()))
  })
  .await
}

pub(super) fn build_explain_name_src<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
) -> ExplainNameSrc {
  let dir = engine.dir.borrow();
  let relation_li = dir
    .table_li(auth.tenant_id, auth.db_id)
    .map(|(name, table)| {
      let schema = dir
        .schema_by_id(auth.tenant_id, auth.db_id, table.meta.schema_id)
        .map_or("public", |schema| schema.name.as_str());
      (table.meta.table_id, RelationName::new(schema, name))
    })
    .collect();
  let view_li = RELATION_LI
    .iter()
    .map(|spec| (spec.oid, RelationName::new(spec.schema, spec.name)))
    .collect();
  ExplainNameSrc {
    relation_li,
    view_li,
  }
}

pub(super) struct ExplainNameSrc {
  pub(super) relation_li: HashMap<TableId, RelationName>,
  pub(super) view_li: HashMap<u32, RelationName>,
}

impl ExplainName for ExplainNameSrc {
  fn relation(&self, table_id: TableId) -> Option<&RelationName> {
    self.relation_li.get(&table_id)
  }

  fn index_name(&self, _index_id: IndexId) -> Option<&str> {
    None
  }

  fn view(&self, view_id: u32) -> Option<&RelationName> {
    self.view_li.get(&view_id)
  }
}

pub(super) struct AnalyzeStatSrc {
  pub(super) stat: Option<NodeStat>,
  pub(super) root: PlanId,
}

impl ExplainStat for AnalyzeStatSrc {
  fn node(&self, id: PlanId) -> NodeStat {
    if id == self.root {
      self.stat.unwrap_or_default()
    } else {
      NodeStat::default()
    }
  }
}

/// Computes which output slots of `scan_id` are actually referenced by its
/// enclosing filter/project/aggregate chain so unreferenced columns can be skipped
/// during `decode_row`.
pub(super) fn compute_scan_used_slot_li(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_width: usize,
) -> Option<Vec<usize>> {
  if plan
    .slot_li
    .iter()
    .any(|slot| matches!(slot, Slot::OuterRef(_)))
  {
    return None;
  }
  let mut used: Vec<usize> = Vec::new();
  if let Some(PlanNode::Scan(scan)) = plan.node(scan_id)
    && let Some(filter) = scan.filter
  {
    collect_expr_col(plan, filter, scan_width, &mut used);
  }
  let mut cur = scan_id;
  loop {
    let parent_id = unique_plan_parent(plan, cur)?;
    match plan.node(parent_id)? {
      PlanNode::Filter { pred, .. } => {
        collect_expr_col(plan, *pred, scan_width, &mut used);
        cur = parent_id;
      }
      PlanNode::Project { item_li, .. } => {
        let slice = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)?;
        for item in slice {
          collect_expr_col(plan, item.expr, scan_width, &mut used);
        }
        break;
      }
      PlanNode::Aggregate(agg) => {
        let group_slice = plan
          .expr_ref_li
          .get(agg.group_li.start as usize..agg.group_li.end as usize)?;
        for &expr in group_slice {
          collect_expr_col(plan, expr, scan_width, &mut used);
        }
        let agg_ref_slice = plan
          .agg_ref_li
          .get(agg.agg_li.start as usize..agg.agg_li.end as usize)?;
        for &idx in agg_ref_slice {
          let item = plan.agg_item_li.get(idx as usize)?;
          if let Some(arg) = item.arg {
            collect_expr_col(plan, arg, scan_width, &mut used);
          }
          if let Some(delim) = item.delim {
            collect_expr_col(plan, delim, scan_width, &mut used);
          }
          if let Some(filter) = item.filter {
            collect_expr_col(plan, filter, scan_width, &mut used);
          }
        }
        break;
      }
      _ => return None,
    }
  }
  used.sort_unstable();
  used.dedup();
  Some(used)
}

pub(super) fn unique_plan_parent(plan: &PlanRef<'_>, child: PlanId) -> Option<PlanId> {
  let mut found: Option<PlanId> = None;
  for (idx, node) in plan.node_li.iter().enumerate() {
    let uses_child = match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => *input == child,
      PlanNode::Aggregate(agg) => agg.input == child,
      PlanNode::Window(win) => win.input == child,
      PlanNode::Join(join) => join.left == child || join.right == child,
      PlanNode::SetOp { left, right, .. } => *left == child || *right == child,
      PlanNode::Insert(ins) => ins.source_plan == Some(child),
      PlanNode::Update(upd) => plan
        .plan_ref_li
        .get(upd.from_plan_li.start as usize..upd.from_plan_li.end as usize)
        .is_some_and(|slice| slice.contains(&child)),
      PlanNode::Delete(del) => plan
        .plan_ref_li
        .get(del.using_plan_li.start as usize..del.using_plan_li.end as usize)
        .is_some_and(|slice| slice.contains(&child)),
      PlanNode::Merge(m) => m.source == child,
      PlanNode::Copy(c) => c.query == Some(child),
      PlanNode::Explain(e) => e.input == child,
      PlanNode::SingleRow
      | PlanNode::Scan(_)
      | PlanNode::IndexScan(_)
      | PlanNode::ViewScan(_)
      | PlanNode::SysViewScan(_)
      | PlanNode::Values(_)
      | PlanNode::TableFunc(_)
      | PlanNode::Ddl(_) => false,
    };
    if uses_child {
      if found.is_some() {
        return None;
      }
      found = u32::try_from(idx).ok().map(PlanId);
    }
  }
  found
}

pub(super) fn collect_expr_col(
  plan: &PlanRef<'_>,
  root: ExprId,
  scan_width: usize,
  out: &mut Vec<usize>,
) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Column(slot) => {
        let idx = *slot as usize;
        if idx < scan_width {
          out.push(idx);
        }
      }
      ExprNode::Param(slot) => {
        if let Some(Slot::Subquery(reference)) = plan.slot_li.get(*slot as usize)
          && let Some(left_li) = plan.expr.arg_slice(reference.left_li.clone())
        {
          stack.extend_from_slice(left_li);
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(slice) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(slice) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      _ => {}
    }
  }
}
