//! `EXPLAIN` rendering and runtime statistics.

use anydb_kv::KvClient;
use anydb_plan::opt::PlanCost;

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
    if !matches!(
      inner_plan.node(inner_root),
      Some(
        PlanNode::Insert(_)
          | PlanNode::Update(_)
          | PlanNode::Delete(_)
          | PlanNode::Merge(_)
          | PlanNode::Copy(_)
          | PlanNode::Ddl(_)
          | PlanNode::Explain(_)
      )
    ) {
      inner_plan.stmt_kind = StmtKind::Select;
    }
    let _ = prune_columns(&mut inner_plan);
    let inner_ref = PlanIr::as_ref(&inner_plan);
    let split_ctx = build_splitter_ctx_for_leaf(ctx, &inner_ref, inner_root);
    let pushdown = TiKvPushdownSplitter::<PgDialect>::new(inner_ref, split_ctx)
      .split(inner_root)
      .map_err(plan_diag_err)?;
    let dag_stat =
      (option.analyze && option.tikv).then(|| Rc::new(RefCell::new(DagRuntimeStat::default())));

    let mut explain_plan = inner_plan.clone();
    annotate_explain_index_scans(ctx, &mut explain_plan, &param_li);
    let explain_ref = PlanIr::as_ref(&explain_plan);
    let cost_li = estimate_cost_li(&explain_ref, inner_root);
    let stat_src = if option.analyze {
      // `ANALYZE` actually runs the statement, including any data-modifying
      // CTE, so table privileges are enforced before the first write.
      check_plan_table_priv_with_transition(
        ctx.engine,
        ctx.auth,
        ctx.catalog.as_deref(),
        plan,
        ctx.transition_table_map.as_deref(),
      )?;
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
        cost_li,
      }
    } else {
      AnalyzeStatSrc {
        stat: None,
        root: inner_root,
        cost_li,
      }
    };

    let stat_guard = dag_stat.as_ref().map(|stat| stat.borrow());
    let tikv_dag = TiKvDag::from_pushdown(&pushdown, stat_guard.as_deref());
    let name_src = build_explain_name_src(ctx.engine, ctx.auth);
    explain(
      &explain_ref,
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
  let dir = engine.catalog.dir.borrow();
  let mut relation_li = HashMap::new();
  let mut index_li = HashMap::new();
  for (name, table) in dir.table_li(auth.tenant_id, auth.db_id) {
    let schema = dir
      .schema_by_id(auth.tenant_id, auth.db_id, table.meta.schema_id)
      .map_or("public", |schema| schema.name.as_str());
    relation_li.insert(table.meta.table_id, RelationName::new(schema, name));
    for index in &table.meta.index_li {
      index_li.insert(index.index_id, index.name.as_str().to_owned());
    }
  }
  let view_li = RELATION_LI
    .iter()
    .map(|spec| (spec.oid, RelationName::new(spec.schema, spec.name)))
    .collect();
  ExplainNameSrc {
    relation_li,
    index_li,
    view_li,
  }
}

pub(super) struct ExplainNameSrc {
  pub(super) relation_li: HashMap<TableId, RelationName>,
  pub(super) index_li: HashMap<IndexId, String>,
  pub(super) view_li: HashMap<u32, RelationName>,
}

impl ExplainName for ExplainNameSrc {
  fn relation(&self, table_id: TableId) -> Option<&RelationName> {
    self.relation_li.get(&table_id)
  }

  fn index_name(&self, index_id: IndexId) -> Option<&str> {
    self.index_li.get(&index_id).map(String::as_str)
  }

  fn view(&self, view_id: u32) -> Option<&RelationName> {
    self.view_li.get(&view_id)
  }
}

pub(super) struct AnalyzeStatSrc {
  pub(super) stat: Option<NodeStat>,
  pub(super) root: PlanId,
  pub(super) cost_li: HashMap<PlanId, PlanCost>,
}

impl ExplainStat for AnalyzeStatSrc {
  fn node(&self, id: PlanId) -> NodeStat {
    if id == self.root {
      self.stat.unwrap_or_default()
    } else {
      NodeStat::default()
    }
  }

  fn cost(&self, id: PlanId) -> Option<PlanCost> {
    self.cost_li.get(&id).copied()
  }
}

/// Estimates a cost for every plan node so `EXPLAIN (FORMAT JSON)` can render
/// real `Plan Rows`, startup cost and width fields.
fn estimate_cost_li(plan: &PlanRef<'_>, _root: PlanId) -> HashMap<PlanId, PlanCost> {
  let mut memo = HashMap::new();
  let mut visiting = HashSet::new();
  for index in 0..plan.node_li.len() {
    if let Ok(raw) = u32::try_from(index) {
      estimate_node(plan, PlanId(raw), &mut memo, &mut visiting);
    }
  }
  memo
}

fn estimate_node(
  plan: &PlanRef<'_>,
  id: PlanId,
  memo: &mut HashMap<PlanId, PlanCost>,
  visiting: &mut HashSet<PlanId>,
) -> PlanCost {
  if let Some(cost) = memo.get(&id) {
    return *cost;
  }
  if !visiting.insert(id) {
    return PlanCost {
      row_cnt: 1.0,
      self_cost: 0.1,
      total_cost: 0.1,
      cpu_cost: 0.1,
      width: 8.0,
      ..PlanCost::default()
    };
  }
  let Some(node) = plan.node(id) else {
    visiting.remove(&id);
    return PlanCost::default();
  };
  let child_li = plan_child_li(node);
  let mut child_total = 0.0_f64;
  let mut child_row = 1.0_f64;
  for (index, child) in child_li.iter().enumerate() {
    let child_cost = estimate_node(plan, *child, memo, visiting);
    child_total += child_cost.total_cost;
    if index == 0 {
      child_row = child_cost.row_cnt.max(1.0);
    }
  }
  let (row_cnt, width) = match node {
    PlanNode::SingleRow => (1.0, 0.0),
    PlanNode::Values(values) => {
      let width = f64::from(values.col_len.max(1)) * 8.0;
      let len = values.item_li.end.saturating_sub(values.item_li.start);
      let rows = f64::from(len) / f64::from(values.col_len.max(1));
      (rows.max(1.0), width)
    }
    PlanNode::Scan(scan) => (
      1000.0,
      f64::from(scan.col_li.end.saturating_sub(scan.col_li.start).max(1)) * 8.0,
    ),
    PlanNode::IndexScan(scan) => (
      100.0,
      f64::from(scan.col_li.end.saturating_sub(scan.col_li.start).max(1)) * 8.0,
    ),
    PlanNode::ViewScan(_) | PlanNode::SysViewScan(_) => (100.0, 8.0),
    PlanNode::TableFunc(tf) => (100.0, f64::from(tf.col_len.max(1)) * 8.0),
    PlanNode::Filter { .. } => ((child_row * 0.33).max(1.0), 8.0),
    PlanNode::Project { item_li, .. } => (
      child_row,
      f64::from(item_li.end.saturating_sub(item_li.start).max(1)) * 8.0,
    ),
    PlanNode::Aggregate(agg) => {
      let groups = agg.group_li.end.saturating_sub(agg.group_li.start);
      if groups == 0 {
        (1.0, 8.0)
      } else {
        ((child_row * 0.1).max(1.0), 8.0)
      }
    }
    PlanNode::Sort { .. } | PlanNode::Window(_) | PlanNode::Lateral { .. } => (child_row, 8.0),
    PlanNode::Limit { .. } => (child_row.clamp(1.0, 100.0), 8.0),
    PlanNode::Distinct { .. } => ((child_row * 0.5).max(1.0), 8.0),
    PlanNode::Join(join) => {
      let left = estimate_node(plan, join.left, memo, visiting)
        .row_cnt
        .max(1.0);
      let right = estimate_node(plan, join.right, memo, visiting)
        .row_cnt
        .max(1.0);
      ((left * right * 0.1).max(1.0), 8.0)
    }
    PlanNode::SetOp { left, right, .. } => {
      let left_rows = estimate_node(plan, *left, memo, visiting).row_cnt.max(1.0);
      let right_rows = estimate_node(plan, *right, memo, visiting).row_cnt.max(1.0);
      (left_rows + right_rows, 8.0)
    }
    PlanNode::CteRef(_) => (child_row, 8.0),
    _ => (1.0, 8.0),
  };
  let self_cost = row_cnt.mul_add(0.01, 0.1);
  let cost = PlanCost {
    row_cnt,
    self_cost,
    total_cost: child_total + self_cost,
    cpu_cost: self_cost,
    io_cost: 0.0,
    net_cost: 0.0,
    width,
  };
  visiting.remove(&id);
  memo.insert(id, cost);
  cost
}

/// Direct plan children in evaluation order.
fn plan_child_li(node: &PlanNode) -> Vec<PlanId> {
  match node {
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => vec![*input],
    PlanNode::Aggregate(agg) => vec![agg.input],
    PlanNode::Window(win) => vec![win.input],
    PlanNode::Join(join) => vec![join.left, join.right],
    PlanNode::SetOp { left, right, .. } => vec![*left, *right],
    _ => Vec::new(),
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
