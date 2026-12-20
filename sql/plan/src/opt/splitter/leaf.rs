//! Single-pass post-order `O(V)` per-leaf splitting across joins, set
//! operations, subqueries and CTEs.

use super::*;

/// Shared graph traversal state for single-pass post-order leaf splitting.
struct SplitWalkState<'s> {
  in_degree: &'s [u32],
  visited: Vec<bool>,
  active: Vec<bool>,
}

/// Stack item produced during single-pass post-order leaf splitting.
enum SplitTask {
  /// Active pipeline still belonging to one maximal leaf subtree.
  Live(Task),
  /// Boundary (`Join`, `SetOp`, shared scan, or materialized `CteRef`) whose
  /// child pipelines have already been flushed into `out`.
  Boundary,
}

/// Appends the structural plan children of `node`.
fn push_child_li(node: &PlanNode, out: &mut Vec<PlanId>) {
  match node {
    PlanNode::Join(join) => {
      out.push(join.left);
      out.push(join.right);
    }
    PlanNode::SetOp { left, right, .. } => {
      out.push(*left);
      out.push(*right);
    }
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => out.push(*input),
    PlanNode::Aggregate(agg) => out.push(agg.input),
    PlanNode::Window(window) => out.push(window.input),
    _ => {}
  }
}

/// Collects every `Slot::Subquery` `(plan, kind)` referenced directly by `node`'s
/// expressions (filter, projection items, sort/limit/distinct keys, join `ON`,
/// agg/window operands, etc.).
fn push_node_subquery_ref_li(
  plan: &PlanRef<'_>,
  node: &PlanNode,
  out: &mut Vec<(PlanId, SubqueryKind)>,
) {
  let mut expr_li = Vec::new();
  match node {
    PlanNode::Filter { pred, .. } => expr_li.push(*pred),
    PlanNode::Scan(scan) => {
      if let Some(filter) = scan.filter {
        expr_li.push(filter);
      }
    }
    PlanNode::IndexScan(scan) => {
      if let Some(filter) = scan.filter {
        expr_li.push(filter);
      }
    }
    PlanNode::ViewScan(scan) => {
      if let Some(filter) = scan.filter {
        expr_li.push(filter);
      }
    }
    PlanNode::SysViewScan(scan) => {
      if let Some(filter) = scan.filter {
        expr_li.push(filter);
      }
    }
    PlanNode::Project { item_li, .. } => {
      if let Some(slice) = plan
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      {
        expr_li.extend(slice.iter().map(|item| item.expr));
      }
    }
    PlanNode::Join(join) => {
      if let Some(on) = join.on {
        expr_li.push(on);
      }
    }
    PlanNode::Sort { key_li, .. } => {
      if let Some(slice) = plan
        .sort_key_li
        .get(key_li.start as usize..key_li.end as usize)
      {
        expr_li.extend(slice.iter().map(|key| key.expr));
      }
    }
    PlanNode::Limit {
      limit,
      offset,
      ties,
      ..
    } => {
      if let Some(expr) = limit {
        expr_li.push(*expr);
      }
      if let Some(expr) = offset {
        expr_li.push(*expr);
      }
      if let Some(range) = ties
        && let Some(slice) = plan
          .sort_key_li
          .get(range.start as usize..range.end as usize)
      {
        expr_li.extend(slice.iter().map(|key| key.expr));
      }
    }
    PlanNode::Distinct { on_li, .. } => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(on_li.start as usize..on_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
    }
    PlanNode::Aggregate(agg) => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(agg.group_li.start as usize..agg.group_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
      if let Some(slice) = plan
        .agg_ref_li
        .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
      {
        for &agg_ref in slice {
          if let Some(item) = plan.agg_item_li.get(agg_ref as usize) {
            if let Some(arg) = item.arg {
              expr_li.push(arg);
            }
            if let Some(delim) = item.delim {
              expr_li.push(delim);
            }
            if let Some(filter) = item.filter {
              expr_li.push(filter);
            }
            if let Some(order_slice) = plan
              .sort_key_li
              .get(item.order_li.start as usize..item.order_li.end as usize)
            {
              expr_li.extend(order_slice.iter().map(|key| key.expr));
            }
          }
        }
      }
      if let Some(having) = agg.having {
        expr_li.push(having);
      }
    }
    PlanNode::Window(win) => {
      if let Some(qualify) = win.qualify {
        expr_li.push(qualify);
      }
      if let Some(slice) = plan
        .window_ref_li
        .get(win.window_li.start as usize..win.window_li.end as usize)
      {
        for &win_ref in slice {
          if let Some(item) = plan.window_item_li.get(win_ref as usize) {
            if let Some(arg) = item.arg {
              expr_li.push(arg);
            }
            if let Some(filter) = item.filter {
              expr_li.push(filter);
            }
            if let Some(p_slice) = plan
              .expr_ref_li
              .get(item.partition_li.start as usize..item.partition_li.end as usize)
            {
              expr_li.extend_from_slice(p_slice);
            }
            if let Some(order_slice) = plan
              .sort_key_li
              .get(item.order_li.start as usize..item.order_li.end as usize)
            {
              expr_li.extend(order_slice.iter().map(|key| key.expr));
            }
          }
        }
      }
    }
    _ => {}
  }
  for root_expr in expr_li {
    visit_expr(plan, root_expr, &mut |_, expr_node| {
      if let ExprNode::Param(slot) = expr_node
        && let Some(Slot::Subquery(reference)) = plan.slot_li.get(*slot as usize)
        && reference.plan.index() < plan.node_li.len()
      {
        if let Some((_, existing)) = out.iter_mut().find(|(id, _)| *id == reference.plan) {
          if matches!(*existing, SubqueryKind::Exists)
            && !matches!(reference.kind, SubqueryKind::Exists)
          {
            *existing = reference.kind;
          }
        } else {
          out.push((reference.plan, reference.kind));
        }
      }
    });
  }
}

/// Collects unique `Slot::Subquery` roots referenced directly by `node`.
fn push_node_subquery_li(plan: &PlanRef<'_>, node: &PlanNode, out: &mut Vec<PlanId>) {
  let mut ref_li = Vec::new();
  push_node_subquery_ref_li(plan, node, &mut ref_li);
  for (sub_plan, _) in ref_li {
    if !out.contains(&sub_plan) {
      out.push(sub_plan);
    }
  }
}

/// Collects every `Slot::Subquery` `(plan, kind)` transitively reachable from
/// `plan.root`, CTE bodies, and DML-CTE roots.
///
/// Dead/retired subquery slots left behind after decorrelation are ignored.
pub(crate) fn collect_reachable_subquery_li(plan: &PlanRef<'_>) -> Vec<(PlanId, SubqueryKind)> {
  let node_cnt = plan.node_li.len();
  let mut root_li = Vec::with_capacity(1 + plan.cte_li.len() + plan.dml_cte_li.len());
  if plan.root.index() < node_cnt {
    root_li.push(plan.root);
  }
  for cte in plan.cte_li {
    if cte.body.index() < node_cnt && !root_li.contains(&cte.body) {
      root_li.push(cte.body);
    }
  }
  for &(dml_root, _) in plan.dml_cte_li {
    if dml_root.index() < node_cnt && !root_li.contains(&dml_root) {
      root_li.push(dml_root);
    }
  }
  let mut seen = vec![false; node_cnt];
  let mut child_li = Vec::new();
  let mut ref_li = Vec::new();
  let mut out: Vec<(PlanId, SubqueryKind)> = Vec::new();
  let mut r_idx = 0usize;
  while r_idx < root_li.len() {
    let root = root_li[r_idx];
    r_idx += 1;
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
      let idx = id.index();
      if idx >= node_cnt || seen[idx] {
        continue;
      }
      seen[idx] = true;
      let Some(node) = plan.node(id) else {
        continue;
      };
      child_li.clear();
      push_child_li(node, &mut child_li);
      for &child in &child_li {
        if child.index() < node_cnt && !seen[child.index()] {
          stack.push(child);
        }
      }
      ref_li.clear();
      push_node_subquery_ref_li(plan, node, &mut ref_li);
      for (sub_plan, kind) in ref_li.drain(..) {
        if let Some((_, existing)) = out.iter_mut().find(|(id, _)| *id == sub_plan) {
          if matches!(*existing, SubqueryKind::Exists) && !matches!(kind, SubqueryKind::Exists) {
            *existing = kind;
          }
        } else {
          out.push((sub_plan, kind));
        }
        if !root_li.contains(&sub_plan) {
          root_li.push(sub_plan);
        }
      }
    }
  }
  out
}

/// Returns `true` when `node` is a `CteRef` referencing a CTE body that must be
/// split independently rather than absorbing consumer operators.
fn is_cte_barrier(plan: &PlanRef<'_>, node: &PlanNode, in_degree: &[u32]) -> bool {
  let PlanNode::CteRef(input) = node else {
    return false;
  };
  let idx = input.index();
  if idx >= in_degree.len() {
    return true;
  }
  in_degree[idx] > 1
    || plan.cte_of(*input).is_some_and(|cte| cte.materialized)
    || plan.recursive_cte_ref(*input).is_some()
    || plan.dml_cte_li.iter().any(|(root, _)| root == input)
}

/// Computes `in_degree` for all nodes reachable from `root_li` (plus CTE bodies
/// and DML-CTE roots when `include_nested` is true).
fn collect_roots_and_indegree(
  plan: &PlanRef<'_>,
  start: PlanId,
  include_nested: bool,
) -> (Vec<PlanId>, Vec<u32>) {
  let node_cnt = plan.node_li.len();
  let mut root_li = vec![start];
  if include_nested && start == plan.root {
    for cte in plan.cte_li {
      if cte.body.index() < node_cnt && !root_li.contains(&cte.body) {
        root_li.push(cte.body);
      }
    }
    for &(dml_root, _) in plan.dml_cte_li {
      if dml_root.index() < node_cnt && !root_li.contains(&dml_root) {
        root_li.push(dml_root);
      }
    }
  }
  let mut seen = vec![false; node_cnt];
  let mut in_degree = vec![0u32; node_cnt];
  let mut child_li = Vec::new();
  let mut sub_li = Vec::new();
  let mut r_idx = 0usize;
  while r_idx < root_li.len() {
    let root = root_li[r_idx];
    r_idx += 1;
    let Some(slot) = seen.get_mut(root.index()) else {
      continue;
    };
    if *slot {
      continue;
    }
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
      let idx = id.index();
      if idx >= node_cnt || seen[idx] {
        continue;
      }
      seen[idx] = true;
      let Some(node) = plan.node(id) else {
        continue;
      };
      child_li.clear();
      push_child_li(node, &mut child_li);
      for &child in &child_li {
        let c_idx = child.index();
        if c_idx < node_cnt {
          in_degree[c_idx] = in_degree[c_idx].saturating_add(1);
          if !seen[c_idx] {
            stack.push(child);
          }
        }
      }
      if include_nested {
        sub_li.clear();
        push_node_subquery_li(plan, node, &mut sub_li);
        for &sub_root in &sub_li {
          if !root_li.contains(&sub_root) {
            root_li.push(sub_root);
          }
        }
      }
    }
  }
  (root_li, in_degree)
}

impl<D: SqlDialect> TiKvPushdownSplitter<'_, D> {
  /// Splits every maximal non-barrier subtree below `root` into its own pipeline.
  pub fn split_per_leaf(&self, root: PlanId) -> Result<Vec<LeafPushdown>> {
    self.split_per_leaf_with(root, |_| self.ctx.clone())
  }

  /// Splits every maximal non-barrier subtree below `root` in a single
  /// post-order pass `O(V)`, calling `ctx_of` with each leaf's scan node id.
  pub fn split_per_leaf_with(
    &self,
    root: PlanId,
    ctx_of: impl Fn(PlanId) -> SplitterCtx,
  ) -> Result<Vec<LeafPushdown>> {
    self.split_roots_single_pass(root, false, ctx_of)
  }

  /// Splits the main root plus every transitively reachable `Slot::Subquery`,
  /// CTE body, and DML-CTE root in a single post-order pass `O(V)`.
  pub fn split_all_leaves(&self, root: PlanId) -> Result<Vec<LeafPushdown>> {
    self.split_all_leaves_with(root, |_| self.ctx.clone())
  }

  /// Splits the main root plus every transitively reachable `Slot::Subquery`,
  /// CTE body, and DML-CTE root with a per-leaf context resolver.
  pub fn split_all_leaves_with(
    &self,
    root: PlanId,
    ctx_of: impl Fn(PlanId) -> SplitterCtx,
  ) -> Result<Vec<LeafPushdown>> {
    self.split_roots_single_pass(root, true, ctx_of)
  }

  fn split_roots_single_pass(
    &self,
    start: PlanId,
    include_nested: bool,
    ctx_of: impl Fn(PlanId) -> SplitterCtx,
  ) -> Result<Vec<LeafPushdown>> {
    let node_cnt = self.plan.node_li.len();
    if start.index() >= node_cnt {
      return Err(Error::InvalidPlan("plan node is missing"));
    }
    let (root_li, in_degree) = collect_roots_and_indegree(&self.plan, start, include_nested);
    let mut walk_state = SplitWalkState {
      in_degree: &in_degree,
      visited: vec![false; node_cnt],
      active: vec![false; node_cnt],
    };
    let mut out = Vec::new();
    let mut seen_scan_li: Vec<PlanId> = Vec::new();
    let mut flush = |leaf_root: PlanId, task: Task, allow_scanless: bool| -> Result<()> {
      let leaf_ctx = ctx_of(leaf_root);
      let plan = Self::new(self.plan, leaf_ctx).finish_task(task)?;
      if let Some(scan_id) = plan.scan_plan_id {
        if !seen_scan_li.contains(&scan_id) {
          seen_scan_li.push(scan_id);
          out.push(LeafPushdown {
            scan_plan_id: Some(scan_id),
            table_id: plan.scan_table_id,
            plan,
          });
        }
      } else if allow_scanless && out.is_empty() {
        out.push(LeafPushdown {
          scan_plan_id: None,
          table_id: plan.scan_table_id,
          plan,
        });
      }
      Ok(())
    };

    for (root_pos, &root) in root_li.iter().enumerate() {
      let is_primary = root_pos == 0;
      if root.index() >= node_cnt || walk_state.visited[root.index()] {
        continue;
      }
      let scalar_agg = scalar_agg_target(&self.plan, root);
      let top = self.walk_split_root(root, scalar_agg, &mut walk_state, &mut flush)?;
      if let SplitTask::Live(task) = top {
        let leaf_id = match &task {
          Task::Cop(cop) => cop.scan_id,
          Task::Root(root_task) => root_task.scan_id.unwrap_or(root),
        };
        flush(leaf_id, task, is_primary)?;
      }
    }
    Ok(out)
  }

  fn walk_split_root(
    &self,
    root: PlanId,
    scalar_agg: Option<PlanId>,
    state: &mut SplitWalkState<'_>,
    flush: &mut impl FnMut(PlanId, Task, bool) -> Result<()>,
  ) -> Result<SplitTask> {
    let mut stack: Vec<(PlanId, u8)> = vec![(root, 0)];
    let mut task_li: Vec<SplitTask> = Vec::new();
    let mut child_li = Vec::new();
    state.active[root.index()] = true;

    while let Some(&(frame_id, done)) = stack.last() {
      let Some(node) = self.plan.node(frame_id) else {
        return Err(Error::InvalidPlan("plan node is missing"));
      };
      child_li.clear();
      push_child_li(node, &mut child_li);
      let child_cnt = u8::try_from(child_li.len()).unwrap_or(u8::MAX);
      if done < child_cnt {
        let child = child_li[done as usize];
        if let Some(top) = stack.last_mut() {
          top.1 = done.saturating_add(1);
        }
        let c_idx = child.index();
        if c_idx >= self.plan.node_li.len() {
          return Err(Error::InvalidPlan("plan node is missing"));
        }
        if state.active[c_idx] || state.visited[c_idx] {
          // Recursive back-edge or already-flushed shared node.
          task_li.push(SplitTask::Boundary);
        } else {
          state.active[c_idx] = true;
          stack.push((child, 0));
        }
        continue;
      }

      stack.pop();
      let f_idx = frame_id.index();
      state.active[f_idx] = false;
      state.visited[f_idx] = true;

      let result = match node {
        PlanNode::Join(_) | PlanNode::SetOp { .. } => {
          let mut popped = Vec::with_capacity(child_cnt as usize);
          for _ in 0..child_cnt {
            if let Some(item) = task_li.pop() {
              popped.push(item);
            }
          }
          popped.reverse();
          for item in popped {
            if let SplitTask::Live(child_task) = item {
              let leaf_id = match &child_task {
                Task::Cop(cop) => cop.scan_id,
                Task::Root(root_task) => root_task.scan_id.unwrap_or(frame_id),
              };
              flush(leaf_id, child_task, false)?;
            }
          }
          SplitTask::Boundary
        }
        PlanNode::CteRef(_) if is_cte_barrier(&self.plan, node, state.in_degree) => {
          if let Some(SplitTask::Live(child_task)) = task_li.pop() {
            let leaf_id = match &child_task {
              Task::Cop(cop) => cop.scan_id,
              Task::Root(root_task) => root_task.scan_id.unwrap_or(frame_id),
            };
            flush(leaf_id, child_task, false)?;
          }
          SplitTask::Boundary
        }
        _ => {
          let is_shared = frame_id != root && state.in_degree[f_idx] > 1;
          if child_cnt == 0 {
            let mut single = Vec::new();
            let attached = self.attach_to_task(frame_id, node, &mut single, scalar_agg)?;
            if is_shared {
              let leaf_id = match &attached {
                Task::Cop(cop) => cop.scan_id,
                Task::Root(root_task) => root_task.scan_id.unwrap_or(frame_id),
              };
              flush(leaf_id, attached, false)?;
              SplitTask::Boundary
            } else {
              SplitTask::Live(attached)
            }
          } else {
            let child_task = task_li
              .pop()
              .ok_or(Error::InvalidPlan("plan child is missing"))?;
            match child_task {
              SplitTask::Boundary => SplitTask::Boundary,
              SplitTask::Live(inner) => {
                let mut single = vec![inner];
                let attached = self.attach_to_task(frame_id, node, &mut single, scalar_agg)?;
                if is_shared {
                  let leaf_id = match &attached {
                    Task::Cop(cop) => cop.scan_id,
                    Task::Root(root_task) => root_task.scan_id.unwrap_or(frame_id),
                  };
                  flush(leaf_id, attached, false)?;
                  SplitTask::Boundary
                } else {
                  SplitTask::Live(attached)
                }
              }
            }
          }
        }
      };
      task_li.push(result);
    }

    task_li
      .pop()
      .ok_or(Error::InvalidPlan("plan node is missing"))
  }
}
