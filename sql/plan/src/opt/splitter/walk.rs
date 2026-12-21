//! Single-pass post-order plan walk implementing the `CopTask`/`RootTask`
//! `attach2Task` model.
//!
//! Uses an explicit frame stack instead of native recursion so deeply nested
//! plans cannot overflow the thread stack.

use super::*;

/// Number of child tasks `node` attaches to before its own decision.
const fn child_cnt_of(node: &PlanNode) -> u8 {
  match node {
    PlanNode::Join(_) => 2,
    PlanNode::Scan(_)
    | PlanNode::IndexScan(_)
    | PlanNode::SetOp { .. }
    | PlanNode::Values(_)
    | PlanNode::TableFunc(_)
    | PlanNode::ViewScan(_)
    | PlanNode::SysViewScan(_)
    | PlanNode::Insert(_)
    | PlanNode::Update(_)
    | PlanNode::Delete(_)
    | PlanNode::Merge(_)
    | PlanNode::Copy(_)
    | PlanNode::Ddl(_)
    | PlanNode::Explain(_)
    | PlanNode::SingleRow => 0,
    PlanNode::Filter { .. }
    | PlanNode::Project { .. }
    | PlanNode::Aggregate(_)
    | PlanNode::Window(_)
    | PlanNode::Sort { .. }
    | PlanNode::Limit { .. }
    | PlanNode::Distinct { .. }
    | PlanNode::Lateral { .. }
    | PlanNode::CteRef(_) => 1,
  }
}

/// Child of `node` still to visit after `done` children have been attached.
fn next_child_of(node: &PlanNode, done: u8) -> Option<PlanId> {
  match (node, done) {
    (PlanNode::Join(join), 0) => Some(join.left),
    (PlanNode::Join(join), _) => Some(join.right),
    (PlanNode::Filter { input, .. }, _)
    | (PlanNode::Project { input, .. }, _)
    | (PlanNode::Sort { input, .. }, _)
    | (PlanNode::Limit { input, .. }, _)
    | (PlanNode::Distinct { input, .. }, _)
    | (PlanNode::Lateral { input, .. }, _)
    | (PlanNode::CteRef(input), _) => Some(*input),
    (PlanNode::Aggregate(agg), _) => Some(agg.input),
    (PlanNode::Window(window), _) => Some(window.input),
    _ => None,
  }
}

/// Merges the Mode A scopes of a join subtree.
fn merge_scope(left: Option<ScopeId>, right: Option<ScopeId>) -> Option<ScopeId> {
  match (left, right) {
    (Some(left), Some(right)) if left == right => Some(left),
    (Some(left), None) => Some(left),
    (None, Some(right)) => Some(right),
    _ => None,
  }
}

/// Updates `spec` with one `Limit` operator, marking nested or `WITH TIES`
/// bounds non-constant so row counts stay on the coordinator.
fn apply_limit(
  plan: &PlanRef<'_>,
  param_value_li: &[OwnedDatum],
  spec: &mut LimitSpec,
  limit: Option<ExprId>,
  offset: Option<ExprId>,
  has_ties: bool,
) {
  if has_ties || !spec.is_empty() {
    *spec = LimitSpec {
      limit: None,
      offset: None,
      non_const: true,
    };
    return;
  }
  if let Some(limit) = limit {
    match const_u64(plan, param_value_li, limit) {
      Some(value) => spec.limit = Some(value),
      None => spec.non_const = true,
    }
  }
  match offset {
    Some(offset) => match const_u64(plan, param_value_li, offset) {
      Some(value) => spec.offset = Some(value),
      None => spec.non_const = true,
    },
    None => spec.offset = Some(0),
  }
}

/// Promotes a [`CopTask`] into a [`RootTask`] when an operator crosses a
/// coordinator boundary.
fn promote_to_root(cop: CopTask) -> Box<RootTask> {
  let scan_id = Some(cop.scan_id);
  let scan_col_cnt = cop.scan_col_cnt;
  let scope_id = cop.scope_id;
  let tier_policy = cop.tier_policy;
  let out_ty_li = cop.out_ty_li.clone();
  Box::new(RootTask {
    cop: Some(cop),
    scan_id,
    scan_col_cnt,
    scope_id,
    tier_policy,
    out_ty_li,
    ..RootTask::default()
  })
}

/// Converts a [`CopTask`] into a barrier [`RootTask`] that keeps every scan
/// operator local on the coordinator.
fn barrier_from_cop(cop: CopTask) -> Box<RootTask> {
  Box::new(RootTask {
    scan: cop.scan,
    scan_id: Some(cop.scan_id),
    scan_col_cnt: cop.scan_col_cnt,
    scope_id: cop.scope_id,
    tier_policy: cop.tier_policy,
    scan_filter_li: cop.filter_li,
    rls_filter_li: cop.rls_filter_li,
    limit: cop.limit,
    local_sort: cop.sort.is_some(),
    project_depth: cop.project.as_ref().map_or(0, |proj| proj.depth),
    out_ty_li: cop.out_ty_li,
    is_barrier: true,
    ..RootTask::default()
  })
}

/// Pops the single child task of a unary operator.
fn pop_one(task_li: &mut Vec<Task>) -> Result<Task> {
  task_li
    .pop()
    .ok_or(Error::InvalidPlan("plan child is missing"))
}

/// Maps a bare column read of a projection output back to its item.
fn resolve_project_column(plan: &PlanRef<'_>, input: PlanId, expr: ExprId) -> Option<ExprId> {
  let ExprNode::Column(slot) = plan.expr.node(expr)? else {
    return None;
  };
  let PlanNode::Project { item_li, .. } = plan.node(input)? else {
    return None;
  };
  let index = item_li.start.checked_add(*slot)?;
  if index >= item_li.end {
    return None;
  }
  plan
    .project_item_li
    .get(index as usize)
    .map(|item| item.expr)
}

/// Whether any expression node in the subtree rooted at `root` is set-returning.
fn has_set_returning(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if plan.is_set_returning(id) {
      return true;
    }
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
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
        push_range(&mut stack, plan, when_li.clone());
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        push_range(&mut stack, plan, range.clone());
      }
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Int2(_)
      | ExprNode::Int4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint1(_)
      | ExprNode::Uint2(_)
      | ExprNode::Uint4(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::Column(_)
      | ExprNode::Param(_)
      | ExprNode::SqlUdf(_) => {}
    }
  }
  false
}

impl<'a, D: SqlDialect> TiKvPushdownSplitter<'a, D> {
  /// Single-pass post-order walk producing the final [`Task`] rooted at `id`.
  pub(crate) fn walk_task(
    &self,
    id: PlanId,
    active: &mut [bool],
    scalar_agg: Option<PlanId>,
  ) -> Result<Task> {
    if self.enter(id, active)? {
      return Ok(Task::Root(Box::new(RootTask {
        is_barrier: true,
        ..RootTask::default()
      })));
    }
    let mut stack: Vec<(PlanId, u8)> = vec![(id, 0)];
    let mut task_li: Vec<Task> = Vec::new();
    while let Some(&(frame_id, done)) = stack.last() {
      let Some(node) = self.plan.node(frame_id) else {
        return Err(Error::InvalidPlan("plan node is missing"));
      };
      let child_cnt = child_cnt_of(node);
      if done >= child_cnt {
        stack.pop();
        active[frame_id.index()] = false;
        let task = self.attach_to_task(frame_id, node, &mut task_li, scalar_agg)?;
        task_li.push(task);
        continue;
      }
      let Some(child) = next_child_of(node, done) else {
        return Err(Error::InvalidPlan("plan child is missing"));
      };
      if let Some(top) = stack.last_mut() {
        top.1 = done.saturating_add(1);
      }
      if self.enter(child, active)? {
        // Recursive CTE back-edge: keep the cycle on the coordinator.
        task_li.push(Task::Root(Box::new(RootTask {
          is_barrier: true,
          ..RootTask::default()
        })));
      } else {
        stack.push((child, 0));
      }
    }
    task_li
      .pop()
      .ok_or(Error::InvalidPlan("plan node is missing"))
  }

  /// Marks `id` active; returns `true` when already on the walk stack.
  fn enter(&self, id: PlanId, active: &mut [bool]) -> Result<bool> {
    let index = id.index();
    if index >= self.plan.node_li.len() {
      return Err(Error::InvalidPlan("plan node is missing"));
    }
    if active[index] {
      return Ok(true);
    }
    active[index] = true;
    Ok(false)
  }

  /// Attaches `node` onto its finished child task(s) (`attach2Task`).
  pub(crate) fn attach_to_task(
    &self,
    id: PlanId,
    node: &PlanNode,
    task_li: &mut Vec<Task>,
    scalar_agg: Option<PlanId>,
  ) -> Result<Task> {
    match node {
      PlanNode::Scan(scan) => Ok(self.attach_scan(id, scan)),
      PlanNode::IndexScan(scan) => Ok(self.attach_index_scan(id, scan)),
      PlanNode::Filter { pred, .. } => Ok(self.attach_filter(pop_one(task_li)?, *pred)),
      PlanNode::Project { item_li, .. } => Ok(self.attach_project(pop_one(task_li)?, item_li)),
      PlanNode::Aggregate(agg) => Ok(self.attach_aggregate(id, agg, pop_one(task_li)?, scalar_agg)),
      PlanNode::Window(window) => Ok(self.attach_window(window, pop_one(task_li)?)),
      PlanNode::Sort { input, key_li } => Ok(self.attach_sort(pop_one(task_li)?, *input, key_li)),
      PlanNode::Limit {
        limit,
        offset,
        ties,
        ..
      } => Ok(self.attach_limit(pop_one(task_li)?, *limit, *offset, ties.is_some())),
      PlanNode::Distinct { .. } => Ok(self.attach_distinct(pop_one(task_li)?)),
      PlanNode::Lateral { .. } => Ok(self.attach_lateral(id, pop_one(task_li)?)),
      PlanNode::CteRef(_) => pop_one(task_li),
      PlanNode::Join(_) => {
        let right = pop_one(task_li)?;
        let left = pop_one(task_li)?;
        Ok(Task::Root(Box::new(RootTask {
          has_join: true,
          is_barrier: true,
          scope_id: merge_scope(left.scope_id(), right.scope_id()),
          tier_policy: left.tier_policy().or_else(|| right.tier_policy()),
          ..RootTask::default()
        })))
      }
      PlanNode::SetOp { .. }
      | PlanNode::Values(_)
      | PlanNode::TableFunc(_)
      | PlanNode::ViewScan(_)
      | PlanNode::SysViewScan(_)
      | PlanNode::Insert(_)
      | PlanNode::Update(_)
      | PlanNode::Delete(_)
      | PlanNode::Merge(_)
      | PlanNode::Copy(_)
      | PlanNode::Ddl(_)
      | PlanNode::Explain(_) => Ok(Task::Root(Box::new(RootTask {
        unsupported: true,
        is_barrier: true,
        ..RootTask::default()
      }))),
      PlanNode::SingleRow => Ok(Task::Root(Box::new(RootTask {
        unsupported: true,
        ..RootTask::default()
      }))),
    }
  }

  fn attach_scan(&self, id: PlanId, scan: &ScanNode) -> Task {
    let is_barrier = self.plan.index_merge_of(id).is_some() || self.plan.sample_of(id).is_some();
    let rls = self.plan.is_rls_scan(id);
    let mut filter_li = Vec::new();
    let mut rls_filter_li = Vec::new();
    if let Some(filter) = scan.filter {
      filter_li.push(filter);
      if rls {
        rls_filter_li.push(filter);
      }
    }
    let scan_col_cnt = scan.col_li.end.saturating_sub(scan.col_li.start);
    if is_barrier {
      return Task::Root(Box::new(RootTask {
        scan: ScanPick::Base(Box::new(scan.clone())),
        scan_id: Some(id),
        scan_col_cnt,
        scope_id: scan.scope_id,
        tier_policy: Some(scan.tier_policy),
        scan_filter_li: filter_li,
        rls_filter_li,
        is_barrier: true,
        ..RootTask::default()
      }));
    }
    Task::Cop(Box::new(CopTask {
      scan: ScanPick::Base(Box::new(scan.clone())),
      scan_id: id,
      key_slot: scan.key_slot,
      scan_col_cnt,
      scope_id: scan.scope_id,
      tier_policy: Some(scan.tier_policy),
      filter_li,
      rls_filter_li,
      rls,
      project: None,
      sort: None,
      limit: LimitSpec::default(),
      out_ty_li: Vec::new(),
    }))
  }

  fn attach_index_scan(&self, id: PlanId, scan: &IndexScanNode) -> Task {
    let rls = self.plan.is_rls_scan(id);
    let mut filter_li = Vec::new();
    let mut rls_filter_li = Vec::new();
    if let Some(filter) = scan.filter {
      filter_li.push(filter);
      if rls {
        rls_filter_li.push(filter);
      }
    }
    Task::Cop(Box::new(CopTask {
      scan: ScanPick::Index(Box::new(scan.clone())),
      scan_id: id,
      key_slot: scan.key_slot,
      scan_col_cnt: scan.col_li.end.saturating_sub(scan.col_li.start),
      scope_id: scan.scope_id,
      tier_policy: Some(scan.tier_policy),
      filter_li,
      rls_filter_li,
      rls,
      project: None,
      sort: None,
      limit: LimitSpec::default(),
      out_ty_li: Vec::new(),
    }))
  }

  fn attach_filter(&self, task: Task, pred: ExprId) -> Task {
    match task {
      Task::Cop(mut cop) => {
        // A filter above `Project` or `Limit` cannot drop below it; promote
        // the task to `RootTask` so the predicate runs locally while keeping
        // the coprocessor pipeline underneath intact.
        if cop.project.is_some() || !cop.limit.is_empty() {
          let mut root = promote_to_root(*cop);
          root.above_pred_li.push(pred);
          return Task::Root(root);
        }
        if let Some(sort) = &mut cop.sort {
          sort.filter_above = true;
        }
        cop.filter_li.push(pred);
        Task::Cop(cop)
      }
      Task::Root(mut root) => {
        root.above_pred_li.push(pred);
        Task::Root(root)
      }
    }
  }

  fn attach_project(&self, task: Task, item_li: &Range<u32>) -> Task {
    let mut expr_li = Vec::with_capacity(item_li.end.saturating_sub(item_li.start) as usize);
    let mut out_ty_li = Vec::with_capacity(expr_li.capacity());
    for index in item_li.start..item_li.end {
      if let Some(item) = self.plan.project_item_li.get(index as usize) {
        expr_li.push(item.expr);
        out_ty_li.push(self.plan.expr_ty(item.expr).sql_type);
      }
    }
    match task {
      Task::Cop(mut cop) => {
        let has_srf = expr_li
          .iter()
          .any(|&expr| has_set_returning(&self.plan, expr));
        if has_srf || !cop.limit.is_empty() {
          let mut root = promote_to_root(*cop);
          root.project_depth = root.project_depth.saturating_add(1);
          root.out_ty_li = out_ty_li;
          return Task::Root(root);
        }
        let shape_changed = cop.project.is_some();
        let depth = cop
          .project
          .as_ref()
          .map_or(0, |proj| proj.depth)
          .saturating_add(1);
        cop.project = Some(PendingProject {
          item_li: expr_li,
          direct: !shape_changed,
          depth,
        });
        cop.out_ty_li = out_ty_li;
        Task::Cop(cop)
      }
      Task::Root(mut root) => {
        root.project_depth = root.project_depth.saturating_add(1);
        root.out_ty_li = out_ty_li;
        Task::Root(root)
      }
    }
  }

  fn attach_aggregate(
    &self,
    id: PlanId,
    agg: &AggregateNode,
    task: Task,
    scalar_agg: Option<PlanId>,
  ) -> Task {
    match task {
      Task::Cop(mut cop) => {
        let has_distinct_agg = (agg.agg_li.start..agg.agg_li.end).any(|index| {
          self
            .plan
            .agg_ref_li
            .get(index as usize)
            .and_then(|&agg_ref| self.plan.agg_item_li.get(agg_ref as usize))
            .is_some_and(|item| item.distinct)
        });
        let corr_pushdown = (scalar_agg == Some(id)
          && !has_distinct_agg
          && cop.project.is_none()
          && cop.limit.is_empty()
          && !cop.rls
          && cop.scan.base().is_some())
        .then(|| corr_agg_pushdown(&self.plan, agg, Some(cop.scan_id)))
        .flatten();
        let direct = cop.project.is_none() && cop.limit.is_empty();
        let input_project_li = cop
          .project
          .as_ref()
          .filter(|proj| {
            proj.depth == 1 && proj.direct && cop.sort.is_none() && cop.limit.is_empty()
          })
          .map(|proj| proj.item_li.clone());
        let corr_group_li = corr_pushdown.map(|pushdown| {
          cop.filter_li = pushdown.filter_li;
          pushdown.group_by_li
        });
        let mut root = promote_to_root(*cop);
        root.agg = Some(PendingAgg {
          node: agg.clone(),
          direct,
          input_project_li,
          corr_group_li,
        });
        Task::Root(root)
      }
      Task::Root(mut root) => {
        if root.agg.is_none() && root.window.is_none() && !root.distinct && !root.is_barrier {
          root.agg = Some(PendingAgg {
            node: agg.clone(),
            direct: false,
            input_project_li: None,
            corr_group_li: None,
          });
        }
        Task::Root(root)
      }
    }
  }

  fn attach_window(&self, window: &WindowNode, task: Task) -> Task {
    match task {
      Task::Cop(cop) => {
        let k = window_limit(&self.plan, window, &cop.filter_li);
        let input_project_depth = cop.project.as_ref().map_or(0, |proj| proj.depth);
        let mut root = promote_to_root(*cop);
        root.window = Some(PendingWindow {
          node: window.clone(),
          k,
          input_project_depth,
        });
        Task::Root(root)
      }
      Task::Root(mut root) => {
        if root.window.is_none() && !root.is_barrier {
          root.window = Some(PendingWindow {
            node: window.clone(),
            k: None,
            input_project_depth: root.project_depth,
          });
        }
        Task::Root(root)
      }
    }
  }

  fn attach_sort(&self, task: Task, input: PlanId, key_li: &Range<u32>) -> Task {
    match task {
      Task::Cop(mut cop) => {
        if !cop.limit.is_empty() {
          let mut root = promote_to_root(*cop);
          root.local_sort = true;
          return Task::Root(root);
        }
        let project_depth = cop.project.as_ref().map_or(0, |proj| proj.depth);
        let project_adjacent = project_depth == 1
          && cop.project.as_ref().is_some_and(|proj| proj.direct)
          && matches!(self.plan.node(input), Some(PlanNode::Project { .. }));
        let mut raw_key_li = Vec::new();
        let mut resolved_key_li = Vec::new();
        let mut all_ok = true;
        for index in key_li.start..key_li.end {
          let Some(key) = self.plan.sort_key_li.get(index as usize) else {
            continue;
          };
          let mut key = *key;
          raw_key_li.push(key);
          if project_depth == 0 {
            resolved_key_li.push(key);
            continue;
          }
          let Some(item_expr) = (if project_adjacent {
            resolve_project_column(&self.plan, input, key.expr)
          } else {
            None
          }) else {
            all_ok = false;
            continue;
          };
          key.expr = item_expr;
          resolved_key_li.push(key);
        }
        let slots_resolved = project_depth == 0 || all_ok;
        cop.sort = Some(PendingSort {
          key_li: if slots_resolved {
            resolved_key_li
          } else {
            raw_key_li
          },
          slots_resolved,
          filter_above: false,
        });
        Task::Cop(cop)
      }
      Task::Root(mut root) => {
        root.local_sort = true;
        Task::Root(root)
      }
    }
  }

  fn attach_limit(
    &self,
    task: Task,
    limit: Option<ExprId>,
    offset: Option<ExprId>,
    has_ties: bool,
  ) -> Task {
    match task {
      Task::Cop(mut cop) => {
        apply_limit(
          &self.plan,
          &self.ctx.param_value_li,
          &mut cop.limit,
          limit,
          offset,
          has_ties,
        );
        Task::Cop(cop)
      }
      Task::Root(mut root) => {
        apply_limit(
          &self.plan,
          &self.ctx.param_value_li,
          &mut root.limit,
          limit,
          offset,
          has_ties,
        );
        Task::Root(root)
      }
    }
  }

  fn attach_distinct(&self, task: Task) -> Task {
    match task {
      Task::Cop(cop) => {
        let mut root = promote_to_root(*cop);
        root.distinct = true;
        Task::Root(root)
      }
      Task::Root(mut root) => {
        root.distinct = true;
        Task::Root(root)
      }
    }
  }

  fn attach_lateral(&self, id: PlanId, task: Task) -> Task {
    if self.plan.hierarchy_of(id).is_none() && self.plan.sequence_of(id).is_none() {
      return task;
    }
    match task {
      Task::Cop(cop) => Task::Root(barrier_from_cop(*cop)),
      Task::Root(mut root) => {
        root.is_barrier = true;
        Task::Root(root)
      }
    }
  }
}
