//! Post-order plan walk: merges child state before deciding pushdown.
//!
//! The walk keeps an explicit frame stack instead of native recursion, so a
//! deeply nested plan cannot overflow the thread stack. Every operator still
//! merges its children before deciding whether a filter sits above a
//! shape-changing operator, and a recursive CTE back-edge keeps the plan
//! local exactly as the recursive form did.

use super::*;

/// Number of child states `node` merges before its own decision.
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

/// Child of `node` still to walk after `done` children have merged.
///
/// Callers only ask while a frame has unfinished children, so the fallback
/// arm only covers childless nodes and an out-of-range plan child.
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

impl<'a, D: SqlDialect> TiKvPushdownSplitter<'a, D> {
  /// Post-order walk: every operator merges its children before deciding
  /// whether a filter sits above a shape-changing operator.
  pub(crate) fn walk(
    &self,
    id: PlanId,
    active: &mut [bool],
    scalar_agg: Option<PlanId>,
  ) -> Result<WalkState> {
    let mut stack: Vec<(PlanId, u8)> = Vec::new();
    if self.enter(id, active)? {
      // A walk never starts inside its own subtree; treat a hot entry as a
      // barrier the same way the recursive form did.
      return Ok(WalkState {
        barrier: true,
        ..WalkState::default()
      });
    }
    stack.push((id, 0));
    let mut value_li: Vec<WalkState> = Vec::new();
    while let Some(&(frame_id, done)) = stack.last() {
      let Some(node) = self.plan.node(frame_id) else {
        return Err(Error::InvalidPlan("plan node is missing"));
      };
      let child_cnt = child_cnt_of(node);
      if done >= child_cnt {
        stack.pop();
        active[frame_id.index()] = false;
        let state = self.merge_node(frame_id, node, &mut value_li, scalar_agg)?;
        value_li.push(state);
        continue;
      }
      let Some(child) = next_child_of(node, done) else {
        return Err(Error::InvalidPlan("plan child is missing"));
      };
      if let Some(top) = stack.last_mut() {
        top.1 = done.saturating_add(1);
      }
      if self.enter(child, active)? {
        // Recursive CTE back-edge: stop descending and keep the plan local.
        value_li.push(WalkState {
          barrier: true,
          ..WalkState::default()
        });
      } else {
        stack.push((child, 0));
      }
    }
    value_li
      .pop()
      .ok_or(Error::InvalidPlan("plan node is missing"))
  }

  /// Guards one child before descending, mirroring the recursive entry check.
  ///
  /// Returns `true` when the node is already on the walk stack, so its
  /// subtree must resolve to a barrier; marks the node active otherwise.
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

  /// Combines the finished child states of `id` with its own shape.
  fn merge_node(
    &self,
    id: PlanId,
    node: &PlanNode,
    value_li: &mut Vec<WalkState>,
    scalar_agg: Option<PlanId>,
  ) -> Result<WalkState> {
    match node {
      PlanNode::Scan(scan) => {
        let is_index_merge = self.plan.index_merge_of(id).is_some();
        // `TABLESAMPLE` must keep the base scan local: row or region selection
        // happens before any predicate or projection pushed into TiKV.
        let is_sample = self.plan.sample_of(id).is_some();
        let mut state = WalkState {
          key_slot: scan.key_slot,
          scan_col_cnt: scan.col_li.end.saturating_sub(scan.col_li.start),
          scan: ScanPick::Base(scan.clone()),
          scan_id: Some(id),
          scope_id: scan.scope_id,
          tier_policy: Some(scan.tier_policy),
          barrier: is_index_merge || is_sample,
          ..WalkState::default()
        };
        let rls = self.plan.is_rls_scan(id);
        if let Some(filter) = scan.filter {
          state.filter_li.push(filter);
          if rls {
            state.rls = true;
            state.rls_filter_li.push(filter);
          }
        }
        Ok(state)
      }
      PlanNode::IndexScan(scan) => {
        let mut state = WalkState {
          key_slot: scan.key_slot,
          scan_col_cnt: scan.col_li.end.saturating_sub(scan.col_li.start),
          scan: ScanPick::Index(scan.clone()),
          scan_id: Some(id),
          scope_id: scan.scope_id,
          tier_policy: Some(scan.tier_policy),
          ..WalkState::default()
        };
        let rls = self.plan.is_rls_scan(id);
        if let Some(filter) = scan.filter {
          state.filter_li.push(filter);
          if rls {
            state.rls = true;
            state.rls_filter_li.push(filter);
          }
        }
        Ok(state)
      }
      PlanNode::Filter { pred, .. } => {
        let mut state = pop_one(value_li)?;
        if state.shape_changed || state.barrier {
          state.filter_above = true;
          state.above_filter_cnt = state.above_filter_cnt.saturating_add(1);
          if state.agg.is_some()
            && state.window.is_none()
            && !state.distinct
            && !state.has_join
            && state.limit.is_none()
            && state.offset.is_none()
            && !state.limit_non_const
            && !state.offset_non_const
            && !state.barrier
          {
            state.having_filter_cnt = state.having_filter_cnt.saturating_add(1);
          }
          state.above_pred_li.push(*pred);
        } else {
          if state.sort_cnt > 0 {
            state.filter_above_sort = true;
          }
          state.filter_li.push(*pred);
        }
        Ok(state)
      }
      PlanNode::Project { item_li, .. } => {
        let mut state = pop_one(value_li)?;
        state.project_depth = state.project_depth.saturating_add(1);
        // Only a projection reading scan columns directly may be pushed into
        // TiKV. An outer projection over an inner one addresses the inner
        // output slots, which must not be mistaken for scan slots.
        state.project_direct = !state.shape_changed;
        state.project_cnt = if state.project_direct {
          item_li.end.saturating_sub(item_li.start)
        } else {
          0
        };
        state.project_item_li.clear();
        // The outermost projection defines the result schema; a later
        // post-order visit overwrites an inner projection's metadata.
        state.out_ty_li.clear();
        for index in item_li.start..item_li.end {
          if let Some(item) = self.plan.project_item_li.get(index as usize) {
            state.project_item_li.push(item.expr);
            state.out_ty_li.push(self.plan.expr_ty(item.expr).sql_type);
          }
        }
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Aggregate(agg) => {
        let mut state = pop_one(value_li)?;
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
          && !state.shape_changed
          && !state.rls
          && state.scan.base().is_some())
        .then(|| corr_agg_pushdown(&self.plan, agg, state.scan_id))
        .flatten();
        let project_under_agg = state.project_depth == 1
          && state.project_direct
          && state.agg.is_none()
          && state.window.is_none()
          && !state.distinct
          && !state.filter_above
          && !state.has_join
          && state.sort_cnt == 0
          && state.limit.is_none()
          && state.offset.is_none()
          && !state.limit_non_const
          && !state.offset_non_const;
        state.agg_direct = !state.shape_changed;
        state.agg_project_item_li = project_under_agg.then(|| state.project_item_li.clone());
        state.agg = Some(agg.as_ref().clone());
        if let Some(pushdown) = corr_pushdown {
          state.filter_li = pushdown.filter_li;
          state.corr_group_li = Some(pushdown.group_by_li);
        }
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Window(window) => {
        let mut state = pop_one(value_li)?;
        state.window_k = window_limit(&self.plan, window, &state.filter_li);
        state.window_input_project_depth = state.project_depth;
        state.window = Some(window.clone());
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Sort { input, key_li } => {
        let mut state = pop_one(value_li)?;
        // The new sort sits above every filter already merged, so only later
        // filters can block a top-N.
        state.filter_above_sort = false;
        let direct_project =
          matches!(self.plan.node(*input), Some(PlanNode::Project { .. }));
        let project_adjacent = state.project_depth == 1 && direct_project && state.project_direct;
        let mut raw_key_li = Vec::new();
        let mut resolved_key_li = Vec::new();
        let mut all_ok = true;
        for index in key_li.start..key_li.end {
          if let Some(key) = self.plan.sort_key_li.get(index as usize) {
            let mut key = *key;
            raw_key_li.push(key);
            if state.project_depth == 0 {
              resolved_key_li.push(key);
              continue;
            }
            let Some(item_expr) = (if project_adjacent {
              resolve_project_column(&self.plan, *input, key.expr)
            } else {
              None
            }) else {
              all_ok = false;
              continue;
            };
            // A direct adjacent projection already evaluates its item
            // expressions over raw scan slots, so TiKV's top-N can sort by
            // the projected vector metric or scalar expression directly.
            key.expr = item_expr;
            resolved_key_li.push(key);
          }
        }
        state.sort_key_li =
          if state.project_depth == 0 || all_ok { resolved_key_li } else { raw_key_li };
        state.sort_slots_resolved = state.project_depth == 0 || all_ok;
        state.sort_cnt = state.sort_key_li.len() as u32;
        Ok(state)
      }
      PlanNode::Limit {
        limit,
        offset,
        ties,
        ..
      } => {
        let mut state = pop_one(value_li)?;
        if ties.is_some()
          || state.limit.is_some()
          || state.offset.is_some()
          || state.offset_non_const
          || state.limit_non_const
        {
          // Nested `Limit` nodes cannot merge into one pushed bound, so the
          // row count stays local. Scans, selections and partial aggregates
          // below the limit still keep their pushdown.
          state.limit = None;
          state.offset = None;
          state.limit_non_const = true;
          state.offset_non_const = true;
        } else {
          if let Some(limit) = limit {
            match literal_u64(&self.plan, *limit) {
              Some(value) => state.limit = Some(value),
              None => state.limit_non_const = true,
            }
          }
          match offset {
            Some(offset) => match literal_u64(&self.plan, *offset) {
              Some(value) => state.offset = Some(value),
              None => state.offset_non_const = true,
            },
            None => state.offset = Some(0),
          }
        }
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Distinct { .. } => {
        let mut state = pop_one(value_li)?;
        state.distinct = true;
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Lateral { .. } => {
        let mut state = pop_one(value_li)?;
        // A hierarchy or sequence carrier computes a row shape the coprocessor
        // cannot reproduce: `LEVEL`, `PRIOR` and `NEXTVAL` must stay on the
        // host. Treat the carrier as a barrier so no predicate or projection
        // above it is pushed into the scan below.
        if self.plan.hierarchy_of(id).is_some() || self.plan.sequence_of(id).is_some() {
          state.shape_changed = true;
          state.barrier = true;
        }
        Ok(state)
      }
      PlanNode::CteRef(_) => pop_one(value_li),
      PlanNode::Join(_) => {
        let right = pop_one(value_li)?;
        let left = pop_one(value_li)?;
        Ok(WalkState {
          has_join: true,
          barrier: true,
          scope_id: merge_scope(left.scope_id, right.scope_id),
          tier_policy: left.tier_policy.or(right.tier_policy),
          ..WalkState::default()
        })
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
      | PlanNode::Explain(_) => Ok(WalkState {
        unsupported: true,
        barrier: true,
        ..WalkState::default()
      }),
      PlanNode::SingleRow => Ok(WalkState {
        unsupported: true,
        ..WalkState::default()
      }),
    }
  }
}

/// Pops the single merged input of a unary operator.
fn pop_one(value_li: &mut Vec<WalkState>) -> Result<WalkState> {
  value_li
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
  plan.project_item_li.get(index as usize).map(|item| item.expr)
}
