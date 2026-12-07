//! Post-order plan walk: merges child state before deciding pushdown.

use super::*;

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
  pub(crate) fn walk(&self, id: PlanId, active: &mut [bool]) -> Result<WalkState> {
    let index = id.index();
    if index >= self.plan.node_li.len() {
      return Err(Error::InvalidPlan("plan node is missing"));
    }
    if active[index] {
      // Recursive CTE back-edge: stop descending and keep the plan local.
      return Ok(WalkState {
        barrier: true,
        ..WalkState::default()
      });
    }
    active[index] = true;
    let state = self.walk_node(id, active);
    active[index] = false;
    state
  }

  pub(crate) fn walk_node(&self, id: PlanId, active: &mut [bool]) -> Result<WalkState> {
    let Some(node) = self.plan.node(id) else {
      return Err(Error::InvalidPlan("plan node is missing"));
    };
    match node {
      PlanNode::Scan(scan) => {
        let mut state = WalkState {
          key_slot: scan.key_slot,
          scan_col_cnt: scan.col_li.end.saturating_sub(scan.col_li.start),
          scan: Some(scan.clone()),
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
      PlanNode::IndexScan(scan) => {
        let mut state = WalkState {
          key_slot: scan.key_slot,
          scan_col_cnt: scan.col_li.end.saturating_sub(scan.col_li.start),
          index: Some(scan.clone()),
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
      PlanNode::Filter { input, pred } => {
        let mut state = self.walk(*input, active)?;
        if state.shape_changed || state.barrier {
          state.filter_above = true;
          state.above_filter_cnt = state.above_filter_cnt.saturating_add(1);
          state.above_pred_li.push(*pred);
        } else {
          state.filter_li.push(*pred);
        }
        Ok(state)
      }
      PlanNode::Project { input, item_li } => {
        let mut state = self.walk(*input, active)?;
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
        let mut state = self.walk(agg.input, active)?;
        state.agg = Some(agg.clone());
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Window(window) => {
        let mut state = self.walk(window.input, active)?;
        state.window_k = window_limit(&self.plan, window, &state.filter_li);
        state.window = Some(window.clone());
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Sort { input, key_li } => {
        let mut state = self.walk(*input, active)?;
        state.sort_key_li.clear();
        for index in key_li.start..key_li.end {
          if let Some(key) = self.plan.sort_key_li.get(index as usize) {
            let mut key = *key;
            key.expr = resolve_sort_expr(&self.plan, *input, key.expr);
            state.sort_key_li.push(key);
          }
        }
        state.sort_cnt = state.sort_key_li.len() as u32;
        Ok(state)
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
      } => {
        let mut state = self.walk(*input, active)?;
        if state.limit.is_some()
          || state.offset.is_some()
          || state.offset_non_const
          || state.limit_non_const
        {
          // Nested `Limit` nodes cannot safely merge pushed bounds into one scan limit.
          state.limit = None;
          state.offset = None;
          state.limit_non_const = true;
          state.offset_non_const = true;
          state.filter_above = true;
          state.barrier = true;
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
      PlanNode::Distinct { input, .. } => {
        let mut state = self.walk(*input, active)?;
        state.distinct = true;
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Lateral { input, .. } => {
        let mut state = self.walk(*input, active)?;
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
      PlanNode::CteRef(input) => self.walk(*input, active),
      PlanNode::Join(join) => {
        let left = self.walk(join.left, active)?;
        let right = self.walk(join.right, active)?;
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
