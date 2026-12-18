//! Per-leaf split of a plan whose root is a join.

use super::*;

/// Appends the child plans a join barrier can descend into.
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

impl<D: SqlDialect> TiKvPushdownSplitter<'_, D> {
  /// Splits every maximal non-join subtree below `root` into its own pipeline.
  ///
  /// A `Join` and a `SetOp` are always executed locally, so each input may
  /// pick a different index, key range or partitioned-table scope. Single-input
  /// operators above a barrier are traversed rather than treated as leaves, so
  /// `Project -> Join -> Scan/Scan` still yields one pipeline per side, and a
  /// partitioned `UNION` yields one leaf per branch. A plan without a barrier
  /// produces one entry equivalent to [`TiKvPushdownSplitter::split`].
  pub fn split_per_leaf(&self, root: PlanId) -> Result<Vec<LeafPushdown>> {
    self.split_per_leaf_with(root, |_| self.ctx.clone())
  }

  /// Splits every leaf with a context resolved for that leaf.
  ///
  /// Per-scan facts such as [`SplitterCtx::index_meta`] belong to one leaf, so
  /// a join whose sides use different indexes must not share one context.
  pub fn split_per_leaf_with(
    &self,
    root: PlanId,
    ctx_of: impl Fn(PlanId) -> SplitterCtx,
  ) -> Result<Vec<LeafPushdown>> {
    let mut out = Vec::new();
    for leaf in self.leaf_root_li(root)? {
      let plan = Self::new(self.plan, ctx_of(leaf)).split(leaf)?;
      out.push(LeafPushdown {
        scan_plan_id: plan.scan_plan_id,
        table_id: plan.scan_table_id,
        plan,
      });
    }
    Ok(out)
  }

  /// Collects the top node of every maximal subtree that contains no join.
  ///
  /// The first pass marks which subtrees contain a join, the second pass
  /// descends only through nodes above such a join. Both passes are iterative,
  /// so a deeply nested plan cannot overflow the thread stack.
  fn leaf_root_li(&self, root: PlanId) -> Result<Vec<PlanId>> {
    let flag_li = self.barrier_flag_li(root)?;
    let mut leaf_li = Vec::new();
    let mut stack = vec![root];
    let mut child_li = Vec::new();
    while let Some(id) = stack.pop() {
      let idx = id.index();
      if idx >= flag_li.len() {
        return Err(Error::InvalidPlan("plan node is missing"));
      }
      if !flag_li[idx] {
        leaf_li.push(id);
        continue;
      }
      let Some(node) = self.plan.node(id) else {
        return Err(Error::InvalidPlan("plan node is missing"));
      };
      child_li.clear();
      push_child_li(node, &mut child_li);
      for &child in child_li.iter().rev() {
        stack.push(child);
      }
    }
    Ok(leaf_li)
  }

  /// Marks every node whose subtree contains a split barrier.
  ///
  /// A `Join` is always a barrier because each side runs as its own pipeline. A
  /// `SetOp` is a barrier too: a partitioned `UNION` has no join, yet every
  /// branch scans one partition and must still be pushed as its own DAG leaf.
  fn barrier_flag_li(&self, root: PlanId) -> Result<Vec<bool>> {
    let node_cnt = self.plan.node_li.len();
    let mut flag_li = vec![false; node_cnt];
    let mut state = vec![0u8; node_cnt];
    let mut stack = vec![(root, false)];
    let mut child_li = Vec::new();
    while let Some((id, ready)) = stack.pop() {
      let idx = id.index();
      let Some(node) = self.plan.node(id) else {
        return Err(Error::InvalidPlan("plan node is missing"));
      };
      if ready {
        let mut has_barrier = matches!(node, PlanNode::Join(_) | PlanNode::SetOp { .. });
        if !has_barrier {
          child_li.clear();
          push_child_li(node, &mut child_li);
          if child_li.iter().any(|child| child.index() >= node_cnt) {
            return Err(Error::InvalidPlan("plan node is missing"));
          }
          has_barrier = child_li.iter().any(|child| flag_li[child.index()]);
        }
        flag_li[idx] = has_barrier;
        state[idx] = 2;
        continue;
      }
      // A recursive CTE back-edge keeps the node unmarked; splitting the cycle
      // stays a local barrier instead of recursing forever.
      if state[idx] != 0 {
        continue;
      }
      state[idx] = 1;
      stack.push((id, true));
      child_li.clear();
      push_child_li(node, &mut child_li);
      if child_li.iter().any(|child| child.index() >= node_cnt) {
        return Err(Error::InvalidPlan("plan node is missing"));
      }
      for &child in child_li.iter().rev() {
        if state[child.index()] != 2 {
          stack.push((child, false));
        }
      }
    }
    Ok(flag_li)
  }
}
