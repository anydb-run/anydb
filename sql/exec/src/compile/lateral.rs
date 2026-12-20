// LATERAL right-side width derivation.

impl<D: SqlDialect, P: SysViewHostSpi, L: LeafBuilder<B>, B: KvClient>
  Compiler<D, P, L, B>
{
  fn plan_width(&self, id: PlanId) -> Option<usize> {
    if let Some(hierarchy) = self.plan.hierarchy_of(id) {
      return Some(hierarchy.out_width());
    }
    if let Some(sequence) = self.plan.sequence_of(id) {
      return self
        .plan_width(sequence.input)
        .map(|width| width.saturating_add(sequence.width()));
    }
    let node = self.plan.node(id)?;
    match node {
      PlanNode::SingleRow => Some(0),
      PlanNode::Scan(scan) => {
        Some((scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len())
      }
      PlanNode::IndexScan(scan) => Some((scan.col_li.end - scan.col_li.start) as usize),
      PlanNode::Values(node) => Some(node.col_len as usize),
      PlanNode::TableFunc(tf) => Some(tf.col_len as usize),
      PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => self.plan_width(*input),
      PlanNode::Project { item_li, .. } => Some((item_li.end - item_li.start) as usize),
      PlanNode::Aggregate(agg) => Some(
        (agg.group_li.end - agg.group_li.start) as usize
          + (agg.agg_li.end - agg.agg_li.start) as usize,
      ),
      PlanNode::Window(win) => {
        Some(win.input_col_len as usize + (win.window_li.end - win.window_li.start) as usize)
      }
      PlanNode::Join(join) => {
        let lw = self.plan_width(join.left)?;
        match join.kind {
          AstJoinKind::Semi | AstJoinKind::AntiSemi => Some(lw),
          AstJoinKind::LeftOuterSemi | AstJoinKind::AntiLeftOuterSemi => Some(lw + 1),
          _ => Some(lw + self.plan_width(join.right)?),
        }
      }
      PlanNode::SetOp { left, .. } => self.plan_width(*left),
      PlanNode::ViewScan(_)
      | PlanNode::SysViewScan(_)
      | PlanNode::Insert(_)
      | PlanNode::Update(_)
      | PlanNode::Delete(_)
      | PlanNode::Merge(_)
      | PlanNode::Copy(_)
      | PlanNode::Ddl(_)
      | PlanNode::Explain(_) => None,
    }
  }
}
