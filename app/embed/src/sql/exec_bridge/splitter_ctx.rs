//! Per-leaf splitter context derived from the catalog.

use super::*;

/// Builds the splitter context of one join leaf from the scan it contains.
pub(super) fn build_splitter_ctx_for_leaf(
  ctx: &BridgeCtx<'_>,
  plan: &PlanRef<'_>,
  root: PlanId,
) -> SplitterCtx {
  let mut out = SplitterCtx::default();
  let mut seen = vec![false; plan.node_li.len()];
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(slot) = seen.get_mut(id.index()) else {
      continue;
    };
    if *slot {
      continue;
    }
    *slot = true;
    match plan.node(id) {
      Some(PlanNode::Scan(scan)) => {
        if let Ok(meta) = ctx.table_meta(scan.table_id) {
          out.tier_policy = meta.tier_policy;
          out.index_meta = meta.index_li.first().cloned();
        }
        break;
      }
      Some(PlanNode::IndexScan(scan)) => {
        if let Ok(meta) = ctx.table_meta(scan.table_id) {
          out.tier_policy = meta.tier_policy;
          out.index_meta = meta
            .index_li
            .iter()
            .find(|index| index.index_id == scan.index_id)
            .cloned()
            .or_else(|| meta.index_li.first().cloned());
        }
        break;
      }
      Some(node) => push_child_plan_id_li(node, &mut stack),
      None => {}
    }
  }
  out
}

/// Appends the plan inputs of one node so a leaf walk can descend through it.
fn push_child_plan_id_li(node: &PlanNode, out: &mut Vec<PlanId>) {
  match node {
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => out.push(*input),
    PlanNode::Aggregate(agg) => out.push(agg.input),
    PlanNode::Window(window) => out.push(window.input),
    PlanNode::Join(join) => {
      out.push(join.left);
      out.push(join.right);
    }
    PlanNode::SetOp { left, right, .. } => {
      out.push(*left);
      out.push(*right);
    }
    _ => {}
  }
}
