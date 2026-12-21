//! Greedy join-order expansion for joins above the DPccp relation limit.

use crate::opt::{
  join::{EdgeStat, JoinEdge, JoinKindPlan, JoinPlan, RelStat, ReorderAlgorithm},
  splitter::RuntimeFilterHint,
};

use super::{choose_join_kind, hash_join_hint, join_cost};

/// Greedy candidate: relation, algorithm, rows, incremental cost and the
/// aggregated key facts of the chosen edge set.
type GreedyBest = (usize, JoinKindPlan, f64, f64, EdgeStat);

pub(super) fn greedy(rel_li: &[RelStat], edge_li: &[JoinEdge]) -> JoinPlan {
  let n = rel_li.len();
  let mut start = 0;
  for (index, stat) in rel_li.iter().enumerate() {
    if stat.row_cnt < rel_li[start].row_cnt {
      start = index;
    }
  }
  let mut used = vec![false; n];
  used[start] = true;
  let mut plan = JoinPlan::leaf(start, rel_li[start], ReorderAlgorithm::Greedy);
  let mut joined = 1;
  while joined < n {
    let mut best: Option<GreedyBest> = None;
    let mut seen = vec![false; n];
    for edge in edge_li {
      let left_used = used.get(edge.left).copied().unwrap_or(false);
      let right_used = used.get(edge.right).copied().unwrap_or(false);
      if left_used == right_used {
        continue;
      }
      let next = if left_used { edge.right } else { edge.left };
      if seen.get(next).copied().unwrap_or(true) {
        continue;
      }
      seen[next] = true;
      let edge_stat = greedy_edge_stat(edge_li, &used, next);
      let next_ordered = rel_li.get(next).is_some_and(|stat| stat.ordered);
      let next_row_cnt = rel_li.get(next).map_or(1.0, |stat| stat.row_cnt);
      let row_cnt = (plan.row_cnt * next_row_cnt * edge_stat.selectivity).max(1.0);
      let (build, probe) = (
        plan.row_cnt.min(next_row_cnt),
        plan.row_cnt.max(next_row_cnt),
      );
      let kind = choose_join_kind(
        edge_stat.has_equi,
        plan_ordered(&plan, rel_li),
        next_ordered,
        build,
        probe,
        row_cnt,
      );
      let cost = join_cost(kind, build, probe, row_cnt);
      if best
        .as_ref()
        .is_none_or(|(_, _, _, best_cost, ..)| cost < *best_cost)
      {
        best = Some((next, kind, row_cnt, cost, edge_stat));
      }
    }
    let Some((next, kind, row_cnt, extra_cost, edge_stat)) = best else {
      if let Some(index) = used.iter().position(|flag| !flag) {
        let leaf = JoinPlan::leaf(index, rel_li[index], ReorderAlgorithm::Greedy);
        let row_cnt = (plan.row_cnt * leaf.row_cnt).max(1.0);
        let cost = plan.cost
          + join_cost(
            JoinKindPlan::NestedLoopJoin,
            plan.row_cnt,
            leaf.row_cnt,
            row_cnt,
          );
        plan = pair_greedy_plan(
          plan,
          leaf,
          JoinKindPlan::NestedLoopJoin,
          cost,
          row_cnt,
          None,
        );
        used[index] = true;
        joined += 1;
      }
      continue;
    };
    let leaf = JoinPlan::leaf(next, rel_li[next], ReorderAlgorithm::Greedy);
    let hint_edge = edge_stat.hint_edge();
    let hint = hash_join_hint(kind, Some(&hint_edge), plan.row_cnt.min(leaf.row_cnt));
    let cost = plan.cost + extra_cost;
    plan = pair_greedy_plan(plan, leaf, kind, cost, row_cnt, hint);
    used[next] = true;
    joined += 1;
  }
  plan
}

pub(super) fn pair_greedy_plan(
  plan: JoinPlan,
  leaf: JoinPlan,
  kind: JoinKindPlan,
  cost: f64,
  row_cnt: f64,
  runtime_filter: Option<RuntimeFilterHint>,
) -> JoinPlan {
  let (left, right) = if plan.row_cnt <= leaf.row_cnt {
    (Box::new(plan), Box::new(leaf))
  } else {
    (Box::new(leaf), Box::new(plan))
  };
  JoinPlan {
    kind,
    rel: None,
    left: Some(left),
    right: Some(right),
    cost,
    row_cnt,
    algorithm: ReorderAlgorithm::Greedy,
    runtime_filter,
    use_index_join: false,
  }
}

/// Combined key facts of every pre-sorted edge between the used set and `next`.
pub(super) fn greedy_edge_stat(edge_li: &[JoinEdge], used: &[bool], next: usize) -> EdgeStat {
  let mut stat = EdgeStat::new();
  for edge in edge_li {
    let cross = (edge.left == next && used.get(edge.right).copied().unwrap_or(false))
      || (edge.right == next && used.get(edge.left).copied().unwrap_or(false));
    if cross {
      stat.merge(edge);
    }
  }
  stat
}

pub(super) fn plan_ordered(plan: &JoinPlan, rel_li: &[RelStat]) -> bool {
  if plan.kind == JoinKindPlan::MergeJoin {
    return true;
  }
  match plan.rel {
    Some(index) => rel_li.get(index).is_some_and(|stat| stat.ordered),
    None => false,
  }
}
