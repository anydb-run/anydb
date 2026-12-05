//! Join-order enumeration: bottom-up DP for small joins, greedy above eight.
//!
//! The DP enumerates every connected bipartition of a relation subset, which
//! is the classic O(3^n) DPccp bound. Above eight relations the search switches
//! to an O(n^2) greedy expansion to keep compilation latency predictable.

use anydb_base::SqlType;

use crate::opt::splitter::{RuntimeFilterHint, RuntimeFilterKind};

/// Greedy candidate: relation, algorithm, rows, incremental cost, edge index.
type GreedyBest = (usize, JoinKindPlan, f64, f64, usize);

/// Physical join algorithm chosen by the enumerator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKindPlan {
  /// Hash join.
  HashJoin,
  /// Merge join exploiting an ordered index scan.
  MergeJoin,
  /// Nested-loop join, used for small or non-equi inputs.
  NestedLoopJoin,
}

/// Algorithm used to enumerate the join order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReorderAlgorithm {
  /// Bottom-up DP over relation subsets.
  DynamicProgramming,
  /// Nearest-relation greedy expansion.
  Greedy,
}

/// Statistics of one base relation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RelStat {
  /// Estimated row count.
  pub row_cnt: f64,
  /// Estimated distinct values of the join key.
  pub ndv: u64,
  /// Whether the relation arrives sorted on the join key.
  pub ordered: bool,
}

impl RelStat {
  /// Builds one relation estimate.
  pub const fn new(row_cnt: f64, ndv: u64, ordered: bool) -> Self {
    Self {
      row_cnt,
      ndv,
      ordered,
    }
  }
}

/// One equi-join edge between two relations.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct JoinEdge {
  /// Left relation index.
  pub left: usize,
  /// Right relation index.
  pub right: usize,
  /// Fraction of the cross product that survives.
  pub selectivity: f64,
  /// Whether the predicate is an equality.
  pub equi: bool,
  /// Canonical type of the join key.
  pub key_type: SqlType,
}

impl JoinEdge {
  /// Builds one join edge.
  pub const fn new(left: usize, right: usize, selectivity: f64, equi: bool) -> Self {
    Self {
      left,
      right,
      selectivity,
      equi,
      key_type: SqlType::Int8,
    }
  }

  /// Builds one typed join edge.
  pub const fn new_typed(
    left: usize,
    right: usize,
    selectivity: f64,
    equi: bool,
    key_type: SqlType,
  ) -> Self {
    Self {
      left,
      right,
      selectivity,
      equi,
      key_type,
    }
  }
}

/// One node of the chosen join tree.
#[derive(Debug, Clone)]
pub struct JoinPlan {
  /// Physical algorithm.
  pub kind: JoinKindPlan,
  /// Base relation index for a leaf.
  pub rel: Option<usize>,
  /// Left input.
  pub left: Option<Box<JoinPlan>>,
  /// Right input.
  pub right: Option<Box<JoinPlan>>,
  /// Estimated cost.
  pub cost: f64,
  /// Estimated output rows.
  pub row_cnt: f64,
  /// Enumeration algorithm that produced this tree.
  pub algorithm: ReorderAlgorithm,
  /// Runtime Bloom hint for a hash-join build side.
  pub runtime_filter: Option<RuntimeFilterHint>,
}

impl JoinPlan {
  /// Builds one leaf.
  pub fn leaf(index: usize, stat: RelStat, algorithm: ReorderAlgorithm) -> Self {
    Self {
      kind: JoinKindPlan::NestedLoopJoin,
      rel: Some(index),
      left: None,
      right: None,
      cost: stat.row_cnt.max(1.0),
      row_cnt: stat.row_cnt.max(1.0),
      algorithm,
      runtime_filter: None,
    }
  }

  /// Number of leaves in the tree.
  pub fn leaf_cnt(&self) -> usize {
    match (&self.left, &self.right) {
      (Some(left), Some(right)) => left.leaf_cnt() + right.leaf_cnt(),
      _ => usize::from(self.rel.is_some()),
    }
  }
}

/// Enumerates a join order for `rel_li`.
pub fn reorder(rel_li: &[RelStat], edge_li: &[JoinEdge]) -> Option<JoinPlan> {
  let n = rel_li.len();
  if n == 0 {
    return None;
  }
  // Drop edges naming a relation outside the input instead of indexing past
  // the end of `rel_li`.
  let edge_li: Vec<JoinEdge> = edge_li
    .iter()
    .copied()
    .filter(|edge| edge.left < n && edge.right < n)
    .collect();
  if n == 1 {
    return Some(JoinPlan::leaf(
      0,
      rel_li[0],
      ReorderAlgorithm::DynamicProgramming,
    ));
  }
  if n <= 8 && n < usize::BITS as usize {
    Some(dynamic(rel_li, &edge_li))
  } else {
    Some(greedy(rel_li, &edge_li))
  }
}

fn dynamic(rel_li: &[RelStat], edge_li: &[JoinEdge]) -> JoinPlan {
  let n = rel_li.len();
  let full = (1usize << n) - 1;
  let mut plan_li: Vec<Option<JoinPlan>> = vec![None; 1 << n];
  let mut ordered: Vec<bool> = vec![false; 1 << n];
  for (index, stat) in rel_li.iter().enumerate() {
    let mask = 1usize << index;
    plan_li[mask] = Some(JoinPlan::leaf(
      index,
      *stat,
      ReorderAlgorithm::DynamicProgramming,
    ));
    ordered[mask] = stat.ordered;
  }
  for count in 2..=n {
    for mask in 1usize..=full {
      if mask.count_ones() as usize != count {
        continue;
      }
      let mut best: Option<(JoinPlan, bool)> = None;
      let mut sub = (mask - 1) & mask;
      while sub > 0 {
        let other = mask ^ sub;
        if other == 0 || sub > other {
          sub = (sub - 1) & mask;
          continue;
        }
        if let (Some(left), Some(right)) = (plan_li[sub].as_ref(), plan_li[other].as_ref())
          && let Some((selectivity, equi, key_type)) = edges_between(edge_li, sub, other)
        {
          let left_ordered = ordered[sub];
          let right_ordered = ordered[other];
          let kind = join_kind(equi, left_ordered, right_ordered);
          // Build the hash table on the smaller input.
          let (build, probe) = if left.row_cnt <= right.row_cnt {
            (left, right)
          } else {
            (right, left)
          };
          let row_cnt = (left.row_cnt * right.row_cnt * selectivity).max(1.0);
          let cost =
            left.cost + right.cost + join_cost(kind, build.row_cnt, probe.row_cnt, row_cnt);
          let build_row_cnt = build.row_cnt;
          let hint_edge = JoinEdge::new_typed(0, 0, selectivity, equi, key_type);
          let candidate = JoinPlan {
            kind,
            rel: None,
            left: Some(Box::new(left.clone())),
            right: Some(Box::new(right.clone())),
            cost,
            row_cnt,
            algorithm: ReorderAlgorithm::DynamicProgramming,
            runtime_filter: hash_join_hint(kind, Some(&hint_edge), build_row_cnt),
          };
          if best
            .as_ref()
            .is_none_or(|(best, _)| candidate.cost < best.cost)
          {
            // Only a merge join preserves the input ordering.
            best = Some((candidate, kind == JoinKindPlan::MergeJoin));
          }
        }
        sub = (sub - 1) & mask;
      }
      if let Some((best, is_ordered)) = best {
        ordered[mask] = is_ordered;
        plan_li[mask] = Some(best);
      }
    }
  }
  plan_li[full]
    .clone()
    .unwrap_or_else(|| greedy(rel_li, edge_li))
}

/// Combined selectivity and equality flag of every edge between two subsets.
fn edges_between(
  edge_li: &[JoinEdge],
  left_mask: usize,
  right_mask: usize,
) -> Option<(f64, bool, SqlType)> {
  let mut selectivity = 1.0_f64;
  let mut found = false;
  let mut equi = true;
  let mut key_type = SqlType::Int8;
  for edge in edge_li {
    let crosses = (contains(left_mask, edge.left) && contains(right_mask, edge.right))
      || (contains(left_mask, edge.right) && contains(right_mask, edge.left));
    if !crosses {
      continue;
    }
    if !found {
      key_type = edge.key_type;
    }
    found = true;
    selectivity *= edge.selectivity.clamp(1e-9, 1.0);
    equi &= edge.equi;
  }
  found.then_some((selectivity, equi, key_type))
}

fn greedy(rel_li: &[RelStat], edge_li: &[JoinEdge]) -> JoinPlan {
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
    for (edge_index, edge) in edge_li.iter().enumerate() {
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
      let (selectivity, equi, key_type) = greedy_edge_stats(edge_li, &used, next);
      let next_ordered = rel_li.get(next).is_some_and(|stat| stat.ordered);
      let kind = join_kind(equi, plan_ordered(&plan, rel_li), next_ordered);
      let next_row_cnt = rel_li.get(next).map_or(1.0, |stat| stat.row_cnt);
      let row_cnt = (plan.row_cnt * next_row_cnt * selectivity).max(1.0);
      let (build, probe) = if plan.row_cnt <= next_row_cnt {
        (plan.row_cnt, next_row_cnt)
      } else {
        (next_row_cnt, plan.row_cnt)
      };
      let cost = join_cost(kind, build, probe, row_cnt);
      if best
        .as_ref()
        .is_none_or(|(_, _, _, best_cost, _)| cost < *best_cost)
      {
        let _ = key_type;
        best = Some((next, kind, row_cnt, cost, edge_index));
      }
    }
    let Some((next, kind, row_cnt, extra_cost, edge_index)) = best else {
      for index in 0..n {
        if !used[index] {
          let row_cnt = (plan.row_cnt * rel_li[index].row_cnt).max(1.0);
          let cost = plan.cost
            + join_cost(
              JoinKindPlan::NestedLoopJoin,
              plan.row_cnt,
              rel_li[index].row_cnt,
              row_cnt,
            );
          plan = JoinPlan {
            kind: JoinKindPlan::NestedLoopJoin,
            rel: None,
            left: Some(Box::new(plan)),
            right: Some(Box::new(JoinPlan::leaf(
              index,
              rel_li[index],
              ReorderAlgorithm::Greedy,
            ))),
            cost,
            row_cnt,
            algorithm: ReorderAlgorithm::Greedy,
            runtime_filter: None,
          };
          used[index] = true;
          joined += 1;
          break;
        }
      }
      continue;
    };
    let cost = plan.cost + extra_cost;
    let edge = edge_li.get(edge_index);
    plan = JoinPlan {
      kind,
      rel: None,
      left: Some(Box::new(plan)),
      right: Some(Box::new(JoinPlan::leaf(
        next,
        rel_li[next],
        ReorderAlgorithm::Greedy,
      ))),
      cost,
      row_cnt,
      algorithm: ReorderAlgorithm::Greedy,
      runtime_filter: hash_join_hint(kind, edge, rel_li[next].row_cnt),
    };
    used[next] = true;
    joined += 1;
  }
  plan
}

/// Combined selectivity of every edge between the used set and `next`.
fn greedy_edge_stats(edge_li: &[JoinEdge], used: &[bool], next: usize) -> (f64, bool, SqlType) {
  let mut selectivity = 1.0_f64;
  let mut equi = true;
  let mut key_type = SqlType::Int8;
  let mut found = false;
  for edge in edge_li {
    let touches = (edge.left == next && used.get(edge.right).copied().unwrap_or(false))
      || (edge.right == next && used.get(edge.left).copied().unwrap_or(false));
    if !touches {
      continue;
    }
    if !found {
      key_type = edge.key_type;
    }
    found = true;
    selectivity *= edge.selectivity.clamp(1e-9, 1.0);
    equi &= edge.equi;
  }
  (selectivity, equi, key_type)
}

fn plan_ordered(plan: &JoinPlan, rel_li: &[RelStat]) -> bool {
  if plan.kind == JoinKindPlan::MergeJoin {
    return true;
  }
  match plan.rel {
    Some(index) => rel_li.get(index).is_some_and(|stat| stat.ordered),
    None => false,
  }
}

fn contains(mask: usize, index: usize) -> bool {
  if index >= usize::BITS as usize {
    return false;
  }
  mask & (1usize << index) != 0
}

fn join_kind(equi: bool, left_ordered: bool, right_ordered: bool) -> JoinKindPlan {
  if !equi {
    return JoinKindPlan::NestedLoopJoin;
  }
  // A merge join needs both inputs sorted on the join key.
  if left_ordered && right_ordered {
    JoinKindPlan::MergeJoin
  } else {
    JoinKindPlan::HashJoin
  }
}

/// Cost of one join algorithm over the given build, probe and output cardinalities.
fn join_cost(kind: JoinKindPlan, build_row_cnt: f64, probe_row_cnt: f64, out_row_cnt: f64) -> f64 {
  match kind {
    JoinKindPlan::HashJoin => build_row_cnt.max(1.0) + probe_row_cnt.max(1.0),
    JoinKindPlan::MergeJoin => probe_row_cnt.max(1.0) + out_row_cnt.max(1.0),
    JoinKindPlan::NestedLoopJoin => build_row_cnt.max(1.0) * probe_row_cnt.max(1.0),
  }
}

fn hash_join_hint(
  kind: JoinKindPlan,
  edge: Option<&JoinEdge>,
  build_row_cnt: f64,
) -> Option<RuntimeFilterHint> {
  if kind != JoinKindPlan::HashJoin {
    return None;
  }
  let edge = edge?;
  Some(RuntimeFilterHint {
    kind: RuntimeFilterKind::HashJoinBuild,
    sql_type: edge.key_type,
    has_null: false,
    collation_is_binary: true,
    build_row_cnt: build_row_cnt.max(0.0) as u64,
    filter: None,
  })
}
