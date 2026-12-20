//! Join-order enumeration: bottom-up DP for small joins, greedy above eight.
//!
//! The DP enumerates every connected bipartition of a relation subset, which
//! is the classic O(3^n) DPccp bound. Above eight relations the search switches
//! to an O(n^2) greedy expansion to keep compilation latency predictable.

use anydb_base::SqlType;

use crate::opt::splitter::{RuntimeFilterHint, RuntimeFilterKind};

/// Greedy candidate: relation, algorithm, rows, incremental cost and the
/// aggregated key facts of the chosen edge set.
type GreedyBest = (usize, JoinKindPlan, f64, f64, EdgeStat);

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
  /// Number of equality key columns in the composite join key.
  pub key_col_cnt: u16,
  /// Whether the join key column admits `NULL`.
  pub key_nullable: bool,
  /// Whether the key collation is binary and therefore hashable.
  pub collation_is_binary: bool,
  /// Whether the left relation can be probed by a primary-key prefix lookup
  /// using the right relation's key value.
  pub pk_lookup_left: bool,
  /// Whether the right relation can be probed by a primary-key prefix lookup
  /// using the left relation's key value.
  pub pk_lookup_right: bool,
  /// Bitmask of transitive equality equivalence classes covered by this edge
  /// (`0` when unassigned). Used to avoid multiplying redundant selectivities.
  pub eq_mask: u64,
}

impl JoinEdge {
  /// Builds one join edge whose key is non-null and binary-collated.
  pub const fn new(left: usize, right: usize, selectivity: f64, equi: bool) -> Self {
    Self::new_typed(left, right, selectivity, equi, SqlType::Int8)
  }

  /// Builds one typed join edge whose key is non-null and binary-collated.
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
      key_col_cnt: 1,
      key_nullable: false,
      collation_is_binary: true,
      pk_lookup_left: false,
      pk_lookup_right: false,
      eq_mask: 0,
    }
  }

  /// Builds one typed edge with a composite equality key.
  pub const fn new_multi(
    left: usize,
    right: usize,
    selectivity: f64,
    key_type: SqlType,
    key_col_cnt: u16,
  ) -> Self {
    let mut edge = Self::new_typed(left, right, selectivity, true, key_type);
    edge.key_col_cnt = if key_col_cnt == 0 { 1 } else { key_col_cnt };
    edge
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

/// One DP candidate stored in the arena.
struct DpNode {
  kind: JoinKindPlan,
  rel: Option<usize>,
  left: Option<usize>,
  right: Option<usize>,
  cost: f64,
  row_cnt: f64,
  algorithm: ReorderAlgorithm,
  runtime_filter: Option<RuntimeFilterHint>,
}

impl DpNode {
  fn leaf(index: usize, stat: RelStat) -> Self {
    Self {
      kind: JoinKindPlan::NestedLoopJoin,
      rel: Some(index),
      left: None,
      right: None,
      cost: stat.row_cnt.max(1.0),
      row_cnt: stat.row_cnt.max(1.0),
      algorithm: ReorderAlgorithm::DynamicProgramming,
      runtime_filter: None,
    }
  }
}

/// Best split recorded for one relation subset.
struct BestSplit {
  left: usize,
  right: usize,
  kind: JoinKindPlan,
  edge_stat: EdgeStat,
  build_row_cnt: f64,
  cost: f64,
  row_cnt: f64,
}

/// Aggregated key facts of every edge between two join sides.
struct EdgeStat {
  selectivity: f64,
  has_equi: bool,
  key_type: SqlType,
  /// Number of equality key columns across all crossing equality edges.
  key_col_cnt: u16,
  /// Any equality key column admits `NULL`, so build keys can carry nulls.
  key_nullable: bool,
  /// Every equality key column is binary-collated and therefore hashable.
  collation_is_binary: bool,
  /// Whether the left subset can be scanned by prefix lookup.
  pk_lookup_left: bool,
  /// Whether the right subset can be scanned by prefix lookup.
  pk_lookup_right: bool,
  /// Selectivity of the edge that drives the left prefix lookup.
  pk_lookup_left_sel: f64,
  /// Selectivity of the edge that drives the right prefix lookup.
  pk_lookup_right_sel: f64,
  /// Union of equivalence-class bits already folded into `selectivity`.
  eq_mask: u64,
}

impl EdgeStat {
  fn new() -> Self {
    Self {
      selectivity: 1.0,
      has_equi: false,
      key_type: SqlType::Int8,
      key_col_cnt: 1,
      key_nullable: false,
      collation_is_binary: true,
      pk_lookup_left: false,
      pk_lookup_right: false,
      pk_lookup_left_sel: 1.0,
      pk_lookup_right_sel: 1.0,
      eq_mask: 0,
    }
  }

  /// Folds crossing edges ordered so composite equivalence-class edges take
  /// precedence over narrower redundant edges from the same class.
  fn merge_all(&mut self, crossing: &mut [&JoinEdge]) {
    crossing.sort_unstable_by(|a, b| {
      b.eq_mask
        .count_ones()
        .cmp(&a.eq_mask.count_ones())
        .then_with(|| a.selectivity.total_cmp(&b.selectivity))
    });
    for edge in crossing.iter() {
      self.merge(edge);
    }
  }

  /// Folds one crossing edge into the aggregate.
  fn merge(&mut self, edge: &JoinEdge) {
    // The key type comes from the first equality edge; a leading non-equi
    // predicate must not force the default `Int8`.
    if !self.has_equi && edge.equi {
      self.key_type = edge.key_type;
      self.key_col_cnt = edge.key_col_cnt;
    } else if edge.equi {
      self.key_col_cnt = self.key_col_cnt.saturating_add(edge.key_col_cnt);
    }
    if edge.equi {
      self.key_nullable |= edge.key_nullable;
      self.collation_is_binary &= edge.collation_is_binary;
    }
    self.has_equi |= edge.equi;
    let redundant = edge.eq_mask != 0 && (edge.eq_mask & !self.eq_mask) == 0;
    if !redundant {
      self.selectivity *= edge.selectivity.clamp(1e-9, 1.0);
      self.eq_mask |= edge.eq_mask;
    }
  }

  /// Synthetic edge carrying the aggregate for one hint.
  fn hint_edge(&self) -> JoinEdge {
    JoinEdge {
      left: 0,
      right: 0,
      selectivity: self.selectivity,
      equi: self.has_equi,
      key_type: self.key_type,
      key_col_cnt: self.key_col_cnt,
      key_nullable: self.key_nullable,
      collation_is_binary: self.collation_is_binary,
      pk_lookup_left: false,
      pk_lookup_right: false,
      eq_mask: self.eq_mask,
    }
  }
}

fn dynamic(rel_li: &[RelStat], edge_li: &[JoinEdge]) -> JoinPlan {
  let n = rel_li.len();
  let full = (1usize << n) - 1;
  let mut arena: Vec<DpNode> = Vec::with_capacity(2 * n);
  let mut plan_li: Vec<Option<usize>> = vec![None; 1 << n];
  let mut ordered: Vec<bool> = vec![false; 1 << n];
  for (index, stat) in rel_li.iter().enumerate() {
    let mask = 1usize << index;
    plan_li[mask] = Some(arena.len());
    arena.push(DpNode::leaf(index, *stat));
    ordered[mask] = stat.ordered;
  }
  for count in 2..=n {
    for mask in 1usize..=full {
      if mask.count_ones() as usize != count {
        continue;
      }
      let mut best: Option<BestSplit> = None;
      let mut sub = (mask - 1) & mask;
      while sub > 0 {
        let other = mask ^ sub;
        if other == 0 || sub > other {
          sub = (sub - 1) & mask;
          continue;
        }
        if let (Some(&left_idx), Some(&right_idx)) =
          (plan_li[sub].as_ref(), plan_li[other].as_ref())
          && let Some(edge_stat) = edge_between(edge_li, sub, other)
        {
          let left = &arena[left_idx];
          let right = &arena[right_idx];
          let row_cnt = (left.row_cnt * right.row_cnt * edge_stat.selectivity).max(1.0);
          let kind = choose_join_kind(
            edge_stat.has_equi,
            ordered[sub],
            ordered[other],
            left.row_cnt.min(right.row_cnt),
            left.row_cnt.max(right.row_cnt),
            row_cnt,
          );
          // Build the hash table on the smaller input and keep that invariant
          // in the materialized tree, so the build side is always `left`.
          let (build, probe) = if left.row_cnt <= right.row_cnt {
            (left, right)
          } else {
            (right, left)
          };
          let (left_child, right_child) = if left.row_cnt <= right.row_cnt {
            (left_idx, right_idx)
          } else {
            (right_idx, left_idx)
          };
          let lookup_left = sub.count_ones() == 1
            && edge_stat.pk_lookup_left
            && lookup_worthwhile(right.row_cnt, left.row_cnt, edge_stat.pk_lookup_left_sel);
          let lookup_right = other.count_ones() == 1
            && edge_stat.pk_lookup_right
            && lookup_worthwhile(left.row_cnt, right.row_cnt, edge_stat.pk_lookup_right_sel);
          let mut cost =
            left.cost + right.cost + join_cost(kind, build.row_cnt, probe.row_cnt, row_cnt);
          if lookup_left {
            cost = cost.min(
              right.cost + lookup_cost(right.row_cnt, left.row_cnt, edge_stat.pk_lookup_left_sel),
            );
          }
          if lookup_right {
            cost = cost.min(
              left.cost + lookup_cost(left.row_cnt, right.row_cnt, edge_stat.pk_lookup_right_sel),
            );
          }
          let candidate = BestSplit {
            left: left_child,
            right: right_child,
            kind,
            edge_stat,
            build_row_cnt: build.row_cnt,
            cost,
            row_cnt,
          };
          if best.as_ref().is_none_or(|best| candidate.cost < best.cost) {
            best = Some(candidate);
          }
        }
        sub = (sub - 1) & mask;
      }
      // A disconnected graph has no connected split; join the lowest bit as a
      // cross product so every subset stays enumerable without falling back to
      // a greedy re-plan.
      let node = best.map_or_else(
        || cross_split(mask, &plan_li, &arena),
        |best| {
          let hint_edge = best.edge_stat.hint_edge();
          let ordered = best.kind == JoinKindPlan::MergeJoin;
          let node = DpNode {
            kind: best.kind,
            rel: None,
            left: Some(best.left),
            right: Some(best.right),
            cost: best.cost,
            row_cnt: best.row_cnt,
            algorithm: ReorderAlgorithm::DynamicProgramming,
            runtime_filter: hash_join_hint(best.kind, Some(&hint_edge), best.build_row_cnt),
          };
          (node, ordered)
        },
      );
      let (node, is_ordered) = node;
      plan_li[mask] = Some(arena.len());
      arena.push(node);
      ordered[mask] = is_ordered;
    }
  }
  plan_li[full].map_or_else(
    || greedy(rel_li, edge_li),
    |index| materialize(&arena, index),
  )
}

/// Builds a cross-product node for a disconnected subset.
fn cross_split(mask: usize, plan_li: &[Option<usize>], arena: &[DpNode]) -> (DpNode, bool) {
  let bit = mask & mask.wrapping_neg();
  let rest = mask ^ bit;
  let (Some(&left_idx), Some(&right_idx)) = (plan_li[rest].as_ref(), plan_li[bit].as_ref()) else {
    // Every proper subset is planned before its superset, so this cannot
    // happen; keep the DP total instead of panicking.
    return (
      DpNode {
        kind: JoinKindPlan::NestedLoopJoin,
        rel: None,
        left: None,
        right: None,
        cost: 0.0,
        row_cnt: 1.0,
        algorithm: ReorderAlgorithm::DynamicProgramming,
        runtime_filter: None,
      },
      false,
    );
  };
  let left = &arena[left_idx];
  let right = &arena[right_idx];
  let row_cnt = (left.row_cnt * right.row_cnt).max(1.0);
  let cost = left.cost
    + right.cost
    + join_cost(
      JoinKindPlan::NestedLoopJoin,
      left.row_cnt,
      right.row_cnt,
      row_cnt,
    );
  // A cross product is symmetric, so the smaller input stays the build side.
  let (left_child, right_child) = if left.row_cnt <= right.row_cnt {
    (left_idx, right_idx)
  } else {
    (right_idx, left_idx)
  };
  (
    DpNode {
      kind: JoinKindPlan::NestedLoopJoin,
      rel: None,
      left: Some(left_child),
      right: Some(right_child),
      cost,
      row_cnt,
      algorithm: ReorderAlgorithm::DynamicProgramming,
      runtime_filter: None,
    },
    false,
  )
}

/// Rebuilds the public join tree from the DP arena once.
fn materialize(arena: &[DpNode], index: usize) -> JoinPlan {
  let node = &arena[index];
  JoinPlan {
    kind: node.kind,
    rel: node.rel,
    left: node.left.map(|child| Box::new(materialize(arena, child))),
    right: node.right.map(|child| Box::new(materialize(arena, child))),
    cost: node.cost,
    row_cnt: node.row_cnt,
    algorithm: node.algorithm,
    runtime_filter: node.runtime_filter.clone(),
  }
}

/// Combined key facts of every edge between two subsets.
///
/// Any equality edge keeps the join hashable; non-equality edges become a
/// residual predicate instead of forcing a nested-loop join.
fn edge_between(edge_li: &[JoinEdge], left_mask: usize, right_mask: usize) -> Option<EdgeStat> {
  let mut crossing: Vec<&JoinEdge> = edge_li
    .iter()
    .filter(|edge| {
      (contains(left_mask, edge.left) && contains(right_mask, edge.right))
        || (contains(left_mask, edge.right) && contains(right_mask, edge.left))
    })
    .collect();
  if crossing.is_empty() {
    return None;
  }
  let mut stat = EdgeStat::new();
  stat.merge_all(&mut crossing);
  let (mut left_mask_seen, mut right_mask_seen) = (0u64, 0u64);
  for edge in crossing {
    let normal = contains(left_mask, edge.left) && contains(right_mask, edge.right);
    let (left_lookup, right_lookup) = if normal {
      (edge.pk_lookup_left, edge.pk_lookup_right)
    } else {
      (edge.pk_lookup_right, edge.pk_lookup_left)
    };
    if left_lookup && (edge.eq_mask == 0 || (edge.eq_mask & !left_mask_seen) != 0) {
      stat.pk_lookup_left = true;
      stat.pk_lookup_left_sel *= edge.selectivity.clamp(1e-12, 1.0);
      left_mask_seen |= edge.eq_mask;
    }
    if right_lookup && (edge.eq_mask == 0 || (edge.eq_mask & !right_mask_seen) != 0) {
      stat.pk_lookup_right = true;
      stat.pk_lookup_right_sel *= edge.selectivity.clamp(1e-12, 1.0);
      right_mask_seen |= edge.eq_mask;
    }
  }
  Some(stat)
}

/// Whether a prefix lookup fetches materially fewer rows than scanning the
/// leaf directly, so random range probes remain cheaper than a full scan.
fn lookup_worthwhile(outer_rows: f64, leaf_rows: f64, selectivity: f64) -> bool {
  let fetched = outer_rows.max(1.0) * leaf_rows.max(1.0) * selectivity.max(0.0);
  fetched * 2.0 < leaf_rows.max(1.0)
}

/// Cost of probing a leading primary-key prefix once per outer row.
fn lookup_cost(outer_rows: f64, leaf_rows: f64, selectivity: f64) -> f64 {
  let outer = outer_rows.max(1.0);
  outer + outer * leaf_rows.max(1.0) * selectivity.max(0.0)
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
      let (build, probe) = if plan.row_cnt <= next_row_cnt {
        (plan.row_cnt, next_row_cnt)
      } else {
        (next_row_cnt, plan.row_cnt)
      };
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
          let leaf = JoinPlan::leaf(index, rel_li[index], ReorderAlgorithm::Greedy);
          // A cross product is symmetric, so the smaller input is the build
          // side and occupies `left`.
          let (left, right) = if plan.row_cnt <= leaf.row_cnt {
            (Box::new(plan), Box::new(leaf))
          } else {
            (Box::new(leaf), Box::new(plan))
          };
          plan = JoinPlan {
            kind: JoinKindPlan::NestedLoopJoin,
            rel: None,
            left: Some(left),
            right: Some(right),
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
    let leaf = JoinPlan::leaf(next, rel_li[next], ReorderAlgorithm::Greedy);
    let build_row_cnt = plan.row_cnt.min(leaf.row_cnt);
    let hint_edge = edge_stat.hint_edge();
    let (left, right) = if plan.row_cnt <= leaf.row_cnt {
      (Box::new(plan), Box::new(leaf))
    } else {
      (Box::new(leaf), Box::new(plan))
    };
    plan = JoinPlan {
      kind,
      rel: None,
      left: Some(left),
      right: Some(right),
      cost,
      row_cnt,
      algorithm: ReorderAlgorithm::Greedy,
      runtime_filter: hash_join_hint(kind, Some(&hint_edge), build_row_cnt),
    };
    used[next] = true;
    joined += 1;
  }
  plan
}

/// Combined key facts of every edge between the used set and `next`.
fn greedy_edge_stat(edge_li: &[JoinEdge], used: &[bool], next: usize) -> EdgeStat {
  let mut crossing: Vec<&JoinEdge> = edge_li
    .iter()
    .filter(|edge| {
      (edge.left == next && used.get(edge.right).copied().unwrap_or(false))
        || (edge.right == next && used.get(edge.left).copied().unwrap_or(false))
    })
    .collect();
  let mut stat = EdgeStat::new();
  stat.merge_all(&mut crossing);
  stat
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

fn join_kind(has_equi: bool, left_ordered: bool, right_ordered: bool) -> JoinKindPlan {
  if !has_equi {
    return JoinKindPlan::NestedLoopJoin;
  }
  // A merge join needs both inputs sorted on the join key.
  if left_ordered && right_ordered {
    JoinKindPlan::MergeJoin
  } else {
    JoinKindPlan::HashJoin
  }
}

/// Chooses the cheapest equi-join algorithm for the given cardinalities.
///
/// A merge join needs both inputs sorted on the join key, but ordering alone
/// does not justify it: a large output makes its merge pass more expensive than
/// a hash probe, so the model compares the two costs instead of always
/// preferring merge.
fn choose_join_kind(
  has_equi: bool,
  left_ordered: bool,
  right_ordered: bool,
  build_row_cnt: f64,
  probe_row_cnt: f64,
  out_row_cnt: f64,
) -> JoinKindPlan {
  if !has_equi {
    return JoinKindPlan::NestedLoopJoin;
  }
  let kind = join_kind(has_equi, left_ordered, right_ordered);
  if kind != JoinKindPlan::MergeJoin {
    return kind;
  }
  let hash = join_cost(
    JoinKindPlan::HashJoin,
    build_row_cnt,
    probe_row_cnt,
    out_row_cnt,
  );
  let merge = join_cost(
    JoinKindPlan::MergeJoin,
    build_row_cnt,
    probe_row_cnt,
    out_row_cnt,
  );
  if merge < hash {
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

/// Runtime filter hint of one chosen hash join.
///
/// `has_null` mirrors the real nullability of the equality key columns and
/// `collation_is_binary` their collation, so the storage layer can decide
/// hashability from column facts instead of assumptions.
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
    has_null: edge.key_nullable,
    collation_is_binary: edge.collation_is_binary,
    build_row_cnt: build_row_cnt.max(0.0) as u64,
    filter: None,
  })
}
