//! Join-order enumeration: DPccp over connected subgraphs for small joins,
//! greedy expansion above eight relations.
//!
//! Adjacency bitmaps restrict the DP to connected bipartitions (O(n^3) on
//! chains instead of O(3^n)) and keep inner edge checks allocation-free. Above
//! eight relations the search switches to an O(n^2) greedy expansion to keep
//! compilation latency predictable.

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
  /// Whether the planner chose a primary-key lookup (`IndexJoin`) instead of
  /// materializing the inner relation as a hash/merge input.
  pub use_index_join: bool,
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
      use_index_join: false,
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

/// Connected-subgraph enumeration counters produced by DPccp.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DpStat {
  /// Number of connected relation subsets materialized in the DP table.
  pub csg_cnt: usize,
  /// Number of connected bipartitions `(left, right)` evaluated.
  pub pair_cnt: usize,
}

/// Enumerates a join order for `rel_li`.
pub fn reorder(rel_li: &[RelStat], edge_li: &[JoinEdge]) -> Option<JoinPlan> {
  reorder_with_stat(rel_li, edge_li).map(|(plan, _)| plan)
}

/// Enumerates a join order for `rel_li` and returns DPccp search statistics.
pub fn reorder_with_stat(rel_li: &[RelStat], edge_li: &[JoinEdge]) -> Option<(JoinPlan, DpStat)> {
  let n = rel_li.len();
  if n == 0 {
    return None;
  }
  // Drop edges naming a relation outside the input and sort once so every
  // crossing-edge scan merges composite equivalence classes first.
  let mut edge_li: Vec<JoinEdge> = edge_li
    .iter()
    .copied()
    .filter(|edge| edge.left < n && edge.right < n)
    .collect();
  edge_li.sort_unstable_by(|a, b| {
    b.eq_mask
      .count_ones()
      .cmp(&a.eq_mask.count_ones())
      .then_with(|| a.selectivity.total_cmp(&b.selectivity))
  });
  if n == 1 {
    return Some((
      JoinPlan::leaf(0, rel_li[0], ReorderAlgorithm::DynamicProgramming),
      DpStat {
        csg_cnt: 1,
        pair_cnt: 0,
      },
    ));
  }
  if n <= 8 && n < usize::BITS as usize {
    Some(dynamic(rel_li, &edge_li))
  } else {
    Some((greedy(rel_li, &edge_li), DpStat::default()))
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
  use_index_join: bool,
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
      use_index_join: false,
    }
  }
}

struct EdgeBit<'a> {
  edge: &'a JoinEdge,
  l_bit: usize,
  r_bit: usize,
}

struct DpCtx<'a> {
  adj: Vec<usize>,
  edge_li: Vec<EdgeBit<'a>>,
  arena: Vec<DpNode>,
  plan_li: Vec<Option<usize>>,
  ordered: Vec<bool>,
  stat: DpStat,
}

impl DpCtx<'_> {
  fn neighborhood(&self, subset: usize, exclude: usize) -> usize {
    let mut out = 0usize;
    let mut cur = subset;
    while cur != 0 {
      out |= self.adj[cur.trailing_zeros() as usize];
      cur &= cur - 1;
    }
    out & !(subset | exclude)
  }

  fn enum_csg_rec(&self, subset: usize, exclude: usize, out: &mut Vec<usize>) {
    let nbr = self.neighborhood(subset, exclude);
    if nbr == 0 {
      return;
    }
    let next_excl = exclude | nbr;
    let mut sub = nbr;
    while sub != 0 {
      out.push(subset | sub);
      sub = (sub - 1) & nbr;
    }
    let mut sub = nbr;
    while sub != 0 {
      self.enum_csg_rec(subset | sub, next_excl, out);
      sub = (sub - 1) & nbr;
    }
  }

  fn emit_cmp(&mut self, s1: usize) {
    let min_bit = s1 & s1.wrapping_neg();
    let exclude = s1 | min_bit | (min_bit - 1);
    let nbr = self.neighborhood(s1, exclude);
    let mut rem = nbr;
    while rem != 0 {
      let high = 1usize << (usize::BITS - 1 - rem.leading_zeros());
      rem ^= high;
      self.eval_pair(s1, high);
      self.enum_cmp_rec(s1, high, exclude | ((high | (high - 1)) & nbr));
    }
  }

  fn enum_cmp_rec(&mut self, s1: usize, s2: usize, exclude: usize) {
    let nbr = self.neighborhood(s2, exclude);
    if nbr == 0 {
      return;
    }
    let next_excl = exclude | nbr;
    let mut sub = nbr;
    while sub != 0 {
      self.eval_pair(s1, s2 | sub);
      sub = (sub - 1) & nbr;
    }
    let mut sub = nbr;
    while sub != 0 {
      self.enum_cmp_rec(s1, s2 | sub, next_excl);
      sub = (sub - 1) & nbr;
    }
  }

  fn eval_pair(&mut self, sub: usize, other: usize) {
    let (Some(left_idx), Some(right_idx)) = (self.plan_li[sub], self.plan_li[other]) else {
      return;
    };
    let Some(edge_stat) = edge_between_bits(&self.edge_li, sub, other) else {
      return;
    };
    self.stat.pair_cnt += 1;
    let (left, right) = (&self.arena[left_idx], &self.arena[right_idx]);
    let row_cnt = (left.row_cnt * right.row_cnt * edge_stat.selectivity).max(1.0);
    let (build_rows, probe_rows, left_child, right_child) = if left.row_cnt <= right.row_cnt {
      (left.row_cnt, right.row_cnt, left_idx, right_idx)
    } else {
      (right.row_cnt, left.row_cnt, right_idx, left_idx)
    };
    let kind = choose_join_kind(
      edge_stat.has_equi,
      self.ordered[sub],
      self.ordered[other],
      build_rows,
      probe_rows,
      row_cnt,
    );
    let mut cost = left.cost + right.cost + join_cost(kind, build_rows, probe_rows, row_cnt);
    let mut use_index_join = false;
    if sub.count_ones() == 1 && edge_stat.pk_lookup_left {
      use_index_join |= relax_lookup(
        &mut cost,
        right.row_cnt,
        left.row_cnt,
        edge_stat.pk_lookup_left_sel,
        right.cost,
      );
    }
    if other.count_ones() == 1 && edge_stat.pk_lookup_right {
      use_index_join |= relax_lookup(
        &mut cost,
        left.row_cnt,
        right.row_cnt,
        edge_stat.pk_lookup_right_sel,
        left.cost,
      );
    }
    let mask = sub | other;
    if self.plan_li[mask].is_some_and(|idx| cost >= self.arena[idx].cost) {
      return;
    }
    let hint_edge = edge_stat.hint_edge();
    let node = DpNode {
      kind,
      rel: None,
      left: Some(left_child),
      right: Some(right_child),
      cost,
      row_cnt,
      algorithm: ReorderAlgorithm::DynamicProgramming,
      runtime_filter: (!use_index_join)
        .then(|| hash_join_hint(kind, Some(&hint_edge), build_rows))
        .flatten(),
      use_index_join,
    };
    self.ordered[mask] = kind == JoinKindPlan::MergeJoin;
    if let Some(idx) = self.plan_li[mask] {
      self.arena[idx] = node;
    } else {
      self.plan_li[mask] = Some(self.arena.len());
      self.arena.push(node);
    }
  }

  /// Combines disconnected DPccp components smallest-row-first with cross products.
  fn merge_components(&mut self, n: usize) -> usize {
    let mut seen = 0usize;
    let mut comp_li = Vec::new();
    for i in 0..n {
      let bit = 1usize << i;
      if seen & bit != 0 {
        continue;
      }
      let (mut comp, mut frontier) = (0usize, bit);
      while frontier != 0 {
        let next = frontier & frontier.wrapping_neg();
        frontier ^= next;
        if comp & next == 0 {
          comp |= next;
          frontier |= self.adj[next.trailing_zeros() as usize] & !comp;
        }
      }
      seen |= comp;
      if let Some(idx) = self.plan_li[comp] {
        comp_li.push(idx);
      }
    }
    while comp_li.len() > 1 {
      comp_li.sort_unstable_by(|&a, &b| self.arena[b].row_cnt.total_cmp(&self.arena[a].row_cnt));
      let (Some(a), Some(b)) = (comp_li.pop(), comp_li.pop()) else {
        break;
      };
      let (l_idx, r_idx) = if self.arena[a].row_cnt <= self.arena[b].row_cnt {
        (a, b)
      } else {
        (b, a)
      };
      let (left, right) = (&self.arena[l_idx], &self.arena[r_idx]);
      let row_cnt = (left.row_cnt * right.row_cnt).max(1.0);
      let cost = left.cost
        + right.cost
        + join_cost(
          JoinKindPlan::NestedLoopJoin,
          left.row_cnt,
          right.row_cnt,
          row_cnt,
        );
      comp_li.push(self.arena.len());
      self.arena.push(DpNode {
        kind: JoinKindPlan::NestedLoopJoin,
        rel: None,
        left: Some(l_idx),
        right: Some(r_idx),
        cost,
        row_cnt,
        algorithm: ReorderAlgorithm::DynamicProgramming,
        runtime_filter: None,
        use_index_join: false,
      });
    }
    comp_li.pop().unwrap_or(0)
  }
}

/// Cost of probing a PK/indexed inner leaf with batched RPCs and random I/O.
pub fn index_lookup_join_cost(outer_rows: f64, leaf_rows: f64, sel: f64) -> f64 {
  let outer = outer_rows.max(1.0);
  let inner = leaf_rows.max(1.0);
  let fetched = (outer * inner * sel.clamp(0.0, 1.0)).max(0.0);
  let rpc_rounds = (outer / 256.0).ceil().max(1.0);
  outer + fetched * 4.0 + rpc_rounds * 2.0
}

fn relax_lookup(
  cost: &mut f64,
  outer_rows: f64,
  leaf_rows: f64,
  sel: f64,
  outer_cost: f64,
) -> bool {
  let cand = outer_cost + index_lookup_join_cost(outer_rows, leaf_rows, sel);
  if cand < *cost {
    *cost = cand;
    true
  } else {
    false
  }
}

fn dynamic(rel_li: &[RelStat], edge_li: &[JoinEdge]) -> (JoinPlan, DpStat) {
  let n = rel_li.len();
  let mut adj = vec![0usize; n];
  let mut edge_bit_li = Vec::with_capacity(edge_li.len());
  for edge in edge_li {
    if edge.left != edge.right {
      let (l_bit, r_bit) = (1usize << edge.left, 1usize << edge.right);
      adj[edge.left] |= r_bit;
      adj[edge.right] |= l_bit;
      edge_bit_li.push(EdgeBit { edge, l_bit, r_bit });
    }
  }
  let mut ctx = DpCtx {
    adj,
    edge_li: edge_bit_li,
    arena: Vec::with_capacity(2 * n),
    plan_li: vec![None; 1 << n],
    ordered: vec![false; 1 << n],
    stat: DpStat::default(),
  };
  for (index, stat) in rel_li.iter().enumerate() {
    let mask = 1usize << index;
    ctx.plan_li[mask] = Some(ctx.arena.len());
    ctx.arena.push(DpNode::leaf(index, *stat));
    ctx.ordered[mask] = stat.ordered;
  }
  // Iterate start vertices high-to-low so every complement `s2` with
  // `min(s2) > i` is finalized first; sort each slice by cardinality so every
  // proper subset `s1` sharing `min(s1) = i` completes before its supersets.
  for i in (0..n).rev() {
    let b_i = 1usize << i;
    let mut csg_li = vec![b_i];
    ctx.enum_csg_rec(b_i, b_i | (b_i - 1), &mut csg_li);
    csg_li.sort_unstable_by_key(|mask| mask.count_ones());
    for s1 in csg_li {
      ctx.emit_cmp(s1);
    }
  }
  ctx.stat.csg_cnt = ctx.plan_li.iter().filter(|slot| slot.is_some()).count();
  let root = ctx.plan_li[(1usize << n) - 1].unwrap_or_else(|| ctx.merge_components(n));
  (materialize(&ctx.arena, root), ctx.stat)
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

/// Combined key facts of every edge between two subsets using pre-sorted
/// bitmask entries without heap allocation or inner sorting.
fn edge_between_bits(
  edge_li: &[EdgeBit<'_>],
  left_mask: usize,
  right_mask: usize,
) -> Option<EdgeStat> {
  let mut stat = EdgeStat::new();
  let mut found = false;
  let (mut left_seen, mut right_seen) = (0u64, 0u64);
  for entry in edge_li {
    let normal = (left_mask & entry.l_bit) != 0 && (right_mask & entry.r_bit) != 0;
    let flipped = !normal && (left_mask & entry.r_bit) != 0 && (right_mask & entry.l_bit) != 0;
    if !normal && !flipped {
      continue;
    }
    found = true;
    let edge = entry.edge;
    stat.merge(edge);
    let (left_lookup, right_lookup) = if normal {
      (edge.pk_lookup_left, edge.pk_lookup_right)
    } else {
      (edge.pk_lookup_right, edge.pk_lookup_left)
    };
    if left_lookup && (edge.eq_mask == 0 || (edge.eq_mask & !left_seen) != 0) {
      stat.pk_lookup_left = true;
      stat.pk_lookup_left_sel *= edge.selectivity.clamp(1e-12, 1.0);
      left_seen |= edge.eq_mask;
    }
    if right_lookup && (edge.eq_mask == 0 || (edge.eq_mask & !right_seen) != 0) {
      stat.pk_lookup_right = true;
      stat.pk_lookup_right_sel *= edge.selectivity.clamp(1e-12, 1.0);
      right_seen |= edge.eq_mask;
    }
  }
  found.then_some(stat)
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

fn pair_greedy_plan(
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
fn greedy_edge_stat(edge_li: &[JoinEdge], used: &[bool], next: usize) -> EdgeStat {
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

fn plan_ordered(plan: &JoinPlan, rel_li: &[RelStat]) -> bool {
  if plan.kind == JoinKindPlan::MergeJoin {
    return true;
  }
  match plan.rel {
    Some(index) => rel_li.get(index).is_some_and(|stat| stat.ordered),
    None => false,
  }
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
    use_index_join: node.use_index_join,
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
  if !(left_ordered && right_ordered) {
    return JoinKindPlan::HashJoin;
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

/// Hash-join work estimate over build, probe and output row counts.
///
/// Charges higher build cost than probe cost (hashing, insertion and
/// materialization), emission cost per output row, and a gentle logarithmic
/// probe penalty once the build table exceeds L2-cache scale.
pub(crate) fn hash_join_work(build_row_cnt: f64, probe_row_cnt: f64, out_row_cnt: f64) -> f64 {
  let (build, probe, out) = (
    build_row_cnt.max(1.0),
    probe_row_cnt.max(1.0),
    out_row_cnt.max(1.0),
  );
  let probe_factor = if build > 4_096.0 {
    0.05_f64.mul_add((build / 4_096.0).log2(), 1.0)
  } else {
    1.0
  };
  2.0_f64.mul_add(build, probe_factor.mul_add(probe, 0.25 * out))
}

/// Cost of one join algorithm over the given build, probe and output cardinalities.
fn join_cost(kind: JoinKindPlan, build_row_cnt: f64, probe_row_cnt: f64, out_row_cnt: f64) -> f64 {
  match kind {
    JoinKindPlan::HashJoin => hash_join_work(build_row_cnt, probe_row_cnt, out_row_cnt),
    JoinKindPlan::MergeJoin => probe_row_cnt.max(1.0) + out_row_cnt.max(1.0),
    JoinKindPlan::NestedLoopJoin => build_row_cnt.max(1.0) * probe_row_cnt.max(1.0),
  }
}

/// Runtime filter hint of one chosen hash join.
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
