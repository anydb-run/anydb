//! Candidate index evaluation, dominance filtering, and order/cover checks.

use core::cmp::Ordering;

use anydb_base::ColId;
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_expr::{BinaryOp, ExprId, ExprIr, ExprNode};
use anydb_index::index_key_order_preserving;

use super::{
  AccessBound, AccessChoice, AccessSource, BoundCount, BoundSource, IndexChoice, IndexPredicate,
  IndexProbe, IndexSortKey, MissingInfo, PredClass, covering_source,
  expr::{PlanExprView, compile_index_expr, expr_equal, query_entails_pred},
  is_index_usable,
};
use crate::{Result, opt::order::index_order_col_li};

/// Shared proven facts and worst-case bounds for any access-path candidate.
#[derive(Debug, Clone, Copy)]
pub(super) struct ScoredFacts<'a> {
  key_col_li: &'a [ColId],
  pub(super) eq_prefix_len: usize,
  pub(super) range_after_prefix: bool,
  pub(super) covering: bool,
  pub(super) ordered: bool,
  is_expr: bool,
  expr_class: Option<PredClass>,
  bound: AccessBound,
}

impl ScoredFacts<'_> {
  fn key_width(self) -> usize {
    self.key_col_li.len()
  }

  fn is_match(self) -> bool {
    self.eq_prefix_len > 0 || self.range_after_prefix || self.covering || self.ordered
  }
}

/// Typed candidate facts for one secondary index before any path widening.
#[derive(Debug, Clone, Copy)]
pub(super) struct IndexEvalFacts<'a> {
  index: &'a IndexMeta,
  metrics: ScoredFacts<'a>,
}

impl<'a> IndexEvalFacts<'a> {
  pub(super) fn is_match(self) -> bool {
    self.metrics.is_match()
  }

  pub(super) fn into_choice(self) -> IndexChoice<'a> {
    IndexChoice {
      index: self.index,
      eq_prefix_len: self.metrics.eq_prefix_len,
      range_after_prefix: self.metrics.range_after_prefix,
      covering: self.metrics.covering,
      ordered: self.metrics.ordered,
      bound: self.metrics.bound,
    }
  }

  /// Promotes a secondary-index candidate for mixed access-path comparison.
  pub(super) fn into_access_facts(self) -> AccessEvalFacts<'a> {
    AccessEvalFacts {
      source: AccessSource::Index(self.index),
      metrics: self.metrics,
    }
  }
}

/// Candidate facts widened to compare table/primary-key and index paths.
#[derive(Debug, Clone, Copy)]
pub(super) struct AccessEvalFacts<'a> {
  source: AccessSource<'a>,
  metrics: ScoredFacts<'a>,
}

impl<'a> AccessEvalFacts<'a> {
  pub(super) fn new(source: AccessSource<'a>, metrics: ScoredFacts<'a>) -> Self {
    Self { source, metrics }
  }

  pub(super) fn into_choice(self) -> AccessChoice<'a> {
    AccessChoice {
      source: self.source,
      eq_prefix_len: self.metrics.eq_prefix_len,
      range_after_prefix: self.metrics.range_after_prefix,
      covering: self.metrics.covering,
      ordered: self.metrics.ordered,
      bound: self.metrics.bound,
    }
  }
}

pub(super) trait CandidateFacts<'a>: Copy {
  fn metrics(self) -> ScoredFacts<'a>;
  fn source_rank(self) -> u8;
  fn source_id(self) -> u64;
  fn same_expr_source(self, other: Self) -> bool;
}

impl<'a> CandidateFacts<'a> for IndexEvalFacts<'a> {
  fn metrics(self) -> ScoredFacts<'a> {
    self.metrics
  }

  fn source_rank(self) -> u8 {
    1
  }

  fn source_id(self) -> u64 {
    self.index.index_id.get()
  }

  fn same_expr_source(self, other: Self) -> bool {
    self.index.index_id == other.index.index_id
  }
}

impl<'a> CandidateFacts<'a> for AccessEvalFacts<'a> {
  fn metrics(self) -> ScoredFacts<'a> {
    self.metrics
  }

  fn source_rank(self) -> u8 {
    match self.source {
      AccessSource::PrimaryKey | AccessSource::TableScan => 0,
      AccessSource::Index(_) => 1,
    }
  }

  fn source_id(self) -> u64 {
    match self.source {
      AccessSource::Index(index) => index.index_id.get(),
      AccessSource::PrimaryKey | AccessSource::TableScan => u64::MAX,
    }
  }

  fn same_expr_source(self, other: Self) -> bool {
    match (self.source, other.source) {
      (AccessSource::Index(left), AccessSource::Index(right)) => left.index_id == right.index_id,
      (left, right) => left == right,
    }
  }
}

pub(super) fn evaluate_index_facts<'a>(
  meta: &'a TableMeta,
  index: &'a IndexMeta,
  probe: &IndexProbe<'_>,
  limit: Option<u64>,
) -> Result<Option<IndexEvalFacts<'a>>> {
  if !is_index_usable(index) {
    return Ok(None);
  }
  if let Some(pred_raw) = index.pred_raw.as_deref() {
    let pred_plan = compile_index_expr(index, pred_raw, meta)?;
    if !query_entails_pred(&pred_plan, probe.conj_li) {
      return Ok(None);
    }
  }
  let (eq, range, expr_plan) = if let Some(expr_raw) = index.expr_raw.as_deref() {
    let plan = compile_index_expr(index, expr_raw, meta)?;
    let mut eq = false;
    let mut range = false;
    for pred in probe.expr_pred_li {
      if expr_equal(
        &PlanExprView { plan: &plan },
        plan.root(),
        &pred.expr,
        pred.expr.root,
        0,
      ) {
        match pred.class {
          PredClass::Eq => {
            eq = true;
            break;
          }
          PredClass::Range => range = true,
        }
      }
    }
    (eq, !eq && range, Some(plan))
  } else {
    (false, false, None)
  };
  let is_expr = expr_plan.is_some();
  let expr_class = if is_expr {
    if eq {
      Some(PredClass::Eq)
    } else if range {
      Some(PredClass::Range)
    } else {
      None
    }
  } else {
    None
  };
  let covering = index_covers(meta, index, probe.projection_li, probe.used_slot_li);
  let ordered = match &expr_plan {
    Some(plan) => {
      probe.order_expr_li.len() == 1
        && expr_equal(
          &PlanExprView { plan },
          plan.root(),
          &probe.order_expr_li[0],
          probe.order_expr_li[0].root,
          0,
        )
    }
    None => index_order_col_li(meta, index).is_some_and(|order_col_li| {
      let eq_prefix_len = equality_prefix_len(&index.key_col_li, probe.pred_li);
      if probe.sort_key_li.is_empty() {
        index_orders(&order_col_li, probe.order_col_li, eq_prefix_len)
      } else {
        index_orders_rich(&order_col_li, probe.sort_key_li, eq_prefix_len)
      }
    }),
  };
  let expr_match = is_expr.then_some((eq, range));
  let metrics = evaluate_candidate(
    meta,
    probe,
    limit,
    CandidateSpec {
      no_lookup_source: BoundSource::COVERING_INDEX,
      key_col_li: &index.key_col_li,
      unique: index.unique,
      is_expr,
      expr_class,
      expr_match,
      covering,
      no_lookup: covering,
      ordered,
    },
  );
  Ok(Some(IndexEvalFacts { index, metrics }))
}

pub(super) struct CandidateSpec<'a> {
  pub(super) no_lookup_source: BoundSource,
  pub(super) key_col_li: &'a [ColId],
  pub(super) unique: bool,
  pub(super) is_expr: bool,
  pub(super) expr_class: Option<PredClass>,
  pub(super) expr_match: Option<(bool, bool)>,
  pub(super) covering: bool,
  pub(super) no_lookup: bool,
  pub(super) ordered: bool,
}

pub(super) fn evaluate_candidate<'a>(
  meta: &'a TableMeta,
  probe: &IndexProbe<'_>,
  limit: Option<u64>,
  spec: CandidateSpec<'a>,
) -> ScoredFacts<'a> {
  let CandidateSpec {
    no_lookup_source,
    key_col_li,
    unique,
    is_expr,
    expr_class,
    expr_match,
    covering,
    no_lookup,
    ordered,
  } = spec;
  let (eq_prefix_len, range_after_prefix, full_equality, range_exact) =
    if let Some((eq, range)) = expr_match {
      (usize::from(eq), range, eq, false)
    } else {
      let eq = equality_prefix_len(key_col_li, probe.pred_li);
      let range = range_after_prefix(key_col_li, probe.pred_li, eq);
      let eq_complete = !key_col_li.is_empty() && eq == key_col_li.len();
      let range_bound_exact = range
        && key_col_li
          .get(eq)
          .and_then(|col_id| meta.column(*col_id))
          .is_some_and(|col| index_key_order_preserving(col.pg_type));
      (eq, range, eq_complete, range_bound_exact)
    };
  let key_span_exact = full_equality || range_exact;
  let unique_point = unique && full_equality;
  let covered_len = (eq_prefix_len + usize::from(range_after_prefix)).min(key_col_li.len());
  let all_predicates_covered = if probe.conj_li.is_empty() {
    true
  } else if is_expr {
    false
  } else {
    conjuncts_covered(probe, key_col_li, covered_len)
  };
  let order_requested = !probe.order_col_li.is_empty()
    || !probe.order_expr_li.is_empty()
    || !probe.sort_key_li.is_empty();
  let limit_cap = limit.filter(|_| {
    !is_expr && key_span_exact && all_predicates_covered && (!order_requested || ordered)
  });
  let mut key_source = BoundSource::NONE;
  if eq_prefix_len > 0 {
    key_source = key_source | BoundSource::EQUALITY_KEY_PREFIX;
  }
  if range_after_prefix && range_exact {
    key_source = key_source | BoundSource::EXACT_KEY_RANGE;
  }
  if !probe.conj_li.is_empty() && all_predicates_covered {
    key_source = key_source | BoundSource::FULL_PREDICATE_COVERAGE;
  }
  let mut key_read = if unique_point {
    key_source = key_source | BoundSource::UNIQUE_CONSTRAINT;
    BoundCount::AtMost(1)
  } else {
    BoundCount::Unknown
  };
  if let Some(limit) = limit_cap {
    key_source = key_source | BoundSource::LIMIT_CAP;
    key_read = key_read.min(BoundCount::AtMost(limit));
  }
  let mut row_source = BoundSource::NONE;
  let mut row_fetch = if no_lookup {
    row_source = row_source | no_lookup_source;
    BoundCount::AtMost(0)
  } else if unique_point {
    row_source = row_source | BoundSource::UNIQUE_CONSTRAINT;
    BoundCount::AtMost(1)
  } else {
    BoundCount::Unknown
  };
  if !no_lookup && let Some(limit) = limit_cap {
    row_source = row_source | BoundSource::LIMIT_CAP;
    row_fetch = row_fetch.min(BoundCount::AtMost(limit));
  }
  let (sort_rows, sort_source) = if !order_requested {
    (BoundCount::AtMost(0), BoundSource::NO_ORDER_REQUESTED)
  } else if ordered {
    (BoundCount::AtMost(0), BoundSource::ORDERED_PATH)
  } else {
    (BoundCount::Unknown, BoundSource::NONE)
  };
  let mut missing = MissingInfo::NONE;
  if key_read == BoundCount::Unknown {
    missing = missing | MissingInfo::COLUMN_DISTRIBUTION;
  }
  if !all_predicates_covered && !probe.conj_li.is_empty() {
    missing = missing | MissingInfo::RESIDUAL_FILTER;
  }
  if order_requested && !ordered {
    missing = missing | MissingInfo::SORT_INPUT_CARDINALITY;
  }
  ScoredFacts {
    key_col_li,
    eq_prefix_len,
    range_after_prefix,
    covering,
    ordered,
    is_expr,
    expr_class,
    bound: AccessBound {
      key_read,
      key_read_source: key_source,
      row_fetch,
      row_fetch_source: row_source,
      serial_rounds: u8::from(!no_lookup) + 1,
      sort_rows,
      sort_source,
      missing,
    },
  }
}

pub(super) fn choose_best_facts<'a, T: CandidateFacts<'a>>(facts_li: &[T]) -> Option<T> {
  if facts_li.is_empty() {
    return None;
  }
  let mut survivor_li: Vec<T> = Vec::with_capacity(facts_li.len());
  for (idx, &candidate) in facts_li.iter().enumerate() {
    let dominated = facts_li
      .iter()
      .enumerate()
      .any(|(other_idx, &other)| other_idx != idx && dominates(other, candidate));
    if !dominated {
      survivor_li.push(candidate);
    }
  }
  let pool = if survivor_li.is_empty() {
    facts_li
  } else {
    survivor_li.as_slice()
  };
  let mut best = *pool.first()?;
  for &candidate in pool.iter().skip(1) {
    if tie_break_better(candidate, best) {
      best = candidate;
    }
  }
  Some(best)
}

/// Whether every proven bound of `a` is no worse than `b`, with at least one
/// strict improvement.
fn dominates<'a, T: CandidateFacts<'a>>(a: T, b: T) -> bool {
  let am = a.metrics();
  let bm = b.metrics();
  let (key_le, key_lt) = key_read_le(a, b);
  let row_le = am.bound.row_fetch <= bm.bound.row_fetch;
  let sort_le = am.bound.sort_rows <= bm.bound.sort_rows;
  let round_le = am.bound.serial_rounds <= bm.bound.serial_rounds;
  let strict = key_lt
    || am.bound.row_fetch < bm.bound.row_fetch
    || am.bound.sort_rows < bm.bound.sort_rows
    || am.bound.serial_rounds < bm.bound.serial_rounds;
  key_le && row_le && sort_le && round_le && strict
}

/// Compares key-read bounds. When both are `Unknown`, the matched predicate
/// set must also be a subset of the other path's scanned rows.
fn key_read_le<'a, T: CandidateFacts<'a>>(a: T, b: T) -> (bool, bool) {
  let am = a.metrics();
  let bm = b.metrics();
  match am.bound.key_read.cmp(&bm.bound.key_read) {
    Ordering::Less => (true, true),
    Ordering::Greater => (false, false),
    Ordering::Equal => {
      if am.bound.key_read != BoundCount::Unknown {
        return (true, false);
      }
      let ab = constraints_imply(a, b);
      let ba = constraints_imply(b, a);
      (ab, ab && !ba)
    }
  }
}

fn constraint_li(facts: ScoredFacts<'_>) -> Vec<(ColId, PredClass)> {
  let mut out = Vec::with_capacity(facts.eq_prefix_len + 1);
  for &col_id in facts.key_col_li.iter().take(facts.eq_prefix_len) {
    out.push((col_id, PredClass::Eq));
  }
  if facts.range_after_prefix
    && let Some(&col_id) = facts.key_col_li.get(facts.eq_prefix_len)
    && !out.iter().any(|(existing, _)| *existing == col_id)
  {
    out.push((col_id, PredClass::Range));
  }
  out
}

fn constraint_strength(class: PredClass) -> u8 {
  match class {
    PredClass::Eq => 1,
    PredClass::Range => 0,
  }
}

/// Whether every row matched by `a`'s key span is also inside `b`'s key span.
fn constraints_imply<'a, T: CandidateFacts<'a>>(a: T, b: T) -> bool {
  let am = a.metrics();
  let bm = b.metrics();
  if am.is_expr || bm.is_expr {
    if am.expr_class != bm.expr_class {
      return false;
    }
    return a.same_expr_source(b);
  }
  let a_li = constraint_li(am);
  let b_li = constraint_li(bm);
  b_li.iter().all(|&(col_id, b_class)| {
    a_li.iter().any(|&(a_col, a_class)| {
      a_col == col_id && constraint_strength(a_class) >= constraint_strength(b_class)
    })
  })
}

/// Deterministic tie-break after dominance leaves incomparable or equal bounds.
///
/// This is a structural ordering of proven facts, not an empirical cost: key
/// read bound and predicate narrowing first, then sort memory, row lookups,
/// covering, serial stages, candidate kind, key width and identity.
fn tie_break_better<'a, T: CandidateFacts<'a>>(a: T, b: T) -> bool {
  let am = a.metrics();
  let bm = b.metrics();
  am.bound
    .key_read
    .cmp(&bm.bound.key_read)
    .then_with(|| bm.eq_prefix_len.cmp(&am.eq_prefix_len))
    .then_with(|| bm.range_after_prefix.cmp(&am.range_after_prefix))
    .then_with(|| am.bound.sort_rows.cmp(&bm.bound.sort_rows))
    .then_with(|| am.bound.row_fetch.cmp(&bm.bound.row_fetch))
    .then_with(|| bm.covering.cmp(&am.covering))
    .then_with(|| bm.ordered.cmp(&am.ordered))
    .then_with(|| a.source_rank().cmp(&b.source_rank()))
    .then_with(|| am.key_width().cmp(&bm.key_width()))
    .then_with(|| a.source_id().cmp(&b.source_id()))
    == Ordering::Less
}

/// Number of leading key columns covered by equality predicates.
fn equality_prefix_len(key_col_li: &[ColId], pred_li: &[IndexPredicate]) -> usize {
  key_col_li
    .iter()
    .take_while(|col_id| {
      pred_li
        .iter()
        .any(|pred| pred.col_id == **col_id && pred.class == PredClass::Eq)
    })
    .count()
}

/// Whether the key column after the equality prefix has a range predicate.
fn range_after_prefix(key_col_li: &[ColId], pred_li: &[IndexPredicate], prefix: usize) -> bool {
  key_col_li.get(prefix).is_some_and(|col_id| {
    pred_li
      .iter()
      .any(|pred| pred.col_id == *col_id && pred.class == PredClass::Range)
  })
}

/// Whether every conjunct is a simple comparison on a column inside the
/// matched key span, so no residual filter can reject emitted rows.
fn conjuncts_covered(probe: &IndexProbe<'_>, key_col_li: &[ColId], covered_len: usize) -> bool {
  let covered_li = &key_col_li[..covered_len.min(key_col_li.len())];
  probe.conj_li.iter().all(|conj| {
    let Some(ExprNode::Binary { op, left, right }) = conj.ir.node(conj.root) else {
      return false;
    };
    if !matches!(
      op,
      BinaryOp::Eq | BinaryOp::Ge | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Lt
    ) {
      return false;
    }
    let col_of = |expr: ExprId| -> Option<ColId> {
      let Some(ExprNode::Column(slot)) = conj.ir.node(expr) else {
        return None;
      };
      conj.slot_col_li.get(*slot as usize).copied()
    };
    let (col_id, value_expr) = if let Some(col_id) = col_of(*left) {
      (col_id, *right)
    } else if let Some(col_id) = col_of(*right) {
      (col_id, *left)
    } else {
      return false;
    };
    if expr_has_column(conj.ir, value_expr, 0) {
      return false;
    }
    covered_li.contains(&col_id)
  })
}

fn expr_has_column(ir: ExprIr<'_>, root: ExprId, depth: u32) -> bool {
  const MAX_DEPTH: u32 = 64;
  if depth >= MAX_DEPTH {
    return true;
  }
  let Some(node) = ir.node(root) else {
    return true;
  };
  let check = |id: ExprId| expr_has_column(ir, id, depth + 1);
  match node {
    ExprNode::Column(_) => true,
    ExprNode::Null
    | ExprNode::Bool(_)
    | ExprNode::Int1(_)
    | ExprNode::Uint1(_)
    | ExprNode::Int2(_)
    | ExprNode::Uint2(_)
    | ExprNode::Int4(_)
    | ExprNode::Uint4(_)
    | ExprNode::Int8(_)
    | ExprNode::Uint8(_)
    | ExprNode::Int128(_)
    | ExprNode::Uint128(_)
    | ExprNode::Float4(_)
    | ExprNode::Float8(_)
    | ExprNode::Text(_)
    | ExprNode::Bytea(_)
    | ExprNode::Uuid(_)
    | ExprNode::Param(_)
    | ExprNode::SqlUdf(_) => false,
    ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => check(*arg),
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => check(*left) || check(*right),
    ExprNode::Case { when_li, default } => {
      check(*default)
        || ir
          .arg_slice(when_li.clone())
          .is_some_and(|slice| slice.iter().any(|&id| check(id)))
    }
    ExprNode::Coalesce(range) => ir
      .arg_slice(range.clone())
      .is_none_or(|slice| slice.iter().any(|&id| check(id))),
    ExprNode::FuncCall { arg_li, .. } => ir
      .arg_slice(arg_li.clone())
      .is_none_or(|slice| slice.iter().any(|&id| check(id))),
  }
}

/// Whether the index alone supplies every projected column losslessly.
///
/// An empty projection such as `COUNT(*)` has no covering demand. Treating it
/// as covered would give every index the covering bonus and let an unrelated
/// index win with no predicate behind it, so an empty projection never covers.
fn index_covers(
  meta: &TableMeta,
  index: &IndexMeta,
  projection_li: &[ColId],
  used_slot_li: Option<&[usize]>,
) -> bool {
  !projection_li.is_empty()
    && is_index_usable(index)
    && used_slot_li.is_none_or(|slot_li| slot_li.iter().all(|&slot| slot < projection_li.len()))
    && projection_li.iter().enumerate().all(|(slot, col_id)| {
      if used_slot_li.is_some_and(|slot_li| !slot_li.contains(&slot)) {
        meta.column(*col_id).is_some_and(|col| !col.dropped)
      } else {
        covering_source(meta, index, *col_id).is_some()
      }
    })
}

/// Whether the index key order after the equality prefix matches the sort.
pub(super) fn index_orders(order_key_li: &[ColId], order_col_li: &[ColId], prefix: usize) -> bool {
  if order_col_li.is_empty() {
    return false;
  }
  let fixed_li = &order_key_li[..prefix.min(order_key_li.len())];
  let mut expected = prefix;
  for col_id in order_col_li {
    if fixed_li.contains(col_id) {
      continue;
    }
    if order_key_li.get(expected) != Some(col_id) {
      return false;
    }
    expected = expected.saturating_add(1);
  }
  true
}

/// Matches resolved sort keys, honoring equality prefix, direction and nulls.
pub(super) fn index_orders_rich(
  order_key_li: &[ColId],
  sort_li: &[IndexSortKey],
  prefix: usize,
) -> bool {
  if sort_li.is_empty() {
    return false;
  }
  let fixed_li = &order_key_li[..prefix.min(order_key_li.len())];
  let mut expected = prefix;
  let mut dir_opt: Option<bool> = None;
  for key in sort_li {
    if fixed_li.contains(&key.col_id) {
      continue;
    }
    if order_key_li.get(expected) != Some(&key.col_id) {
      return false;
    }
    match dir_opt {
      Some(prev) if prev != key.desc => return false,
      Some(_) => {}
      None => dir_opt = Some(key.desc),
    }
    if key.nullable && key.nulls_first != !key.desc {
      return false;
    }
    expected = expected.saturating_add(1);
  }
  true
}
