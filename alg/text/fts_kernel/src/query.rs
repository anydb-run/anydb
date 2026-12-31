//! Parsed `tsquery` expressions and PostgreSQL phrase-position evaluation.

use core::{
  fmt::{self, Write},
  mem::{self, replace},
  ops::{BitAnd, BitOr, Not},
};

use hipstr::LocalHipStr;
use smallvec::SmallVec;

use crate::{
  TsConfig,
  budget::{MAX_DEPTH_ERR, MAX_NODE_ERR, MAX_QUERY_DEPTH, MAX_QUERY_NODE, query_shape},
  codec::{decode_query, encode_query},
  config::normalize_lexeme,
  error::TsError,
  eval::eval_query,
  parser::to_tsquery,
  vector::{TsVector, write_quoted},
};

/// Strongly typed set of relevance weight letters.
///
/// The bit layout matches the PostgreSQL `tsquery` weight mask: `A = 0b1000`
/// through `D = 0b0001`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WeightMask(pub(crate) u8);

impl WeightMask {
  /// Matches no weight.
  pub(crate) const NONE: Self = Self(0);
  /// Matches weight `'A'`.
  pub const A: Self = Self(0b1000);
  /// Matches weight `'B'`.
  pub(crate) const B: Self = Self(0b0100);
  /// Matches weight `'C'`.
  pub(crate) const C: Self = Self(0b0010);
  /// Matches weight `'D'`.
  pub(crate) const D: Self = Self(0b0001);
  /// Matches every weight.
  pub(crate) const ALL: Self = Self(0b1111);

  /// Builds a one-letter mask, normalizing case and falling back to `'D'`.
  #[inline]
  pub(crate) const fn from_weight(weight: u8) -> Self {
    match weight.to_ascii_uppercase() {
      b'A' => Self::A,
      b'B' => Self::B,
      b'C' => Self::C,
      _ => Self::D,
    }
  }

  /// Whether no weight is selected.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Whether the two masks share at least one weight.
  #[inline]
  pub(crate) const fn intersects(self, other: Self) -> bool {
    self.0 & other.0 != 0
  }
}

impl BitOr for WeightMask {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self::Output {
    Self(self.0 | rhs.0)
  }
}

impl BitAnd for WeightMask {
  type Output = Self;

  #[inline]
  fn bitand(self, rhs: Self) -> Self::Output {
    Self(self.0 & rhs.0)
  }
}

/// Parsed `tsquery` expression tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TsQuery {
  /// Exact normalized lexeme.
  Lexeme(LocalHipStr<'static>),
  /// Prefix match (`'term':*`).
  Prefix(LocalHipStr<'static>),
  /// Weight-scoped match (`'term':A`, `'term':AB`, `'term':*A`).
  Weighted {
    /// Underlying query operand.
    query: Box<Self>,
    /// Allowed weight mask.
    weight_mask: WeightMask,
  },
  /// All operands must match.
  And(Vec<Self>),
  /// At least one operand must match (`item_li[0]` holds the primary surface when expanded).
  Or(Vec<Self>),
  /// Operand must not match.
  Not(Box<Self>),
  /// Flat phrase chain; each pair is `(operand, gap)` from the previous operand.
  ///
  /// The first gap is always `0`. Keeping the chain flat turns the left-leaning
  /// shape produced by `a <-> b <-> c` into one vector, so matching, ranking,
  /// display and drop walk it iteratively instead of recursing once per term.
  Phrase(Vec<(Self, u16)>),
  /// Two operands within `max_dist` positions, optionally ordered.
  ///
  /// This is the bounded-distance form behind proximity operators such as
  /// `NEAR((a, b), d)`. One node replaces the `O(k^2 * d)` expansion into nested
  /// phrases and `Or` branches, so evaluation stays `O(k^2)`.
  PhraseRange {
    /// First operand.
    left: Box<Self>,
    /// Second operand.
    right: Box<Self>,
    /// Maximum number of positions between the two operands.
    max_dist: u16,
    /// Whether `right` must start after `left`.
    ordered: bool,
  },
}

impl TsQuery {
  /// Builds one normalized lexeme query.
  pub fn lexeme(text: &str) -> Self {
    Self::Lexeme(normalize_lexeme(text))
  }

  /// Builds one normalized prefix (`:*`) query.
  pub fn prefix(text: &str) -> Self {
    Self::Prefix(normalize_lexeme(text))
  }

  /// Collapses a flattened operand list into `False`/`Empty`, single operand, or composite node.
  fn collapse_list(item_li: Vec<Self>, build: fn(Vec<Self>) -> Self) -> Self {
    let mut iter = item_li.into_iter();
    match (iter.next(), iter.next()) {
      (None, _) => build(Vec::new()),
      (Some(first), None) => first,
      (Some(first), Some(second)) => {
        let mut out = Vec::with_capacity(2 + iter.len());
        out.push(first);
        out.push(second);
        out.extend(iter);
        build(out)
      }
    }
  }

  /// Combines operands with `AND`, flattening and collapsing trivial shapes.
  ///
  /// An empty [`Self::And`] is the boolean `FALSE` sentinel, so any operand list
  /// containing one collapses to `FALSE` instead of dropping the sentinel.
  pub fn and_li(mut item_li: Vec<Self>) -> Self {
    if let [item] = item_li.as_mut_slice()
      && !matches!(item, Self::And(_) | Self::Or(_))
    {
      return replace(item, placeholder());
    }
    if item_li.is_empty() {
      return Self::And(Vec::new());
    }
    let mut out = Vec::with_capacity(item_li.len());
    for mut item in item_li {
      if let Self::And(inner) = &mut item {
        if inner.is_empty() {
          return Self::And(Vec::new());
        }
        out.append(inner);
      } else {
        out.push(item);
      }
    }
    Self::collapse_list(out, Self::And)
  }

  /// Combines operands with `OR`, flattening and collapsing trivial shapes.
  pub(crate) fn or_li(mut item_li: Vec<Self>) -> Self {
    if let [item] = item_li.as_mut_slice()
      && !matches!(item, Self::And(_) | Self::Or(_))
    {
      return replace(item, placeholder());
    }
    if item_li.is_empty() {
      return Self::Or(Vec::new());
    }
    let mut out = Vec::with_capacity(item_li.len());
    for mut item in item_li {
      if let Self::Or(inner) = &mut item {
        out.append(inner);
      } else {
        out.push(item);
      }
    }
    Self::collapse_list(out, Self::Or)
  }

  /// Requires `right` to start exactly `distance` positions after `left` ends.
  ///
  /// Appending to an existing phrase extends the flat chain in place, so a
  /// 2,048-term chain never nests 2,048 `Box` levels.
  pub fn followed_by(mut self, right: Self, distance: u16) -> Self {
    if let Self::Phrase(item_li) = &mut self {
      item_li.push((right, distance));
      return self;
    }
    Self::Phrase(vec![(self, 0), (right, distance)])
  }

  /// Requires `right` within `max_dist` positions of `left`.
  ///
  /// `ordered` requires `right` to start after `left` ends; otherwise either
  /// order matches. The distance is measured in lexeme positions, matching the
  /// gap semantics of [`Self::followed_by`].
  pub fn phrase_range(left: Self, right: Self, max_dist: u16, ordered: bool) -> Self {
    Self::PhraseRange {
      left: Box::new(left),
      right: Box::new(right),
      max_dist,
      ordered,
    }
  }

  /// Whether the query needs a stored `tsvector` recheck (phrases or weight filters).
  ///
  /// An unweighted prefix reads the ordered lexeme slice directly, so it does
  /// not need a recheck; a weighted prefix still does through `Weighted`.
  pub fn needs_recheck(&self) -> bool {
    let mut stack = vec![self];
    while let Some(node) = stack.pop() {
      match node {
        Self::Lexeme(_) | Self::Prefix(_) => {}
        Self::Weighted { .. } | Self::Phrase(_) | Self::PhraseRange { .. } => return true,
        Self::And(item_li) | Self::Or(item_li) => stack.extend(item_li.iter()),
        Self::Not(inner) => stack.push(inner),
      }
    }
    false
  }

  /// Rejects programmatically built trees above the shared parser budget.
  ///
  /// Parsers apply the same node and depth limits while reading untrusted
  /// text. Callers that assemble a tree from trusted fragments, such as a
  /// proximity operator expanding its operands, use this to enforce the same
  /// bound before evaluation.
  pub fn check_budget(&self) -> Result<(), TsError> {
    let shape = query_shape(self);
    if shape.node_cnt > MAX_QUERY_NODE {
      return Err(TsError::Syntax(MAX_NODE_ERR));
    }
    if shape.depth > MAX_QUERY_DEPTH {
      return Err(TsError::Syntax(MAX_DEPTH_ERR));
    }
    Ok(())
  }

  /// Evaluates the query against a stored vector.
  ///
  /// An internal evaluator invariant violation is reported as no match; the
  /// public predicate signature predates the fallible evaluator, and the crate
  /// keeps the fallible variant for internal callers.
  pub fn matches(&self, vector: &TsVector) -> bool {
    self
      .matches_with_mask(vector, WeightMask::ALL)
      .is_ok_and(|matched| matched)
  }

  /// Evaluates the query while restricting every lexeme to `mask`.
  pub(crate) fn matches_with_mask(
    &self,
    vector: &TsVector,
    mask: WeightMask,
  ) -> Result<bool, TsError> {
    if mask.is_empty() {
      return Ok(false);
    }
    Ok(eval_query(self, vector, mask, false, false, None)?.matched)
  }

  /// Parses PostgreSQL `tsquery` text with [`crate::TsConfig::Simple`] (no stem
  /// expansion on parse).
  pub fn parse(input: &str) -> Result<Self, TsError> {
    to_tsquery(input, TsConfig::Simple)
  }

  /// Encodes the query AST into its compact pre-order binary form.
  pub fn encode(&self) -> Vec<u8> {
    encode_query(self)
  }

  /// Decodes the compact pre-order binary form, enforcing node and depth budgets.
  pub fn decode(raw: &[u8]) -> Result<Self, TsError> {
    decode_query(raw)
  }

  /// Builds an empty lexeme leaf used as an in-place placeholder.
  pub(crate) fn empty_leaf() -> Self {
    Self::Lexeme(LocalHipStr::from(""))
  }
}

/// An empty leaf used while dismantling a tree inside `Drop`.
fn placeholder() -> TsQuery {
  TsQuery::empty_leaf()
}

/// Moves every direct child of `node` into `out`, leaving cheap leaves behind.
fn take_child(node: &mut TsQuery, out: &mut SmallVec<[TsQuery; 8]>) {
  match node {
    TsQuery::Lexeme(_) | TsQuery::Prefix(_) => {}
    TsQuery::Weighted { query, .. } => {
      out.push(replace(query.as_mut(), placeholder()));
    }
    TsQuery::And(item_li) | TsQuery::Or(item_li) => out.extend(item_li.drain(..)),
    TsQuery::Not(inner) => {
      out.push(replace(inner.as_mut(), placeholder()));
    }
    TsQuery::Phrase(item_li) => out.extend(item_li.drain(..).map(|(item, _)| item)),
    TsQuery::PhraseRange { left, right, .. } => {
      out.push(replace(left.as_mut(), placeholder()));
      out.push(replace(right.as_mut(), placeholder()));
    }
  }
}

impl Drop for TsQuery {
  fn drop(&mut self) {
    let mut stack: SmallVec<[Self; 8]> = SmallVec::new();
    take_child(self, &mut stack);
    while let Some(mut node) = stack.pop() {
      take_child(&mut node, &mut stack);
    }
  }
}

/// Sorted positions covered by one phrase operand plus its width.
///
/// `width` counts the positions the operand spans after its start, so a
/// single lexeme has width `0` and a two-word phrase has width `1`. `negate`
/// flips the meaning for `Not` without enumerating every document position.
#[derive(Debug, Clone, Default)]
pub(crate) struct SpanSet {
  /// Transient end positions, widened to `u32` so phrase offsets past
  /// `POSITION_MAX` stay distinct instead of aliasing onto the maximum.
  pub(crate) pos_li: Vec<u32>,
  pub(crate) width: u32,
  pub(crate) negate: bool,
}

impl SpanSet {
  /// Builds a set from unordered 1-based document positions.
  pub(crate) fn from_pos(mut pos_li: Vec<u32>, width: u32, negate: bool) -> Self {
    sort_dedup(&mut pos_li);
    Self {
      pos_li,
      width,
      negate,
    }
  }

  /// Builds a set from positions that are already sorted and deduplicated.
  fn from_sorted_pos(pos_li: Vec<u32>, width: u32, negate: bool) -> Self {
    Self {
      pos_li,
      width,
      negate,
    }
  }

  /// Whether this set represents a match, including "everywhere" negations.
  #[inline]
  pub(crate) fn is_match(&self) -> bool {
    self.negate || !self.pos_li.is_empty()
  }
}

#[inline]
fn sort_dedup(pos_li: &mut Vec<u32>) {
  pos_li.sort_unstable();
  pos_li.dedup();
}

// Output-selection flags mirroring PostgreSQL `TSPO_*`.
const EMIT_LEFT: u8 = 0x01;
const EMIT_RIGHT: u8 = 0x02;
const EMIT_BOTH: u8 = 0x04;

/// Merge-joins two sorted end-position lists, returning the selected positions.
///
/// This is the `O(|left| + |right|)` equivalent of `TS_phrase_output`. Adding a
/// constant offset keeps each input ordered, so the merged output is ordered
/// too; only adjacent saturation duplicates need removing.
fn merge_position_li(
  left: &[u32],
  right: &[u32],
  emit: u8,
  left_offset: u32,
  right_offset: u32,
) -> Vec<u32> {
  let mut out = Vec::with_capacity(left.len() + right.len());
  let mut left_idx = 0_usize;
  let mut right_idx = 0_usize;
  loop {
    let left_pos = left
      .get(left_idx)
      .map(|position| position.saturating_add(left_offset));
    let right_pos = right
      .get(right_idx)
      .map(|position| position.saturating_add(right_offset));
    let output_pos = match (left_pos, right_pos) {
      (None, None) => break,
      (Some(pos), None) => {
        if emit & EMIT_LEFT == 0 {
          break;
        }
        left_idx += 1;
        Some(pos)
      }
      (None, Some(pos)) => {
        if emit & EMIT_RIGHT == 0 {
          break;
        }
        right_idx += 1;
        Some(pos)
      }
      (Some(left_pos), Some(right_pos)) => {
        if left_pos < right_pos {
          left_idx += 1;
          (emit & EMIT_LEFT != 0).then_some(left_pos)
        } else if left_pos == right_pos {
          left_idx += 1;
          right_idx += 1;
          (emit & EMIT_BOTH != 0).then_some(left_pos)
        } else {
          right_idx += 1;
          (emit & EMIT_RIGHT != 0).then_some(right_pos)
        }
      }
    };
    if let Some(position) = output_pos {
      out.push(position);
    }
  }
  out.dedup();
  out
}

/// Intersects two operands, right-aligning the narrower width like PostgreSQL.
pub(crate) fn and_span(left: SpanSet, right: SpanSet) -> SpanSet {
  if !left.is_match() || !right.is_match() {
    return SpanSet::default();
  }
  let width = left.width.max(right.width);
  let (emit, negate) = match (left.negate, right.negate) {
    (true, true) => (EMIT_BOTH | EMIT_LEFT | EMIT_RIGHT, true),
    (true, false) => (EMIT_RIGHT, false),
    (false, true) => (EMIT_LEFT, false),
    (false, false) => (EMIT_BOTH, false),
  };
  let pos_li = merge_position_li(
    &left.pos_li,
    &right.pos_li,
    emit,
    width.saturating_sub(left.width),
    width.saturating_sub(right.width),
  );
  SpanSet::from_sorted_pos(pos_li, width, negate)
}

/// Unions two operands, preserving negation as PostgreSQL does for `OP_OR`.
pub(crate) fn or_span(left: SpanSet, right: SpanSet) -> SpanSet {
  let left_match = left.is_match();
  let right_match = right.is_match();
  if !left_match && !right_match {
    return SpanSet::default();
  }
  let left_width = if left_match { left.width } else { 0 };
  let right_width = if right_match { right.width } else { 0 };
  let width = left_width.max(right_width);
  let (emit, negate) = match (left.negate, right.negate) {
    (true, true) => (EMIT_BOTH, true),
    (true, false) => (EMIT_LEFT, true),
    (false, true) => (EMIT_RIGHT, true),
    (false, false) => (EMIT_BOTH | EMIT_LEFT | EMIT_RIGHT, false),
  };
  let pos_li = merge_position_li(
    &left.pos_li,
    &right.pos_li,
    emit,
    width.saturating_sub(left_width),
    width.saturating_sub(right_width),
  );
  SpanSet::from_sorted_pos(pos_li, width, negate)
}

/// Matches `left` followed by `right`, right-aligning the right operand.
pub(crate) fn phrase_span(left: SpanSet, right: SpanSet, distance: u16) -> SpanSet {
  if !left.is_match() || !right.is_match() {
    return SpanSet::default();
  }
  let distance = u32::from(distance);
  let width = distance
    .saturating_add(left.width)
    .saturating_add(right.width);
  let (emit, negate) = match (left.negate, right.negate) {
    (true, true) => (EMIT_BOTH | EMIT_LEFT | EMIT_RIGHT, true),
    (true, false) => (EMIT_RIGHT, false),
    (false, true) => (EMIT_LEFT, false),
    (false, false) => (EMIT_BOTH, false),
  };
  let pos_li = merge_position_li(
    &left.pos_li,
    &right.pos_li,
    emit,
    distance.saturating_add(right.width),
    0,
  );
  SpanSet::from_sorted_pos(pos_li, width, negate)
}

/// Matches two operands within a bounded distance.
///
/// `ordered` requires the right operand to start at or after the end of the
/// left one. The unordered form accepts the same gap in either direction. A
/// negated operand has no finite position set, so the range falls back to the
/// plain intersection, which is the conservative result for such trees.
pub(crate) fn phrase_range_span(
  left: SpanSet,
  right: SpanSet,
  max_dist: u16,
  ordered: bool,
) -> SpanSet {
  if !left.is_match() || !right.is_match() {
    return SpanSet::default();
  }
  if left.negate || right.negate {
    return and_span(left, right);
  }
  let max_dist = u32::from(max_dist);
  let mut pos_li = Vec::new();
  let mut right_idx = 0_usize;
  let right_len = right.pos_li.len();
  for &left_pos in &left.pos_li {
    let left_start = left_pos.saturating_sub(left.width);
    if ordered {
      while right_idx < right_len && right.pos_li[right_idx].saturating_sub(right.width) < left_pos
      {
        right_idx += 1;
      }
      if right_idx < right_len
        && right.pos_li[right_idx].saturating_sub(right.width) - left_pos <= max_dist
      {
        pos_li.push(left_pos);
      }
    } else {
      while right_idx < right_len && left_start.saturating_sub(right.pos_li[right_idx]) > max_dist {
        right_idx += 1;
      }
      if let Some(&right_pos) = right.pos_li.get(right_idx) {
        let right_start = right_pos.saturating_sub(right.width);
        if right_start < left_pos || right_start - left_pos <= max_dist {
          pos_li.push(left_pos);
        }
      }
    }
  }
  let width = left.width.max(max_dist.saturating_add(right.width));
  SpanSet::from_sorted_pos(pos_li, width, false)
}

/// Display task executed on an explicit stack so deep chains cannot overflow.
enum DispTask<'a> {
  Node(&'a TsQuery),
  Text(&'static str),
  Char(char),
  Quoted(&'a str),
  Mask(WeightMask),
  Distance(u16),
  RangeDistance { max_dist: u16, ordered: bool },
}

impl fmt::Display for TsQuery {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    let mut stack = vec![DispTask::Node(self)];
    while let Some(task) = stack.pop() {
      match task {
        DispTask::Text(text) => out.write_str(text)?,
        DispTask::Char(ch) => out.write_char(ch)?,
        DispTask::Quoted(text) => write_quoted(out, text)?,
        DispTask::Mask(mask) => write_weight_mask(out, mask)?,
        DispTask::Distance(distance) => write!(out, " <{distance}> ")?,
        DispTask::RangeDistance { max_dist, ordered } => {
          if ordered {
            write!(out, " <..{max_dist}> ")?;
          } else {
            write!(out, " <~{max_dist}> ")?;
          }
        }
        DispTask::Node(node) => push_display_task(&mut stack, node),
      }
    }
    Ok(())
  }
}

/// Pushes the ordered display tasks for one node onto `stack`.
///
/// Tasks are appended in output order and the appended slice is reversed in
/// place, keeping the LIFO pop order without a per-node temporary vector.
fn push_display_task<'a>(stack: &mut Vec<DispTask<'a>>, node: &'a TsQuery) {
  let base = stack.len();
  match node {
    TsQuery::Lexeme(text) => stack.push(DispTask::Quoted(text)),
    TsQuery::Prefix(text) => {
      stack.push(DispTask::Quoted(text));
      stack.push(DispTask::Text(":*"));
    }
    TsQuery::Weighted { query, weight_mask } => {
      if weight_mask.is_empty() {
        stack.push(DispTask::Node(query));
      } else {
        let group = matches!(
          query.as_ref(),
          TsQuery::And(_) | TsQuery::Or(_) | TsQuery::Phrase(_) | TsQuery::Not(_)
        );
        let needs_prefix_star = matches!(query.as_ref(), TsQuery::Prefix(_));
        if group {
          stack.push(DispTask::Text("("));
        }
        stack.push(DispTask::Node(query));
        if group {
          stack.push(DispTask::Text(")"));
        }
        if !needs_prefix_star {
          stack.push(DispTask::Char(':'));
        }
        stack.push(DispTask::Mask(*weight_mask));
      }
    }
    TsQuery::And(item_li) => push_joined_task(stack, item_li, " & ", true),
    TsQuery::Or(item_li) => push_joined_task(stack, item_li, " | ", false),
    TsQuery::Not(inner) => {
      stack.push(DispTask::Char('!'));
      let group = matches!(
        inner.as_ref(),
        TsQuery::And(_) | TsQuery::Or(_) | TsQuery::Phrase(_)
      );
      if group {
        stack.push(DispTask::Text("("));
      }
      stack.push(DispTask::Node(inner));
      if group {
        stack.push(DispTask::Text(")"));
      }
    }
    TsQuery::Phrase(item_li) => {
      for (idx, (item, distance)) in item_li.iter().enumerate() {
        if idx != 0 {
          if *distance == 1 {
            stack.push(DispTask::Text(" <-> "));
          } else {
            stack.push(DispTask::Distance(*distance));
          }
        }
        // The first operand is a left operand; later operands are also the
        // right operand of the previous link, so nested phrases need parens.
        let wrap = if idx == 0 {
          matches!(item, TsQuery::And(_) | TsQuery::Or(_))
        } else {
          matches!(item, TsQuery::And(_) | TsQuery::Or(_) | TsQuery::Phrase(_))
        };
        if wrap {
          stack.push(DispTask::Text("("));
        }
        stack.push(DispTask::Node(item));
        if wrap {
          stack.push(DispTask::Text(")"));
        }
      }
    }
    TsQuery::PhraseRange {
      left,
      right,
      max_dist,
      ordered,
    } => {
      stack.push(DispTask::Text("("));
      let wrap_left = matches!(left.as_ref(), TsQuery::And(_) | TsQuery::Or(_));
      if wrap_left {
        stack.push(DispTask::Text("("));
      }
      stack.push(DispTask::Node(left));
      if wrap_left {
        stack.push(DispTask::Text(")"));
      }
      stack.push(DispTask::RangeDistance {
        max_dist: *max_dist,
        ordered: *ordered,
      });
      let wrap_right = matches!(
        right.as_ref(),
        TsQuery::And(_) | TsQuery::Or(_) | TsQuery::Phrase(_)
      );
      if wrap_right {
        stack.push(DispTask::Text("("));
      }
      stack.push(DispTask::Node(right));
      if wrap_right {
        stack.push(DispTask::Text(")"));
      }
      stack.push(DispTask::Text(")"));
    }
  }
  stack[base..].reverse();
}

/// Pushes a joined operand list with optional wrapping of `Or` children.
fn push_joined_task<'a>(
  stack: &mut Vec<DispTask<'a>>,
  item_li: &'a [TsQuery],
  separator: &'static str,
  wrap_or: bool,
) {
  for (idx, item) in item_li.iter().enumerate() {
    if idx != 0 {
      stack.push(DispTask::Text(separator));
    }
    let wrap = wrap_or && matches!(item, TsQuery::Or(_));
    if wrap {
      stack.push(DispTask::Text("("));
    }
    stack.push(DispTask::Node(item));
    if wrap {
      stack.push(DispTask::Text(")"));
    }
  }
}

fn write_weight_mask(out: &mut impl fmt::Write, mask: WeightMask) -> fmt::Result {
  for (bit, ch) in [
    (WeightMask::A, 'A'),
    (WeightMask::B, 'B'),
    (WeightMask::C, 'C'),
    (WeightMask::D, 'D'),
  ] {
    if mask.intersects(bit) {
      out.write_char(ch)?;
    }
  }
  Ok(())
}

impl BitAnd for TsQuery {
  type Output = Self;

  fn bitand(self, rhs: Self) -> Self::Output {
    Self::and_li(vec![self, rhs])
  }
}

impl BitOr for TsQuery {
  type Output = Self;

  fn bitor(self, rhs: Self) -> Self::Output {
    Self::or_li(vec![self, rhs])
  }
}

impl Not for TsQuery {
  type Output = Self;

  fn not(mut self) -> Self::Output {
    if let Self::Not(inner) = &mut self {
      return mem::replace(inner.as_mut(), placeholder());
    }
    Self::Not(Box::new(self))
  }
}
