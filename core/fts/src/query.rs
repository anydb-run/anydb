//! Parsed `tsquery` expressions and PostgreSQL phrase-position evaluation.

use core::{
  fmt::{self, Write},
  ops::{BitAnd, BitOr, Not},
};

use crate::{
  TsConfig,
  config::normalize_lexeme,
  error::TsError,
  parser::to_tsquery,
  vector::{TsLexeme, TsVector, write_quoted},
};

/// Strongly typed set of relevance weight letters.
///
/// The bit layout matches the PostgreSQL `tsquery` weight mask: `A = 0b1000`
/// through `D = 0b0001`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WeightMask(u8);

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
  Lexeme(Box<str>),
  /// Prefix match (`'term':*`).
  Prefix(Box<str>),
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
  /// `left` is followed by `right` exactly `distance` positions later.
  Phrase {
    /// First operand.
    left: Box<Self>,
    /// Second operand.
    right: Box<Self>,
    /// Required position gap; `<->` uses `1`.
    distance: u16,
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

  /// Combines operands with `AND`, flattening and collapsing trivial shapes.
  ///
  /// An empty [`Self::And`] is the boolean `FALSE` sentinel, so any operand list
  /// containing one collapses to `FALSE` instead of dropping the sentinel.
  pub fn and_li(mut item_li: Vec<Self>) -> Self {
    match item_li.as_slice() {
      [] => return Self::And(Vec::new()),
      [item] if !matches!(item, Self::And(_) | Self::Or(_)) => {
        return item_li.pop().unwrap_or_else(|| Self::And(Vec::new()));
      }
      _ => {}
    }
    let mut out = Vec::with_capacity(item_li.len());
    for item in item_li {
      match item {
        Self::And(inner) if inner.is_empty() => return Self::And(Vec::new()),
        Self::And(inner) => out.extend(inner),
        other => out.push(other),
      }
    }
    match out.len() {
      1 => out.pop().unwrap_or_else(|| Self::And(Vec::new())),
      _ => Self::And(out),
    }
  }

  /// Combines operands with `OR`, flattening and collapsing trivial shapes.
  pub(crate) fn or_li(mut item_li: Vec<Self>) -> Self {
    match item_li.as_slice() {
      [] => return Self::Or(Vec::new()),
      [item] if !matches!(item, Self::And(_) | Self::Or(_)) => {
        return item_li.pop().unwrap_or_else(|| Self::Or(Vec::new()));
      }
      _ => {}
    }
    let mut out = Vec::with_capacity(item_li.len());
    for item in item_li.drain(..) {
      match item {
        Self::Or(inner) => out.extend(inner),
        other => out.push(other),
      }
    }
    match out.len() {
      1 => out.pop().unwrap_or_else(|| Self::Or(Vec::new())),
      _ => Self::Or(out),
    }
  }

  /// Requires `right` to start exactly `distance` positions after `left` ends.
  pub fn followed_by(self, right: Self, distance: u16) -> Self {
    Self::Phrase {
      left: Box::new(self),
      right: Box::new(right),
      distance,
    }
  }

  /// Whether the query needs a stored `tsvector` recheck (phrases or weight filters).
  ///
  /// An unweighted prefix reads the ordered lexeme slice directly, so it does
  /// not need a recheck; a weighted prefix still does through `Weighted`.
  pub fn needs_recheck(&self) -> bool {
    match self {
      Self::Lexeme(_) | Self::Prefix(_) => false,
      Self::Weighted { .. } | Self::Phrase { .. } => true,
      Self::And(inner) | Self::Or(inner) => inner.iter().any(Self::needs_recheck),
      Self::Not(inner) => inner.needs_recheck(),
    }
  }

  /// Evaluates the query against a stored vector.
  pub fn matches(&self, vector: &TsVector) -> bool {
    self.matches_with_mask(vector, WeightMask::ALL)
  }

  /// Evaluates the query while restricting every lexeme to `mask`.
  pub(crate) fn matches_with_mask(&self, vector: &TsVector, mask: WeightMask) -> bool {
    if mask.is_empty() {
      return false;
    }
    match self {
      Self::Lexeme(text) => vector
        .find(text)
        .is_some_and(|lexeme| lexeme.weight_mask().intersects(mask)),
      Self::Prefix(pref) => vector
        .prefix_slice(pref)
        .iter()
        .any(|lexeme| lexeme.weight_mask().intersects(mask)),
      Self::Weighted { query, weight_mask } => query.matches_with_mask(vector, mask & *weight_mask),
      Self::And(inner) => {
        !inner.is_empty()
          && inner
            .iter()
            .all(|item| item.matches_with_mask(vector, mask))
      }
      Self::Or(inner) => inner
        .iter()
        .any(|item| item.matches_with_mask(vector, mask)),
      Self::Not(inner) => !inner.matches_with_mask(vector, mask),
      Self::Phrase { .. } => {
        // A negated phrase matches everywhere except its listed positions, so
        // an empty position list is a hit whenever `negate` is set.
        let set = self.span_set_with_mask(vector, mask);
        set.negate || !set.pos_li.is_empty()
      }
    }
  }

  /// Position set matched by this operand with its phrase width.
  ///
  /// Positions are end positions and `width` counts the lexemes the match
  /// spans after its start, matching PostgreSQL `TS_phrase_execute`. Every
  /// combination sorts and deduplicates, so cardinality stays bounded by the
  /// number of document positions.
  fn span_set_with_mask(&self, vector: &TsVector, mask: WeightMask) -> SpanSet {
    if mask.is_empty() {
      return SpanSet::default();
    }
    match self {
      Self::Lexeme(text) => vector.find(text).map_or_else(SpanSet::default, |lexeme| {
        matching_pos_span_li(lexeme, mask)
      }),
      Self::Prefix(pref) => {
        let pos_li = vector
          .prefix_slice(pref)
          .iter()
          .flat_map(|lexeme| lexeme.pos_weight_li())
          .filter(|(_, weight)| WeightMask::from_weight(*weight).intersects(mask))
          .map(|(position, _)| u32::from(position))
          .collect();
        SpanSet::from_pos(pos_li, 0, false)
      }
      Self::Weighted { query, weight_mask } => {
        query.span_set_with_mask(vector, mask & *weight_mask)
      }
      Self::Or(item_li) => item_li
        .iter()
        .map(|item| item.span_set_with_mask(vector, mask))
        .fold(SpanSet::default(), or_span),
      Self::Phrase {
        left,
        right,
        distance,
      } => phrase_span(
        left.span_set_with_mask(vector, mask),
        right.span_set_with_mask(vector, mask),
        *distance,
      ),
      Self::And(item_li) => {
        let Some((first, rest)) = item_li.split_first() else {
          return SpanSet::default();
        };
        let mut acc = first.span_set_with_mask(vector, mask);
        if !acc.is_match() {
          return acc;
        }
        for item in rest {
          acc = and_span(acc, item.span_set_with_mask(vector, mask));
          if !acc.is_match() {
            break;
          }
        }
        acc
      }
      Self::Not(inner) => {
        let mut set = inner.span_set_with_mask(vector, mask);
        set.negate = !set.negate;
        set
      }
    }
  }

  /// Parses PostgreSQL `tsquery` text with [`crate::TsConfig::Simple`] (no stem
  /// expansion on parse).
  pub fn parse(input: &str) -> Result<Self, TsError> {
    to_tsquery(input, TsConfig::Simple)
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

/// Positions of `lexeme` whose weight matches `mask`.
pub(crate) fn matching_pos_span_li(lexeme: &TsLexeme, mask: WeightMask) -> SpanSet {
  let pos_li = lexeme
    .pos_weight_li()
    .filter(|(_, weight)| WeightMask::from_weight(*weight).intersects(mask))
    .map(|(position, _)| u32::from(position))
    .collect();
  SpanSet::from_pos(pos_li, 0, false)
}

/// Display task executed on an explicit stack so deep chains cannot overflow.
enum DispTask<'a> {
  Node(&'a TsQuery),
  Text(&'static str),
  Char(char),
  Quoted(&'a str),
  Mask(WeightMask),
  Distance(u16),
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
          TsQuery::And(_) | TsQuery::Or(_) | TsQuery::Phrase { .. } | TsQuery::Not(_)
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
        TsQuery::And(_) | TsQuery::Or(_) | TsQuery::Phrase { .. }
      );
      if group {
        stack.push(DispTask::Text("("));
      }
      stack.push(DispTask::Node(inner));
      if group {
        stack.push(DispTask::Text(")"));
      }
    }
    TsQuery::Phrase {
      left,
      right,
      distance,
    } => {
      let wrap_left = matches!(left.as_ref(), TsQuery::And(_) | TsQuery::Or(_));
      if wrap_left {
        stack.push(DispTask::Text("("));
      }
      stack.push(DispTask::Node(left));
      if wrap_left {
        stack.push(DispTask::Text(")"));
      }
      if *distance == 1 {
        stack.push(DispTask::Text(" <-> "));
      } else {
        stack.push(DispTask::Distance(*distance));
      }
      let wrap_right = matches!(
        right.as_ref(),
        TsQuery::And(_) | TsQuery::Or(_) | TsQuery::Phrase { .. }
      );
      if wrap_right {
        stack.push(DispTask::Text("("));
      }
      stack.push(DispTask::Node(right));
      if wrap_right {
        stack.push(DispTask::Text(")"));
      }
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

  fn not(self) -> Self::Output {
    match self {
      Self::Not(inner) => *inner,
      other => Self::Not(Box::new(other)),
    }
  }
}
