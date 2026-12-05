//! Relevance ranking over one stored vector.

use crate::{
  query::{SpanSet, TsQuery, WeightMask, and_span, matching_pos_span_li, or_span, phrase_span},
  vector::{TsLexeme, TsVector, WEIGHT_A, WEIGHT_B, WEIGHT_D},
};

/// One bottom-up ranking node: boolean match, phrase span and score.
struct RankNode {
  matched: bool,
  span: SpanSet,
  score: f32,
}

impl RankNode {
  fn absent() -> Self {
    Self {
      matched: false,
      span: SpanSet::default(),
      score: 0.0,
    }
  }

  fn new(matched: bool, span: SpanSet, score: f32) -> Self {
    Self {
      matched,
      // A failed operand must not leak residual positions to an enclosing
      // `Or` or `Phrase`, which would score or match on positions the
      // operand itself rejected.
      span: if matched { span } else { SpanSet::default() },
      score: if matched { score } else { 0.0 },
    }
  }
}

/// PostgreSQL-style `ts_rank`: term frequency weighted by lexeme weight,
/// rewarding exact-surface hits over stem-only hits and exact phrases.
pub fn ts_rank(query: &TsQuery, vector: &TsVector) -> f32 {
  let mut cover = Vec::new();
  let node = rank_eval(query, vector, WeightMask::ALL, false, false, &mut cover);
  // A vacuously true query such as `!(a <-> b)` matches but carries no
  // positive lexeme, so PostgreSQL ranks it as zero instead of boosting it.
  if !node.matched || node.score == 0.0 {
    return 0.0;
  }
  recheck_boost(query, node.score)
}

/// PostgreSQL-style cover-density `ts_rank_cd`.
pub fn ts_rank_cd(query: &TsQuery, vector: &TsVector) -> f32 {
  let mut cover = Vec::new();
  let node = rank_eval(query, vector, WeightMask::ALL, false, true, &mut cover);
  if !node.matched || node.score == 0.0 {
    return 0.0;
  }
  let base = recheck_boost(query, node.score);
  cover.sort_unstable();
  cover.dedup();
  if cover.len() < 2 {
    return base;
  }
  let span = cover
    .last()
    .zip(cover.first())
    .map(|(end, start)| end.saturating_sub(*start).max(1))
    .unwrap_or(1) as f32;
  base + (cover.len() as f32) / span
}

#[inline]
fn recheck_boost(query: &TsQuery, score: f32) -> f32 {
  if query.needs_recheck() {
    score.mul_add(1.5, 0.5)
  } else {
    score
  }
}

/// Single bottom-up pass returning the match, its phrase span and its score.
///
/// Phrase nodes reuse the spans computed for their children, so a nested
/// phrase chain is walked exactly once. `need_span` is only set while
/// evaluating phrase operands; every other caller discards positions and
/// merges, which saves the sort and range work on top-level ranking. When
/// `collect_cover` is set, positive lexeme and prefix positions are appended
/// to `cover` in the same traversal.
fn rank_eval(
  query: &TsQuery,
  vector: &TsVector,
  mask: WeightMask,
  need_span: bool,
  collect_cover: bool,
  cover: &mut Vec<u16>,
) -> RankNode {
  if mask.is_empty() {
    return RankNode::absent();
  }
  match query {
    TsQuery::Lexeme(text) => vector.find(text).map_or_else(RankNode::absent, |lexeme| {
      let matched = lexeme.weight_mask().intersects(mask);
      let span = if need_span {
        matching_pos_span_li(lexeme, mask)
      } else {
        SpanSet::default()
      };
      let score = score_lexeme(lexeme, mask);
      if collect_cover {
        push_masked_position(lexeme, mask, cover);
      }
      RankNode::new(matched, span, score)
    }),
    TsQuery::Prefix(prefix) => {
      let mut matched = false;
      let mut pos_li = Vec::new();
      let mut score = 0.0_f32;
      for lexeme in vector.prefix_slice(prefix) {
        matched |= lexeme.weight_mask().intersects(mask);
        score = score.max(score_lexeme(lexeme, mask));
        // Top-level ranking discards both positions and cover, so there is no
        // reason to rescan every matched lexeme's position array.
        if need_span || collect_cover {
          for (position, weight) in lexeme.pos_weight_li() {
            if WeightMask::from_weight(weight).intersects(mask) {
              if need_span {
                pos_li.push(u32::from(position));
              }
              if collect_cover {
                cover.push(position);
              }
            }
          }
        }
      }
      let span = if need_span {
        SpanSet::from_pos(pos_li, 0, false)
      } else {
        SpanSet::default()
      };
      RankNode::new(matched, span, score)
    }
    TsQuery::Weighted { query, weight_mask } => rank_eval(
      query,
      vector,
      mask & *weight_mask,
      need_span,
      collect_cover,
      cover,
    ),
    TsQuery::And(item_li) => {
      if item_li.is_empty() {
        return RankNode::absent();
      }
      let cover_base = cover.len();
      let mut matched = true;
      let mut span = SpanSet::default();
      let mut score = 0.0_f32;
      for (idx, item) in item_li.iter().enumerate() {
        let node = rank_eval(item, vector, mask, need_span, collect_cover, cover);
        matched &= node.matched;
        if need_span {
          span = if idx == 0 {
            node.span
          } else {
            and_span(span, node.span)
          };
          // Boolean-true operands can still be position-disjoint (for example
          // `!'a' & 'a'`), and the phrase layer works on positions, so the
          // intersection, not the child flags, decides conjunction success.
          matched &= span.is_match();
        }
        score += node.score;
        // A failed conjunction can no longer match nor keep its covers, so the
        // remaining operands need not be evaluated at all.
        if !matched {
          break;
        }
      }
      if !matched {
        // A failed conjunction must not leave its partial covers behind for an
        // enclosing `Or` to score.
        cover.truncate(cover_base);
      }
      RankNode::new(matched, span, score)
    }
    TsQuery::Or(item_li) => {
      let mut matched = false;
      let mut span = SpanSet::default();
      let mut score = 0.0_f32;
      for item in item_li {
        let node = rank_eval(item, vector, mask, need_span, collect_cover, cover);
        matched |= node.matched;
        if need_span {
          span = or_span(span, node.span);
        }
        score += node.score;
      }
      RankNode::new(matched, span, score)
    }
    // A negated operand must never contribute cover density. Inside a phrase
    // it is a position-level complement, so the flipped span, not the child's
    // boolean result, decides whether it matches; using the child result would
    // fail `(!'a' & 'b')` whenever `'a'` is present even though the complement
    // still holds at `'b'`.
    TsQuery::Not(inner) => {
      let node = rank_eval(inner, vector, mask, need_span, false, cover);
      if need_span {
        let mut span = node.span;
        span.negate = !span.negate;
        let matched = span.is_match();
        RankNode::new(matched, span, 0.0)
      } else {
        RankNode::new(!node.matched, SpanSet::default(), 0.0)
      }
    }
    TsQuery::Phrase {
      left,
      right,
      distance,
    } => {
      let cover_base = cover.len();
      // Phrase matching consumes the child position sets, so they are always
      // requested regardless of the enclosing node's `need_span`.
      let left_node = rank_eval(left, vector, mask, true, collect_cover, cover);
      let right_node = rank_eval(right, vector, mask, true, collect_cover, cover);
      let span = phrase_span(left_node.span, right_node.span, *distance);
      let matched = span.is_match();
      if !matched {
        cover.truncate(cover_base);
      }
      RankNode::new(matched, span, left_node.score + right_node.score)
    }
  }
}

/// Score of one lexeme, counting only positions whose weight matches `mask`.
fn score_lexeme(lexeme: &TsLexeme, mask: WeightMask) -> f32 {
  if lexeme.position_cnt() == 0 {
    return if WeightMask::from_weight(lexeme.weight()).intersects(mask) {
      weight_factor(lexeme.weight()) * (1.0 + 2.0_f32.ln())
    } else {
      0.0
    };
  }
  let mut term_freq = 0_usize;
  let mut best_weight = WEIGHT_D;
  for (_, weight) in lexeme.pos_weight_li() {
    if WeightMask::from_weight(weight).intersects(mask) {
      term_freq += 1;
      best_weight = best_weight.min(weight);
    }
  }
  if term_freq == 0 {
    return 0.0;
  }
  weight_factor(best_weight) * (1.0 + (1.0 + term_freq as f32).ln())
}

fn push_masked_position(lexeme: &TsLexeme, mask: WeightMask, out: &mut Vec<u16>) {
  out.extend(
    lexeme
      .pos_weight_li()
      .filter(|(_, weight)| WeightMask::from_weight(*weight).intersects(mask))
      .map(|(position, _)| position),
  );
}

#[inline]
const fn weight_factor(weight: u8) -> f32 {
  match weight {
    WEIGHT_A => 1.0,
    WEIGHT_B => 0.4,
    WEIGHT_D => 0.1,
    _ => 0.2,
  }
}
