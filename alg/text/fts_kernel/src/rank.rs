//! Relevance ranking over one stored vector.

use crate::{
  eval::eval_query,
  query::{TsQuery, WeightMask},
  vector::TsVector,
};

/// PostgreSQL-style `ts_rank`: term frequency weighted by lexeme weight,
/// rewarding exact-surface hits over stem-only hits and exact phrases.
pub fn ts_rank(query: &TsQuery, vector: &TsVector) -> f32 {
  // An internal evaluator invariant violation cannot be represented in the
  // fixed `f32` ranking contract, so it ranks as zero instead of a stale score.
  let Ok(node) = eval_query(query, vector, WeightMask::ALL, false, true, None) else {
    return 0.0;
  };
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
  let Ok(node) = eval_query(
    query,
    vector,
    WeightMask::ALL,
    false,
    true,
    Some(&mut cover),
  ) else {
    return 0.0;
  };
  if !node.matched || node.score == 0.0 {
    return 0.0;
  }
  let base = recheck_boost(query, node.score);
  cover.sort_unstable();
  cover.dedup();
  if cover.len() < 2 {
    return base;
  }
  let (Some(&start), Some(&end)) = (cover.first(), cover.last()) else {
    return base;
  };
  let span = end.saturating_sub(start).max(1) as f32;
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
