//! Explicit-stack `tsquery` evaluation shared by matching and ranking.

use core::f32::consts::LN_2;

use crate::{
  error::TsError,
  query::{SpanSet, TsQuery, WeightMask, and_span, or_span, phrase_range_span, phrase_span},
  vector::{TsLexeme, TsVector, WEIGHT_A, WEIGHT_B, WEIGHT_D},
};

/// Result of evaluating one operand in a single bottom-up pass.
#[derive(Debug, Clone, Default)]
pub(crate) struct EvalNode {
  pub(crate) matched: bool,
  pub(crate) span: SpanSet,
  pub(crate) score: f32,
}

impl EvalNode {
  /// Builds one node, discarding positions and score from a failed operand.
  fn new(matched: bool, span: SpanSet, score: f32) -> Self {
    if matched {
      Self {
        matched: true,
        span,
        score,
      }
    } else {
      Self::default()
    }
  }
}

/// One bottom-up continuation waiting for its children.
struct Fold {
  next: usize,
  mask: WeightMask,
  need_span: bool,
  collect_cover: bool,
  span: SpanSet,
  matched: bool,
  score: f32,
  cover_base: usize,
}

/// One instruction of the explicit evaluation stack.
enum EvalStep<'q> {
  Enter {
    node: &'q TsQuery,
    mask: WeightMask,
    need_span: bool,
    collect_cover: bool,
  },
  AndFold {
    item_li: &'q [TsQuery],
    fold: Fold,
  },
  OrFold {
    item_li: &'q [TsQuery],
    fold: Fold,
  },
  NotFold {
    need_span: bool,
  },
  PhraseFold {
    item_li: &'q [(TsQuery, u16)],
    fold: Fold,
  },
  RangeFold {
    right: &'q TsQuery,
    max_dist: u16,
    ordered: bool,
    fold: Fold,
  },
}

/// Evaluates `query` bottom-up without recursing over the query tree.
pub(crate) fn eval_query(
  query: &TsQuery,
  vector: &TsVector,
  mask: WeightMask,
  need_span: bool,
  collect_score: bool,
  cover: Option<&mut Vec<u16>>,
) -> Result<EvalNode, TsError> {
  Evaluator {
    vector,
    cover,
    collect_score,
    step_li: Vec::new(),
    result_li: Vec::new(),
  }
  .run(query, mask, need_span)
}

struct Evaluator<'a, 'c> {
  vector: &'a TsVector,
  cover: Option<&'c mut Vec<u16>>,
  collect_score: bool,
  step_li: Vec<EvalStep<'a>>,
  result_li: Vec<EvalNode>,
}

impl<'a> Evaluator<'a, '_> {
  fn run(
    mut self,
    root: &'a TsQuery,
    mask: WeightMask,
    need_span: bool,
  ) -> Result<EvalNode, TsError> {
    let collect_cover = self.cover.is_some();
    self.step_li.push(EvalStep::Enter {
      node: root,
      mask,
      need_span,
      collect_cover,
    });
    while let Some(step) = self.step_li.pop() {
      match step {
        EvalStep::Enter {
          node,
          mask,
          need_span,
          collect_cover,
        } => self.enter(node, mask, need_span, collect_cover)?,
        EvalStep::AndFold { item_li, fold } => self.and_fold(item_li, fold)?,
        EvalStep::OrFold { item_li, fold } => self.or_fold(item_li, fold)?,
        EvalStep::NotFold { need_span } => self.not_fold(need_span)?,
        EvalStep::PhraseFold { item_li, fold } => self.phrase_fold(item_li, fold)?,
        EvalStep::RangeFold {
          right,
          max_dist,
          ordered,
          fold,
        } => self.range_fold(right, max_dist, ordered, fold)?,
      }
    }
    self.take_result()
  }

  /// Pops one finished child; an empty stack means the instruction stream was
  /// not a valid postfix program, which must surface instead of becoming a
  /// silent "no match".
  fn take_result(&mut self) -> Result<EvalNode, TsError> {
    self
      .result_li
      .pop()
      .ok_or(TsError::Internal("full-text evaluator stack underflow"))
  }

  fn enter(
    &mut self,
    node: &'a TsQuery,
    mask: WeightMask,
    need_span: bool,
    collect_cover: bool,
  ) -> Result<(), TsError> {
    if mask.is_empty() {
      self.result_li.push(EvalNode::default());
      return Ok(());
    }
    match node {
      TsQuery::Lexeme(text) => {
        let cover = if collect_cover {
          self.cover.as_deref_mut()
        } else {
          None
        };
        let node = eval_lexeme(
          text.as_str(),
          self.vector,
          mask,
          need_span,
          self.collect_score,
          cover,
        );
        self.result_li.push(node);
      }
      TsQuery::Prefix(text) => {
        let cover = if collect_cover {
          self.cover.as_deref_mut()
        } else {
          None
        };
        let node = eval_prefix(
          text.as_str(),
          self.vector,
          mask,
          need_span,
          self.collect_score,
          cover,
        );
        self.result_li.push(node);
      }
      TsQuery::Weighted { query, weight_mask } => {
        self.step_li.push(EvalStep::Enter {
          node: query,
          mask: mask & *weight_mask,
          need_span,
          collect_cover,
        });
      }
      TsQuery::Not(inner) => {
        self.step_li.push(EvalStep::NotFold { need_span });
        self.step_li.push(EvalStep::Enter {
          node: inner,
          mask,
          need_span,
          // A negated operand must never contribute cover density.
          collect_cover: false,
        });
      }
      TsQuery::And(item_li) => {
        let Some((first, _)) = item_li.split_first() else {
          self.result_li.push(EvalNode::default());
          return Ok(());
        };
        self.step_li.push(EvalStep::AndFold {
          item_li,
          fold: self.new_fold(mask, need_span, collect_cover, true),
        });
        self.step_li.push(EvalStep::Enter {
          node: first,
          mask,
          need_span,
          collect_cover,
        });
      }
      TsQuery::Or(item_li) => {
        let Some((first, _)) = item_li.split_first() else {
          self.result_li.push(EvalNode::default());
          return Ok(());
        };
        self.step_li.push(EvalStep::OrFold {
          item_li,
          fold: self.new_fold(mask, need_span, collect_cover, false),
        });
        self.step_li.push(EvalStep::Enter {
          node: first,
          mask,
          need_span,
          collect_cover,
        });
      }
      TsQuery::Phrase(item_li) => {
        let Some(((first, _), _)) = item_li.split_first() else {
          self.result_li.push(EvalNode::default());
          return Ok(());
        };
        self.step_li.push(EvalStep::PhraseFold {
          item_li,
          fold: self.new_fold(mask, true, collect_cover, true),
        });
        self.step_li.push(EvalStep::Enter {
          node: first,
          mask,
          // Phrase matching consumes child position sets.
          need_span: true,
          collect_cover,
        });
      }
      TsQuery::PhraseRange {
        left,
        right,
        max_dist,
        ordered,
      } => {
        // The range consumes raw position sets, so both operands must expose
        // them even when the parent only needs a boolean result.
        self.step_li.push(EvalStep::RangeFold {
          right,
          max_dist: *max_dist,
          ordered: *ordered,
          fold: self.new_fold(mask, true, collect_cover, false),
        });
        self.step_li.push(EvalStep::Enter {
          node: left,
          mask,
          need_span: true,
          collect_cover,
        });
      }
    }
    Ok(())
  }

  fn new_fold(
    &self,
    mask: WeightMask,
    need_span: bool,
    collect_cover: bool,
    matched: bool,
  ) -> Fold {
    Fold {
      next: 1,
      mask,
      need_span,
      collect_cover,
      span: SpanSet::default(),
      matched,
      score: 0.0,
      cover_base: self.cover.as_ref().map_or(0, |cover| cover.len()),
    }
  }

  fn and_fold(&mut self, item_li: &'a [TsQuery], fold: Fold) -> Result<(), TsError> {
    let Fold {
      next,
      mask,
      need_span,
      collect_cover,
      span,
      matched,
      score,
      cover_base,
    } = fold;
    let child = self.take_result()?;
    let span = if next == 1 {
      child.span
    } else {
      and_span(span, child.span)
    };
    let mut matched = matched & child.matched;
    if need_span {
      matched &= span.is_match();
    }
    let score = score + child.score;
    if !matched {
      if let Some(cover) = self.cover.as_deref_mut() {
        cover.truncate(cover_base);
      }
      self.result_li.push(EvalNode::default());
      return Ok(());
    }
    if next < item_li.len() {
      self.step_li.push(EvalStep::AndFold {
        item_li,
        fold: Fold {
          next: next + 1,
          mask,
          need_span,
          collect_cover,
          span,
          matched,
          score,
          cover_base,
        },
      });
      self.step_li.push(EvalStep::Enter {
        node: &item_li[next],
        mask,
        need_span,
        collect_cover,
      });
    } else {
      self.result_li.push(EvalNode::new(
        matched,
        if need_span { span } else { SpanSet::default() },
        score,
      ));
    }
    Ok(())
  }

  fn or_fold(&mut self, item_li: &'a [TsQuery], fold: Fold) -> Result<(), TsError> {
    let Fold {
      next,
      mask,
      need_span,
      collect_cover,
      span,
      matched,
      score,
      ..
    } = fold;
    let child = self.take_result()?;
    // Pure boolean matching can stop at the first hit, as `Iterator::any` did.
    if child.matched && !need_span && !self.collect_score && self.cover.is_none() {
      self
        .result_li
        .push(EvalNode::new(true, SpanSet::default(), 0.0));
      return Ok(());
    }
    let span = if need_span {
      or_span(span, child.span)
    } else {
      SpanSet::default()
    };
    let matched = matched | child.matched;
    let score = score + child.score;
    if next < item_li.len() {
      self.step_li.push(EvalStep::OrFold {
        item_li,
        fold: Fold {
          next: next + 1,
          mask,
          need_span,
          collect_cover,
          span,
          matched,
          score,
          cover_base: 0,
        },
      });
      self.step_li.push(EvalStep::Enter {
        node: &item_li[next],
        mask,
        need_span,
        collect_cover,
      });
    } else {
      self.result_li.push(EvalNode::new(matched, span, score));
    }
    Ok(())
  }

  fn not_fold(&mut self, need_span: bool) -> Result<(), TsError> {
    let child = self.take_result()?;
    if need_span {
      let mut span = child.span;
      span.negate = !span.negate;
      let matched = span.is_match();
      self.result_li.push(EvalNode::new(matched, span, 0.0));
    } else {
      self
        .result_li
        .push(EvalNode::new(!child.matched, SpanSet::default(), 0.0));
    }
    Ok(())
  }

  fn phrase_fold(&mut self, item_li: &'a [(TsQuery, u16)], fold: Fold) -> Result<(), TsError> {
    let Fold {
      next,
      mask,
      collect_cover,
      span,
      score,
      cover_base,
      ..
    } = fold;
    let child = self.take_result()?;
    let span = if next == 1 {
      child.span
    } else {
      phrase_span(span, child.span, item_li[next - 1].1)
    };
    let score = score + child.score;
    if !span.is_match() {
      if let Some(cover) = self.cover.as_deref_mut() {
        cover.truncate(cover_base);
      }
      self.result_li.push(EvalNode::default());
      return Ok(());
    }
    if next < item_li.len() {
      self.step_li.push(EvalStep::PhraseFold {
        item_li,
        fold: Fold {
          next: next + 1,
          mask,
          collect_cover,
          span,
          score,
          cover_base,
          need_span: true,
          matched: true,
        },
      });
      self.step_li.push(EvalStep::Enter {
        node: &item_li[next].0,
        mask,
        need_span: true,
        collect_cover,
      });
    } else {
      self.result_li.push(EvalNode::new(true, span, score));
    }
    Ok(())
  }

  fn range_fold(
    &mut self,
    right: &'a TsQuery,
    max_dist: u16,
    ordered: bool,
    fold: Fold,
  ) -> Result<(), TsError> {
    let Fold {
      next,
      mask,
      collect_cover,
      span,
      score,
      cover_base,
      ..
    } = fold;
    let child = self.take_result()?;
    if next == 1 {
      if !child.span.is_match() {
        if let Some(cover) = self.cover.as_deref_mut() {
          cover.truncate(cover_base);
        }
        self.result_li.push(EvalNode::default());
        return Ok(());
      }
      let child_span = child.span;
      self.step_li.push(EvalStep::RangeFold {
        right,
        max_dist,
        ordered,
        fold: Fold {
          next: 2,
          mask,
          need_span: true,
          collect_cover,
          span: child_span,
          matched: true,
          score: child.score,
          cover_base,
        },
      });
      self.step_li.push(EvalStep::Enter {
        node: right,
        mask,
        need_span: true,
        collect_cover,
      });
      return Ok(());
    }
    let span = phrase_range_span(span, child.span, max_dist, ordered);
    let score = score + child.score;
    if span.is_match() {
      self.result_li.push(EvalNode::new(true, span, score));
    } else {
      if let Some(cover) = self.cover.as_deref_mut() {
        cover.truncate(cover_base);
      }
      self.result_li.push(EvalNode::default());
    }
    Ok(())
  }
}

/// Evaluates one lexeme leaf, scanning its positions at most once.
fn eval_lexeme(
  text: &str,
  vector: &TsVector,
  mask: WeightMask,
  need_span: bool,
  collect_score: bool,
  mut cover: Option<&mut Vec<u16>>,
) -> EvalNode {
  let Some(lexeme) = vector.find(text) else {
    return EvalNode::default();
  };
  if lexeme.position_cnt() == 0 {
    let matched = lexeme.weight_mask().intersects(mask);
    let score = if collect_score && matched {
      weight_factor(lexeme.weight()) * (1.0 + LN_2)
    } else {
      0.0
    };
    return EvalNode::new(matched, SpanSet::default(), score);
  }
  let mut pos_li = need_span.then(Vec::new);
  let (matched, score) = scan_lexeme_position(lexeme, mask, &mut pos_li, collect_score, &mut cover);
  let span = pos_li.map_or_else(SpanSet::default, |pos_li| {
    SpanSet::from_pos(pos_li, 0, false)
  });
  EvalNode::new(matched, span, score)
}

/// Evaluates one prefix leaf, scanning every matching lexeme at most once.
fn eval_prefix(
  text: &str,
  vector: &TsVector,
  mask: WeightMask,
  need_span: bool,
  collect_score: bool,
  mut cover: Option<&mut Vec<u16>>,
) -> EvalNode {
  let mut matched = false;
  let mut score = 0.0_f32;
  let mut pos_li = need_span.then(Vec::new);
  for lexeme in vector.prefix_slice(text) {
    if lexeme.position_cnt() == 0 {
      if lexeme.weight_mask().intersects(mask) {
        matched = true;
        if collect_score {
          score = score.max(weight_factor(lexeme.weight()) * (1.0 + LN_2));
        }
      }
      continue;
    }
    let (hit, lexeme_score) =
      scan_lexeme_position(lexeme, mask, &mut pos_li, collect_score, &mut cover);
    matched |= hit;
    score = score.max(lexeme_score);
  }
  let span = pos_li.map_or_else(SpanSet::default, |pos_li| {
    SpanSet::from_pos(pos_li, 0, false)
  });
  EvalNode::new(matched, span, score)
}

/// Counts matching positions and computes the weighted term frequency.
fn scan_lexeme_position(
  lexeme: &TsLexeme,
  mask: WeightMask,
  pos_li: &mut Option<Vec<u32>>,
  collect_score: bool,
  cover: &mut Option<&mut Vec<u16>>,
) -> (bool, f32) {
  let mut term_freq = 0_usize;
  let mut best_weight = WEIGHT_D;
  for (position, weight) in lexeme.pos_weight_li() {
    if WeightMask::from_weight(weight).intersects(mask) {
      term_freq += 1;
      best_weight = best_weight.min(weight);
      if let Some(pos_li) = pos_li.as_mut() {
        pos_li.push(u32::from(position));
      }
      if let Some(cover) = cover.as_deref_mut() {
        cover.push(position);
      }
    }
  }
  if term_freq == 0 {
    return (false, 0.0);
  }
  let score = if collect_score {
    weight_factor(best_weight) * (1.0 + (1.0 + term_freq as f32).ln())
  } else {
    0.0
  };
  (true, score)
}

/// Weight of one lexical position, mirroring PostgreSQL `ts_rank`.
const fn weight_factor(weight: u8) -> f32 {
  match weight {
    WEIGHT_A => 1.0,
    WEIGHT_B => 0.4,
    WEIGHT_D => 0.1,
    _ => 0.2,
  }
}
