//! Columnar micro-batch evaluator.
//!
//! Filters on fixed-width integer columns are compared with `fearless_simd`
//! lanes; every other shape falls back to the shared single-row evaluator so
//! both paths always agree. The result is written into [`SelVec`].

use anydb_base::{BatchChunk, Datum, OwnedDatum, SelVec};
use smallvec::SmallVec;

use crate::{
  error::{Error, Result},
  eval::{EvalCtx, EvalPolicy, eval_row, type_name},
  ir::{ExprId, ExprIr, ExprNode},
  scratch::Scratch,
};

mod simd;

use simd::{out_of_range, try_simd_mask, try_simd_project};

/// Bits in one selection word.
pub(super) const WORD_BIT: usize = 64;

/// Evaluates `root` as a filter over `batch` and updates its selection.
///
/// Rows already masked out stay masked out. The returned [`SelVec`] is the
/// same selection now stored in the batch.
pub fn eval_batch<'a>(
  ir: &ExprIr<'_>,
  root: ExprId,
  batch: &mut BatchChunk,
  param_li: &[Datum<'a>],
  policy: EvalPolicy,
) -> Result<SelVec> {
  let row_len = batch.row_len();
  let mask = match try_simd_mask(ir, root, batch, param_li)? {
    Some(mut mask) => {
      // The scalar path already visits selected rows only; only SIMD sees the
      // whole batch, so intersect its result with the active selection.
      if !batch.selection().is_all() {
        let active = selection_mask(batch.selection(), row_len);
        for (word, active_word) in mask.iter_mut().zip(&active) {
          *word &= *active_word;
        }
      }
      mask
    }
    None => scalar_filter_mask(ir, root, batch, param_li, policy)?,
  };
  let selection = SelVec::from_mask(mask);
  batch.select(selection.clone());
  Ok(selection)
}

/// Evaluates `root` for every selected row and returns owning values.
pub fn eval_batch_project<'a>(
  ir: &ExprIr<'_>,
  root: ExprId,
  batch: &BatchChunk,
  param_li: &[Datum<'a>],
  policy: EvalPolicy,
) -> Result<Vec<OwnedDatum>> {
  let row_len = batch.row_len();
  // A filtered batch evaluates only the selected rows through the scalar path,
  // so SIMD never touches a masked-out row.
  if batch.selection().is_all()
    && let Some(precomputed) = try_simd_project(ir, root, batch, param_li, policy)
  {
    let value_li = precomputed?;
    let mut out = Vec::with_capacity(batch.selection().count(row_len));
    for row in batch.selection().iter(row_len) {
      match value_li.get(row).copied().flatten() {
        Some(value) => out.push(OwnedDatum::Int4(
          i32::try_from(value).map_err(|_| out_of_range())?,
        )),
        None => out.push(OwnedDatum::Null),
      }
    }
    return Ok(out);
  }
  let referenced = referenced_col_mask(ir, root, batch.col_len());
  let width = referenced
    .iter()
    .rposition(|flag| *flag)
    .map_or(0, |index| index + 1);
  let mut out = Vec::with_capacity(batch.selection().count(row_len));
  let mut col_li: SmallVec<[Datum<'_>; 8]> = SmallVec::with_capacity(width);
  let mut scratch = Scratch::default();
  for row in batch.selection().iter(row_len) {
    col_li.clear();
    for (col, used) in referenced.iter().take(width).enumerate() {
      col_li.push(if *used {
        batch.get(row, col)?
      } else {
        Datum::Null
      });
    }
    let value = {
      let ctx = EvalCtx::with_scratch(&col_li, param_li, &scratch).with_policy(policy);
      eval_row(ir, root, &ctx)?.into_owned()
    };
    scratch.reset();
    out.push(value);
  }
  Ok(out)
}

/// Marks the column slots referenced by the expression subtree.
fn referenced_col_mask(ir: &ExprIr<'_>, root: ExprId, col_len: usize) -> SmallVec<[bool; 32]> {
  let mut used: SmallVec<[bool; 32]> = SmallVec::from_elem(false, col_len);
  let node_len = ir.node_li().len();
  let mut seen = vec![false; node_len];
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if !id.is_valid(node_len) || seen[id.index()] {
      continue;
    }
    seen[id.index()] = true;
    let Some(node) = ir.node(id) else {
      continue;
    };
    ir.for_each_child(node, |child| stack.push(child));
    if let ExprNode::Column(slot) = node
      && let Ok(slot) = usize::try_from(*slot)
      && slot < col_len
    {
      used[slot] = true;
    }
  }
  used
}

/// Scalar filter fallback over the current selection.
fn scalar_filter_mask<'a>(
  ir: &ExprIr<'_>,
  root: ExprId,
  batch: &BatchChunk,
  param_li: &[Datum<'a>],
  policy: EvalPolicy,
) -> Result<Vec<u64>> {
  let row_len = batch.row_len();
  let mut mask = vec![0_u64; word_len(row_len)];
  let referenced = referenced_col_mask(ir, root, batch.col_len());
  let width = referenced
    .iter()
    .rposition(|flag| *flag)
    .map_or(0, |index| index + 1);
  let mut col_li: SmallVec<[Datum<'_>; 8]> = SmallVec::with_capacity(width);
  let mut scratch = Scratch::default();
  for row in batch.selection().iter(row_len) {
    col_li.clear();
    for (col, used) in referenced.iter().take(width).enumerate() {
      col_li.push(if *used {
        batch.get(row, col)?
      } else {
        Datum::Null
      });
    }
    // The predicate result borrows the arena, so inspect it before rewinding.
    let is_true = {
      let ctx = EvalCtx::with_scratch(&col_li, param_li, &scratch).with_policy(policy);
      match eval_row(ir, root, &ctx)? {
        Datum::Bool(true) => true,
        Datum::Bool(false) | Datum::Null => false,
        other => {
          return Err(Error::TypeMismatch {
            expected: "bool",
            actual: type_name(other),
          });
        }
      }
    };
    scratch.reset();
    if is_true {
      set_bit(&mut mask, row);
    }
  }
  Ok(mask)
}

/// Sets one bit.
fn set_bit(mask: &mut [u64], row: usize) {
  mask[row / WORD_BIT] |= 1_u64 << (row % WORD_BIT);
}

/// Number of words needed for `row_len` rows.
const fn word_len(row_len: usize) -> usize {
  row_len.div_ceil(WORD_BIT)
}

/// Materialises the current selection as a word mask.
fn selection_mask(selection: &SelVec, row_len: usize) -> Vec<u64> {
  let mut mask = vec![0_u64; word_len(row_len)];
  for row in selection.iter(row_len) {
    set_bit(&mut mask, row);
  }
  mask
}
