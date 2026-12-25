//! Columnar micro-batch evaluator.
//!
//! Filters and narrow arithmetic projections are compared with `fearless_simd`
//! lanes directly over a read-only [`ColumnView`]; callers fall back to the
//! shared single-row evaluator whenever a shape has no vector path.

use anydb_base::{ColumnView, Datum};
use smallvec::SmallVec;

use crate::{
  error::Result,
  eval::EvalPolicy,
  ir::{ExprId, ExprIr, ExprNode},
};

mod mask;
mod project;
mod simd;
mod tree;
mod tree_arith;
mod tree_buf;
mod tree_cmp;
mod tree_dec;
mod tree_extract;

pub use project::ColumnSink;
use project::simd_project;
use simd::simd_mask;
pub use tree::{eval_batch_mask_with_policy, eval_batch_tree};
pub use tree_buf::{BatchCol, BatchScratch};

/// Bits in one selection word.
pub(super) const WORD_BIT: usize = 64;

/// Evaluates `root` as a filter over any column view.
///
/// The returned mask has one bit per logical row of `view`, so a batch that
/// already carries a sparse selection only reports its selected rows.
pub fn eval_batch_mask<'a, V: ColumnView>(
  ir: &ExprIr<'_>,
  root: ExprId,
  view: &V,
  param_li: &[Datum<'a>],
) -> Result<Option<Vec<u64>>> {
  if let Some(mask) = simd_mask(ir, root, view, param_li)? {
    return Ok(Some(mask));
  }
  let mut scratch = BatchScratch::new();
  eval_batch_mask_with_policy(
    ir,
    root,
    view,
    param_li,
    EvalPolicy::default(),
    &mut scratch,
  )
}

/// Evaluates `root` into an arbitrary scalar sink over any column view.
///
/// Returns `false` when the shape has no vector path, so the caller can fall
/// back without partially written output; a supported shape appends exactly
/// `view.row_len()` values on success.
pub fn eval_batch_project_into<'a, V: ColumnView, S: ColumnSink>(
  ir: &ExprIr<'_>,
  root: ExprId,
  view: &V,
  param_li: &[Datum<'a>],
  policy: EvalPolicy,
  sink: &mut S,
) -> Result<bool> {
  simd_project(ir, root, view, param_li, policy, sink)
}

/// Whether an expression subtree is pure, so it can run without per-row replay
/// guards or cooperative checkpoints.
///
/// Volatile and engine-backed functions disqualify the subtree because they can
/// observe or mutate session state between rows.
pub fn is_pure_vectorizable(ir: &ExprIr<'_>, root: ExprId) -> bool {
  let node_len = ir.node_li().len();
  let mut seen: SmallVec<[bool; 64]> = SmallVec::from_elem(false, node_len);
  let mut stack: SmallVec<[ExprId; 32]> = SmallVec::from_slice(&[root]);
  while let Some(id) = stack.pop() {
    if !id.is_valid(node_len) || seen[id.index()] {
      continue;
    }
    seen[id.index()] = true;
    let Some(node) = ir.node(id) else {
      return false;
    };
    if let ExprNode::FuncCall { id, .. } = node
      && (id.is_volatile() || id.is_sys_func())
    {
      return false;
    }
    ir.for_each_child(node, |child| stack.push(child));
  }
  true
}

/// Sets one bit.
pub(super) fn set_bit(mask: &mut [u64], row: usize) {
  mask[row / WORD_BIT] |= 1_u64 << (row % WORD_BIT);
}

/// Number of words needed for `row_len` rows.
pub(super) const fn word_len(row_len: usize) -> usize {
  row_len.div_ceil(WORD_BIT)
}
