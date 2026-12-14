//! Columnar micro-batch evaluator.
//!
//! Filters and narrow arithmetic projections are compared with `fearless_simd`
//! lanes directly over a read-only [`ColumnView`]; every other shape falls back
//! to the shared single-row evaluator so both paths always agree.

use anydb_base::{BatchChunk, ColumnView, Datum, OwnedDatum, SelVec};
use smallvec::SmallVec;

use crate::{
  error::{Error, Result, TypeMismatchData},
  eval::{EvalCtx, EvalPolicy, eval_row, type_name},
  ir::{ExprId, ExprIr, ExprNode},
  scratch::Scratch,
};

mod mask;
mod project;
mod simd;

pub use project::ColumnSink;
use project::simd_project;
use simd::simd_mask;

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
  let mask = match simd_mask(ir, root, batch, param_li)? {
    Some(mut mask) => {
      // The SIMD kernel walks every physical row; a batch selection must still
      // narrow the result.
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
  simd_mask(ir, root, view, param_li)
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
  if batch.selection().is_all() {
    let mut sink = OwnedSink::with_capacity(row_len);
    if simd_project(ir, root, batch, param_li, policy, &mut sink)? {
      return Ok(sink.value_li);
    }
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
    collect_row(batch, row, &referenced, width, &mut col_li)?;
    let value = {
      let ctx = EvalCtx::with_scratch(&col_li, param_li, &scratch).with_policy(policy);
      eval_row(ir, root, &ctx)?.into_owned()
    };
    scratch.reset();
    out.push(value);
  }
  Ok(out)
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

/// Sink that collects projected values as owning datums.
struct OwnedSink {
  /// Collected values.
  value_li: Vec<OwnedDatum>,
}

impl OwnedSink {
  /// Empty sink with room for `cap` values.
  fn with_capacity(cap: usize) -> Self {
    Self {
      value_li: Vec::with_capacity(cap),
    }
  }
}

impl ColumnSink for OwnedSink {
  fn push_null(&mut self) -> Result<()> {
    self.value_li.push(OwnedDatum::Null);
    Ok(())
  }

  fn push_i32(&mut self, value: i32) -> Result<()> {
    self.value_li.push(OwnedDatum::Int4(value));
    Ok(())
  }

  fn push_i64(&mut self, value: i64) -> Result<()> {
    self.value_li.push(OwnedDatum::Int8(value));
    Ok(())
  }

  fn push_f32(&mut self, value: f32) -> Result<()> {
    self.value_li.push(OwnedDatum::Float4(value));
    Ok(())
  }

  fn push_f64(&mut self, value: f64) -> Result<()> {
    self.value_li.push(OwnedDatum::Float8(value));
    Ok(())
  }

  fn push_i32_slice(&mut self, value_li: &[i32]) -> Result<()> {
    self
      .value_li
      .extend(value_li.iter().map(|&value| OwnedDatum::Int4(value)));
    Ok(())
  }

  fn push_f32_slice(&mut self, value_li: &[f32]) -> Result<()> {
    self
      .value_li
      .extend(value_li.iter().map(|&value| OwnedDatum::Float4(value)));
    Ok(())
  }

  fn push_f64_slice(&mut self, value_li: &[f64]) -> Result<()> {
    self
      .value_li
      .extend(value_li.iter().map(|&value| OwnedDatum::Float8(value)));
    Ok(())
  }
}

/// Collects one row's referenced column values, padding skipped slots with
/// `NULL` so the scalar evaluator sees a stable slot layout.
fn collect_row<'a>(
  batch: &'a BatchChunk,
  row: usize,
  referenced: &[bool],
  width: usize,
  col_li: &mut SmallVec<[Datum<'a>; 8]>,
) -> Result<()> {
  col_li.clear();
  for (col, used) in referenced.iter().take(width).enumerate() {
    col_li.push(if *used {
      batch.get(row, col)?
    } else {
      Datum::Null
    });
  }
  Ok(())
}

/// Marks the column slots referenced by the expression subtree.
fn referenced_col_mask(ir: &ExprIr<'_>, root: ExprId, col_len: usize) -> SmallVec<[bool; 32]> {
  let mut used: SmallVec<[bool; 32]> = SmallVec::from_elem(false, col_len);
  let node_len = ir.node_li().len();
  let mut seen: SmallVec<[bool; 64]> = SmallVec::from_elem(false, node_len);
  let mut stack: SmallVec<[ExprId; 32]> = SmallVec::from_slice(&[root]);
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
    collect_row(batch, row, &referenced, width, &mut col_li)?;
    // The predicate result borrows the arena, so inspect it before rewinding.
    let is_true = {
      let ctx = EvalCtx::with_scratch(&col_li, param_li, &scratch).with_policy(policy);
      match eval_row(ir, root, &ctx)? {
        Datum::Bool(true) => true,
        Datum::Bool(false) | Datum::Null => false,
        other => {
          return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
            expected: "bool",
            actual: type_name(other),
          })));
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
