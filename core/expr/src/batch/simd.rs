//! SIMD lanes for the generic columnar view.
//!
//! Comparisons and the narrow arithmetic projection read a [`ColumnView`]
//! directly: dense lanes are loaded whole, sparse rows are gathered through the
//! selection mapping, and null bits are masked off with 64-bit validity words.
//! The kernel never materializes an owning row.

use core::cmp::Ordering;

use anydb_base::{ColumnView, Datum, SqlType};
use fearless_simd::{Level, Simd, dispatch, f32x8, f64x4, i32x8, i64x4, prelude::*};

use super::{
  WORD_BIT,
  mask::{BoolMask, low_mask, write_mask},
  set_bit,
};
use crate::{
  error::{Error, Result},
  eval::{MAX_FRAME, op::float_ordering},
  ir::{BinaryOp, ExprId, ExprIr, ExprNode},
};

/// One operand of a SIMD comparison.
pub(super) enum Operand<'a> {
  /// A column slot.
  Column(usize),
  /// A literal or parameter value.
  Value(Datum<'a>),
}

/// Right-hand side of one comparison.
enum Right<'a> {
  /// A column slot.
  Col(usize),
  /// A constant value.
  Const(Datum<'a>),
}

/// One SIMD comparison over a column view.
struct MaskJob<'a, 'v, V: ColumnView> {
  /// Batch view.
  view: &'v V,
  /// Left column.
  left: usize,
  /// Right operand.
  right: Right<'a>,
  /// Column kind.
  kind: SqlType,
  /// Comparison operator.
  op: BinaryOp,
  /// Logical row count.
  row_len: usize,
}

/// Tries the SIMD filter path; `None` means the shape is unsupported.
pub(super) fn simd_mask<'a, V: ColumnView>(
  ir: &ExprIr<'_>,
  root: ExprId,
  view: &V,
  param_li: &[Datum<'a>],
) -> Result<Option<Vec<u64>>> {
  Ok(build_mask(ir, root, view, param_li, 0)?.map(|mask| mask.true_mask))
}

/// Computes one SIMD mask, sharing buffers in place.
fn build_mask<'a, V: ColumnView>(
  ir: &ExprIr<'_>,
  root: ExprId,
  view: &V,
  param_li: &[Datum<'a>],
  depth: usize,
) -> Result<Option<BoolMask>> {
  if depth > MAX_FRAME {
    return Ok(None);
  }
  let Some(node) = ir.node(root) else {
    return Ok(None);
  };
  match node {
    ExprNode::Binary { op, left, right } if is_comparison(*op) => {
      let Some(left) = operand(ir, *left, view, param_li) else {
        return Ok(None);
      };
      let Some(right) = operand(ir, *right, view, param_li) else {
        return Ok(None);
      };
      compare(view, left, right, *op)
    }
    ExprNode::And(left, right) | ExprNode::Or(left, right) => {
      let Some(mut left_mask) = build_mask(ir, *left, view, param_li, depth + 1)? else {
        return Ok(None);
      };
      let Some(right_mask) = build_mask(ir, *right, view, param_li, depth + 1)? else {
        return Ok(None);
      };
      let and = matches!(node, ExprNode::And(..));
      let BoolMask {
        true_mask,
        non_null,
      } = &mut left_mask;
      for (index, word) in true_mask.iter_mut().enumerate() {
        let left_true = *word;
        let right_true = right_mask.true_mask[index];
        let left_known = non_null[index];
        let right_known = right_mask.non_null[index];
        // SQL AND stays known unless both sides are known and one is
        // `UNKNOWN`; a known `FALSE`/`TRUE` side already decides the result.
        // OR is the dual: a known `TRUE` decides without the other side.
        let combined_true = if and {
          left_true & right_true
        } else {
          left_true | right_true
        };
        let combined_known = if and {
          (left_known & right_known) | (left_known & !left_true) | (right_known & !right_true)
        } else {
          (left_known & right_known) | left_true | right_true
        };
        *word = combined_true;
        non_null[index] = combined_known;
      }
      Ok(Some(left_mask))
    }
    ExprNode::Not(inner) => {
      let Some(mut mask) = build_mask(ir, *inner, view, param_li, depth + 1)? else {
        return Ok(None);
      };
      // `NOT UNKNOWN` is still `UNKNOWN`: invert only the known truth values.
      for (word, valid) in mask.true_mask.iter_mut().zip(&mask.non_null) {
        *word = !*word & *valid;
      }
      Ok(Some(mask))
    }
    _ => Ok(None),
  }
}

/// Whether an operator is a SIMD-eligible comparison.
const fn is_comparison(op: BinaryOp) -> bool {
  matches!(
    op,
    BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
  )
}

/// Resolves one operand to a column or a constant.
pub(super) fn operand<'a, V: ColumnView>(
  ir: &ExprIr<'_>,
  id: ExprId,
  view: &V,
  param_li: &[Datum<'a>],
) -> Option<Operand<'a>> {
  match ir.node(id)? {
    ExprNode::Column(slot) => {
      let slot = usize::try_from(*slot).ok()?;
      (slot < view.col_len()).then_some(Operand::Column(slot))
    }
    ExprNode::Param(slot) => param_li.get(*slot as usize).copied().map(Operand::Value),
    node => literal(node).map(Operand::Value),
  }
}

/// Converts a literal node into a datum.
pub(super) fn literal(node: &ExprNode) -> Option<Datum<'static>> {
  let value = match node {
    ExprNode::Null => Datum::Null,
    ExprNode::Bool(value) => Datum::Bool(*value),
    ExprNode::Int1(value) => Datum::Int1(*value),
    ExprNode::Uint1(value) => Datum::Uint1(*value),
    ExprNode::Int2(value) => Datum::Int2(*value),
    ExprNode::Uint2(value) => Datum::Uint2(*value),
    ExprNode::Int4(value) => Datum::Int4(*value),
    ExprNode::Uint4(value) => Datum::Uint4(*value),
    ExprNode::Int8(value) => Datum::Int8(*value),
    ExprNode::Uint8(value) => Datum::Uint8(*value),
    ExprNode::Int128(value) => Datum::Int128(*value),
    ExprNode::Uint128(value) => Datum::Uint128(*value),
    ExprNode::Float4(value) => Datum::Float4(*value),
    ExprNode::Float8(value) => Datum::Float8(*value),
    ExprNode::Text(value) => Datum::Text(value),
    ExprNode::Bytea(value) => Datum::Bytea(value),
    _ => return None,
  };
  Some(value)
}

/// Builds a SIMD mask for one comparison, or falls back to the scalar path.
fn compare<'a, V: ColumnView>(
  view: &V,
  left: Operand<'a>,
  right: Operand<'a>,
  op: BinaryOp,
) -> Result<Option<BoolMask>> {
  let (left, right, op) = match (left, right) {
    (Operand::Column(slot), Operand::Value(value)) => (slot, Right::Const(value), op),
    (Operand::Value(value), Operand::Column(slot)) => (slot, Right::Const(value), mirror(op)),
    (Operand::Column(left), Operand::Column(right)) => {
      if view.col_ty(left) != view.col_ty(right) {
        return Ok(None);
      }
      (left, Right::Col(right), op)
    }
    (Operand::Value(_), Operand::Value(_)) => return Ok(None),
  };
  let Some(kind) = simd_kind(view.col_ty(left)) else {
    return Ok(None);
  };
  if let Right::Const(value) = right {
    if value.is_null() {
      // Every row compares against `NULL`, so every row is `UNKNOWN`.
      return Ok(Some(BoolMask::new(view.row_len())));
    }
    let fits = match kind {
      SqlType::Int4 => const_i32(value).is_some(),
      SqlType::Int8 => const_i64(value).is_some(),
      SqlType::Float4 => const_f32(value).is_some(),
      SqlType::Float8 => const_f64(value).is_some(),
      _ => false,
    };
    if !fits {
      return Ok(None);
    }
  }
  // An owning lane can hold a wider numeric type than the declared column
  // type (a set-returning function may emit `int8` for an `int4` column).
  // The SIMD kernels compare raw lane words, so such a lane must use the
  // scalar evaluator, which applies numeric promotion row by row.
  if !lane_matches(view, left, kind) {
    return Ok(None);
  }
  if let Right::Col(col) = right
    && !lane_matches(view, col, kind)
  {
    return Ok(None);
  }
  let job = MaskJob {
    view,
    left,
    right,
    kind,
    op,
    row_len: view.row_len(),
  };
  run_simd(&job).map(Some)
}

/// Whether one column has a dense lane of the requested SIMD kind.
pub(super) fn lane_matches<V: ColumnView>(view: &V, col: usize, kind: SqlType) -> bool {
  match kind {
    SqlType::Int4 => view.i32_lane(col).is_some(),
    SqlType::Int8 => view.i64_lane(col).is_some(),
    SqlType::Float4 => view.f32_lane(col).is_some(),
    SqlType::Float8 => view.f64_lane(col).is_some(),
    _ => false,
  }
}

/// Mirrors an ordering operator when the operands were swapped.
const fn mirror(op: BinaryOp) -> BinaryOp {
  match op {
    BinaryOp::Lt => BinaryOp::Gt,
    BinaryOp::Le => BinaryOp::Ge,
    BinaryOp::Gt => BinaryOp::Lt,
    BinaryOp::Ge => BinaryOp::Le,
    other => other,
  }
}

/// Column kinds with a dedicated SIMD comparator.
const fn simd_kind(kind: Option<SqlType>) -> Option<SqlType> {
  match kind {
    Some(SqlType::Int4 | SqlType::Int8 | SqlType::Float4 | SqlType::Float8) => kind,
    _ => None,
  }
}

/// Runs a SIMD job at the best level available.
fn run_simd<V: ColumnView>(job: &MaskJob<'_, '_, V>) -> Result<BoolMask> {
  let mut mask = BoolMask::new(job.row_len);
  let level = Level::new();
  dispatch!(level, simd => simd_job(simd, job, &mut mask.true_mask, &mut mask.non_null))?;
  Ok(mask)
}

/// SIMD comparison body, generic over the backend.
fn simd_job<S: Simd, V: ColumnView>(
  simd: S,
  job: &MaskJob<'_, '_, V>,
  true_mask: &mut [u64],
  non_null: &mut [u64],
) -> Result<()> {
  match job.kind {
    SqlType::Int4 => compare_i32(simd, job, true_mask, non_null),
    SqlType::Int8 => compare_i64(simd, job, true_mask, non_null),
    SqlType::Float4 => compare_f32(simd, job, true_mask, non_null),
    SqlType::Float8 => compare_f64(simd, job, true_mask, non_null),
    _ => Err(Error::InvalidArgument("unsupported SIMD column type")),
  }
}

/// `int4` comparison.
fn compare_i32<S: Simd, V: ColumnView>(
  simd: S,
  job: &MaskJob<'_, '_, V>,
  true_mask: &mut [u64],
  non_null: &mut [u64],
) -> Result<()> {
  let lane_len = i32x8::<S>::LEN;
  let left_lane = job.view.i32_lane(job.left);
  let right_lane = match job.right {
    Right::Col(col) => job.view.i32_lane(col),
    Right::Const(_) => None,
  };
  let mut row = 0;
  while row + lane_len <= job.row_len {
    let left = load_i32_block(simd, job.view, job.left, row, left_lane);
    let comparison = match job.right {
      Right::Const(value) => match const_i32(value) {
        Some(value) => apply_i32(left, i32x8::splat(simd, value), job.op),
        None => return Ok(()),
      },
      Right::Col(col) => {
        let right = load_i32_block(simd, job.view, col, row, right_lane);
        apply_i32(left, right, job.op)
      }
    };
    let mut valid = block_valid(job.view, job.left, row, lane_len);
    if let Right::Col(col) = job.right {
      valid &= block_valid(job.view, col, row, lane_len);
    }
    let bit = comparison.to_bitmask() & low_mask(lane_len) & valid;
    write_mask(true_mask, row, bit, lane_len);
    write_mask(non_null, row, valid, lane_len);
    row += lane_len;
  }
  while row < job.row_len {
    if !row_is_null(job.view, job.left, row)
      && !right_is_null(job.view, &job.right, row)
      && let Some(left) = job.view.i32_at(job.left, physical(job.view, row))
      && let Some(right) = right_i32(job.view, &job.right, row)
    {
      set_bit(non_null, row);
      if compare_i64_scalar(job.op, i64::from(left), i64::from(right)) {
        set_bit(true_mask, row);
      }
    }
    row += 1;
  }
  Ok(())
}

/// `int8` comparison.
fn compare_i64<S: Simd, V: ColumnView>(
  simd: S,
  job: &MaskJob<'_, '_, V>,
  true_mask: &mut [u64],
  non_null: &mut [u64],
) -> Result<()> {
  let lane_len = i64x4::<S>::LEN;
  let left_lane = job.view.i64_lane(job.left);
  let right_lane = match job.right {
    Right::Col(col) => job.view.i64_lane(col),
    Right::Const(_) => None,
  };
  let mut row = 0;
  while row + lane_len <= job.row_len {
    let left = load_i64_block(simd, job.view, job.left, row, left_lane);
    let comparison = match job.right {
      Right::Const(value) => match const_i64(value) {
        Some(value) => apply_i64(left, i64x4::splat(simd, value), job.op),
        None => return Ok(()),
      },
      Right::Col(col) => {
        let right = load_i64_block(simd, job.view, col, row, right_lane);
        apply_i64(left, right, job.op)
      }
    };
    let mut valid = block_valid(job.view, job.left, row, lane_len);
    if let Right::Col(col) = job.right {
      valid &= block_valid(job.view, col, row, lane_len);
    }
    let bit = comparison.to_bitmask() & low_mask(lane_len) & valid;
    write_mask(true_mask, row, bit, lane_len);
    write_mask(non_null, row, valid, lane_len);
    row += lane_len;
  }
  while row < job.row_len {
    if !row_is_null(job.view, job.left, row)
      && !right_is_null(job.view, &job.right, row)
      && let Some(left) = job.view.i64_at(job.left, physical(job.view, row))
      && let Some(right) = right_i64(job.view, &job.right, row)
    {
      set_bit(non_null, row);
      if compare_i64_scalar(job.op, left, right) {
        set_bit(true_mask, row);
      }
    }
    row += 1;
  }
  Ok(())
}

/// `float4` comparison.
fn compare_f32<S: Simd, V: ColumnView>(
  simd: S,
  job: &MaskJob<'_, '_, V>,
  true_mask: &mut [u64],
  non_null: &mut [u64],
) -> Result<()> {
  let lane_len = f32x8::<S>::LEN;
  let left_lane = job.view.f32_lane(job.left);
  let right_lane = match job.right {
    Right::Col(col) => job.view.f32_lane(col),
    Right::Const(_) => None,
  };
  let mut row = 0;
  while row + lane_len <= job.row_len {
    let left = load_f32_block(simd, job.view, job.left, row, left_lane);
    let comparison = match job.right {
      Right::Const(value) => match const_f32(value) {
        Some(value) => apply_f32(left, f32x8::splat(simd, value), job.op),
        None => return Ok(()),
      },
      Right::Col(col) => {
        let right = load_f32_block(simd, job.view, col, row, right_lane);
        apply_f32(left, right, job.op)
      }
    };
    let mut valid = block_valid(job.view, job.left, row, lane_len);
    if let Right::Col(col) = job.right {
      valid &= block_valid(job.view, col, row, lane_len);
    }
    let bit = comparison.to_bitmask() & low_mask(lane_len) & valid;
    write_mask(true_mask, row, bit, lane_len);
    write_mask(non_null, row, valid, lane_len);
    row += lane_len;
  }
  while row < job.row_len {
    if !row_is_null(job.view, job.left, row)
      && !right_is_null(job.view, &job.right, row)
      && let Some(left) = job.view.f32_at(job.left, physical(job.view, row))
      && let Some(right) = right_f32(job.view, &job.right, row)
    {
      set_bit(non_null, row);
      if compare_float_scalar(job.op, f64::from(left), f64::from(right)) {
        set_bit(true_mask, row);
      }
    }
    row += 1;
  }
  Ok(())
}

/// `float8` comparison.
fn compare_f64<S: Simd, V: ColumnView>(
  simd: S,
  job: &MaskJob<'_, '_, V>,
  true_mask: &mut [u64],
  non_null: &mut [u64],
) -> Result<()> {
  let lane_len = f64x4::<S>::LEN;
  let left_lane = job.view.f64_lane(job.left);
  let right_lane = match job.right {
    Right::Col(col) => job.view.f64_lane(col),
    Right::Const(_) => None,
  };
  let mut row = 0;
  while row + lane_len <= job.row_len {
    let left = load_f64_block(simd, job.view, job.left, row, left_lane);
    let comparison = match job.right {
      Right::Const(value) => match const_f64(value) {
        Some(value) => apply_f64(left, f64x4::splat(simd, value), job.op),
        None => return Ok(()),
      },
      Right::Col(col) => {
        let right = load_f64_block(simd, job.view, col, row, right_lane);
        apply_f64(left, right, job.op)
      }
    };
    let mut valid = block_valid(job.view, job.left, row, lane_len);
    if let Right::Col(col) = job.right {
      valid &= block_valid(job.view, col, row, lane_len);
    }
    let bit = comparison.to_bitmask() & low_mask(lane_len) & valid;
    write_mask(true_mask, row, bit, lane_len);
    write_mask(non_null, row, valid, lane_len);
    row += lane_len;
  }
  while row < job.row_len {
    if !row_is_null(job.view, job.left, row)
      && !right_is_null(job.view, &job.right, row)
      && let Some(left) = job.view.f64_at(job.left, physical(job.view, row))
      && let Some(right) = right_f64(job.view, &job.right, row)
    {
      set_bit(non_null, row);
      if compare_float_scalar(job.op, left, right) {
        set_bit(true_mask, row);
      }
    }
    row += 1;
  }
  Ok(())
}

/// Physical lane index of one logical row.
pub(super) fn physical<V: ColumnView>(view: &V, row: usize) -> usize {
  view.physical_row(row).unwrap_or(row)
}

/// Whether the logical cell is null.
fn row_is_null<V: ColumnView>(view: &V, col: usize, row: usize) -> bool {
  view.is_null(col, row)
}

/// Whether the right operand is null at one logical row.
fn right_is_null<V: ColumnView>(view: &V, right: &Right<'_>, row: usize) -> bool {
  match right {
    Right::Col(col) => view.is_null(*col, row),
    Right::Const(value) => value.is_null(),
  }
}

/// Loads one `int4` block, gathering through the selection when sparse.
fn load_i32_block<S: Simd, V: ColumnView>(
  simd: S,
  view: &V,
  col: usize,
  row: usize,
  lane: Option<&[i32]>,
) -> i32x8<S> {
  let lane_len = i32x8::<S>::LEN;
  if let Some(lane) = lane
    && view.is_dense()
    && lane.len() >= row + lane_len
  {
    return i32x8::from_slice(simd, &lane[row..row + lane_len]);
  }
  let mut buf = [0_i32; 16];
  for (index, slot) in buf.iter_mut().take(lane_len).enumerate() {
    *slot = view.i32_at(col, physical(view, row + index)).unwrap_or(0);
  }
  i32x8::from_slice(simd, &buf[..lane_len])
}

/// Loads one `int8` block.
fn load_i64_block<S: Simd, V: ColumnView>(
  simd: S,
  view: &V,
  col: usize,
  row: usize,
  lane: Option<&[i64]>,
) -> i64x4<S> {
  let lane_len = i64x4::<S>::LEN;
  if let Some(lane) = lane
    && view.is_dense()
    && lane.len() >= row + lane_len
  {
    return i64x4::from_slice(simd, &lane[row..row + lane_len]);
  }
  let mut buf = [0_i64; 16];
  for (index, slot) in buf.iter_mut().take(lane_len).enumerate() {
    *slot = view.i64_at(col, physical(view, row + index)).unwrap_or(0);
  }
  i64x4::from_slice(simd, &buf[..lane_len])
}

/// Loads one `float4` block.
fn load_f32_block<S: Simd, V: ColumnView>(
  simd: S,
  view: &V,
  col: usize,
  row: usize,
  lane: Option<&[f32]>,
) -> f32x8<S> {
  let lane_len = f32x8::<S>::LEN;
  if let Some(lane) = lane
    && view.is_dense()
    && lane.len() >= row + lane_len
  {
    return f32x8::from_slice(simd, &lane[row..row + lane_len]);
  }
  let mut buf = [0.0_f32; 16];
  for (index, slot) in buf.iter_mut().take(lane_len).enumerate() {
    *slot = view.f32_at(col, physical(view, row + index)).unwrap_or(0.0);
  }
  f32x8::from_slice(simd, &buf[..lane_len])
}

/// Loads one `float8` block.
fn load_f64_block<S: Simd, V: ColumnView>(
  simd: S,
  view: &V,
  col: usize,
  row: usize,
  lane: Option<&[f64]>,
) -> f64x4<S> {
  let lane_len = f64x4::<S>::LEN;
  if let Some(lane) = lane
    && view.is_dense()
    && lane.len() >= row + lane_len
  {
    return f64x4::from_slice(simd, &lane[row..row + lane_len]);
  }
  let mut buf = [0.0_f64; 16];
  for (index, slot) in buf.iter_mut().take(lane_len).enumerate() {
    *slot = view.f64_at(col, physical(view, row + index)).unwrap_or(0.0);
  }
  f64x4::from_slice(simd, &buf[..lane_len])
}

/// Applies one operator to `int4` vectors.
fn apply_i32<S: Simd>(left: i32x8<S>, right: i32x8<S>, op: BinaryOp) -> fearless_simd::mask32x8<S> {
  match op {
    BinaryOp::Eq => left.simd_eq(right),
    BinaryOp::Ne => left.simd_ne(right),
    BinaryOp::Lt => left.simd_lt(right),
    BinaryOp::Le => left.simd_le(right),
    BinaryOp::Gt => left.simd_gt(right),
    _ => left.simd_ge(right),
  }
}

/// Applies one operator to `int8` vectors.
fn apply_i64<S: Simd>(left: i64x4<S>, right: i64x4<S>, op: BinaryOp) -> fearless_simd::mask64x4<S> {
  match op {
    BinaryOp::Eq => left.simd_eq(right),
    BinaryOp::Ne => left.simd_ne(right),
    BinaryOp::Lt => left.simd_lt(right),
    BinaryOp::Le => left.simd_le(right),
    BinaryOp::Gt => left.simd_gt(right),
    _ => left.simd_ge(right),
  }
}

/// Applies one operator to `float4` vectors.
fn apply_f32<S: Simd>(left: f32x8<S>, right: f32x8<S>, op: BinaryOp) -> fearless_simd::mask32x8<S> {
  apply_float(left, right, op)
}

/// Applies one operator to `float8` vectors.
fn apply_f64<S: Simd>(left: f64x4<S>, right: f64x4<S>, op: BinaryOp) -> fearless_simd::mask64x4<S> {
  apply_float(left, right, op)
}

/// Applies one operator with PostgreSQL NaN ordering: `NaN` equals `NaN` and
/// sorts above every non-`NaN` value.
fn apply_float<S: Simd, V: SimdFloat<S>>(left: V, right: V, op: BinaryOp) -> V::Mask {
  let left_nan = left.is_nan();
  let right_nan = right.is_nan();
  let neither_nan = !left_nan & !right_nan;
  let equal = (left_nan & right_nan) | (neither_nan & left.simd_eq(right));
  match op {
    BinaryOp::Eq => equal,
    BinaryOp::Ne => !equal,
    BinaryOp::Lt => !left_nan & (right_nan | left.simd_lt(right)),
    BinaryOp::Le => (left_nan & right_nan) | (!left_nan & (right_nan | left.simd_le(right))),
    BinaryOp::Gt => !right_nan & (left_nan | left.simd_gt(right)),
    _ => left_nan | (!right_nan & left.simd_ge(right)),
  }
}

/// Scalar `int8` comparison used for the tail rows.
const fn compare_i64_scalar(op: BinaryOp, left: i64, right: i64) -> bool {
  match op {
    BinaryOp::Eq => left == right,
    BinaryOp::Ne => left != right,
    BinaryOp::Lt => left < right,
    BinaryOp::Le => left <= right,
    BinaryOp::Gt => left > right,
    _ => left >= right,
  }
}

/// Scalar floating-point comparison used for the tail rows.
fn compare_float_scalar(op: BinaryOp, left: f64, right: f64) -> bool {
  let ordering = float_ordering(left, right);
  match op {
    BinaryOp::Eq => ordering == Ordering::Equal,
    BinaryOp::Ne => ordering != Ordering::Equal,
    BinaryOp::Lt => ordering == Ordering::Less,
    BinaryOp::Le => ordering != Ordering::Greater,
    BinaryOp::Gt => ordering == Ordering::Greater,
    _ => ordering != Ordering::Less,
  }
}

/// Extracts a constant that fits `i32`.
pub(super) fn const_i32(value: Datum<'_>) -> Option<i32> {
  match value {
    Datum::Int1(value) => Some(i32::from(value)),
    Datum::Int2(value) => Some(i32::from(value)),
    Datum::Int4(value) => Some(value),
    Datum::Int8(value) => i32::try_from(value).ok(),
    Datum::Uint1(value) => Some(i32::from(value)),
    Datum::Uint2(value) => Some(i32::from(value)),
    Datum::Uint4(value) => i32::try_from(value).ok(),
    Datum::Uint8(value) => i32::try_from(value).ok(),
    _ => None,
  }
}

/// Extracts a constant that fits `i64`.
pub(super) fn const_i64(value: Datum<'_>) -> Option<i64> {
  match value {
    Datum::Int1(value) => Some(i64::from(value)),
    Datum::Int2(value) => Some(i64::from(value)),
    Datum::Int4(value) => Some(i64::from(value)),
    Datum::Int8(value) => Some(value),
    Datum::Uint1(value) => Some(i64::from(value)),
    Datum::Uint2(value) => Some(i64::from(value)),
    Datum::Uint4(value) => Some(i64::from(value)),
    Datum::Uint8(value) => i64::try_from(value).ok(),
    _ => None,
  }
}

/// Extracts a constant as `f32`.
/// Only values that convert to `f32` without loss are accepted; a wider value
/// must fall back to the scalar evaluator, which widens the column instead.
pub(super) fn const_f32(value: Datum<'_>) -> Option<f32> {
  match value {
    Datum::Float4(value) => Some(value),
    Datum::Int1(value) => Some(f32::from(value)),
    Datum::Int2(value) => Some(f32::from(value)),
    _ => None,
  }
}

/// Extracts a constant as `f64`.
pub(super) fn const_f64(value: Datum<'_>) -> Option<f64> {
  match value {
    Datum::Float4(value) => Some(f64::from(value)),
    Datum::Float8(value) => Some(value),
    Datum::Int1(value) => Some(f64::from(value)),
    Datum::Int2(value) => Some(f64::from(value)),
    Datum::Int4(value) => Some(f64::from(value)),
    Datum::Int8(value) => Some(value as f64),
    _ => None,
  }
}

/// Reads the right operand as `i32` for one tail row.
fn right_i32<V: ColumnView>(view: &V, right: &Right<'_>, row: usize) -> Option<i32> {
  match right {
    Right::Col(col) => view.i32_at(*col, physical(view, row)),
    Right::Const(value) => const_i32(*value),
  }
}

/// Reads the right operand as `i64` for one tail row.
fn right_i64<V: ColumnView>(view: &V, right: &Right<'_>, row: usize) -> Option<i64> {
  match right {
    Right::Col(col) => view.i64_at(*col, physical(view, row)),
    Right::Const(value) => const_i64(*value),
  }
}

/// Reads the right operand as `f32` for one tail row.
fn right_f32<V: ColumnView>(view: &V, right: &Right<'_>, row: usize) -> Option<f32> {
  match right {
    Right::Col(col) => view.f32_at(*col, physical(view, row)),
    Right::Const(value) => const_f32(*value),
  }
}

/// Reads the right operand as `f64` for one tail row.
fn right_f64<V: ColumnView>(view: &V, right: &Right<'_>, row: usize) -> Option<f64> {
  match right {
    Right::Col(col) => view.f64_at(*col, physical(view, row)),
    Right::Const(value) => const_f64(*value),
  }
}

/// Mask of valid cells in one block, using validity words when dense.
fn block_valid<V: ColumnView>(view: &V, col: usize, row: usize, lane_len: usize) -> u64 {
  if view.is_dense()
    && let Some(words) = view.null_word_li(col)
  {
    let index = row / WORD_BIT;
    let shift = row % WORD_BIT;
    let lo = words.get(index).copied().unwrap_or(0) >> shift;
    let hi = if shift + lane_len > WORD_BIT {
      words.get(index + 1).copied().unwrap_or(0) << (WORD_BIT - shift)
    } else {
      0
    };
    return !(lo | hi) & low_mask(lane_len);
  }
  let mut valid = low_mask(lane_len);
  for lane in 0..lane_len {
    if view.is_null(col, row + lane) {
      valid &= !(1_u64 << lane);
    }
  }
  valid
}
