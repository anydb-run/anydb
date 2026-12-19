//! Vectorized arithmetic projection over a column view.

use anydb_base::{ColumnView, Datum, SqlType};
use fearless_simd::{Level, Simd, dispatch, f32x8, f64x4, i64x4, prelude::*};

use super::simd::{Operand, const_f64, lane_matches, operand, physical};
use crate::{
  error::{Error, Result},
  eval::EvalPolicy,
  ir::{BinaryOp, ExprId, ExprIr, ExprNode},
};

/// Receives one projected scalar column.
pub trait ColumnSink {
  /// Appends one SQL `NULL`.
  fn push_null(&mut self) -> Result<()>;
  /// Appends one `int4` value.
  fn push_i32(&mut self, value: i32) -> Result<()>;
  /// Appends one `int8` value.
  fn push_i64(&mut self, value: i64) -> Result<()>;
  /// Appends one `float4` value.
  fn push_f32(&mut self, value: f32) -> Result<()>;
  /// Appends one `float8` value.
  fn push_f64(&mut self, value: f64) -> Result<()>;
  /// Appends a slice of `int4` values in one call.
  fn push_i32_slice(&mut self, value_li: &[i32]) -> Result<()> {
    for &value in value_li {
      self.push_i32(value)?;
    }
    Ok(())
  }
  /// Appends a slice of `float4` values in one call.
  fn push_f32_slice(&mut self, value_li: &[f32]) -> Result<()> {
    for &value in value_li {
      self.push_f32(value)?;
    }
    Ok(())
  }
  /// Appends a slice of `float8` values in one call.
  fn push_f64_slice(&mut self, value_li: &[f64]) -> Result<()> {
    for &value in value_li {
      self.push_f64(value)?;
    }
    Ok(())
  }
}

/// Tries the SIMD projection path; `None` means the shape is unsupported.
pub(super) fn simd_project<'a, V: ColumnView, S: ColumnSink>(
  ir: &ExprIr<'_>,
  root: ExprId,
  view: &V,
  param_li: &[Datum<'a>],
  policy: EvalPolicy,
  sink: &mut S,
) -> Result<bool> {
  if policy.overflow_saturate {
    return Ok(false);
  }
  let Some(ExprNode::Binary { op, left, right }) = ir.node(root) else {
    return Ok(false);
  };
  if !matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) {
    return Ok(false);
  }
  let Some(Operand::Column(slot)) = operand(ir, *left, view, param_li) else {
    return Ok(false);
  };
  let Some(Operand::Value(value)) = operand(ir, *right, view, param_li) else {
    return Ok(false);
  };
  let Some(kind) = view.col_ty(slot) else {
    return Ok(false);
  };
  // An owning lane has no contiguous slice; fall back to the scalar evaluator
  // instead of reading missing cells as zero.
  if !lane_matches(view, slot, kind) {
    return Ok(false);
  }
  match kind {
    SqlType::Int4 if matches!(op, BinaryOp::Add | BinaryOp::Sub) => {
      // Only an `int4` constant keeps the result type and width identical to
      // the scalar operator; a wider constant widens the scalar result.
      let Datum::Int4(constant) = value else {
        return Ok(false);
      };
      let Some(lane) = view.i32_lane(slot) else {
        return Ok(false);
      };
      project_i32(view, slot, lane, constant, *op, sink).map(|()| true)
    }
    SqlType::Float4 => {
      // A `float8` or integer constant would promote the scalar result to
      // `float8`; only `float4` preserves the projected type.
      let Datum::Float4(constant) = value else {
        return Ok(false);
      };
      let Some(lane) = view.f32_lane(slot) else {
        return Ok(false);
      };
      project_f32(view, slot, lane, constant, *op, sink).map(|()| true)
    }
    SqlType::Float8 => {
      let Some(constant) = const_f64(value) else {
        return Ok(false);
      };
      let Some(lane) = view.f64_lane(slot) else {
        return Ok(false);
      };
      project_f64(view, slot, lane, constant, *op, sink).map(|()| true)
    }
    _ => Ok(false),
  }
}

/// One contiguous SIMD input lane together with its column metadata.
struct LaneInput<'a, V: ColumnView, T> {
  /// Batch view.
  view: &'a V,
  /// Column slot.
  col: usize,
  /// Contiguous values indexed by physical row.
  lane: &'a [T],
}

impl<V: ColumnView, T: Copy> LaneInput<'_, V, T> {
  /// Reads one logical row through the view's physical row mapping.
  fn value(&self, row: usize) -> Result<T> {
    self
      .lane
      .get(physical(self.view, row))
      .copied()
      .ok_or(Error::InvalidArgument("missing SIMD projection lane value"))
  }

  /// Whether the logical cell is SQL `NULL`.
  fn is_null(&self, row: usize) -> bool {
    self.view.is_null(self.col, row)
  }

  /// Whether the input is dense and carries no null bitmap.
  fn is_null_free(&self) -> bool {
    self.view.is_dense() && self.view.null_word_li(self.col).is_none()
  }

  /// Number of logical rows.
  fn row_len(&self) -> usize {
    self.view.row_len()
  }
}

/// Checks one finite overflow or multiplication underflow, matching the
/// scalar floating-point evaluator.
fn check_float_result(left: f64, constant: f64, result: f64, op: BinaryOp) -> Result<()> {
  if result.is_infinite() && left.is_finite() && constant.is_finite() {
    return Err(Error::NumericOutOfRange("floating point overflow"));
  }
  if op == BinaryOp::Mul && result == 0.0 && left != 0.0 && constant != 0.0 {
    return Err(Error::NumericOutOfRange("floating point underflow"));
  }
  Ok(())
}

/// Projects `int4 column +/- constant` through a widening SIMD lane.
fn project_i32<V: ColumnView, S: ColumnSink>(
  view: &V,
  col: usize,
  lane: &[i32],
  constant: i32,
  op: BinaryOp,
  sink: &mut S,
) -> Result<()> {
  let level = Level::new();
  let input = LaneInput { view, col, lane };
  dispatch!(level, simd => project_i32_block(simd, &input, constant, op, sink))
}

/// SIMD widening arithmetic, four lanes at a time.
///
/// A dense, null-free column writes each lane block through one slice call; a
/// nullable or sparse column still uses the same vector arithmetic but emits
/// each cell so `NULL` stays aligned with its row. No temporary owning vector
/// is allocated either way.
fn project_i32_block<S: Simd, V: ColumnView, K: ColumnSink>(
  simd: S,
  input: &LaneInput<'_, V, i32>,
  constant: i32,
  op: BinaryOp,
  sink: &mut K,
) -> Result<()> {
  let lane_len = i64x4::<S>::LEN;
  let row_len = input.row_len();
  let null_free = input.is_null_free();
  let mut row = 0;
  while row + lane_len <= row_len {
    let mut left = [0_i64; 16];
    for (index, slot) in left.iter_mut().take(lane_len).enumerate() {
      *slot = i64::from(input.value(row + index)?);
    }
    let vector = i64x4::from_slice(simd, &left[..lane_len]);
    let constant = i64x4::splat(simd, i64::from(constant));
    let result = match op {
      BinaryOp::Sub => vector - constant,
      _ => vector + constant,
    };
    if null_free {
      let mut out = [0_i32; 16];
      for (slot, value) in out.iter_mut().zip(result.to_array()) {
        *slot = i32::try_from(value).map_err(|_| Error::NumericOutOfRange("arithmetic"))?;
      }
      sink.push_i32_slice(&out[..lane_len])?;
    } else {
      for (index, value) in result.to_array().into_iter().enumerate() {
        if input.is_null(row + index) {
          sink.push_null()?;
        } else {
          sink
            .push_i32(i32::try_from(value).map_err(|_| Error::NumericOutOfRange("arithmetic"))?)?;
        }
      }
    }
    row += lane_len;
  }
  while row < row_len {
    if input.is_null(row) {
      sink.push_null()?;
    } else {
      let left = input.value(row)?;
      let value = match op {
        BinaryOp::Sub => i64::from(left) - i64::from(constant),
        _ => i64::from(left) + i64::from(constant),
      };
      sink.push_i32(i32::try_from(value).map_err(|_| Error::NumericOutOfRange("arithmetic"))?)?;
    }
    row += 1;
  }
  Ok(())
}

/// Projects `float4` arithmetic.
fn project_f32<V: ColumnView, S: ColumnSink>(
  view: &V,
  col: usize,
  lane: &[f32],
  constant: f32,
  op: BinaryOp,
  sink: &mut S,
) -> Result<()> {
  let level = Level::new();
  let input = LaneInput { view, col, lane };
  dispatch!(level, simd => project_f32_block(simd, &input, constant, op, sink))
}

/// SIMD `float4` arithmetic, eight lanes at a time.
fn project_f32_block<S: Simd, V: ColumnView, K: ColumnSink>(
  simd: S,
  input: &LaneInput<'_, V, f32>,
  constant: f32,
  op: BinaryOp,
  sink: &mut K,
) -> Result<()> {
  let lane_len = f32x8::<S>::LEN;
  let row_len = input.row_len();
  let null_free = input.is_null_free();
  let constant_vec = f32x8::splat(simd, constant);
  let zero = f32x8::splat(simd, 0.0);
  let mut row = 0;
  while row + lane_len <= row_len {
    let mut left = [0.0_f32; 16];
    for (index, slot) in left.iter_mut().take(lane_len).enumerate() {
      *slot = input.value(row + index)?;
    }
    let vector = f32x8::from_slice(simd, &left[..lane_len]);
    let result = match op {
      BinaryOp::Sub => vector - constant_vec,
      BinaryOp::Mul => vector * constant_vec,
      _ => vector + constant_vec,
    };
    let values = result.to_array();
    let mut bad_bits = 0_u64;
    if constant.is_finite() {
      bad_bits |= (result.is_infinite() & vector.is_finite()).to_bitmask();
    }
    if op == BinaryOp::Mul && constant != 0.0 {
      bad_bits |= (result.simd_eq(zero) & vector.simd_ne(zero)).to_bitmask();
    }
    let mut bits = bad_bits;
    while bits != 0 {
      let index = bits.trailing_zeros() as usize;
      bits &= bits - 1;
      if input.is_null(row + index) {
        continue;
      }
      check_float_result(
        f64::from(left[index]),
        f64::from(constant),
        f64::from(values[index]),
        op,
      )?;
    }
    if null_free {
      sink.push_f32_slice(&values[..lane_len])?;
    } else {
      for (index, value) in values.into_iter().enumerate() {
        if input.is_null(row + index) {
          sink.push_null()?;
        } else {
          sink.push_f32(value)?;
        }
      }
    }
    row += lane_len;
  }
  while row < row_len {
    if input.is_null(row) {
      sink.push_null()?;
    } else {
      let left = input.value(row)?;
      let value = match op {
        BinaryOp::Sub => left - constant,
        BinaryOp::Mul => left * constant,
        _ => left + constant,
      };
      check_float_result(
        f64::from(left),
        f64::from(constant),
        f64::from(value),
        op,
      )?;
      sink.push_f32(value)?;
    }
    row += 1;
  }
  Ok(())
}

/// Projects `float8` arithmetic.
fn project_f64<V: ColumnView, S: ColumnSink>(
  view: &V,
  col: usize,
  lane: &[f64],
  constant: f64,
  op: BinaryOp,
  sink: &mut S,
) -> Result<()> {
  let level = Level::new();
  let input = LaneInput { view, col, lane };
  dispatch!(level, simd => project_f64_block(simd, &input, constant, op, sink))
}

/// SIMD `float8` arithmetic, four lanes at a time.
fn project_f64_block<S: Simd, V: ColumnView, K: ColumnSink>(
  simd: S,
  input: &LaneInput<'_, V, f64>,
  constant: f64,
  op: BinaryOp,
  sink: &mut K,
) -> Result<()> {
  let lane_len = f64x4::<S>::LEN;
  let row_len = input.row_len();
  let null_free = input.is_null_free();
  let constant_vec = f64x4::splat(simd, constant);
  let zero = f64x4::splat(simd, 0.0);
  let mut row = 0;
  while row + lane_len <= row_len {
    let mut left = [0.0_f64; 16];
    for (index, slot) in left.iter_mut().take(lane_len).enumerate() {
      *slot = input.value(row + index)?;
    }
    let vector = f64x4::from_slice(simd, &left[..lane_len]);
    let result = match op {
      BinaryOp::Sub => vector - constant_vec,
      BinaryOp::Mul => vector * constant_vec,
      _ => vector + constant_vec,
    };
    let values = result.to_array();
    let mut bad_bits = 0_u64;
    if constant.is_finite() {
      bad_bits |= (result.is_infinite() & vector.is_finite()).to_bitmask();
    }
    if op == BinaryOp::Mul && constant != 0.0 {
      bad_bits |= (result.simd_eq(zero) & vector.simd_ne(zero)).to_bitmask();
    }
    let mut bits = bad_bits;
    while bits != 0 {
      let index = bits.trailing_zeros() as usize;
      bits &= bits - 1;
      if input.is_null(row + index) {
        continue;
      }
      check_float_result(left[index], constant, values[index], op)?;
    }
    if null_free {
      sink.push_f64_slice(&values[..lane_len])?;
    } else {
      for (index, value) in values.into_iter().enumerate() {
        if input.is_null(row + index) {
          sink.push_null()?;
        } else {
          sink.push_f64(value)?;
        }
      }
    }
    row += lane_len;
  }
  while row < row_len {
    if input.is_null(row) {
      sink.push_null()?;
    } else {
      let left = input.value(row)?;
      let value = match op {
        BinaryOp::Sub => left - constant,
        BinaryOp::Mul => left * constant,
        _ => left + constant,
      };
      check_float_result(left, constant, value, op)?;
      sink.push_f64(value)?;
    }
    row += 1;
  }
  Ok(())
}
