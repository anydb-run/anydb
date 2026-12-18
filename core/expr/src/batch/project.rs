//! Vectorized arithmetic projection over a column view.

use anydb_base::{ColumnView, Datum, SqlType};
use fearless_simd::{Level, Simd, dispatch, f32x8, f64x4, i64x4, prelude::*};

use super::simd::{Operand, const_f32, const_f64, const_i32, operand, physical};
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
  match kind {
    SqlType::Int4 if matches!(op, BinaryOp::Add | BinaryOp::Sub) => {
      let Some(constant) = const_i32(value) else {
        return Ok(false);
      };
      project_i32(view, slot, constant, *op, sink).map(|()| true)
    }
    SqlType::Float4 => {
      let Some(constant) = const_f32(value) else {
        return Ok(false);
      };
      project_f32(view, slot, constant, *op, sink).map(|()| true)
    }
    SqlType::Float8 => {
      let Some(constant) = const_f64(value) else {
        return Ok(false);
      };
      project_f64(view, slot, constant, *op, sink).map(|()| true)
    }
    _ => Ok(false),
  }
}

/// Projects `int4 column +/- constant` through a widening SIMD lane.
fn project_i32<V: ColumnView, S: ColumnSink>(
  view: &V,
  col: usize,
  constant: i32,
  op: BinaryOp,
  sink: &mut S,
) -> Result<()> {
  let level = Level::new();
  dispatch!(level, simd => project_i32_block(simd, view, col, constant, op, sink))
}

/// SIMD widening arithmetic, four lanes at a time.
///
/// A dense, null-free column writes each lane block through one slice call; a
/// nullable or sparse column still uses the same vector arithmetic but emits
/// each cell so `NULL` stays aligned with its row. No temporary owning vector
/// is allocated either way.
fn project_i32_block<S: Simd, V: ColumnView, K: ColumnSink>(
  simd: S,
  view: &V,
  col: usize,
  constant: i32,
  op: BinaryOp,
  sink: &mut K,
) -> Result<()> {
  let lane_len = i64x4::<S>::LEN;
  let row_len = view.row_len();
  let lane = view.i32_lane(col);
  let null_free = view.is_dense() && view.null_word_li(col).is_none();
  let mut row = 0;
  while row + lane_len <= row_len {
    let mut left = [0_i64; 16];
    for (index, slot) in left.iter_mut().take(lane_len).enumerate() {
      let value = lane
        .filter(|_| view.is_dense())
        .and_then(|lane| lane.get(row + index).copied())
        .or_else(|| view.i32_at(col, physical(view, row + index)))
        .unwrap_or(0);
      *slot = i64::from(value);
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
        if view.is_null(col, row + index) {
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
    if view.is_null(col, row) {
      sink.push_null()?;
    } else {
      let left = view.i32_at(col, physical(view, row)).unwrap_or(0);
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
  constant: f32,
  op: BinaryOp,
  sink: &mut S,
) -> Result<()> {
  let level = Level::new();
  dispatch!(level, simd => project_f32_block(simd, view, col, constant, op, sink))
}

/// SIMD `float4` arithmetic, eight lanes at a time.
fn project_f32_block<S: Simd, V: ColumnView, K: ColumnSink>(
  simd: S,
  view: &V,
  col: usize,
  constant: f32,
  op: BinaryOp,
  sink: &mut K,
) -> Result<()> {
  let lane_len = f32x8::<S>::LEN;
  let row_len = view.row_len();
  let lane = view.f32_lane(col);
  let null_free = view.is_dense() && view.null_word_li(col).is_none();
  let mut row = 0;
  while row + lane_len <= row_len {
    let mut left = [0.0_f32; 16];
    for (index, slot) in left.iter_mut().take(lane_len).enumerate() {
      *slot = lane
        .filter(|_| view.is_dense())
        .and_then(|lane| lane.get(row + index).copied())
        .or_else(|| view.f32_at(col, physical(view, row + index)))
        .unwrap_or(0.0);
    }
    let vector = f32x8::from_slice(simd, &left[..lane_len]);
    let constant = f32x8::splat(simd, constant);
    let result = match op {
      BinaryOp::Sub => vector - constant,
      BinaryOp::Mul => vector * constant,
      _ => vector + constant,
    };
    if null_free {
      sink.push_f32_slice(&result.to_array()[..lane_len])?;
    } else {
      for (index, value) in result.to_array().into_iter().enumerate() {
        if view.is_null(col, row + index) {
          sink.push_null()?;
        } else {
          sink.push_f32(value)?;
        }
      }
    }
    row += lane_len;
  }
  while row < row_len {
    if view.is_null(col, row) {
      sink.push_null()?;
    } else {
      let left = view.f32_at(col, physical(view, row)).unwrap_or(0.0);
      sink.push_f32(match op {
        BinaryOp::Sub => left - constant,
        BinaryOp::Mul => left * constant,
        _ => left + constant,
      })?;
    }
    row += 1;
  }
  Ok(())
}

/// Projects `float8` arithmetic.
fn project_f64<V: ColumnView, S: ColumnSink>(
  view: &V,
  col: usize,
  constant: f64,
  op: BinaryOp,
  sink: &mut S,
) -> Result<()> {
  let level = Level::new();
  dispatch!(level, simd => project_f64_block(simd, view, col, constant, op, sink))
}

/// SIMD `float8` arithmetic, four lanes at a time.
fn project_f64_block<S: Simd, V: ColumnView, K: ColumnSink>(
  simd: S,
  view: &V,
  col: usize,
  constant: f64,
  op: BinaryOp,
  sink: &mut K,
) -> Result<()> {
  let lane_len = f64x4::<S>::LEN;
  let row_len = view.row_len();
  let lane = view.f64_lane(col);
  let null_free = view.is_dense() && view.null_word_li(col).is_none();
  let mut row = 0;
  while row + lane_len <= row_len {
    let mut left = [0.0_f64; 16];
    for (index, slot) in left.iter_mut().take(lane_len).enumerate() {
      *slot = lane
        .filter(|_| view.is_dense())
        .and_then(|lane| lane.get(row + index).copied())
        .or_else(|| view.f64_at(col, physical(view, row + index)))
        .unwrap_or(0.0);
    }
    let vector = f64x4::from_slice(simd, &left[..lane_len]);
    let constant = f64x4::splat(simd, constant);
    let result = match op {
      BinaryOp::Sub => vector - constant,
      BinaryOp::Mul => vector * constant,
      _ => vector + constant,
    };
    if null_free {
      sink.push_f64_slice(&result.to_array()[..lane_len])?;
    } else {
      for (index, value) in result.to_array().into_iter().enumerate() {
        if view.is_null(col, row + index) {
          sink.push_null()?;
        } else {
          sink.push_f64(value)?;
        }
      }
    }
    row += lane_len;
  }
  while row < row_len {
    if view.is_null(col, row) {
      sink.push_null()?;
    } else {
      let left = view.f64_at(col, physical(view, row)).unwrap_or(0.0);
      sink.push_f64(match op {
        BinaryOp::Sub => left - constant,
        BinaryOp::Mul => left * constant,
        _ => left + constant,
      })?;
    }
    row += 1;
  }
  Ok(())
}
