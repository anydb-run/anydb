//! SIMD lanes for integer filters and projections.

use anydb_base::{BatchChunk, ColumnChunk, Datum, OwnedDatum, SqlType};
use fearless_simd::{Level, Simd, dispatch, i32x4, i64x2, prelude::*};

use super::{WORD_BIT, set_bit, word_len};
use crate::{
  error::{Error, Result},
  eval::{EvalPolicy, MAX_FRAME},
  ir::{BinaryOp, ExprId, ExprIr, ExprNode},
};

/// One operand of a SIMD comparison.
enum Operand<'a> {
  /// A fixed-width column slot.
  Column(usize),
  /// A literal or parameter value.
  Value(Datum<'a>),
}

/// Everything one SIMD comparison needs.
struct SimdJob<'a> {
  /// Column kind, either `int4` or `int8`.
  kind: SqlType,
  /// Raw native-endian bytes of the left column.
  left_raw: &'a [u8],
  /// Raw native-endian bytes of the right column, if it is a column.
  right_raw: Option<&'a [u8]>,
  /// Constant right operand, if it is a value.
  right_const: Option<i64>,
  /// Left column, for null bits.
  left_col: &'a ColumnChunk,
  /// Right column, for null bits.
  right_col: Option<&'a ColumnChunk>,
  /// Comparison operator.
  op: BinaryOp,
  /// Number of rows.
  row_len: usize,
}

/// Everything one SIMD `int4` projection needs.
struct ProjectJob<'a> {
  /// Raw native-endian bytes of the column.
  raw: &'a [u8],
  /// Column, for null bits.
  col: &'a ColumnChunk,
  /// Constant right operand.
  constant: i32,
  /// Either addition or subtraction.
  op: BinaryOp,
  /// Number of rows.
  row_len: usize,
}

/// Tries a SIMD `int4 +/- constant` projection; `None` means fall back.
pub(super) fn try_simd_project<'a>(
  ir: &ExprIr<'_>,
  root: ExprId,
  batch: &BatchChunk,
  param_li: &[Datum<'a>],
  policy: EvalPolicy,
) -> Option<Result<Vec<OwnedDatum>>> {
  // Saturating dialects clamp on overflow, which the widening SIMD path would
  // instead report as an error; leave those batches to the scalar evaluator.
  if policy.overflow_saturate {
    return None;
  }
  let ExprNode::Binary { op, left, right } = ir.node(root)? else {
    return None;
  };
  if !matches!(op, BinaryOp::Add | BinaryOp::Sub) {
    return None;
  }
  let Operand::Column(slot) = operand(ir, *left, batch, param_li)? else {
    return None;
  };
  let Operand::Value(value) = operand(ir, *right, batch, param_li)? else {
    return None;
  };
  let Datum::Int4(constant) = value else {
    return None;
  };
  let column = batch.column(slot)?;
  if column.kind() != SqlType::Int4 {
    return None;
  }
  let job = ProjectJob {
    raw: column.as_slice(),
    col: column,
    constant,
    op: *op,
    row_len: batch.row_len(),
  };
  Some(run_simd_project(&job))
}

/// Runs a SIMD projection at the best level available.
fn run_simd_project(job: &ProjectJob<'_>) -> Result<Vec<OwnedDatum>> {
  let mut out = Vec::with_capacity(job.row_len);
  let level = Level::new();
  dispatch!(level, simd => project_job(simd, job, &mut out))?;
  Ok(out)
}

/// SIMD projection body, generic over the backend.
fn project_job<S: Simd>(simd: S, job: &ProjectJob<'_>, out: &mut Vec<OwnedDatum>) -> Result<()> {
  let lane_len = i64x2::<S>::LEN;
  let mut row = 0;
  while row + lane_len <= job.row_len {
    let mut left = [0_i64; 2];
    for (lane, slot) in left.iter_mut().enumerate() {
      *slot = i64::from(read_i32(job.raw, row + lane));
    }
    let left_vector = i64x2::from_slice(simd, &left);
    let right = i64x2::splat(simd, i64::from(job.constant));
    let result = match job.op {
      BinaryOp::Sub => left_vector - right,
      _ => left_vector + right,
    };
    for (lane, value) in result.to_array().iter().enumerate() {
      out.push(project_value(job.col, row + lane, *value)?);
    }
    row += lane_len;
  }
  while row < job.row_len {
    let value = i64::from(read_i32(job.raw, row));
    let result = match job.op {
      BinaryOp::Sub => value - i64::from(job.constant),
      _ => value + i64::from(job.constant),
    };
    out.push(project_value(job.col, row, result)?);
    row += 1;
  }
  Ok(())
}

/// Narrows one projected `int4` result, preserving nulls.
fn project_value(col: &ColumnChunk, row: usize, value: i64) -> Result<OwnedDatum> {
  if col.is_null(row) {
    return Ok(OwnedDatum::Null);
  }
  let value = i32::try_from(value).map_err(|_| Error::NumericOutOfRange("arithmetic"))?;
  Ok(OwnedDatum::Int4(value))
}

/// Tries the SIMD path; `None` means the shape is unsupported.
///
/// The single traversal both type-checks the shape and builds the mask, so an
/// unsupported operator costs one visit instead of a separate pre-pass.
pub(super) fn try_simd_mask<'a>(
  ir: &ExprIr<'_>,
  root: ExprId,
  batch: &BatchChunk,
  param_li: &[Datum<'a>],
) -> Result<Option<Vec<u64>>> {
  simd_mask(ir, root, batch, param_li, 0)
}

/// Computes one SIMD mask, sharing buffers in place.
fn simd_mask<'a>(
  ir: &ExprIr<'_>,
  root: ExprId,
  batch: &BatchChunk,
  param_li: &[Datum<'a>],
  depth: usize,
) -> Result<Option<Vec<u64>>> {
  if depth > MAX_FRAME {
    return Ok(None);
  }
  let Some(node) = ir.node(root) else {
    return Ok(None);
  };
  match node {
    ExprNode::Binary { op, left, right } if is_comparison(*op) => {
      let Some(left) = operand(ir, *left, batch, param_li) else {
        return Ok(None);
      };
      let Some(right) = operand(ir, *right, batch, param_li) else {
        return Ok(None);
      };
      simd_compare(batch, left, right, *op)
    }
    ExprNode::And(left, right) | ExprNode::Or(left, right) => {
      let Some(mut left_mask) = simd_mask(ir, *left, batch, param_li, depth + 1)? else {
        return Ok(None);
      };
      let Some(right_mask) = simd_mask(ir, *right, batch, param_li, depth + 1)? else {
        return Ok(None);
      };
      let and = matches!(node, ExprNode::And(..));
      for (word, other) in left_mask.iter_mut().zip(right_mask) {
        if and {
          *word &= other;
        } else {
          *word |= other;
        }
      }
      Ok(Some(left_mask))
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
fn operand<'a>(
  ir: &ExprIr<'_>,
  id: ExprId,
  batch: &BatchChunk,
  param_li: &[Datum<'a>],
) -> Option<Operand<'a>> {
  match ir.node(id)? {
    ExprNode::Column(slot) => {
      let slot = usize::try_from(*slot).ok()?;
      (slot < batch.col_len()).then_some(Operand::Column(slot))
    }
    ExprNode::Param(slot) => param_li.get(*slot as usize).copied().map(Operand::Value),
    node => literal(node).map(Operand::Value),
  }
}

/// Converts a literal node into a datum.
fn literal(node: &ExprNode) -> Option<Datum<'static>> {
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
    ExprNode::Int128(value) => Datum::Int128(value.get()),
    ExprNode::Uint128(value) => Datum::Uint128(value.get()),
    ExprNode::Float4(value) => Datum::Float4(*value),
    ExprNode::Float8(value) => Datum::Float8(*value),
    ExprNode::Text(value) => Datum::Text(value),
    ExprNode::Bytea(value) => Datum::Bytea(value),
    _ => return None,
  };
  Some(value)
}

/// Builds a SIMD mask for one comparison, or falls back to the scalar path.
fn simd_compare<'a>(
  batch: &'a BatchChunk,
  left: Operand<'a>,
  right: Operand<'a>,
  op: BinaryOp,
) -> Result<Option<Vec<u64>>> {
  let (column, value, swapped) = match (left, right) {
    (Operand::Column(slot), Operand::Value(value)) => (slot, value, false),
    (Operand::Value(value), Operand::Column(slot)) => (slot, value, true),
    (Operand::Column(left), Operand::Column(right)) => {
      let left_col = batch
        .column(left)
        .ok_or(Error::BadColumn(u32::try_from(left).unwrap_or(u32::MAX)))?;
      let right_col = batch
        .column(right)
        .ok_or(Error::BadColumn(u32::try_from(right).unwrap_or(u32::MAX)))?;
      if left_col.kind() != right_col.kind() {
        return Ok(None);
      }
      let Some(kind) = simd_kind(left_col.kind()) else {
        return Ok(None);
      };
      let job = SimdJob {
        kind,
        left_raw: left_col.as_slice(),
        right_raw: Some(right_col.as_slice()),
        right_const: None,
        left_col,
        right_col: Some(right_col),
        op,
        row_len: batch.row_len(),
      };
      return run_simd(&job).map(Some);
    }
    (Operand::Value(_), Operand::Value(_)) => return Ok(None),
  };
  let column = batch
    .column(column)
    .ok_or(Error::BadColumn(u32::try_from(column).unwrap_or(u32::MAX)))?;
  let Some(kind) = simd_kind(column.kind()) else {
    return Ok(None);
  };
  if value.is_null() {
    return Ok(Some(vec![0_u64; word_len(batch.row_len())]));
  }
  let Some(constant) = const_i64(value) else {
    return Ok(None);
  };
  if kind == SqlType::Int4 && i32::try_from(constant).is_err() {
    return Ok(None);
  }
  let op = if swapped { mirror(op) } else { op };
  let job = SimdJob {
    kind,
    left_raw: column.as_slice(),
    right_raw: None,
    right_const: Some(constant),
    left_col: column,
    right_col: None,
    op,
    row_len: batch.row_len(),
  };
  run_simd(&job).map(Some)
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
const fn simd_kind(kind: SqlType) -> Option<SqlType> {
  match kind {
    SqlType::Int4 | SqlType::Int8 => Some(kind),
    _ => None,
  }
}

/// Extracts a constant integer that fits `i64`.
fn const_i64(datum: Datum<'_>) -> Option<i64> {
  match datum {
    Datum::Int1(value) => Some(value as i64),
    Datum::Int2(value) => Some(value as i64),
    Datum::Int4(value) => Some(value as i64),
    Datum::Int8(value) => Some(value),
    Datum::Uint1(value) => Some(value as i64),
    Datum::Uint2(value) => Some(value as i64),
    Datum::Uint4(value) => Some(value as i64),
    Datum::Uint8(value) => i64::try_from(value).ok(),
    _ => None,
  }
}

/// Runs a SIMD job at the best level available.
fn run_simd(job: &SimdJob<'_>) -> Result<Vec<u64>> {
  let mut mask = vec![0_u64; word_len(job.row_len)];
  let level = Level::new();
  dispatch!(level, simd => simd_job(simd, job, &mut mask))?;
  Ok(mask)
}

/// SIMD comparison body, generic over the backend.
fn simd_job<S: Simd>(simd: S, job: &SimdJob<'_>, mask: &mut [u64]) -> Result<()> {
  match job.kind {
    SqlType::Int4 => compare_i32(simd, job, mask),
    SqlType::Int8 => compare_i64(simd, job, mask),
    _ => Err(Error::InvalidArgument("unsupported SIMD column type")),
  }
}

/// `int4` comparison, four lanes at a time.
fn compare_i32<S: Simd>(simd: S, job: &SimdJob<'_>, mask: &mut [u64]) -> Result<()> {
  let lane_len = i32x4::<S>::LEN;
  let mut row = 0;
  while row + lane_len <= job.row_len {
    let mut left = [0_i32; 4];
    for (lane, slot) in left.iter_mut().enumerate() {
      *slot = read_i32(job.left_raw, row + lane);
    }
    let left_vector = i32x4::from_slice(simd, &left);
    let comparison = if let Some(constant) = job.right_const {
      let constant = i32::try_from(constant).map_err(|_| out_of_range())?;
      apply_i32(left_vector, i32x4::splat(simd, constant), job.op)
    } else {
      let right_raw = job
        .right_raw
        .ok_or(Error::InvalidArgument("missing right operand"))?;
      let mut right = [0_i32; 4];
      for (lane, slot) in right.iter_mut().enumerate() {
        *slot = read_i32(right_raw, row + lane);
      }
      apply_i32(left_vector, i32x4::from_slice(simd, &right), job.op)
    };
    let mut bit = comparison.to_bitmask() & low_mask(lane_len);
    bit &= valid_mask(job, row, lane_len);
    write_mask(mask, row, bit, lane_len);
    row += lane_len;
  }
  let right_slice = job.right_raw;
  while row < job.row_len {
    if !row_is_null(job, row) {
      let left = read_i32(job.left_raw, row);
      let right = match (job.right_const, right_slice) {
        (Some(value), _) => value,
        (None, Some(raw)) => i64::from(read_i32(raw, row)),
        (None, None) => return Err(Error::InvalidArgument("missing right operand")),
      };
      if compare_i64_scalar(job.op, i64::from(left), right) {
        set_bit(mask, row);
      }
    }
    row += 1;
  }
  Ok(())
}

/// `int8` comparison, two lanes at a time.
fn compare_i64<S: Simd>(simd: S, job: &SimdJob<'_>, mask: &mut [u64]) -> Result<()> {
  let lane_len = i64x2::<S>::LEN;
  let mut row = 0;
  while row + lane_len <= job.row_len {
    let mut left = [0_i64; 2];
    for (lane, slot) in left.iter_mut().enumerate() {
      *slot = read_i64(job.left_raw, row + lane);
    }
    let left_vector = i64x2::from_slice(simd, &left);
    let comparison = if let Some(constant) = job.right_const {
      apply_i64(left_vector, i64x2::splat(simd, constant), job.op)
    } else {
      let right_raw = job
        .right_raw
        .ok_or(Error::InvalidArgument("missing right operand"))?;
      let mut right = [0_i64; 2];
      for (lane, slot) in right.iter_mut().enumerate() {
        *slot = read_i64(right_raw, row + lane);
      }
      apply_i64(left_vector, i64x2::from_slice(simd, &right), job.op)
    };
    let mut bit = comparison.to_bitmask() & low_mask(lane_len);
    bit &= valid_mask(job, row, lane_len);
    write_mask(mask, row, bit, lane_len);
    row += lane_len;
  }
  let right_slice = job.right_raw;
  while row < job.row_len {
    if !row_is_null(job, row) {
      let left = read_i64(job.left_raw, row);
      let right = match (job.right_const, right_slice) {
        (Some(value), _) => value,
        (None, Some(raw)) => read_i64(raw, row),
        (None, None) => return Err(Error::InvalidArgument("missing right operand")),
      };
      if compare_i64_scalar(job.op, left, right) {
        set_bit(mask, row);
      }
    }
    row += 1;
  }
  Ok(())
}

/// Applies one operator to `i32` vectors.
fn apply_i32<S: Simd>(left: i32x4<S>, right: i32x4<S>, op: BinaryOp) -> fearless_simd::mask32x4<S> {
  match op {
    BinaryOp::Eq => left.simd_eq(right),
    BinaryOp::Ne => left.simd_ne(right),
    BinaryOp::Lt => left.simd_lt(right),
    BinaryOp::Le => left.simd_le(right),
    BinaryOp::Gt => left.simd_gt(right),
    _ => left.simd_ge(right),
  }
}

/// Applies one operator to `i64` vectors.
fn apply_i64<S: Simd>(left: i64x2<S>, right: i64x2<S>, op: BinaryOp) -> fearless_simd::mask64x2<S> {
  match op {
    BinaryOp::Eq => left.simd_eq(right),
    BinaryOp::Ne => left.simd_ne(right),
    BinaryOp::Lt => left.simd_lt(right),
    BinaryOp::Le => left.simd_le(right),
    BinaryOp::Gt => left.simd_gt(right),
    _ => left.simd_ge(right),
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

/// Reads one native-endian `int4`.
fn read_i32(raw: &[u8], row: usize) -> i32 {
  let offset = row * 4;
  let word: [u8; 4] = raw[offset..offset + 4].try_into().unwrap_or_default();
  i32::from_ne_bytes(word)
}

/// Reads one native-endian `int8`.
fn read_i64(raw: &[u8], row: usize) -> i64 {
  let offset = row * 8;
  let word: [u8; 8] = raw[offset..offset + 8].try_into().unwrap_or_default();
  i64::from_ne_bytes(word)
}

/// Whether a SIMD lane is null on either side.
fn row_is_null(job: &SimdJob<'_>, row: usize) -> bool {
  job.left_col.is_null(row) || job.right_col.is_some_and(|column| column.is_null(row))
}

/// Mask of valid (non-null) lanes in one block.
fn valid_mask(job: &SimdJob<'_>, row: usize, lane_len: usize) -> u64 {
  let mut valid = low_mask(lane_len);
  for lane in 0..lane_len {
    if row_is_null(job, row + lane) {
      valid &= !(1_u64 << lane);
    }
  }
  valid
}

/// Low `lanes` bits set.
const fn low_mask(lane_len: usize) -> u64 {
  if lane_len >= WORD_BIT {
    u64::MAX
  } else {
    (1_u64 << lane_len) - 1
  }
}

/// Writes block bits into the word mask.
fn write_mask(mask: &mut [u64], row: usize, bit: u64, lane_len: usize) {
  let word = row / WORD_BIT;
  let shift = row % WORD_BIT;
  mask[word] |= bit << shift;
  if shift + lane_len > WORD_BIT {
    mask[word + 1] |= bit >> (WORD_BIT - shift);
  }
}

/// Maps a SIMD overflow into the shared numeric error.
pub(super) fn out_of_range() -> Error {
  Error::NumericOutOfRange("comparison constant")
}
