//! Columnar micro-batch evaluator.
//!
//! Filters on fixed-width integer columns are compared with `fearless_simd`
//! lanes; every other shape falls back to the shared single-row evaluator so
//! both paths always agree. The result is written into [`SelVec`].

use anydb_base::{BatchChunk, ColumnChunk, Datum, OwnedDatum, SelVec, SqlType};
use fearless_simd::{Level, Simd, dispatch, i32x4, i64x2, prelude::*};
use smallvec::SmallVec;

use crate::{
  error::{Error, Result},
  eval::{EvalCtx, EvalPolicy, MAX_FRAME, eval_row, type_name},
  ir::{BinaryOp, ExprId, ExprIr, ExprNode},
  scratch::Scratch,
};

/// Bits in one selection word.
const WORD_BIT: usize = 64;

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
  let mut mask = match try_simd_mask(ir, root, batch, param_li)? {
    Some(mask) => mask,
    None => scalar_filter_mask(ir, root, batch, param_li, policy)?,
  };
  // `All` needs no materialized active mask.
  if !batch.selection().is_all() {
    let active = selection_mask(batch.selection(), row_len);
    for (word, active_word) in mask.iter_mut().zip(&active) {
      *word &= *active_word;
    }
  }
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
    && let Some(precomputed) = try_simd_project(ir, root, batch, param_li)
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
fn referenced_col_mask(ir: &ExprIr<'_>, root: ExprId, col_len: usize) -> Vec<bool> {
  let mut used = vec![false; col_len];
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
    walk_children(node, ir, |child| stack.push(child));
    if let ExprNode::Column(slot) = node
      && let Ok(slot) = usize::try_from(*slot)
      && slot < col_len
    {
      used[slot] = true;
    }
  }
  used
}

/// Visits every child id of one node.
fn walk_children(node: &ExprNode, ir: &ExprIr<'_>, mut visit: impl FnMut(ExprId)) {
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => visit(*arg),
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::NullIf(left, right)
    | ExprNode::IsDistinct { left, right, .. } => {
      visit(*left);
      visit(*right);
    }
    ExprNode::Case { when_li, default } => {
      if let Some(arg_li) = ir.arg_slice(when_li.clone()) {
        for id in arg_li {
          visit(*id);
        }
      }
      visit(*default);
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      if let Some(arg_li) = ir.arg_slice(range.clone()) {
        for id in arg_li {
          visit(*id);
        }
      }
    }
    _ => {}
  }
}

/// Tries a SIMD `int4 +/- constant` projection; `None` means fall back.
fn try_simd_project<'a>(
  ir: &ExprIr<'_>,
  root: ExprId,
  batch: &BatchChunk,
  param_li: &[Datum<'a>],
) -> Option<Result<Vec<Option<i64>>>> {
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
fn run_simd_project(job: &ProjectJob<'_>) -> Result<Vec<Option<i64>>> {
  let mut out = Vec::with_capacity(job.row_len);
  let level = Level::new();
  dispatch!(level, simd => project_job(simd, job, &mut out))?;
  Ok(out)
}

/// SIMD projection body, generic over the backend.
fn project_job<S: Simd>(simd: S, job: &ProjectJob<'_>, out: &mut Vec<Option<i64>>) -> Result<()> {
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
    let value_li = result.to_array();
    for (lane, value) in value_li.iter().enumerate() {
      out.push(if job.col.is_null(row + lane) {
        None
      } else {
        Some(*value)
      });
    }
    row += lane_len;
  }
  while row < job.row_len {
    let value = i64::from(read_i32(job.raw, row));
    let result = match job.op {
      BinaryOp::Sub => value - i64::from(job.constant),
      _ => value + i64::from(job.constant),
    };
    out.push(if job.col.is_null(row) {
      None
    } else {
      Some(result)
    });
    row += 1;
  }
  Ok(())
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
    let value = {
      let ctx = EvalCtx::with_scratch(&col_li, param_li, &scratch).with_policy(policy);
      eval_row(ir, root, &ctx)?.into_owned()
    };
    scratch.reset();
    match value.as_datum() {
      Datum::Bool(true) => set_bit(&mut mask, row),
      Datum::Bool(false) | Datum::Null => {}
      other => {
        return Err(Error::TypeMismatch {
          expected: "bool",
          actual: type_name(other),
        });
      }
    }
  }
  Ok(mask)
}

/// Tries the SIMD path; `None` means the shape is unsupported.
///
/// The shape is checked first without allocating, so an `AND`/`OR` whose right
/// side cannot run in SIMD never pays for the left side.
fn try_simd_mask<'a>(
  ir: &ExprIr<'_>,
  root: ExprId,
  batch: &BatchChunk,
  param_li: &[Datum<'a>],
) -> Result<Option<Vec<u64>>> {
  if !simd_eligible(ir, root, batch, param_li, 0) {
    return Ok(None);
  }
  simd_mask(ir, root, batch, param_li, 0)
}

/// Whether the whole subtree can run on the SIMD path.
fn simd_eligible<'a>(
  ir: &ExprIr<'_>,
  root: ExprId,
  batch: &BatchChunk,
  param_li: &[Datum<'a>],
  depth: usize,
) -> bool {
  if depth > MAX_FRAME {
    return false;
  }
  let Some(node) = ir.node(root) else {
    return false;
  };
  match node {
    ExprNode::Binary { op, left, right } if is_comparison(*op) => {
      let Some(left) = operand(ir, *left, batch, param_li) else {
        return false;
      };
      let Some(right) = operand(ir, *right, batch, param_li) else {
        return false;
      };
      simd_operands_ok(batch, &left, &right)
    }
    ExprNode::And(left, right) | ExprNode::Or(left, right) => {
      simd_eligible(ir, *left, batch, param_li, depth + 1)
        && simd_eligible(ir, *right, batch, param_li, depth + 1)
    }
    _ => false,
  }
}

/// Whether two resolved operands have a SIMD comparator.
fn simd_operands_ok(batch: &BatchChunk, left: &Operand<'_>, right: &Operand<'_>) -> bool {
  match (left, right) {
    (Operand::Column(left), Operand::Column(right)) => {
      let Some(left) = batch.column(*left) else {
        return false;
      };
      let Some(right) = batch.column(*right) else {
        return false;
      };
      left.kind() == right.kind() && simd_kind(left.kind()).is_some()
    }
    (Operand::Column(slot), Operand::Value(value))
    | (Operand::Value(value), Operand::Column(slot)) => {
      let Some(column) = batch.column(*slot) else {
        return false;
      };
      if simd_kind(column.kind()).is_none() {
        return false;
      }
      if value.is_null() {
        return true;
      }
      let Some(constant) = const_i64(*value) else {
        return false;
      };
      column.kind() != SqlType::Int4 || i32::try_from(constant).is_ok()
    }
    (Operand::Value(_), Operand::Value(_)) => false,
  }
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

/// Maps a SIMD overflow into the shared numeric error.
fn out_of_range() -> Error {
  Error::NumericOutOfRange("comparison constant")
}
