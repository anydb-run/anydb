//! Columnar arithmetic operators (`+`, `-`, `*`, `/`, unary `-`) with exact
//! scalar parity for `Int4`, `Int8`, `Float4`, `Float8`, `Dec64`, and `Dec128`.

use anydb_base::SqlDecimal;

use super::{
  tree_buf::{
    BatchCol, BatchScratch, EvalVal, ScalarVal, combine_null_words, copy_null_words, is_bit_set,
    set_bit_idx,
  },
  tree_dec::{
    as_dec_scalar, as_f64_scalar, as_i32_scalar, as_i64_scalar, ensure_null_buf, eval_dec_arith,
    neg_dec64, neg_dec128, read_f64, read_i32, read_i64,
  },
};
use crate::{
  error::{Error, Result},
  eval::EvalPolicy,
  ir::BinaryOp,
};

pub(super) fn eval_neg<'a>(
  val: EvalVal<'a>,
  row_len: usize,
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Result<Option<EvalVal<'a>>> {
  let sat = policy.overflow_saturate;
  match val {
    EvalVal::Scalar(s) => Ok(Some(EvalVal::Scalar(match s {
      ScalarVal::Null => ScalarVal::Null,
      ScalarVal::Int4(v) => ScalarVal::Int4(match v.checked_neg() {
        Some(n) => n,
        None if sat => i32::MAX,
        None => return Err(Error::NumericOutOfRange("integer out of range")),
      }),
      ScalarVal::Int8(v) => ScalarVal::Int8(match v.checked_neg() {
        Some(n) => n,
        None if sat => i64::MAX,
        None => return Err(Error::NumericOutOfRange("integer out of range")),
      }),
      ScalarVal::Float4(v) => ScalarVal::Float4(-v),
      ScalarVal::Float8(v) => ScalarVal::Float8(-v),
      ScalarVal::Dec(c, sc) => {
        let Some(nc) = c.checked_neg() else {
          return Ok(None);
        };
        ScalarVal::Dec(nc, sc)
      }
      _ => return Ok(None),
    }))),
    EvalVal::I32Ref(slice, null) => {
      neg_i32(&slice[..row_len], null, sat, scratch).map(|c| Some(EvalVal::Owned(c)))
    }
    EvalVal::I64Ref(slice, null) => {
      neg_i64(&slice[..row_len], null, sat, scratch).map(|c| Some(EvalVal::Owned(c)))
    }
    EvalVal::F32Ref(slice, null) => {
      let mut out = scratch.take_f32(row_len);
      out.extend(slice[..row_len].iter().map(|&v| -v));
      let null_li = copy_null_words(null, row_len, scratch);
      Ok(Some(EvalVal::Owned(BatchCol::Float4 {
        val_li: out,
        null_li,
      })))
    }
    EvalVal::F64Ref(slice, null) => {
      let mut out = scratch.take_f64(row_len);
      out.extend(slice[..row_len].iter().map(|&v| -v));
      let null_li = copy_null_words(null, row_len, scratch);
      Ok(Some(EvalVal::Owned(BatchCol::Float8 {
        val_li: out,
        null_li,
      })))
    }
    EvalVal::Dec64Ref(slice, scale, null) => {
      Ok(neg_dec64(&slice[..row_len], scale, null, scratch).map(EvalVal::Owned))
    }
    EvalVal::Dec128Ref(slice, scale, null) => {
      Ok(neg_dec128(&slice[..row_len], scale, null, scratch).map(EvalVal::Owned))
    }
    EvalVal::Owned(col) => match col {
      BatchCol::Int4 {
        mut val_li,
        null_li,
      } => {
        for (row, v) in val_li.iter_mut().enumerate() {
          if is_bit_set(&null_li, row) {
            continue;
          }
          *v = match v.checked_neg() {
            Some(n) => n,
            None if sat => i32::MAX,
            None => {
              scratch.put_i32(val_li);
              scratch.put_u64(null_li);
              return Err(Error::NumericOutOfRange("integer out of range"));
            }
          };
        }
        Ok(Some(EvalVal::Owned(BatchCol::Int4 { val_li, null_li })))
      }
      BatchCol::Int8 {
        mut val_li,
        null_li,
      } => {
        for (row, v) in val_li.iter_mut().enumerate() {
          if is_bit_set(&null_li, row) {
            continue;
          }
          *v = match v.checked_neg() {
            Some(n) => n,
            None if sat => i64::MAX,
            None => {
              scratch.put_i64(val_li);
              scratch.put_u64(null_li);
              return Err(Error::NumericOutOfRange("integer out of range"));
            }
          };
        }
        Ok(Some(EvalVal::Owned(BatchCol::Int8 { val_li, null_li })))
      }
      BatchCol::Float4 {
        mut val_li,
        null_li,
      } => {
        for v in &mut val_li {
          *v = -*v;
        }
        Ok(Some(EvalVal::Owned(BatchCol::Float4 { val_li, null_li })))
      }
      BatchCol::Float8 {
        mut val_li,
        null_li,
      } => {
        for v in &mut val_li {
          *v = -*v;
        }
        Ok(Some(EvalVal::Owned(BatchCol::Float8 { val_li, null_li })))
      }
      BatchCol::Dec64 {
        val_li,
        scale,
        null_li,
      } => {
        let mut wide = false;
        for (row, &v) in val_li.iter().enumerate() {
          if !is_bit_set(&null_li, row) && v == i64::MIN {
            wide = true;
            break;
          }
        }
        if !wide {
          let mut out = val_li;
          for (row, v) in out.iter_mut().enumerate() {
            if !is_bit_set(&null_li, row) {
              *v = -*v;
            }
          }
          Ok(Some(EvalVal::Owned(BatchCol::Dec64 {
            val_li: out,
            scale,
            null_li,
          })))
        } else {
          let mut out = scratch.take_i128(val_li.len());
          for (row, &v) in val_li.iter().enumerate() {
            out.push(if is_bit_set(&null_li, row) {
              0
            } else {
              -i128::from(v)
            });
          }
          scratch.put_i64(val_li);
          Ok(Some(EvalVal::Owned(BatchCol::Dec128 {
            val_li: out,
            scale,
            null_li,
          })))
        }
      }
      BatchCol::Dec128 {
        mut val_li,
        scale,
        null_li,
      } => {
        for (row, v) in val_li.iter_mut().enumerate() {
          if is_bit_set(&null_li, row) {
            continue;
          }
          let Some(n) = v.checked_neg() else {
            scratch.put_i128(val_li);
            scratch.put_u64(null_li);
            return Ok(None);
          };
          *v = n;
        }
        Ok(Some(EvalVal::Owned(BatchCol::Dec128 {
          val_li,
          scale,
          null_li,
        })))
      }
      other => {
        other.recycle(scratch);
        Ok(None)
      }
    },
    EvalVal::DateRef(_, _) | EvalVal::TextCol(_) => Ok(None),
  }
}

fn neg_i32(
  src: &[i32],
  null: Option<&[u64]>,
  sat: bool,
  scratch: &mut BatchScratch,
) -> Result<BatchCol> {
  let null_li = copy_null_words(null, src.len(), scratch);
  let mut out = scratch.take_i32(src.len());
  for (row, &v) in src.iter().enumerate() {
    if is_bit_set(&null_li, row) {
      out.push(0);
      continue;
    }
    out.push(match v.checked_neg() {
      Some(n) => n,
      None if sat => i32::MAX,
      None => {
        scratch.put_i32(out);
        scratch.put_u64(null_li);
        return Err(Error::NumericOutOfRange("integer out of range"));
      }
    });
  }
  Ok(BatchCol::Int4 {
    val_li: out,
    null_li,
  })
}

fn neg_i64(
  src: &[i64],
  null: Option<&[u64]>,
  sat: bool,
  scratch: &mut BatchScratch,
) -> Result<BatchCol> {
  let null_li = copy_null_words(null, src.len(), scratch);
  let mut out = scratch.take_i64(src.len());
  for (row, &v) in src.iter().enumerate() {
    if is_bit_set(&null_li, row) {
      out.push(0);
      continue;
    }
    out.push(match v.checked_neg() {
      Some(n) => n,
      None if sat => i64::MAX,
      None => {
        scratch.put_i64(out);
        scratch.put_u64(null_li);
        return Err(Error::NumericOutOfRange("integer out of range"));
      }
    });
  }
  Ok(BatchCol::Int8 {
    val_li: out,
    null_li,
  })
}


#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NumKind {
  Int4,
  Int8,
  Float4,
  Float8,
  Dec,
}

fn num_kind(val: &EvalVal<'_>) -> Option<NumKind> {
  match val {
    EvalVal::I32Ref(_, _) | EvalVal::Owned(BatchCol::Int4 { .. }) => Some(NumKind::Int4),
    EvalVal::I64Ref(_, _) | EvalVal::Owned(BatchCol::Int8 { .. }) => Some(NumKind::Int8),
    EvalVal::F32Ref(_, _) | EvalVal::Owned(BatchCol::Float4 { .. }) => Some(NumKind::Float4),
    EvalVal::F64Ref(_, _) | EvalVal::Owned(BatchCol::Float8 { .. }) => Some(NumKind::Float8),
    EvalVal::Dec64Ref(_, _, _)
    | EvalVal::Dec128Ref(_, _, _)
    | EvalVal::Owned(BatchCol::Dec64 { .. } | BatchCol::Dec128 { .. }) => Some(NumKind::Dec),
    EvalVal::Scalar(s) => match s {
      ScalarVal::Int4(_) => Some(NumKind::Int4),
      ScalarVal::Int8(_) => Some(NumKind::Int8),
      ScalarVal::Float4(_) => Some(NumKind::Float4),
      ScalarVal::Float8(_) => Some(NumKind::Float8),
      ScalarVal::Dec(_, _) => Some(NumKind::Dec),
      _ => None,
    },
    _ => None,
  }
}

fn promote(a: NumKind, b: NumKind) -> NumKind {
  use NumKind::{Dec, Float4, Float8, Int4, Int8};
  match (a, b) {
    (Float4, Float4) => Float4,
    (Float4 | Float8, _) | (_, Float4 | Float8) => Float8,
    (Dec, _) | (_, Dec) => Dec,
    (Int8, _) | (_, Int8) => Int8,
    (Int4, Int4) => Int4,
  }
}

/// Evaluates binary arithmetic (`+`, `-`, `*`, `/`) with full scalar parity.
pub(super) fn eval_binary_arith<'a>(
  op: BinaryOp,
  left: EvalVal<'a>,
  right: EvalVal<'a>,
  row_len: usize,
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Result<Option<EvalVal<'a>>> {
  if matches!(left, EvalVal::Scalar(ScalarVal::Null))
    || matches!(right, EvalVal::Scalar(ScalarVal::Null))
  {
    left.recycle(scratch);
    right.recycle(scratch);
    return Ok(None);
  }
  let (Some(lk), Some(rk)) = (num_kind(&left), num_kind(&right)) else {
    left.recycle(scratch);
    right.recycle(scratch);
    return Ok(None);
  };
  let target = promote(lk, rk);
  if let (EvalVal::Scalar(ls), EvalVal::Scalar(rs)) = (&left, &right) {
    return eval_scalar_arith(op, *ls, *rs, target, policy)
      .map(|opt| opt.map(EvalVal::Scalar));
  }
  let result = match target {
    NumKind::Int4 => eval_i32_arith(op, &left, &right, row_len, policy, scratch),
    NumKind::Int8 => eval_i64_arith(op, &left, &right, row_len, policy, scratch),
    NumKind::Float4 => eval_f32_arith(op, &left, &right, row_len, policy, scratch),
    NumKind::Float8 => eval_f64_arith(op, &left, &right, row_len, policy, scratch),
    NumKind::Dec => eval_dec_arith(op, &left, &right, row_len, policy, scratch),
  };
  left.recycle(scratch);
  right.recycle(scratch);
  result.map(|opt| opt.map(EvalVal::Owned))
}

fn eval_scalar_arith(
  op: BinaryOp,
  ls: ScalarVal<'_>,
  rs: ScalarVal<'_>,
  target: NumKind,
  policy: EvalPolicy,
) -> Result<Option<ScalarVal<'static>>> {
  match target {
    NumKind::Int4 => {
      let (Some(l), Some(r)) = (as_i32_scalar(ls), as_i32_scalar(rs)) else {
        return Ok(None);
      };
      if op == BinaryOp::Div && r == 0 {
        return if policy.div_by_zero_null {
          Ok(Some(ScalarVal::Null))
        } else {
          Err(Error::DivisionByZero)
        };
      }
      Ok(checked_i32_op(op, l, r, policy.overflow_saturate)?.map(ScalarVal::Int4))
    }
    NumKind::Int8 => {
      let (Some(l), Some(r)) = (as_i64_scalar(ls), as_i64_scalar(rs)) else {
        return Ok(None);
      };
      if op == BinaryOp::Div && r == 0 {
        return if policy.div_by_zero_null {
          Ok(Some(ScalarVal::Null))
        } else {
          Err(Error::DivisionByZero)
        };
      }
      Ok(checked_i64_op(op, l, r, policy.overflow_saturate)?.map(ScalarVal::Int8))
    }
    NumKind::Float4 => {
      let (Some(l), Some(r)) = (as_f64_scalar(ls), as_f64_scalar(rs)) else {
        return Ok(None);
      };
      match checked_f64_op(op, l, r, policy)? {
        None => Ok(Some(ScalarVal::Null)),
        Some(v) => {
          let narrowed = v as f32;
          if !policy.overflow_saturate {
            if narrowed.is_infinite() && v.is_finite() {
              return Err(Error::NumericOutOfRange("floating point overflow"));
            }
            if narrowed == 0.0 && v != 0.0 {
              return Err(Error::NumericOutOfRange("floating point underflow"));
            }
          }
          Ok(Some(ScalarVal::Float4(narrowed)))
        }
      }
    }
    NumKind::Float8 => {
      let (Some(l), Some(r)) = (as_f64_scalar(ls), as_f64_scalar(rs)) else {
        return Ok(None);
      };
      Ok(Some(
        checked_f64_op(op, l, r, policy)?.map_or(ScalarVal::Null, ScalarVal::Float8),
      ))
    }
    NumKind::Dec => {
      let (Some((lc, ls_sc)), Some((rc, rs_sc))) = (as_dec_scalar(ls), as_dec_scalar(rs)) else {
        return Ok(None);
      };
      let ld = SqlDecimal::small(lc, ls_sc);
      let rd = SqlDecimal::small(rc, rs_sc);
      let res = match op {
        BinaryOp::Add => ld.add_ref(&rd),
        BinaryOp::Sub => ld.sub_ref(&rd),
        BinaryOp::Mul => ld.mul_ref(&rd),
        BinaryOp::Div => {
          if rd.is_zero() {
            return if policy.div_by_zero_null {
              Ok(Some(ScalarVal::Null))
            } else {
              Err(Error::DivisionByZero)
            };
          }
          let Some(q) = ld.div_ref(&rd) else {
            return Err(Error::DivisionByZero);
          };
          q
        }
        _ => return Ok(None),
      };
      match res {
        SqlDecimal::Small(s) => Ok(Some(ScalarVal::Dec(s.coef(), s.scale()))),
        _ => Ok(None),
      }
    }
  }
}

#[inline]
fn checked_i32_op(op: BinaryOp, l: i32, r: i32, sat: bool) -> Result<Option<i32>> {
  let out = match op {
    BinaryOp::Add => l.checked_add(r),
    BinaryOp::Sub => l.checked_sub(r),
    BinaryOp::Mul => l.checked_mul(r),
    BinaryOp::Div => l.checked_div(r),
    _ => return Ok(None),
  };
  match out {
    Some(v) => Ok(Some(v)),
    None if sat && matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) => {
      Ok(Some(match op {
        BinaryOp::Add => l.saturating_add(r),
        BinaryOp::Sub => l.saturating_sub(r),
        _ => l.saturating_mul(r),
      }))
    }
    None => Err(Error::NumericOutOfRange("integer out of range")),
  }
}

#[inline]
fn checked_i64_op(op: BinaryOp, l: i64, r: i64, sat: bool) -> Result<Option<i64>> {
  let out = match op {
    BinaryOp::Add => l.checked_add(r),
    BinaryOp::Sub => l.checked_sub(r),
    BinaryOp::Mul => l.checked_mul(r),
    BinaryOp::Div => l.checked_div(r),
    _ => return Ok(None),
  };
  match out {
    Some(v) => Ok(Some(v)),
    None if sat && matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) => {
      Ok(Some(match op {
        BinaryOp::Add => l.saturating_add(r),
        BinaryOp::Sub => l.saturating_sub(r),
        _ => l.saturating_mul(r),
      }))
    }
    None => Err(Error::NumericOutOfRange("integer out of range")),
  }
}

#[inline]
fn checked_f64_op(op: BinaryOp, l: f64, r: f64, policy: EvalPolicy) -> Result<Option<f64>> {
  if op == BinaryOp::Div && policy.div_by_zero_null && r == 0.0 {
    return Ok(None);
  }
  let sat = policy.overflow_saturate;
  let val = match op {
    BinaryOp::Add => l + r,
    BinaryOp::Sub => l - r,
    BinaryOp::Mul => l * r,
    BinaryOp::Div => {
      if r == 0.0 && !l.is_nan() {
        return Err(Error::DivisionByZero);
      }
      l / r
    }
    _ => return Err(Error::InvalidArgument("unsupported float operator")),
  };
  if !sat {
    if val.is_infinite() && l.is_finite() && r.is_finite() {
      return Err(Error::NumericOutOfRange("floating point overflow"));
    }
    if op == BinaryOp::Mul && val == 0.0 && l != 0.0 && r != 0.0 {
      return Err(Error::NumericOutOfRange("floating point underflow"));
    }
    if op == BinaryOp::Div && val == 0.0 && l != 0.0 && r.is_finite() && r != 0.0 {
      return Err(Error::NumericOutOfRange("floating point underflow"));
    }
  }
  Ok(Some(val))
}

fn eval_i32_arith(
  op: BinaryOp,
  left: &EvalVal<'_>,
  right: &EvalVal<'_>,
  row_len: usize,
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Result<Option<BatchCol>> {
  let mut null_li = combine_null_words(left.null_slice(), right.null_slice(), row_len, scratch);
  let mut out = scratch.take_i32(row_len);
  for row in 0..row_len {
    if is_bit_set(&null_li, row) {
      out.push(0);
      continue;
    }
    let (Some(l), Some(r)) = (read_i32(left, row), read_i32(right, row)) else {
      scratch.put_i32(out);
      scratch.put_u64(null_li);
      return Ok(None);
    };
    if op == BinaryOp::Div && r == 0 {
      if policy.div_by_zero_null {
        ensure_null_buf(&mut null_li, row_len, scratch);
        set_bit_idx(&mut null_li, row);
        out.push(0);
        continue;
      }
      scratch.put_i32(out);
      scratch.put_u64(null_li);
      return Err(Error::DivisionByZero);
    }
    match checked_i32_op(op, l, r, policy.overflow_saturate) {
      Ok(Some(v)) => out.push(v),
      Ok(None) => {
        scratch.put_i32(out);
        scratch.put_u64(null_li);
        return Ok(None);
      }
      Err(err) => {
        scratch.put_i32(out);
        scratch.put_u64(null_li);
        return Err(err);
      }
    }
  }
  Ok(Some(BatchCol::Int4 {
    val_li: out,
    null_li,
  }))
}

fn eval_i64_arith(
  op: BinaryOp,
  left: &EvalVal<'_>,
  right: &EvalVal<'_>,
  row_len: usize,
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Result<Option<BatchCol>> {
  let mut null_li = combine_null_words(left.null_slice(), right.null_slice(), row_len, scratch);
  let mut out = scratch.take_i64(row_len);
  for row in 0..row_len {
    if is_bit_set(&null_li, row) {
      out.push(0);
      continue;
    }
    let (Some(l), Some(r)) = (read_i64(left, row), read_i64(right, row)) else {
      scratch.put_i64(out);
      scratch.put_u64(null_li);
      return Ok(None);
    };
    if op == BinaryOp::Div && r == 0 {
      if policy.div_by_zero_null {
        ensure_null_buf(&mut null_li, row_len, scratch);
        set_bit_idx(&mut null_li, row);
        out.push(0);
        continue;
      }
      scratch.put_i64(out);
      scratch.put_u64(null_li);
      return Err(Error::DivisionByZero);
    }
    match checked_i64_op(op, l, r, policy.overflow_saturate) {
      Ok(Some(v)) => out.push(v),
      Ok(None) => {
        scratch.put_i64(out);
        scratch.put_u64(null_li);
        return Ok(None);
      }
      Err(err) => {
        scratch.put_i64(out);
        scratch.put_u64(null_li);
        return Err(err);
      }
    }
  }
  Ok(Some(BatchCol::Int8 {
    val_li: out,
    null_li,
  }))
}

fn eval_f32_arith(
  op: BinaryOp,
  left: &EvalVal<'_>,
  right: &EvalVal<'_>,
  row_len: usize,
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Result<Option<BatchCol>> {
  let mut null_li = combine_null_words(left.null_slice(), right.null_slice(), row_len, scratch);
  let mut out = scratch.take_f32(row_len);
  for row in 0..row_len {
    if is_bit_set(&null_li, row) {
      out.push(0.0);
      continue;
    }
    let (Some(l), Some(r)) = (read_f64(left, row), read_f64(right, row)) else {
      scratch.put_f32(out);
      scratch.put_u64(null_li);
      return Ok(None);
    };
    let val = match checked_f64_op(op, l, r, policy) {
      Ok(Some(v)) => v,
      Ok(None) => {
        ensure_null_buf(&mut null_li, row_len, scratch);
        set_bit_idx(&mut null_li, row);
        out.push(0.0);
        continue;
      }
      Err(err) => {
        scratch.put_f32(out);
        scratch.put_u64(null_li);
        return Err(err);
      }
    };
    let narrowed = val as f32;
    if !policy.overflow_saturate {
      if narrowed.is_infinite() && val.is_finite() {
        scratch.put_f32(out);
        scratch.put_u64(null_li);
        return Err(Error::NumericOutOfRange("floating point overflow"));
      }
      if narrowed == 0.0 && val != 0.0 {
        scratch.put_f32(out);
        scratch.put_u64(null_li);
        return Err(Error::NumericOutOfRange("floating point underflow"));
      }
    }
    out.push(narrowed);
  }
  Ok(Some(BatchCol::Float4 {
    val_li: out,
    null_li,
  }))
}

fn eval_f64_arith(
  op: BinaryOp,
  left: &EvalVal<'_>,
  right: &EvalVal<'_>,
  row_len: usize,
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Result<Option<BatchCol>> {
  let mut null_li = combine_null_words(left.null_slice(), right.null_slice(), row_len, scratch);
  let mut out = scratch.take_f64(row_len);
  for row in 0..row_len {
    if is_bit_set(&null_li, row) {
      out.push(0.0);
      continue;
    }
    let (Some(l), Some(r)) = (read_f64(left, row), read_f64(right, row)) else {
      scratch.put_f64(out);
      scratch.put_u64(null_li);
      return Ok(None);
    };
    match checked_f64_op(op, l, r, policy) {
      Ok(Some(v)) => out.push(v),
      Ok(None) => {
        ensure_null_buf(&mut null_li, row_len, scratch);
        set_bit_idx(&mut null_li, row);
        out.push(0.0);
      }
      Err(err) => {
        scratch.put_f64(out);
        scratch.put_u64(null_li);
        return Err(err);
      }
    }
  }
  Ok(Some(BatchCol::Float8 {
    val_li: out,
    null_li,
  }))
}

