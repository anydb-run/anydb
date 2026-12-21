//! Decimal columnar arithmetic and typed operand readers shared across
//! arithmetic and comparison kernels.

use anydb_base::{MAX_SMALL_SCALE, SqlDecimal};

use super::{
  tree_buf::{
    BatchCol, BatchScratch, EvalVal, ScalarVal, combine_null_words, copy_null_words, is_bit_set,
    scale_i128, set_bit_idx,
  },
  word_len,
};
use crate::{
  error::{Error, Result},
  eval::EvalPolicy,
  ir::BinaryOp,
};

pub(super) fn neg_dec64(
  src: &[i64],
  scale: i16,
  null: Option<&[u64]>,
  scratch: &mut BatchScratch,
) -> Option<BatchCol> {
  let null_li = copy_null_words(null, src.len(), scratch);
  let has_min = src
    .iter()
    .enumerate()
    .any(|(r, &v)| !is_bit_set(&null_li, r) && v == i64::MIN);
  if !has_min {
    let mut out = scratch.take_i64(src.len());
    for (r, &v) in src.iter().enumerate() {
      out.push(if is_bit_set(&null_li, r) { 0 } else { -v });
    }
    Some(BatchCol::Dec64 {
      val_li: out,
      scale,
      null_li,
    })
  } else {
    let mut out = scratch.take_i128(src.len());
    for (r, &v) in src.iter().enumerate() {
      out.push(if is_bit_set(&null_li, r) {
        0
      } else {
        -i128::from(v)
      });
    }
    Some(BatchCol::Dec128 {
      val_li: out,
      scale,
      null_li,
    })
  }
}

pub(super) fn neg_dec128(
  src: &[i128],
  scale: i16,
  null: Option<&[u64]>,
  scratch: &mut BatchScratch,
) -> Option<BatchCol> {
  let null_li = copy_null_words(null, src.len(), scratch);
  let mut out = scratch.take_i128(src.len());
  for (r, &v) in src.iter().enumerate() {
    if is_bit_set(&null_li, r) {
      out.push(0);
      continue;
    }
    let Some(n) = v.checked_neg() else {
      scratch.put_i128(out);
      scratch.put_u64(null_li);
      return None;
    };
    out.push(n);
  }
  Some(BatchCol::Dec128 {
    val_li: out,
    scale,
    null_li,
  })
}

/// Numeric family tag used to select promotion target for binary arithmetic.
pub(super) fn eval_dec_arith(
  op: BinaryOp,
  left: &EvalVal<'_>,
  right: &EvalVal<'_>,
  row_len: usize,
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Result<Option<BatchCol>> {
  let (Some(ls), Some(rs)) = (dec_scale(left), dec_scale(right)) else {
    return Ok(None);
  };
  if !(0..=MAX_SMALL_SCALE).contains(&ls) || !(0..=MAX_SMALL_SCALE).contains(&rs) {
    return Ok(None);
  }
  let null_li = combine_null_words(left.null_slice(), right.null_slice(), row_len, scratch);
  match op {
    BinaryOp::Add | BinaryOp::Sub => {
      let target_scale = ls.max(rs);
      let l_shift = target_scale - ls;
      let r_shift = target_scale - rs;
      let mut out = scratch.take_i128(row_len);
      for row in 0..row_len {
        if is_bit_set(&null_li, row) {
          out.push(0);
          continue;
        }
        let (Some(lv), Some(rv)) = (read_dec_i128(left, row), read_dec_i128(right, row)) else {
          scratch.put_i128(out);
          scratch.put_u64(null_li);
          return Ok(None);
        };
        let (Some(la), Some(ra)) = (scale_i128(lv, l_shift), scale_i128(rv, r_shift)) else {
          scratch.put_i128(out);
          scratch.put_u64(null_li);
          return Ok(None);
        };
        let res = if op == BinaryOp::Add {
          la.checked_add(ra)
        } else {
          la.checked_sub(ra)
        };
        let Some(val) = res else {
          scratch.put_i128(out);
          scratch.put_u64(null_li);
          return Ok(None);
        };
        out.push(val);
      }
      Ok(Some(BatchCol::Dec128 {
        val_li: out,
        scale: target_scale,
        null_li,
      }))
    }
    BinaryOp::Mul => {
      let Some(target_scale) = ls.checked_add(rs) else {
        scratch.put_u64(null_li);
        return Ok(None);
      };
      if target_scale > MAX_SMALL_SCALE {
        scratch.put_u64(null_li);
        return Ok(None);
      }
      let mut out = scratch.take_i128(row_len);
      for row in 0..row_len {
        if is_bit_set(&null_li, row) {
          out.push(0);
          continue;
        }
        let (Some(lv), Some(rv)) = (read_dec_i128(left, row), read_dec_i128(right, row)) else {
          scratch.put_i128(out);
          scratch.put_u64(null_li);
          return Ok(None);
        };
        let Some(val) = lv.checked_mul(rv) else {
          scratch.put_i128(out);
          scratch.put_u64(null_li);
          return Ok(None);
        };
        out.push(val);
      }
      Ok(Some(BatchCol::Dec128 {
        val_li: out,
        scale: target_scale,
        null_li,
      }))
    }
    BinaryOp::Div => {
      let base_diff = i32::from(ls) - i32::from(rs);
      if base_diff < 0 || base_diff > i32::from(MAX_SMALL_SCALE) {
        scratch.put_u64(null_li);
        return Ok(None);
      }
      let mut null_li = null_li;
      let mut out = scratch.take_i128(row_len);
      for row in 0..row_len {
        if is_bit_set(&null_li, row) {
          out.push(0);
          continue;
        }
        let (Some(lv), Some(rv)) = (read_dec_i128(left, row), read_dec_i128(right, row)) else {
          scratch.put_i128(out);
          scratch.put_u64(null_li);
          return Ok(None);
        };
        if rv == 0 {
          if policy.div_by_zero_null {
            ensure_null_buf(&mut null_li, row_len, scratch);
            set_bit_idx(&mut null_li, row);
            out.push(0);
            continue;
          }
          scratch.put_i128(out);
          scratch.put_u64(null_li);
          return Err(Error::DivisionByZero);
        }
        if lv == 0 {
          out.push(0);
          continue;
        }
        if lv.checked_rem(rv) != Some(0) {
          scratch.put_i128(out);
          scratch.put_u64(null_li);
          return Ok(None);
        }
        let Some(q) = lv.checked_div(rv) else {
          scratch.put_i128(out);
          scratch.put_u64(null_li);
          return Ok(None);
        };
        out.push(q);
      }
      Ok(Some(BatchCol::Dec128 {
        val_li: out,
        scale: base_diff as i16,
        null_li,
      }))
    }
    _ => {
      scratch.put_u64(null_li);
      Ok(None)
    }
  }
}

pub(super) fn ensure_null_buf(null_li: &mut Vec<u64>, row_len: usize, scratch: &mut BatchScratch) {
  if null_li.is_empty() {
    let words = word_len(row_len);
    let mut buf = scratch.take_u64(words);
    buf.resize(words, 0);
    *null_li = buf;
  }
}

#[inline]
pub(super) fn as_i32_scalar(s: ScalarVal<'_>) -> Option<i32> {
  match s {
    ScalarVal::Int4(v) => Some(v),
    _ => None,
  }
}

#[inline]
pub(super) fn as_i64_scalar(s: ScalarVal<'_>) -> Option<i64> {
  match s {
    ScalarVal::Int4(v) => Some(i64::from(v)),
    ScalarVal::Int8(v) => Some(v),
    _ => None,
  }
}

#[inline]
pub(super) fn as_f64_scalar(s: ScalarVal<'_>) -> Option<f64> {
  match s {
    ScalarVal::Int4(v) => Some(f64::from(v)),
    ScalarVal::Int8(v) => Some(v as f64),
    ScalarVal::Float4(v) => Some(f64::from(v)),
    ScalarVal::Float8(v) => Some(v),
    ScalarVal::Dec(c, sc) => SqlDecimal::small(c, sc).to_f64_lossy(),
    _ => None,
  }
}

#[inline]
pub(super) fn as_dec_scalar(s: ScalarVal<'_>) -> Option<(i128, i16)> {
  match s {
    ScalarVal::Int4(v) => Some((i128::from(v), 0)),
    ScalarVal::Int8(v) => Some((i128::from(v), 0)),
    ScalarVal::Dec(c, sc) => Some((c, sc)),
    _ => None,
  }
}

#[inline]
pub(super) fn read_i32(val: &EvalVal<'_>, row: usize) -> Option<i32> {
  match val {
    EvalVal::I32Ref(s, _) => s.get(row).copied(),
    EvalVal::Owned(BatchCol::Int4 { val_li, .. }) => val_li.get(row).copied(),
    EvalVal::Scalar(s) => as_i32_scalar(*s),
    _ => None,
  }
}

#[inline]
pub(super) fn read_i64(val: &EvalVal<'_>, row: usize) -> Option<i64> {
  match val {
    EvalVal::I32Ref(s, _) => s.get(row).map(|&v| i64::from(v)),
    EvalVal::I64Ref(s, _) => s.get(row).copied(),
    EvalVal::Owned(BatchCol::Int4 { val_li, .. }) => val_li.get(row).map(|&v| i64::from(v)),
    EvalVal::Owned(BatchCol::Int8 { val_li, .. }) => val_li.get(row).copied(),
    EvalVal::Scalar(s) => as_i64_scalar(*s),
    _ => None,
  }
}

#[inline]
pub(super) fn read_f64(val: &EvalVal<'_>, row: usize) -> Option<f64> {
  match val {
    EvalVal::I32Ref(s, _) => s.get(row).map(|&v| f64::from(v)),
    EvalVal::I64Ref(s, _) => s.get(row).map(|&v| v as f64),
    EvalVal::F32Ref(s, _) => s.get(row).map(|&v| f64::from(v)),
    EvalVal::F64Ref(s, _) => s.get(row).copied(),
    EvalVal::Dec64Ref(s, sc, _) => {
      SqlDecimal::small(i128::from(*s.get(row)?), *sc).to_f64_lossy()
    }
    EvalVal::Dec128Ref(s, sc, _) => SqlDecimal::small(*s.get(row)?, *sc).to_f64_lossy(),
    EvalVal::Owned(BatchCol::Int4 { val_li, .. }) => val_li.get(row).map(|&v| f64::from(v)),
    EvalVal::Owned(BatchCol::Int8 { val_li, .. }) => val_li.get(row).map(|&v| v as f64),
    EvalVal::Owned(BatchCol::Float4 { val_li, .. }) => val_li.get(row).map(|&v| f64::from(v)),
    EvalVal::Owned(BatchCol::Float8 { val_li, .. }) => val_li.get(row).copied(),
    EvalVal::Owned(BatchCol::Dec64 { val_li, scale, .. }) => {
      SqlDecimal::small(i128::from(*val_li.get(row)?), *scale).to_f64_lossy()
    }
    EvalVal::Owned(BatchCol::Dec128 { val_li, scale, .. }) => {
      SqlDecimal::small(*val_li.get(row)?, *scale).to_f64_lossy()
    }
    EvalVal::Scalar(s) => as_f64_scalar(*s),
    _ => None,
  }
}

#[inline]
pub(super) fn dec_scale(val: &EvalVal<'_>) -> Option<i16> {
  match val {
    EvalVal::I32Ref(_, _)
    | EvalVal::I64Ref(_, _)
    | EvalVal::Owned(BatchCol::Int4 { .. } | BatchCol::Int8 { .. }) => Some(0),
    EvalVal::Dec64Ref(_, sc, _)
    | EvalVal::Dec128Ref(_, sc, _)
    | EvalVal::Owned(BatchCol::Dec64 { scale: sc, .. } | BatchCol::Dec128 { scale: sc, .. }) => {
      Some(*sc)
    }
    EvalVal::Scalar(ScalarVal::Int4(_) | ScalarVal::Int8(_)) => Some(0),
    EvalVal::Scalar(ScalarVal::Dec(_, sc)) => Some(*sc),
    _ => None,
  }
}

#[inline]
pub(super) fn read_dec_i128(val: &EvalVal<'_>, row: usize) -> Option<i128> {
  match val {
    EvalVal::I32Ref(s, _) => s.get(row).map(|&v| i128::from(v)),
    EvalVal::I64Ref(s, _) => s.get(row).map(|&v| i128::from(v)),
    EvalVal::Dec64Ref(s, _, _) => s.get(row).map(|&v| i128::from(v)),
    EvalVal::Dec128Ref(s, _, _) => s.get(row).copied(),
    EvalVal::Owned(BatchCol::Int4 { val_li, .. }) => val_li.get(row).map(|&v| i128::from(v)),
    EvalVal::Owned(BatchCol::Int8 { val_li, .. }) => val_li.get(row).map(|&v| i128::from(v)),
    EvalVal::Owned(BatchCol::Dec64 { val_li, .. }) => val_li.get(row).map(|&v| i128::from(v)),
    EvalVal::Owned(BatchCol::Dec128 { val_li, .. }) => val_li.get(row).copied(),
    EvalVal::Scalar(s) => as_dec_scalar(*s).map(|(c, _)| c),
    _ => None,
  }
}
