//! Columnar comparisons, three-valued logic, `CAST`, and `EXTRACT`/`DATE_PART`.

use core::{cmp::Ordering, str::from_utf8};

use anydb_base::{ColumnView, MAX_SMALL_SCALE, SqlType};

use super::{
  tree_buf::{
    BatchCol, BatchScratch, EvalVal, ScalarVal, cmp_small_exact, combine_null_words,
    copy_null_words, is_bit_set, set_bit_idx, trim_tail_bits,
  },
  tree_dec::{dec_scale, read_dec_i128, read_f64, read_i64},
  word_len,
};
use crate::{
  eval::EvalPolicy,
  ir::{BinaryOp, UnaryOp},
};

#[inline]
fn ord_matches(op: BinaryOp, ord: Ordering) -> bool {
  match op {
    BinaryOp::Eq => ord == Ordering::Equal,
    BinaryOp::Ne => ord != Ordering::Equal,
    BinaryOp::Lt => ord == Ordering::Less,
    BinaryOp::Le => ord != Ordering::Greater,
    BinaryOp::Gt => ord == Ordering::Greater,
    BinaryOp::Ge => ord != Ordering::Less,
    _ => false,
  }
}

/// Orders floats with PostgreSQL semantics: `NaN` sorts above every finite value.
#[inline]
fn float_ord(left: f64, right: f64) -> Ordering {
  match (left.is_nan(), right.is_nan()) {
    (true, true) => Ordering::Equal,
    (true, false) => Ordering::Greater,
    (false, true) => Ordering::Less,
    (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
  }
}

/// Compares two columnar/scalar operands into a three-valued `BatchCol::Bool`.
pub(super) fn eval_cmp<'a, V: ColumnView>(
  op: BinaryOp,
  left: EvalVal<'a>,
  right: EvalVal<'a>,
  view: &'a V,
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Option<EvalVal<'a>> {
  let row_len = view.row_len();
  let words = word_len(row_len);
  // Propagate literal NULL scalar cleanly.
  if matches!(left, EvalVal::Scalar(ScalarVal::Null))
    || matches!(right, EvalVal::Scalar(ScalarVal::Null))
  {
    left.recycle(scratch);
    right.recycle(scratch);
    let mut bit_li = scratch.take_u64(words);
    bit_li.resize(words, 0);
    let mut null_li = scratch.take_u64(words);
    null_li.resize(words, u64::MAX);
    trim_tail_bits(&mut null_li, row_len);
    return Some(EvalVal::Owned(BatchCol::Bool {
      bit_li,
      null_li,
      len: row_len,
    }));
  }
  let res = match (&left, &right) {
    (EvalVal::TextCol(_), _) | (_, EvalVal::TextCol(_)) => {
      if policy.empty_str_is_null {
        None
      } else {
        cmp_text(op, &left, &right, view, scratch)
      }
    }
    (EvalVal::DateRef(_, _) | EvalVal::Owned(BatchCol::Date { .. }), _)
    | (_, EvalVal::DateRef(_, _) | EvalVal::Owned(BatchCol::Date { .. })) => {
      cmp_date(op, &left, &right, row_len, scratch)
    }
    _ if is_float(&left) || is_float(&right) => cmp_float(op, &left, &right, row_len, scratch),
    _ if is_dec(&left) || is_dec(&right) => cmp_dec(op, &left, &right, row_len, scratch),
    _ if is_int(&left) && is_int(&right) => cmp_int(op, &left, &right, row_len, scratch),
    _ => None,
  };
  left.recycle(scratch);
  right.recycle(scratch);
  res.map(EvalVal::Owned)
}

#[inline]
fn is_float(v: &EvalVal<'_>) -> bool {
  matches!(
    v,
    EvalVal::F32Ref(_, _)
      | EvalVal::F64Ref(_, _)
      | EvalVal::Owned(BatchCol::Float4 { .. } | BatchCol::Float8 { .. })
      | EvalVal::Scalar(ScalarVal::Float4(_) | ScalarVal::Float8(_))
  )
}

#[inline]
fn is_dec(v: &EvalVal<'_>) -> bool {
  matches!(
    v,
    EvalVal::Dec64Ref(_, _, _)
      | EvalVal::Dec128Ref(_, _, _)
      | EvalVal::Owned(BatchCol::Dec64 { .. } | BatchCol::Dec128 { .. })
      | EvalVal::Scalar(ScalarVal::Dec(_, _))
  )
}

#[inline]
fn is_int(v: &EvalVal<'_>) -> bool {
  matches!(
    v,
    EvalVal::I32Ref(_, _)
      | EvalVal::I64Ref(_, _)
      | EvalVal::Owned(BatchCol::Int4 { .. } | BatchCol::Int8 { .. })
      | EvalVal::Scalar(ScalarVal::Int4(_) | ScalarVal::Int8(_))
  )
}

fn cmp_int(
  op: BinaryOp,
  left: &EvalVal<'_>,
  right: &EvalVal<'_>,
  row_len: usize,
  scratch: &mut BatchScratch,
) -> Option<BatchCol> {
  let words = word_len(row_len);
  let null_li = combine_null_words(left.null_slice(), right.null_slice(), row_len, scratch);
  let mut bit_li = scratch.take_u64(words);
  bit_li.resize(words, 0);
  for row in 0..row_len {
    if is_bit_set(&null_li, row) {
      continue;
    }
    let (Some(l), Some(r)) = (read_i64(left, row), read_i64(right, row)) else {
      scratch.put_u64(bit_li);
      scratch.put_u64(null_li);
      return None;
    };
    if ord_matches(op, l.cmp(&r)) {
      set_bit_idx(&mut bit_li, row);
    }
  }
  Some(BatchCol::Bool {
    bit_li,
    null_li,
    len: row_len,
  })
}

fn cmp_float(
  op: BinaryOp,
  left: &EvalVal<'_>,
  right: &EvalVal<'_>,
  row_len: usize,
  scratch: &mut BatchScratch,
) -> Option<BatchCol> {
  let words = word_len(row_len);
  let null_li = combine_null_words(left.null_slice(), right.null_slice(), row_len, scratch);
  let mut bit_li = scratch.take_u64(words);
  bit_li.resize(words, 0);
  for row in 0..row_len {
    if is_bit_set(&null_li, row) {
      continue;
    }
    let (Some(l), Some(r)) = (read_f64(left, row), read_f64(right, row)) else {
      scratch.put_u64(bit_li);
      scratch.put_u64(null_li);
      return None;
    };
    if ord_matches(op, float_ord(l, r)) {
      set_bit_idx(&mut bit_li, row);
    }
  }
  Some(BatchCol::Bool {
    bit_li,
    null_li,
    len: row_len,
  })
}

fn cmp_dec(
  op: BinaryOp,
  left: &EvalVal<'_>,
  right: &EvalVal<'_>,
  row_len: usize,
  scratch: &mut BatchScratch,
) -> Option<BatchCol> {
  let (Some(ls), Some(rs)) = (dec_scale(left), dec_scale(right)) else {
    return None;
  };
  if !(0..=MAX_SMALL_SCALE).contains(&ls) || !(0..=MAX_SMALL_SCALE).contains(&rs) {
    return None;
  }
  let words = word_len(row_len);
  let null_li = combine_null_words(left.null_slice(), right.null_slice(), row_len, scratch);
  let mut bit_li = scratch.take_u64(words);
  bit_li.resize(words, 0);
  for row in 0..row_len {
    if is_bit_set(&null_li, row) {
      continue;
    }
    let (Some(l), Some(r)) = (read_dec_i128(left, row), read_dec_i128(right, row)) else {
      scratch.put_u64(bit_li);
      scratch.put_u64(null_li);
      return None;
    };
    if ord_matches(op, cmp_small_exact(l, ls, r, rs)) {
      set_bit_idx(&mut bit_li, row);
    }
  }
  Some(BatchCol::Bool {
    bit_li,
    null_li,
    len: row_len,
  })
}

fn read_date(val: &EvalVal<'_>, row: usize) -> Option<i32> {
  match val {
    EvalVal::DateRef(s, _) => s.get(row).copied(),
    EvalVal::Owned(BatchCol::Date { val_li, .. }) => val_li.get(row).copied(),
    EvalVal::Scalar(ScalarVal::Date(v)) => Some(*v),
    _ => None,
  }
}

fn cmp_date(
  op: BinaryOp,
  left: &EvalVal<'_>,
  right: &EvalVal<'_>,
  row_len: usize,
  scratch: &mut BatchScratch,
) -> Option<BatchCol> {
  let words = word_len(row_len);
  let null_li = combine_null_words(left.null_slice(), right.null_slice(), row_len, scratch);
  let mut bit_li = scratch.take_u64(words);
  bit_li.resize(words, 0);
  for row in 0..row_len {
    if is_bit_set(&null_li, row) {
      continue;
    }
    let (Some(l), Some(r)) = (read_date(left, row), read_date(right, row)) else {
      scratch.put_u64(bit_li);
      scratch.put_u64(null_li);
      return None;
    };
    if ord_matches(op, l.cmp(&r)) {
      set_bit_idx(&mut bit_li, row);
    }
  }
  Some(BatchCol::Bool {
    bit_li,
    null_li,
    len: row_len,
  })
}

fn read_text<'a, V: ColumnView>(
  val: &EvalVal<'a>,
  row: usize,
  view: &'a V,
) -> Option<Option<&'a str>> {
  match val {
    EvalVal::Scalar(ScalarVal::Text(s)) => Some(Some(*s)),
    EvalVal::TextCol(col) => {
      if view.is_null(*col, row) {
        return Some(None);
      }
      let phys = view.physical_row(row)?;
      let (buf, off_li) = view.text_lane(*col)?;
      let start = *off_li.get(phys)? as usize;
      let end = *off_li.get(phys + 1)? as usize;
      let text = from_utf8(buf.get(start..end)?).ok()?;
      Some(Some(text))
    }
    _ => None,
  }
}

fn cmp_text<V: ColumnView>(
  op: BinaryOp,
  left: &EvalVal<'_>,
  right: &EvalVal<'_>,
  view: &V,
  scratch: &mut BatchScratch,
) -> Option<BatchCol> {
  let row_len = view.row_len();
  let words = word_len(row_len);
  let mut bit_li = scratch.take_u64(words);
  bit_li.resize(words, 0);
  let mut null_li = Vec::new();
  for row in 0..row_len {
    let (Some(lo), Some(ro)) = (read_text(left, row, view), read_text(right, row, view)) else {
      scratch.put_u64(bit_li);
      scratch.put_u64(null_li);
      return None;
    };
    let (Some(ls), Some(rs)) = (lo, ro) else {
      if null_li.is_empty() {
        null_li = scratch.take_u64(words);
        null_li.resize(words, 0);
      }
      set_bit_idx(&mut null_li, row);
      continue;
    };
    if ord_matches(op, ls.cmp(rs)) {
      set_bit_idx(&mut bit_li, row);
    }
  }
  Some(BatchCol::Bool {
    bit_li,
    null_li,
    len: row_len,
  })
}

/// Evaluates three-valued unary boolean/null-test operators.
pub(super) fn eval_logic_unary<'a, V: ColumnView>(
  op: UnaryOp,
  val: EvalVal<'a>,
  view: &'a V,
  scratch: &mut BatchScratch,
) -> Option<EvalVal<'a>> {
  let row_len = view.row_len();
  let words = word_len(row_len);
  match op {
    UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsUnknown => {
      let want_null = matches!(op, UnaryOp::IsNull | UnaryOp::IsUnknown);
      let mut bit_li = scratch.take_u64(words);
      if let EvalVal::TextCol(col) = &val {
        bit_li.resize(words, 0);
        for row in 0..row_len {
          if view.is_null(*col, row) == want_null {
            set_bit_idx(&mut bit_li, row);
          }
        }
      } else if matches!(val, EvalVal::Scalar(ScalarVal::Null)) {
        bit_li.resize(words, if want_null { u64::MAX } else { 0 });
        trim_tail_bits(&mut bit_li, row_len);
      } else if let Some(null_src) = val.null_slice() {
        for i in 0..words {
          let nw = null_src.get(i).copied().unwrap_or(0);
          bit_li.push(if want_null { nw } else { !nw });
        }
        trim_tail_bits(&mut bit_li, row_len);
      } else {
        bit_li.resize(words, if want_null { 0 } else { u64::MAX });
        trim_tail_bits(&mut bit_li, row_len);
      }
      val.recycle(scratch);
      Some(EvalVal::Owned(BatchCol::Bool {
        bit_li,
        null_li: Vec::new(),
        len: row_len,
      }))
    }
    UnaryOp::Not => {
      let col = val.into_batch_col(row_len, view, scratch)?;
      let BatchCol::Bool {
        mut bit_li,
        null_li,
        len,
      } = col
      else {
        col.recycle(scratch);
        return None;
      };
      for w in &mut bit_li {
        *w = !*w;
      }
      trim_tail_bits(&mut bit_li, len);
      Some(EvalVal::Owned(BatchCol::Bool {
        bit_li,
        null_li,
        len,
      }))
    }
    UnaryOp::IsTrue | UnaryOp::IsFalse => {
      let want_true = op == UnaryOp::IsTrue;
      let col = val.into_batch_col(row_len, view, scratch)?;
      let BatchCol::Bool {
        mut bit_li,
        null_li,
        len,
      } = col
      else {
        col.recycle(scratch);
        return None;
      };
      for (i, slot) in bit_li.iter_mut().enumerate() {
        let bw = *slot;
        let nw = null_li.get(i).copied().unwrap_or(0);
        *slot = if want_true { bw & !nw } else { !bw & !nw };
      }
      trim_tail_bits(&mut bit_li, len);
      scratch.put_u64(null_li);
      Some(EvalVal::Owned(BatchCol::Bool {
        bit_li,
        null_li: Vec::new(),
        len,
      }))
    }
    _ => {
      val.recycle(scratch);
      None
    }
  }
}

/// Evaluates three-valued `AND`/`OR` in 64-row word batches.
pub(super) fn eval_logic_binary<'a, V: ColumnView>(
  is_and: bool,
  left: EvalVal<'a>,
  right: EvalVal<'a>,
  view: &'a V,
  scratch: &mut BatchScratch,
) -> Option<EvalVal<'a>> {
  let row_len = view.row_len();
  let Some(lc) = left.into_batch_col(row_len, view, scratch) else {
    right.recycle(scratch);
    return None;
  };
  let Some(rc) = right.into_batch_col(row_len, view, scratch) else {
    lc.recycle(scratch);
    return None;
  };
  let (
    BatchCol::Bool {
      bit_li: lb,
      null_li: ln,
      ..
    },
    BatchCol::Bool {
      bit_li: rb,
      null_li: rn,
      ..
    },
  ) = (lc, rc)
  else {
    return None;
  };
  let words = word_len(row_len);
  let mut out_bit = scratch.take_u64(words);
  let mut out_null = scratch.take_u64(words);
  let mut any_null = false;
  for i in 0..words {
    let l = lb.get(i).copied().unwrap_or(0);
    let r = rb.get(i).copied().unwrap_or(0);
    let nl = ln.get(i).copied().unwrap_or(0);
    let nr = rn.get(i).copied().unwrap_or(0);
    let (b, n) = if is_and {
      // Three-valued AND: FALSE dominates NULL.
      let lt = l & !nl;
      let lf = !l & !nl;
      let rt = r & !nr;
      let rf = !r & !nr;
      let false_mask = lf | rf;
      (lt & rt, (nl | nr) & !false_mask)
    } else {
      // Three-valued OR: TRUE dominates NULL.
      let lt = l & !nl;
      let rt = r & !nr;
      let true_mask = lt | rt;
      (true_mask, (nl | nr) & !true_mask)
    };
    out_bit.push(b);
    out_null.push(n);
    any_null |= n != 0;
  }
  trim_tail_bits(&mut out_bit, row_len);
  trim_tail_bits(&mut out_null, row_len);
  scratch.put_u64(lb);
  scratch.put_u64(ln);
  scratch.put_u64(rb);
  scratch.put_u64(rn);
  if !any_null || out_null.iter().all(|&w| w == 0) {
    scratch.put_u64(out_null);
    out_null = Vec::default();
  }
  Some(EvalVal::Owned(BatchCol::Bool {
    bit_li: out_bit,
    null_li: out_null,
    len: row_len,
  }))
}

/// Evaluates lossless numeric casts and identity casts.
pub(super) fn eval_cast<'a>(
  val: EvalVal<'a>,
  to: SqlType,
  row_len: usize,
  scratch: &mut BatchScratch,
) -> Option<EvalVal<'a>> {
  if matches!(val, EvalVal::Scalar(ScalarVal::Null)) {
    return Some(val);
  }
  match to {
    SqlType::Int4 => match val {
      EvalVal::I32Ref(_, _) | EvalVal::Owned(BatchCol::Int4 { .. }) => Some(val),
      EvalVal::Scalar(ScalarVal::Int4(_)) => Some(val),
      other => {
        other.recycle(scratch);
        None
      }
    },
    SqlType::Int8 => match val {
      EvalVal::I64Ref(_, _) | EvalVal::Owned(BatchCol::Int8 { .. }) => Some(val),
      EvalVal::Scalar(ScalarVal::Int4(v)) => Some(EvalVal::Scalar(ScalarVal::Int8(i64::from(v)))),
      EvalVal::Scalar(ScalarVal::Int8(_)) => Some(val),
      EvalVal::I32Ref(slice, null) => {
        let mut out = scratch.take_i64(row_len);
        out.extend(slice[..row_len].iter().map(|&v| i64::from(v)));
        let null_li = copy_null_words(null, row_len, scratch);
        Some(EvalVal::Owned(BatchCol::Int8 {
          val_li: out,
          null_li,
        }))
      }
      EvalVal::Owned(BatchCol::Int4 { val_li, null_li }) => {
        let mut out = scratch.take_i64(val_li.len());
        out.extend(val_li.iter().map(|&v| i64::from(v)));
        scratch.put_i32(val_li);
        Some(EvalVal::Owned(BatchCol::Int8 {
          val_li: out,
          null_li,
        }))
      }
      EvalVal::Dec64Ref(slice, 0, null) => {
        let mut out = scratch.take_i64(row_len);
        out.extend_from_slice(&slice[..row_len]);
        let null_li = copy_null_words(null, row_len, scratch);
        Some(EvalVal::Owned(BatchCol::Int8 {
          val_li: out,
          null_li,
        }))
      }
      EvalVal::Owned(BatchCol::Dec64 {
        val_li,
        scale: 0,
        null_li,
      }) => Some(EvalVal::Owned(BatchCol::Int8 { val_li, null_li })),
      EvalVal::Dec128Ref(slice, 0, null) => {
        let null_li = copy_null_words(null, row_len, scratch);
        let mut out = scratch.take_i64(row_len);
        for (row, &v) in slice[..row_len].iter().enumerate() {
          if is_bit_set(&null_li, row) {
            out.push(0);
          } else if let Ok(i) = i64::try_from(v) {
            out.push(i);
          } else {
            scratch.put_i64(out);
            scratch.put_u64(null_li);
            return None;
          }
        }
        Some(EvalVal::Owned(BatchCol::Int8 {
          val_li: out,
          null_li,
        }))
      }
      EvalVal::Owned(BatchCol::Dec128 {
        val_li,
        scale: 0,
        null_li,
      }) => {
        let mut out = scratch.take_i64(val_li.len());
        for (row, &v) in val_li.iter().enumerate() {
          if is_bit_set(&null_li, row) {
            out.push(0);
          } else if let Ok(i) = i64::try_from(v) {
            out.push(i);
          } else {
            scratch.put_i64(out);
            scratch.put_i128(val_li);
            scratch.put_u64(null_li);
            return None;
          }
        }
        scratch.put_i128(val_li);
        Some(EvalVal::Owned(BatchCol::Int8 {
          val_li: out,
          null_li,
        }))
      }
      other => {
        other.recycle(scratch);
        None
      }
    },
    SqlType::Float4 => match val {
      EvalVal::F32Ref(_, _) | EvalVal::Owned(BatchCol::Float4 { .. }) => Some(val),
      EvalVal::Scalar(ScalarVal::Float4(_)) => Some(val),
      EvalVal::Scalar(ScalarVal::Int4(v)) => Some(EvalVal::Scalar(ScalarVal::Float4(v as f32))),
      EvalVal::I32Ref(slice, null) => {
        let mut out = scratch.take_f32(row_len);
        out.extend(slice[..row_len].iter().map(|&v| v as f32));
        let null_li = copy_null_words(null, row_len, scratch);
        Some(EvalVal::Owned(BatchCol::Float4 {
          val_li: out,
          null_li,
        }))
      }
      EvalVal::Owned(BatchCol::Int4 { val_li, null_li }) => {
        let mut out = scratch.take_f32(val_li.len());
        out.extend(val_li.iter().map(|&v| v as f32));
        scratch.put_i32(val_li);
        Some(EvalVal::Owned(BatchCol::Float4 {
          val_li: out,
          null_li,
        }))
      }
      other => {
        other.recycle(scratch);
        None
      }
    },
    SqlType::Float8 => match val {
      EvalVal::F64Ref(_, _) | EvalVal::Owned(BatchCol::Float8 { .. }) => Some(val),
      EvalVal::Scalar(ScalarVal::Float8(_)) => Some(val),
      EvalVal::Scalar(ScalarVal::Float4(v)) => {
        Some(EvalVal::Scalar(ScalarVal::Float8(f64::from(v))))
      }
      EvalVal::Scalar(ScalarVal::Int4(v)) => Some(EvalVal::Scalar(ScalarVal::Float8(f64::from(v)))),
      EvalVal::Scalar(ScalarVal::Int8(v)) => Some(EvalVal::Scalar(ScalarVal::Float8(v as f64))),
      EvalVal::F32Ref(slice, null) => {
        let mut out = scratch.take_f64(row_len);
        out.extend(slice[..row_len].iter().map(|&v| f64::from(v)));
        let null_li = copy_null_words(null, row_len, scratch);
        Some(EvalVal::Owned(BatchCol::Float8 {
          val_li: out,
          null_li,
        }))
      }
      EvalVal::I32Ref(slice, null) => {
        let mut out = scratch.take_f64(row_len);
        out.extend(slice[..row_len].iter().map(|&v| f64::from(v)));
        let null_li = copy_null_words(null, row_len, scratch);
        Some(EvalVal::Owned(BatchCol::Float8 {
          val_li: out,
          null_li,
        }))
      }
      EvalVal::I64Ref(slice, null) => {
        let mut out = scratch.take_f64(row_len);
        out.extend(slice[..row_len].iter().map(|&v| v as f64));
        let null_li = copy_null_words(null, row_len, scratch);
        Some(EvalVal::Owned(BatchCol::Float8 {
          val_li: out,
          null_li,
        }))
      }
      EvalVal::Owned(BatchCol::Float4 { val_li, null_li }) => {
        let mut out = scratch.take_f64(val_li.len());
        out.extend(val_li.iter().map(|&v| f64::from(v)));
        scratch.put_f32(val_li);
        Some(EvalVal::Owned(BatchCol::Float8 {
          val_li: out,
          null_li,
        }))
      }
      EvalVal::Owned(BatchCol::Int4 { val_li, null_li }) => {
        let mut out = scratch.take_f64(val_li.len());
        out.extend(val_li.iter().map(|&v| f64::from(v)));
        scratch.put_i32(val_li);
        Some(EvalVal::Owned(BatchCol::Float8 {
          val_li: out,
          null_li,
        }))
      }
      EvalVal::Owned(BatchCol::Int8 { val_li, null_li }) => {
        let mut out = scratch.take_f64(val_li.len());
        out.extend(val_li.iter().map(|&v| v as f64));
        scratch.put_i64(val_li);
        Some(EvalVal::Owned(BatchCol::Float8 {
          val_li: out,
          null_li,
        }))
      }
      other => {
        other.recycle(scratch);
        None
      }
    },
    SqlType::Numeric => match val {
      EvalVal::Dec64Ref(_, _, _)
      | EvalVal::Dec128Ref(_, _, _)
      | EvalVal::Owned(BatchCol::Dec64 { .. } | BatchCol::Dec128 { .. })
      | EvalVal::Scalar(ScalarVal::Dec(_, _)) => Some(val),
      EvalVal::Scalar(ScalarVal::Int4(v)) => {
        Some(EvalVal::Scalar(ScalarVal::Dec(i128::from(v), 0)))
      }
      EvalVal::Scalar(ScalarVal::Int8(v)) => {
        Some(EvalVal::Scalar(ScalarVal::Dec(i128::from(v), 0)))
      }
      EvalVal::I32Ref(slice, null) => {
        let mut out = scratch.take_i64(row_len);
        out.extend(slice[..row_len].iter().map(|&v| i64::from(v)));
        let null_li = copy_null_words(null, row_len, scratch);
        Some(EvalVal::Owned(BatchCol::Dec64 {
          val_li: out,
          scale: 0,
          null_li,
        }))
      }
      EvalVal::I64Ref(slice, null) => {
        let mut out = scratch.take_i64(row_len);
        out.extend_from_slice(&slice[..row_len]);
        let null_li = copy_null_words(null, row_len, scratch);
        Some(EvalVal::Owned(BatchCol::Dec64 {
          val_li: out,
          scale: 0,
          null_li,
        }))
      }
      EvalVal::Owned(BatchCol::Int4 { val_li, null_li }) => {
        let mut out = scratch.take_i64(val_li.len());
        out.extend(val_li.iter().map(|&v| i64::from(v)));
        scratch.put_i32(val_li);
        Some(EvalVal::Owned(BatchCol::Dec64 {
          val_li: out,
          scale: 0,
          null_li,
        }))
      }
      EvalVal::Owned(BatchCol::Int8 { val_li, null_li }) => {
        Some(EvalVal::Owned(BatchCol::Dec64 {
          val_li,
          scale: 0,
          null_li,
        }))
      }
      other => {
        other.recycle(scratch);
        None
      }
    },
    SqlType::Date => match val {
      EvalVal::DateRef(_, _) | EvalVal::Owned(BatchCol::Date { .. }) => Some(val),
      EvalVal::Scalar(ScalarVal::Date(_)) => Some(val),
      other => {
        other.recycle(scratch);
        None
      }
    },
    SqlType::Bool => match val {
      EvalVal::Owned(BatchCol::Bool { .. }) | EvalVal::Scalar(ScalarVal::Bool(_)) => Some(val),
      other => {
        other.recycle(scratch);
        None
      }
    },
    _ => {
      val.recycle(scratch);
      None
    }
  }
}
