//! General recursive columnar expression tree evaluator.
//!
//! Handles arbitrary nested arithmetic (`+`, `-`, `*`, `/`, unary `-`) over
//! `Int4`, `Int8`, `Float4`, `Float8`, `Decimal64`, and `Decimal128`, calendar
//! `EXTRACT`/`DATE_PART` on `Date`, numeric `CAST`, comparisons over numeric,
//! `Date`, and `Text` lanes, and three-valued boolean logic. Intermediate
//! column vectors are recycled through [`BatchScratch`], and sparse selection
//! vectors are gathered once at the leaves so inner operators run densely.

use anydb_base::{ColumnView, Datum};
use anydb_spi_type::SqlType;
use smallvec::SmallVec;

use super::{
  tree_arith::{eval_binary_arith, eval_neg},
  tree_buf::{BatchCol, BatchScratch, EvalVal, ScalarVal, is_bit_set, set_bit_idx},
  tree_cmp::{eval_cast, eval_cmp, eval_logic_binary, eval_logic_unary},
  tree_extract::{ExtractReq, eval_extract},
  word_len,
};
use crate::{
  error::Result,
  eval::EvalPolicy,
  func::FuncId,
  ir::{BinaryOp, ExprId, ExprIr, ExprNode, UnaryOp},
};

/// Evaluates `root` into a dense logical [`BatchCol`] over `view`.
///
/// Returns `Ok(None)` when any node is unsupported by the columnar tree kernel
/// so the caller falls back to scalar evaluation without partial writes.
pub fn eval_batch_tree<'a, V: ColumnView>(
  ir: &ExprIr<'_>,
  root: ExprId,
  view: &'a V,
  param_li: &[Datum<'a>],
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Result<Option<BatchCol>> {
  let row_len = view.row_len();
  if row_len == 0 {
    return Ok(None);
  }
  let Some(val) = eval_node(ir, root, view, param_li, policy, scratch)? else {
    return Ok(None);
  };
  match val.into_batch_col(row_len, view, scratch) {
    Some(col) => Ok(Some(col)),
    None => Ok(None),
  }
}

/// Evaluates `root` as a filter mask (`true` and not NULL) using the general
/// columnar tree evaluator.
pub fn eval_batch_mask_with_policy<'a, V: ColumnView>(
  ir: &ExprIr<'_>,
  root: ExprId,
  view: &'a V,
  param_li: &[Datum<'a>],
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Result<Option<Vec<u64>>> {
  let row_len = view.row_len();
  if row_len == 0 {
    return Ok(Some(Vec::new()));
  }
  let Some(val) = eval_node(ir, root, view, param_li, policy, scratch)? else {
    return Ok(None);
  };
  let Some(col) = val.into_batch_col(row_len, view, scratch) else {
    return Ok(None);
  };
  match col {
    BatchCol::Bool {
      bit_li,
      null_li,
      len,
    } => {
      let mask = BatchCol::Bool {
        bit_li,
        null_li: Vec::new(),
        len,
      }
      .into_filter_mask();
      let mut out = mask.unwrap_or_default();
      if !null_li.is_empty() {
        for (w, &nw) in out.iter_mut().zip(&null_li) {
          *w &= !nw;
        }
        scratch.put_u64(null_li);
      }
      Ok(Some(out))
    }
    other => {
      other.recycle(scratch);
      Ok(None)
    }
  }
}

pub(super) fn eval_node<'a, V: ColumnView>(
  ir: &ExprIr<'_>,
  expr_id: ExprId,
  view: &'a V,
  param_li: &[Datum<'a>],
  policy: EvalPolicy,
  scratch: &mut BatchScratch,
) -> Result<Option<EvalVal<'a>>> {
  let Some(node) = ir.node(expr_id) else {
    return Ok(None);
  };
  match node {
    ExprNode::Null => Ok(Some(EvalVal::Scalar(ScalarVal::Null))),
    ExprNode::Bool(v) => Ok(Some(EvalVal::Scalar(ScalarVal::Bool(*v)))),
    ExprNode::Int1(v) => Ok(Some(EvalVal::Scalar(ScalarVal::Int4(i32::from(*v))))),
    ExprNode::Int2(v) => Ok(Some(EvalVal::Scalar(ScalarVal::Int4(i32::from(*v))))),
    ExprNode::Int4(v) => Ok(Some(EvalVal::Scalar(ScalarVal::Int4(*v)))),
    ExprNode::Int8(v) => Ok(Some(EvalVal::Scalar(ScalarVal::Int8(*v)))),
    ExprNode::Float4(v) => Ok(Some(EvalVal::Scalar(ScalarVal::Float4(*v)))),
    ExprNode::Float8(v) => Ok(Some(EvalVal::Scalar(ScalarVal::Float8(*v)))),
    ExprNode::Text(v) => Ok(Some(EvalVal::Scalar(ScalarVal::Text(v)))),
    ExprNode::Param(slot) => {
      let Some(&datum) = param_li.get(*slot as usize) else {
        return Ok(None);
      };
      Ok(ScalarVal::from_datum(datum).map(EvalVal::Scalar))
    }
    ExprNode::Column(col) => Ok(load_column(*col as usize, view, scratch)),
    ExprNode::Unary { op, arg } => {
      let Some(val) = eval_node(ir, *arg, view, param_li, policy, scratch)? else {
        return Ok(None);
      };
      let res = match op {
        UnaryOp::Neg => eval_neg(val, view.row_len(), policy, scratch)?,
        UnaryOp::Not
        | UnaryOp::IsNull
        | UnaryOp::IsNotNull
        | UnaryOp::IsTrue
        | UnaryOp::IsFalse
        | UnaryOp::IsUnknown => eval_logic_unary(*op, val, view, scratch),
        UnaryOp::BitNot | UnaryOp::Abs => {
          val.recycle(scratch);
          None
        }
      };
      Ok(res)
    }
    ExprNode::Not(arg) => {
      let Some(val) = eval_node(ir, *arg, view, param_li, policy, scratch)? else {
        return Ok(None);
      };
      Ok(eval_logic_unary(UnaryOp::Not, val, view, scratch))
    }
    ExprNode::And(left, right) | ExprNode::Or(left, right) => {
      let is_and = matches!(node, ExprNode::And(_, _));
      let Some(lv) = eval_node(ir, *left, view, param_li, policy, scratch)? else {
        return Ok(None);
      };
      if expr_may_throw(ir, *right) {
        let row_len = view.row_len();
        let Some(lb_col) = lv.into_batch_col(row_len, view, scratch) else {
          return Ok(None);
        };
        let (all_short, any_short) = bool_short_stats(&lb_col, is_and);
        if all_short {
          return Ok(Some(EvalVal::Owned(lb_col)));
        }
        if any_short {
          lb_col.recycle(scratch);
          return Ok(None);
        }
        let lv = EvalVal::Owned(lb_col);
        let Some(rv) = eval_node(ir, *right, view, param_li, policy, scratch)? else {
          lv.recycle(scratch);
          return Ok(None);
        };
        return Ok(eval_logic_binary(is_and, lv, rv, view, scratch));
      }
      let Some(rv) = eval_node(ir, *right, view, param_li, policy, scratch)? else {
        lv.recycle(scratch);
        return Ok(None);
      };
      Ok(eval_logic_binary(is_and, lv, rv, view, scratch))
    }
    ExprNode::Binary { op, left, right } => {
      let Some(lv) = eval_node(ir, *left, view, param_li, policy, scratch)? else {
        return Ok(None);
      };
      let Some(rv) = eval_node(ir, *right, view, param_li, policy, scratch)? else {
        lv.recycle(scratch);
        return Ok(None);
      };
      match op {
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div => {
          eval_binary_arith(*op, lv, rv, view.row_len(), policy, scratch)
        }
        BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
          Ok(eval_cmp(*op, lv, rv, view, policy, scratch))
        }
        _ => {
          lv.recycle(scratch);
          rv.recycle(scratch);
          Ok(None)
        }
      }
    }
    ExprNode::Cast { arg, to, type_mod } => {
      if *type_mod >= 0 {
        return Ok(None);
      }
      let Some(val) = eval_node(ir, *arg, view, param_li, policy, scratch)? else {
        return Ok(None);
      };
      Ok(eval_cast(val, *to, view.row_len(), scratch))
    }
    ExprNode::FuncCall { id, arg_li } => {
      if !matches!(
        id,
        FuncId::Extract | FuncId::ExtractTs | FuncId::DatePart | FuncId::DatePartTs
      ) {
        return Ok(None);
      }
      let Some(args) = ir.arg_slice(arg_li.clone()) else {
        return Ok(None);
      };
      if args.len() != 2 {
        return Ok(None);
      }
      eval_extract(
        ExtractReq {
          id: *id,
          field_id: args[0],
          source_id: args[1],
        },
        ir,
        view,
        param_li,
        policy,
        scratch,
      )
    }
    _ => Ok(None),
  }
}

/// Loads a column into an [`EvalVal`], borrowing densely or gathering sparsely.
fn load_column<'a, V: ColumnView>(
  col: usize,
  view: &'a V,
  scratch: &mut BatchScratch,
) -> Option<EvalVal<'a>> {
  let row_len = view.row_len();
  let ty = view.col_ty(col)?;
  if view.text_lane(col).is_some() {
    return Some(EvalVal::TextCol(col));
  }
  if view.is_dense() {
    let null = view.null_word_li(col).filter(|s| !s.is_empty());
    return match ty {
      SqlType::Int4 => Some(EvalVal::I32Ref(view.i32_lane(col)?, null)),
      SqlType::Int8 => Some(EvalVal::I64Ref(view.i64_lane(col)?, null)),
      SqlType::Float4 => Some(EvalVal::F32Ref(view.f32_lane(col)?, null)),
      SqlType::Float8 => Some(EvalVal::F64Ref(view.f64_lane(col)?, null)),
      SqlType::Date => Some(EvalVal::DateRef(view.date_lane(col)?, null)),
      SqlType::Numeric => {
        if let Some((slice, scale)) = view.decimal64_lane(col) {
          Some(EvalVal::Dec64Ref(slice, scale, null))
        } else if let Some((slice, scale)) = view.decimal128_lane(col) {
          Some(EvalVal::Dec128Ref(slice, scale, null))
        } else {
          None
        }
      }
      SqlType::Bool => {
        let words = word_len(row_len);
        let mut bit_li = scratch.take_u64(words);
        bit_li.resize(words, 0);
        let mut null_li = Vec::new();
        for row in 0..row_len {
          if view.is_null(col, row) {
            if null_li.is_empty() {
              null_li = scratch.take_u64(words);
              null_li.resize(words, 0);
            }
            set_bit_idx(&mut null_li, row);
          } else if view.bool_at(col, row)? {
            set_bit_idx(&mut bit_li, row);
          }
        }
        Some(EvalVal::Owned(BatchCol::Bool {
          bit_li,
          null_li,
          len: row_len,
        }))
      }
      _ => None,
    };
  }
  // Sparse selection: gather active logical rows once into dense vectors.
  let null_src = view.null_word_li(col).filter(|s| !s.is_empty());
  let mut phys_li: SmallVec<[usize; 128]> = SmallVec::with_capacity(row_len);
  for row in 0..row_len {
    phys_li.push(view.physical_row(row)?);
  }
  let null_li = gather_null_words(null_src, &phys_li, scratch);
  match ty {
    SqlType::Int4 => {
      let src = view.i32_lane(col)?;
      let mut val_li = scratch.take_i32(row_len);
      for &p in &phys_li {
        val_li.push(*src.get(p)?);
      }
      Some(EvalVal::Owned(BatchCol::Int4 { val_li, null_li }))
    }
    SqlType::Int8 => {
      let src = view.i64_lane(col)?;
      let mut val_li = scratch.take_i64(row_len);
      for &p in &phys_li {
        val_li.push(*src.get(p)?);
      }
      Some(EvalVal::Owned(BatchCol::Int8 { val_li, null_li }))
    }
    SqlType::Float4 => {
      let src = view.f32_lane(col)?;
      let mut val_li = scratch.take_f32(row_len);
      for &p in &phys_li {
        val_li.push(*src.get(p)?);
      }
      Some(EvalVal::Owned(BatchCol::Float4 { val_li, null_li }))
    }
    SqlType::Float8 => {
      let src = view.f64_lane(col)?;
      let mut val_li = scratch.take_f64(row_len);
      for &p in &phys_li {
        val_li.push(*src.get(p)?);
      }
      Some(EvalVal::Owned(BatchCol::Float8 { val_li, null_li }))
    }
    SqlType::Date => {
      let src = view.date_lane(col)?;
      let mut val_li = scratch.take_i32(row_len);
      for &p in &phys_li {
        val_li.push(*src.get(p)?);
      }
      Some(EvalVal::Owned(BatchCol::Date { val_li, null_li }))
    }
    SqlType::Numeric => {
      if let Some((src, scale)) = view.decimal64_lane(col) {
        let mut val_li = scratch.take_i64(row_len);
        for &p in &phys_li {
          val_li.push(*src.get(p)?);
        }
        Some(EvalVal::Owned(BatchCol::Dec64 {
          val_li,
          scale,
          null_li,
        }))
      } else if let Some((src, scale)) = view.decimal128_lane(col) {
        let mut val_li = scratch.take_i128(row_len);
        for &p in &phys_li {
          val_li.push(*src.get(p)?);
        }
        Some(EvalVal::Owned(BatchCol::Dec128 {
          val_li,
          scale,
          null_li,
        }))
      } else {
        scratch.put_u64(null_li);
        None
      }
    }
    SqlType::Bool => {
      let words = word_len(row_len);
      let mut bit_li = scratch.take_u64(words);
      bit_li.resize(words, 0);
      for (row, &phys) in phys_li.iter().enumerate() {
        if !is_bit_set(&null_li, row) && view.bool_at(col, phys)? {
          set_bit_idx(&mut bit_li, row);
        }
      }
      Some(EvalVal::Owned(BatchCol::Bool {
        bit_li,
        null_li,
        len: row_len,
      }))
    }
    _ => {
      scratch.put_u64(null_li);
      None
    }
  }
}

fn gather_null_words(
  null_src: Option<&[u64]>,
  phys_li: &[usize],
  scratch: &mut BatchScratch,
) -> Vec<u64> {
  let Some(src) = null_src else {
    return Vec::new();
  };
  let row_len = phys_li.len();
  let words = word_len(row_len);
  let mut out = scratch.take_u64(words);
  out.resize(words, 0);
  let mut any = false;
  for (row, &phys) in phys_li.iter().enumerate() {
    if is_bit_set(src, phys) {
      set_bit_idx(&mut out, row);
      any = true;
    }
  }
  if !any {
    scratch.put_u64(out);
    return Vec::new();
  }
  out
}

/// Returns `(all_short_circuit, any_short_circuit)` for a boolean column:
/// `FALSE` short-circuits `AND`; `TRUE` short-circuits `OR`.
fn bool_short_stats(col: &BatchCol, is_and: bool) -> (bool, bool) {
  let BatchCol::Bool {
    bit_li,
    null_li,
    len,
  } = col
  else {
    return (false, true);
  };
  let mut all_short = true;
  let mut any_short = false;
  let words = word_len(*len);
  for i in 0..words {
    let valid_bits = if i + 1 == words && !len.is_multiple_of(64) {
      (1_u64 << (len % 64)) - 1
    } else {
      u64::MAX
    };
    let bw = bit_li.get(i).copied().unwrap_or(0);
    let nw = null_li.get(i).copied().unwrap_or(0);
    let short_mask = if is_and { !bw & !nw } else { bw & !nw } & valid_bits;
    if short_mask != 0 {
      any_short = true;
    }
    if short_mask != valid_bits {
      all_short = false;
    }
  }
  (all_short, any_short)
}

/// Whether evaluating `root` might raise a runtime error (division by zero,
/// overflow, cast error, or function error), requiring short-circuit safety.
fn expr_may_throw(ir: &ExprIr<'_>, root: ExprId) -> bool {
  let mut stack: SmallVec<[ExprId; 32]> = SmallVec::from_slice(&[root]);
  while let Some(id) = stack.pop() {
    let Some(node) = ir.node(id) else {
      return true;
    };
    match node {
      ExprNode::Binary {
        op: BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod,
        ..
      }
      | ExprNode::Unary {
        op: UnaryOp::Neg, ..
      }
      | ExprNode::Cast { .. }
      | ExprNode::FuncCall { .. }
      | ExprNode::SqlUdf(_) => return true,
      _ => ir.for_each_child(node, |child| stack.push(child)),
    }
  }
  false
}
