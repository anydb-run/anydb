//! Constant extraction, key encoding, and column unwrapping helpers for selectivity.

use core::{cmp::Ordering, str::FromStr};

use anydb_base::{ColId, Datum, OwnedDatum, SqlDecimal, SqlType, TableId};
use anydb_expr::{
  BinaryOp, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, UnaryOp, cast_datum, eval_row,
};
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use anydb_tuple::encode_date_wire;

use crate::{
  catalog::StatsCatalogSpi,
  ir::{BoundValue, PlanRef, Slot},
};

pub(super) fn effective_ndv(
  stats: &dyn StatsCatalogSpi,
  table_id: TableId,
  col_id: ColId,
) -> Option<u64> {
  let col_stat = stats.col_stat(table_id, col_id)?;
  if col_stat.ndv == 0 {
    return None;
  }
  let row_cap = stats
    .table_stat(table_id)
    .map_or(u64::MAX, |t| t.row_cnt.max(1));
  Some(col_stat.ndv.min(row_cap))
}

/// Unwraps pure `Column` and `Cast` wrappers (kept strict for index/graph matching).
pub(super) fn unwrap_col_slot(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<(usize, SqlType)> {
  while let Some(node) = plan.expr.node(expr) {
    match node {
      ExprNode::Column(slot) => return Some((*slot as usize, plan.expr_ty(expr).sql_type)),
      ExprNode::Cast { arg, .. } => expr = *arg,
      _ => return None,
    }
  }
  None
}

/// Unwraps `Cast` and `Rtrim(bpchar)` wrappers emitted for `bpchar` comparisons.
///
/// PostgreSQL ignores trailing spaces in `character(n)` comparisons, so the
/// binder wraps `bpchar` operands in `FuncId::Rtrim`. Unwrapping that wrapper
/// lets selectivity and join-edge estimators recognize the underlying column.
pub(super) fn unwrap_filter_col_slot(
  plan: &PlanRef<'_>,
  mut expr: ExprId,
) -> Option<(usize, SqlType)> {
  while let Some(node) = plan.expr.node(expr) {
    match node {
      ExprNode::Column(slot) => return Some((*slot as usize, plan.expr_ty(expr).sql_type)),
      ExprNode::Cast { arg, .. } => expr = *arg,
      ExprNode::FuncCall {
        id: FuncId::Rtrim,
        arg_li,
      } => match plan.expr.arg_slice(arg_li.clone()) {
        Some(&[only]) if is_bpchar_expr(plan, only) => expr = only,
        _ => return None,
      },
      _ => return None,
    }
  }
  None
}

fn is_bpchar_expr(plan: &PlanRef<'_>, mut expr: ExprId) -> bool {
  while let Some(node) = plan.expr.node(expr) {
    if plan.expr_ty(expr).sql_type == SqlType::Bpchar {
      return true;
    }
    match node {
      ExprNode::Cast { arg, .. } => expr = *arg,
      _ => return false,
    }
  }
  false
}

pub(super) fn const_text(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<String> {
  loop {
    match plan.expr.node(expr)? {
      ExprNode::Cast { arg, .. } => expr = *arg,
      ExprNode::FuncCall {
        id: FuncId::Rtrim,
        arg_li,
      } => match plan.expr.arg_slice(arg_li.clone())? {
        [only] => expr = *only,
        _ => return None,
      },
      _ => break,
    }
  }
  match plan.expr.node(expr)? {
    ExprNode::Text(text) => Some((*text).to_string()),
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(BoundValue::Text(text)) => Some(text.clone()),
      _ => None,
    },
    _ => None,
  }
}

pub(super) fn cast_to_ty(
  datum: OwnedDatum,
  from_ty: SqlType,
  to_ty: SqlType,
) -> Option<OwnedDatum> {
  let is_text = |t: SqlType| {
    matches!(
      t,
      SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::Name
    )
  };
  if to_ty == SqlType::Unknown || from_ty == to_ty || (is_text(from_ty) && is_text(to_ty)) {
    return Some(datum);
  }
  if to_ty == SqlType::TimestampTz && from_ty != SqlType::TimestampTz {
    return None;
  }
  Some(OwnedDatum::from(
    cast_datum(datum.as_datum(), to_ty, &EvalCtx::new(&[], &[])).ok()?,
  ))
}

fn datum_to_f64(datum: OwnedDatum) -> Option<f64> {
  match datum {
    OwnedDatum::Int1(v) => Some(f64::from(v)),
    OwnedDatum::Uint1(v) => Some(f64::from(v)),
    OwnedDatum::Int2(v) => Some(f64::from(v)),
    OwnedDatum::Uint2(v) => Some(f64::from(v)),
    OwnedDatum::Int4(v) => Some(f64::from(v)),
    OwnedDatum::Uint4(v) => Some(f64::from(v)),
    OwnedDatum::Int8(v) => Some(v as f64),
    OwnedDatum::Uint8(v) => Some(v as f64),
    OwnedDatum::Float4(v) => Some(f64::from(v)),
    OwnedDatum::Float8(v) => Some(v),
    OwnedDatum::Numeric(v) => v.to_string().trim().parse::<f64>().ok(),
    // Match `encode_date_wire` so `Date` projections align with TiKV histograms.
    OwnedDatum::Date(day) => Some(encode_date_wire(day) as f64),
    OwnedDatum::Timestamp(ts) => Some(ts.as_microsecond() as f64),
    _ => None,
  }
}

pub(super) fn const_f64(plan: &PlanRef<'_>, expr: ExprId) -> Option<f64> {
  datum_to_f64(const_owned_datum(plan, expr)?.0)
}

/// Evaluates `expr` as a float aligned with `col_ty` so `Date`/`Timestamp`
/// comparisons share the same unit as the column histogram.
pub(super) fn const_col_f64(plan: &PlanRef<'_>, expr: ExprId, col_ty: SqlType) -> Option<f64> {
  let (datum, src_ty) = const_owned_datum(plan, expr)?;
  let target = cast_to_ty(datum, src_ty, col_ty)?;
  datum_to_f64(target)
}

pub(super) fn const_owned_datum(plan: &PlanRef<'_>, expr: ExprId) -> Option<(OwnedDatum, SqlType)> {
  match plan.expr.node(expr)? {
    ExprNode::Bool(v) => Some((OwnedDatum::Bool(*v), SqlType::Bool)),
    ExprNode::Int1(v) => Some((OwnedDatum::Int1(*v), SqlType::Int1)),
    ExprNode::Uint1(v) => Some((OwnedDatum::Uint1(*v), SqlType::Uint1)),
    ExprNode::Int2(v) => Some((OwnedDatum::Int2(*v), SqlType::Int2)),
    ExprNode::Uint2(v) => Some((OwnedDatum::Uint2(*v), SqlType::Uint2)),
    ExprNode::Int4(v) => Some((OwnedDatum::Int4(*v), SqlType::Int4)),
    ExprNode::Uint4(v) => Some((OwnedDatum::Uint4(*v), SqlType::Uint4)),
    ExprNode::Int8(v) => Some((OwnedDatum::Int8(*v), SqlType::Int8)),
    ExprNode::Uint8(v) => Some((OwnedDatum::Uint8(*v), SqlType::Uint8)),
    ExprNode::Int128(v) => Some((OwnedDatum::Int128(*v), SqlType::Int128)),
    ExprNode::Uint128(v) => Some((OwnedDatum::Uint128(*v), SqlType::Uint128)),
    ExprNode::Float4(v) => Some((OwnedDatum::Float4(*v), SqlType::Float4)),
    ExprNode::Float8(v) => Some((OwnedDatum::Float8(*v), SqlType::Float8)),
    ExprNode::Text(s) => Some((OwnedDatum::Text((*s).into()), SqlType::Text)),
    ExprNode::Bytea(b) => Some((OwnedDatum::Bytea((*b).into()), SqlType::Bytea)),
    // `encode_key_col_into` encodes `Datum::Uuid` identically to its 16 raw bytes.
    ExprNode::Uuid(u) => Some((OwnedDatum::Bytea(u.as_slice().into()), SqlType::Uuid)),
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg,
    } => {
      let (inner, ty) = const_owned_datum(plan, *arg)?;
      let neg = match inner {
        OwnedDatum::Int1(v) => OwnedDatum::Int1(v.checked_neg()?),
        OwnedDatum::Int2(v) => OwnedDatum::Int2(v.checked_neg()?),
        OwnedDatum::Int4(v) => OwnedDatum::Int4(v.checked_neg()?),
        OwnedDatum::Int8(v) => OwnedDatum::Int8(v.checked_neg()?),
        OwnedDatum::Int128(v) => OwnedDatum::Int128(v.get().checked_neg()?.into()),
        OwnedDatum::Float4(v) => OwnedDatum::Float4(-v),
        OwnedDatum::Float8(v) => OwnedDatum::Float8(-v),
        OwnedDatum::Numeric(v) => OwnedDatum::Numeric(v.neg_val()),
        _ => return None,
      };
      Some((neg, ty))
    }
    ExprNode::Cast { arg, to, .. } => {
      let (inner, inner_ty) = const_owned_datum(plan, *arg)?;
      Some((cast_to_ty(inner, inner_ty, *to)?, *to))
    }
    ExprNode::FuncCall {
      id: FuncId::Rtrim,
      arg_li,
    } => match plan.expr.arg_slice(arg_li.clone())? {
      [only] => {
        let (inner, inner_ty) = const_owned_datum(plan, *only)?;
        match inner {
          OwnedDatum::Text(text) => {
            let trimmed = text.trim_end_matches(' ');
            Some((OwnedDatum::Text(trimmed), SqlType::Text))
          }
          other => Some((other, inner_ty)),
        }
      }
      _ => None,
    },
    ExprNode::Binary {
      op: op @ (BinaryOp::Add | BinaryOp::Sub),
      left,
      right,
    } => {
      let (l_datum, l_ty) = const_owned_datum(plan, *left)?;
      let (r_datum, r_ty) = const_owned_datum(plan, *right)?;
      if !is_temporal_arith_pair(l_ty, r_ty) {
        return None;
      }
      eval_const_temporal_binary(*op, l_datum, r_datum)
    }
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(BoundValue::Text(s)) => {
        Some((OwnedDatum::Text(s.clone().into()), SqlType::Text))
      }
      Slot::Literal(BoundValue::Bytea(b)) => {
        Some((OwnedDatum::Bytea(b.clone().into()), SqlType::Bytea))
      }
      Slot::Literal(BoundValue::Numeric(s)) => Some((
        OwnedDatum::Numeric(SqlDecimal::from_str(s.trim()).ok()?),
        SqlType::Numeric,
      )),
      Slot::Literal(BoundValue::Date(day)) => Some((OwnedDatum::Date(*day), SqlType::Date)),
      Slot::Literal(BoundValue::Timestamp(micro)) => {
        Some((OwnedDatum::timestamp_micros(*micro)?, SqlType::Timestamp))
      }
      Slot::Literal(BoundValue::Interval(iv)) => {
        Some((OwnedDatum::Interval(*iv), SqlType::Interval))
      }
      _ => None,
    },
    _ => None,
  }
}

const fn is_temporal_arith_pair(left: SqlType, right: SqlType) -> bool {
  matches!(
    (left, right),
    (SqlType::Date | SqlType::Timestamp, SqlType::Interval)
      | (SqlType::Interval, SqlType::Date | SqlType::Timestamp)
      | (
        SqlType::Date,
        SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
      )
      | (
        SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8,
        SqlType::Date
      )
  )
}

fn eval_const_temporal_binary(
  op: BinaryOp,
  left: OwnedDatum,
  right: OwnedDatum,
) -> Option<(OwnedDatum, SqlType)> {
  let node_li = [
    ExprNode::Param(0),
    ExprNode::Param(1),
    ExprNode::Binary {
      op,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let slot_li = [left.as_datum(), right.as_datum()];
  let ir = ExprIr::from_node_li(&node_li);
  let ctx = EvalCtx::new(&[], &slot_li);
  let datum = eval_row(&ir, ExprId(2), &ctx).ok()?;
  let ty = match datum {
    Datum::Date(_) => SqlType::Date,
    Datum::Timestamp(_) => SqlType::Timestamp,
    Datum::Interval(_) => SqlType::Interval,
    _ => return None,
  };
  Some((OwnedDatum::from(datum), ty))
}

/// Encodes a constant expression into the memcomparable byte format produced by
/// `encode_key_col_into` so `TopN` and `ByteHistogram` lookups match `ANALYZE`.
pub(super) fn const_mcv_key(
  plan: &PlanRef<'_>,
  expr: ExprId,
  col_ty: SqlType,
) -> Option<IndexKeyBuf> {
  let (datum, src_ty) = const_owned_datum(plan, expr)?;
  let target = cast_to_ty(datum, src_ty, col_ty)?;
  let mut buf = IndexKeyBuf::new();
  encode_key_col_into(target.as_datum(), &mut buf).ok()?;
  Some(buf)
}

/// Compares two constant expressions using memcomparable byte encoding when
/// available, falling back to `f64` projection for un-encodable literals.
pub(super) fn compare_const_expr(
  plan: &PlanRef<'_>,
  col_ty: SqlType,
  left: ExprId,
  right: ExprId,
) -> Option<Ordering> {
  if let (Some(lk), Some(rk)) = (
    const_mcv_key(plan, left, col_ty),
    const_mcv_key(plan, right, col_ty),
  ) {
    return Some(lk.as_slice().cmp(rk.as_slice()));
  }
  let (Some(lv), Some(rv)) = (
    const_col_f64(plan, left, col_ty),
    const_col_f64(plan, right, col_ty),
  ) else {
    return None;
  };
  lv.partial_cmp(&rv)
}
