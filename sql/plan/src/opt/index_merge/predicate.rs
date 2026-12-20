use anydb_index::index_key_order_preserving;

use super::*;
use crate::opt::keyrange::{
  ColumnRange, LikeRange, commute_comparison, comparison_column_range, is_lossless_text_cast,
  is_text_cast_type, is_text_type, like_column_range, literal_text, prefix_bound,
  strip_lossless_cast,
};

pub(super) fn encode_range_pred(
  plan: &PlanRef<'_>,
  pred: &ColPred,
  prefix: &[u8],
  allow_unbounded_upper: bool,
) -> Option<(KeyBound, KeyBound)> {
  if !index_key_order_preserving(pred.col_ty) {
    return None;
  }
  let default_lower = || {
    if allow_unbounded_upper && prefix.is_empty() {
      KeyBound::Unbounded
    } else {
      KeyBound::Included(prefix.to_vec())
    }
  };
  let default_upper = || {
    if allow_unbounded_upper && prefix.is_empty() {
      KeyBound::Unbounded
    } else {
      strinc(prefix).map_or(KeyBound::Unbounded, KeyBound::Excluded)
    }
  };
  let place = |bound: KeyBound, default: KeyBound| match bound {
    KeyBound::Unbounded => default,
    _ => prefix_bound(prefix, bound),
  };

  if pred.op == BinaryOp::Like {
    let text = literal_text(plan, pred.lit_expr)?;
    let (lo, hi) = match like_column_range(text, |raw| {
      let mut buf = IndexKeyBuf::new();
      encode_key_col_into(Datum::Bytea(raw), &mut buf).ok()?;
      Some(buf.to_vec())
    }) {
      LikeRange::Exact { begin, end } | LikeRange::Necessary { begin, end } => (begin, end),
      LikeRange::Unprunable => return None,
    };
    let lo = place(lo, default_lower());
    let hi = place(hi, default_upper());
    return Some((lo, hi));
  }
  if !matches!(
    pred.op,
    BinaryOp::Gt | BinaryOp::Ge | BinaryOp::Lt | BinaryOp::Le
  ) {
    return None;
  }

  let datum = literal_datum(plan, pred.lit_expr, pred.col_ty)?;
  let mut col_key = IndexKeyBuf::new();
  encode_key_col_into(datum.as_datum(), &mut col_key).ok()?;
  let range = comparison_column_range(pred.col_ty, &col_key, pred.op)?;
  let ColumnRange::Bounds { begin, end } = range else {
    return Some((
      KeyBound::Included(Vec::new()),
      KeyBound::Excluded(Vec::new()),
    ));
  };
  Some((place(begin, default_lower()), place(end, default_upper())))
}

pub(super) fn collect_and_conjuncts(plan: &PlanRef<'_>, root: ExprId, out: &mut Vec<ExprId>) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
}

pub(super) fn collect_or_arms(plan: &PlanRef<'_>, root: ExprId, out: &mut Vec<ExprId>) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::Or(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
}

pub(super) fn extract_col_pred(
  plan: &PlanRef<'_>,
  expr: ExprId,
  scan_col_li: &[ColId],
  meta: &TableMeta,
  stats: &dyn StatsCatalogSpi,
) -> Option<ColPred> {
  let ExprNode::Binary { op, left, right } = plan.expr.node(expr)? else {
    return None;
  };
  let (norm_op, col_slot, lit_expr) = if let Some(slot) = unwrap_col_slot(plan, *left) {
    (*op, slot, *right)
  } else {
    let slot = unwrap_col_slot(plan, *right)?;
    (commute_comparison(*op)?, slot, *left)
  };
  let col_id = *scan_col_li.get(col_slot)?;
  let col_ty = meta.column(col_id).map_or(SqlType::Unknown, |c| c.pg_type);
  let class = match norm_op {
    BinaryOp::Eq => PredClass::Eq,
    BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => PredClass::Range,
    BinaryOp::Like if is_text_type(col_ty) => PredClass::Range,
    _ => return None,
  };
  let datum = literal_datum(plan, lit_expr, col_ty)?;

  let col_stat = stats.col_stat(meta.table_id, col_id);
  let selectivity = match class {
    PredClass::Eq => col_stat.map_or(DEFAULT_POINT_SELECTIVITY, |stat| {
      let mut key_buf = IndexKeyBuf::new();
      if encode_key_col_into(datum.as_datum(), &mut key_buf).is_ok() {
        stat.selectivity_eq_bytes(&key_buf).clamp(0.0, 1.0)
      } else {
        stat.selectivity_eq(0.0).clamp(0.0, 1.0)
      }
    }),
    PredClass::Range => col_stat.map_or(DEFAULT_RANGE_SELECTIVITY, |stat| {
      if norm_op == BinaryOp::Like {
        let Some(text) = literal_text(plan, lit_expr) else {
          return DEFAULT_RANGE_SELECTIVITY;
        };
        let (lo, hi) = match like_column_range(text, |raw| {
          let mut buf = IndexKeyBuf::new();
          encode_key_col_into(Datum::Bytea(raw), &mut buf).ok()?;
          Some(buf.to_vec())
        }) {
          LikeRange::Exact { begin, end } | LikeRange::Necessary { begin, end } => (begin, end),
          LikeRange::Unprunable => return DEFAULT_RANGE_SELECTIVITY,
        };
        let low = match &lo {
          KeyBound::Included(b) | KeyBound::Excluded(b) => Some(b.as_slice()),
          KeyBound::Unbounded => None,
        };
        let high = match &hi {
          KeyBound::Included(b) | KeyBound::Excluded(b) => Some(b.as_slice()),
          KeyBound::Unbounded => None,
        };
        return stat.selectivity_range_bytes(low, high).clamp(0.0, 1.0);
      }
      let mut key_buf = IndexKeyBuf::new();
      if encode_key_col_into(datum.as_datum(), &mut key_buf).is_ok() {
        match norm_op {
          BinaryOp::Gt | BinaryOp::Ge => stat
            .selectivity_range_bytes(Some(key_buf.as_slice()), None)
            .clamp(0.0, 1.0),
          BinaryOp::Lt | BinaryOp::Le => stat
            .selectivity_range_bytes(None, Some(key_buf.as_slice()))
            .clamp(0.0, 1.0),
          _ => DEFAULT_RANGE_SELECTIVITY,
        }
      } else {
        DEFAULT_RANGE_SELECTIVITY
      }
    }),
  };
  let correlation = col_stat.map_or(0.0, |stat| stat.correlation.clamp(-1.0, 1.0));

  Some(ColPred {
    col_id,
    col_ty,
    op: norm_op,
    lit_expr,
    class,
    selectivity,
    correlation,
  })
}

pub(super) const fn is_text_family(ty: SqlType) -> bool {
  matches!(ty, SqlType::Text | SqlType::Varchar | SqlType::Char)
}

pub(super) fn unwrap_col_slot(plan: &PlanRef<'_>, expr: ExprId) -> Option<usize> {
  match plan.expr.node(strip_lossless_cast(plan, expr)?)? {
    ExprNode::Column(slot) => usize::try_from(*slot).ok(),
    _ => None,
  }
}

pub(super) const fn datum_as_i64(datum: &OwnedDatum) -> Option<i64> {
  match datum {
    OwnedDatum::Int1(v) => Some(*v as i64),
    OwnedDatum::Int2(v) => Some(*v as i64),
    OwnedDatum::Int4(v) => Some(*v as i64),
    OwnedDatum::Int8(v) => Some(*v),
    _ => None,
  }
}

pub(super) fn eval_literal_int(plan: &PlanRef<'_>, expr: ExprId) -> Option<i128> {
  match plan.expr.node(expr)? {
    ExprNode::Int1(v) => Some(i128::from(*v)),
    ExprNode::Int2(v) => Some(i128::from(*v)),
    ExprNode::Int4(v) => Some(i128::from(*v)),
    ExprNode::Int8(v) => Some(i128::from(*v)),
    ExprNode::Int128(v) => Some(v.get()),
    ExprNode::Uint1(v) => Some(i128::from(*v)),
    ExprNode::Uint2(v) => Some(i128::from(*v)),
    ExprNode::Uint4(v) => Some(i128::from(*v)),
    ExprNode::Uint8(v) => Some(i128::from(*v)),
    ExprNode::Uint128(v) => i128::try_from(v.get()).ok(),
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg,
    } => eval_literal_int(plan, *arg).and_then(i128::checked_neg),
    _ => None,
  }
}

pub(super) fn eval_literal_datum(
  plan: &PlanRef<'_>,
  expr: ExprId,
) -> Option<(OwnedDatum, SqlType)> {
  match plan.expr.node(expr)? {
    ExprNode::Bool(v) => Some((OwnedDatum::Bool(*v), SqlType::Bool)),
    ExprNode::Int1(v) => Some((OwnedDatum::Int1(*v), SqlType::Int1)),
    ExprNode::Int2(v) => Some((OwnedDatum::Int2(*v), SqlType::Int2)),
    ExprNode::Int4(v) => Some((OwnedDatum::Int4(*v), SqlType::Int4)),
    ExprNode::Int8(v) => Some((OwnedDatum::Int8(*v), SqlType::Int8)),
    ExprNode::Int128(v) => Some((OwnedDatum::Int128(*v), SqlType::Int128)),
    ExprNode::Uint1(v) => Some((OwnedDatum::Uint1(*v), SqlType::Uint1)),
    ExprNode::Uint2(v) => Some((OwnedDatum::Uint2(*v), SqlType::Uint2)),
    ExprNode::Uint4(v) => Some((OwnedDatum::Uint4(*v), SqlType::Uint4)),
    ExprNode::Uint8(v) => Some((OwnedDatum::Uint8(*v), SqlType::Uint8)),
    ExprNode::Uint128(v) => Some((OwnedDatum::Uint128(*v), SqlType::Uint128)),
    ExprNode::Float4(v) => Some((OwnedDatum::Float4(*v), SqlType::Float4)),
    ExprNode::Float8(v) => Some((OwnedDatum::Float8(*v), SqlType::Float8)),
    ExprNode::Text(s) => Some((OwnedDatum::Text((*s).into()), SqlType::Text)),
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg,
    } => {
      if let Some(neg) = eval_literal_int(plan, expr) {
        if let Ok(v) = i64::try_from(neg) {
          return Some((OwnedDatum::Int8(v), SqlType::Int8));
        }
        return Some((OwnedDatum::Int128(neg.into()), SqlType::Int128));
      }
      let (inner, ty) = eval_literal_datum(plan, *arg)?;
      match inner {
        OwnedDatum::Float4(v) => Some((OwnedDatum::Float4(-v), ty)),
        OwnedDatum::Float8(v) => Some((OwnedDatum::Float8(-v), ty)),
        OwnedDatum::Numeric(v) => Some((OwnedDatum::Numeric(v.neg_val()), ty)),
        _ => None,
      }
    }
    ExprNode::Param(slot) => {
      let entry = plan.slot_li.get(*slot as usize)?;
      let ctx = EvalCtx::new(&[], &[]);
      match entry {
        Slot::Literal(BoundValue::Text(s)) => {
          Some((OwnedDatum::Text(s.clone().into()), SqlType::Text))
        }
        Slot::Literal(BoundValue::Bytea(b)) => {
          Some((OwnedDatum::Bytea(b.clone().into()), SqlType::Bytea))
        }
        Slot::Literal(BoundValue::Numeric(s)) => {
          let casted = cast_datum(Datum::Text(s.as_str()), SqlType::Numeric, &ctx).ok()?;
          Some((OwnedDatum::from(casted), SqlType::Numeric))
        }
        Slot::Literal(BoundValue::Date(day)) => Some((OwnedDatum::Date(*day), SqlType::Date)),
        Slot::Literal(BoundValue::Timestamp(micro)) => {
          Some((OwnedDatum::timestamp_micros(*micro)?, SqlType::Timestamp))
        }
        Slot::Literal(BoundValue::Interval(interval)) => {
          Some((OwnedDatum::Interval(*interval), SqlType::Interval))
        }
        _ => None,
      }
    }
    ExprNode::Cast { arg, to, type_mod } => {
      if *type_mod >= 0 {
        return None;
      }
      let (inner, inner_ty) = eval_literal_datum(plan, *arg)?;
      if is_text_cast_type(inner_ty)
        && is_text_cast_type(*to)
        && !is_lossless_text_cast(inner_ty, *to, *type_mod)
      {
        return None;
      }
      // Timezone-dependent `timestamptz` casts rely on the session timezone,
      // which the stateless planner does not carry.
      if *to == SqlType::TimestampTz && inner_ty != SqlType::TimestampTz {
        return None;
      }
      let ctx = EvalCtx::new(&[], &[]);
      let casted = cast_datum(inner.as_datum(), *to, &ctx).ok()?;
      Some((OwnedDatum::from(casted), *to))
    }
    _ => None,
  }
}

pub(super) fn signed_datum_from_i128(v: i128, col_ty: SqlType) -> Option<OwnedDatum> {
  match col_ty {
    SqlType::Int1 => i8::try_from(v).ok().map(OwnedDatum::Int1),
    SqlType::Int2 => i16::try_from(v).ok().map(OwnedDatum::Int2),
    SqlType::Int4 => i32::try_from(v).ok().map(OwnedDatum::Int4),
    SqlType::Int8 | SqlType::Unknown => i64::try_from(v).ok().map(OwnedDatum::Int8),
    SqlType::Int128 => Some(OwnedDatum::Int128(v.into())),
    SqlType::Uint1 => u8::try_from(v).ok().map(OwnedDatum::Uint1),
    SqlType::Uint2 => u16::try_from(v).ok().map(OwnedDatum::Uint2),
    SqlType::Uint4 | SqlType::Oid => u32::try_from(v).ok().map(OwnedDatum::Uint4),
    SqlType::Uint8 => u64::try_from(v).ok().map(OwnedDatum::Uint8),
    SqlType::Uint128 => u128::try_from(v)
      .ok()
      .map(|u| OwnedDatum::Uint128(u.into())),
    _ => None,
  }
}

pub(super) fn unsigned_datum_from_u128(v: u128, col_ty: SqlType) -> Option<OwnedDatum> {
  match col_ty {
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Int128 => {
      i128::try_from(v)
        .ok()
        .and_then(|s| signed_datum_from_i128(s, col_ty))
    }
    SqlType::Uint1 => u8::try_from(v).ok().map(OwnedDatum::Uint1),
    SqlType::Uint2 => u16::try_from(v).ok().map(OwnedDatum::Uint2),
    SqlType::Uint4 | SqlType::Oid => u32::try_from(v).ok().map(OwnedDatum::Uint4),
    SqlType::Uint8 | SqlType::Unknown => u64::try_from(v).ok().map(OwnedDatum::Uint8),
    SqlType::Uint128 => Some(OwnedDatum::Uint128(v.into())),
    _ => None,
  }
}

pub(super) fn literal_datum(
  plan: &PlanRef<'_>,
  expr: ExprId,
  col_ty: SqlType,
) -> Option<OwnedDatum> {
  let (val, src_ty) = eval_literal_datum(plan, expr)?;
  if val.is_null() {
    return None;
  }
  if col_ty == SqlType::Unknown || src_ty == col_ty {
    return Some(val);
  }
  if is_text_family(src_ty) && is_text_family(col_ty) {
    return Some(val);
  }
  match (&val, col_ty) {
    (
      OwnedDatum::Int1(_)
      | OwnedDatum::Int2(_)
      | OwnedDatum::Int4(_)
      | OwnedDatum::Int8(_)
      | OwnedDatum::Int128(_),
      _,
    ) => {
      let i = match val {
        OwnedDatum::Int1(v) => i128::from(v),
        OwnedDatum::Int2(v) => i128::from(v),
        OwnedDatum::Int4(v) => i128::from(v),
        OwnedDatum::Int8(v) => i128::from(v),
        OwnedDatum::Int128(v) => v.get(),
        _ => return None,
      };
      if let Some(res) = signed_datum_from_i128(i, col_ty) {
        return Some(res);
      }
      match col_ty {
        SqlType::Numeric => {
          let ctx = EvalCtx::new(&[], &[]);
          cast_datum(val.as_datum(), SqlType::Numeric, &ctx)
            .ok()
            .map(OwnedDatum::from)
        }
        SqlType::Float4 => {
          let f = i as f32;
          ((f as i128) == i).then_some(OwnedDatum::Float4(f))
        }
        SqlType::Float8 => {
          let f = i as f64;
          ((f as i128) == i).then_some(OwnedDatum::Float8(f))
        }
        _ => None,
      }
    }
    (
      OwnedDatum::Uint1(_)
      | OwnedDatum::Uint2(_)
      | OwnedDatum::Uint4(_)
      | OwnedDatum::Uint8(_)
      | OwnedDatum::Uint128(_)
      | OwnedDatum::Oid(_),
      _,
    ) => {
      let u = match val {
        OwnedDatum::Uint1(v) => u128::from(v),
        OwnedDatum::Uint2(v) => u128::from(v),
        OwnedDatum::Uint4(v) | OwnedDatum::Oid(v) => u128::from(v),
        OwnedDatum::Uint8(v) => u128::from(v),
        OwnedDatum::Uint128(v) => v.get(),
        _ => return None,
      };
      if let Some(res) = unsigned_datum_from_u128(u, col_ty) {
        return Some(res);
      }
      match col_ty {
        SqlType::Numeric => {
          let ctx = EvalCtx::new(&[], &[]);
          cast_datum(val.as_datum(), SqlType::Numeric, &ctx)
            .ok()
            .map(OwnedDatum::from)
        }
        SqlType::Float4 => {
          let f = u as f32;
          ((f as u128) == u).then_some(OwnedDatum::Float4(f))
        }
        SqlType::Float8 => {
          let f = u as f64;
          ((f as u128) == u).then_some(OwnedDatum::Float8(f))
        }
        _ => None,
      }
    }
    (OwnedDatum::Float4(v), SqlType::Float8) => Some(OwnedDatum::Float8(f64::from(*v))),
    (OwnedDatum::Float8(v), SqlType::Float4) => {
      let f = *v as f32;
      (f64::from(f) == *v || (v.is_nan() && f.is_nan())).then_some(OwnedDatum::Float4(f))
    }
    _ => None,
  }
}
