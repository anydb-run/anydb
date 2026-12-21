//! Canonical structural keys for OR-factor expression equivalence.

use core::ops::Range;

use anydb_expr::{ExprId, ExprNode, FuncId};

use crate::{
  ir::{BoundValue, PlanRef, Slot},
};

use super::MAX_EXPR_DEPTH;

/// Structural equality over plan expressions via canonical keys.
pub(super) fn expr_equal(plan: &PlanRef<'_>, left: ExprId, right: ExprId) -> bool {
  if left == right {
    return true;
  }
  matches!(
    (canonical_key(plan, left), canonical_key(plan, right)),
    (Some(l), Some(r)) if l == r
  )
}

pub(super) fn canonical_key(plan: &PlanRef<'_>, id: ExprId) -> Option<Vec<u8>> {
  let mut buf = Vec::with_capacity(32);
  encode_expr_key(plan, id, 0, &mut buf).then_some(buf)
}

fn push_tag(buf: &mut Vec<u8>, tag: u8, bytes: &[u8]) {
  buf.push(tag);
  buf.extend_from_slice(bytes);
}

fn push_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
  buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
  buf.extend_from_slice(bytes);
}

fn encode_bound_key(value: &BoundValue, buf: &mut Vec<u8>) {
  match value {
    BoundValue::Text(s) => {
      buf.push(0);
      push_bytes(buf, s.as_bytes());
    }
    BoundValue::Bytea(b) => {
      buf.push(1);
      push_bytes(buf, b);
    }
    BoundValue::Numeric(s) => {
      buf.push(2);
      push_bytes(buf, s.as_bytes());
    }
    BoundValue::Date(d) => push_tag(buf, 3, &d.to_le_bytes()),
    BoundValue::Timestamp(t) => push_tag(buf, 4, &t.to_le_bytes()),
    BoundValue::Interval(iv) => {
      push_tag(buf, 5, &iv.month.to_le_bytes());
      buf.extend_from_slice(&iv.day.to_le_bytes());
      buf.extend_from_slice(&iv.micro.to_le_bytes());
    }
  }
}

fn encode_arg_key(plan: &PlanRef<'_>, range: &Range<u32>, depth: u32, buf: &mut Vec<u8>) -> bool {
  let Some(arg_li) = plan.expr.arg_slice(range.clone()) else {
    push_tag(buf, 0, &range.start.to_le_bytes());
    buf.extend_from_slice(&range.end.to_le_bytes());
    return true;
  };
  push_tag(buf, 1, &(arg_li.len() as u32).to_le_bytes());
  arg_li
    .iter()
    .all(|&arg| encode_expr_key(plan, arg, depth, buf))
}

fn encode_expr_key(plan: &PlanRef<'_>, id: ExprId, depth: u32, buf: &mut Vec<u8>) -> bool {
  if depth >= MAX_EXPR_DEPTH {
    return false;
  }
  let Some(node) = plan.expr.node(id) else {
    return false;
  };
  let next = depth + 1;
  match node {
    ExprNode::Null => buf.push(0),
    ExprNode::Bool(v) => buf.extend_from_slice(&[1, u8::from(*v)]),
    ExprNode::Int1(v) => buf.extend_from_slice(&[2, *v as u8]),
    ExprNode::Uint1(v) => buf.extend_from_slice(&[3, *v]),
    ExprNode::Int2(v) => push_tag(buf, 4, &v.to_le_bytes()),
    ExprNode::Uint2(v) => push_tag(buf, 5, &v.to_le_bytes()),
    ExprNode::Int4(v) => push_tag(buf, 6, &v.to_le_bytes()),
    ExprNode::Uint4(v) => push_tag(buf, 7, &v.to_le_bytes()),
    ExprNode::Int8(v) => push_tag(buf, 8, &v.to_le_bytes()),
    ExprNode::Uint8(v) => push_tag(buf, 9, &v.to_le_bytes()),
    ExprNode::Int128(v) => push_tag(buf, 10, &v.get().to_le_bytes()),
    ExprNode::Uint128(v) => push_tag(buf, 11, &v.get().to_le_bytes()),
    ExprNode::Float4(v) if v.is_nan() => {
      buf.extend_from_slice(&[12, 1]);
      buf.extend_from_slice(&id.0.to_le_bytes());
    }
    ExprNode::Float4(v) => {
      buf.extend_from_slice(&[12, 0]);
      buf.extend_from_slice(
        &(if *v == 0.0 { 0.0_f32 } else { *v })
          .to_bits()
          .to_le_bytes(),
      );
    }
    ExprNode::Float8(v) if v.is_nan() => {
      buf.extend_from_slice(&[13, 1]);
      buf.extend_from_slice(&id.0.to_le_bytes());
    }
    ExprNode::Float8(v) => {
      buf.extend_from_slice(&[13, 0]);
      buf.extend_from_slice(
        &(if *v == 0.0 { 0.0_f64 } else { *v })
          .to_bits()
          .to_le_bytes(),
      );
    }
    ExprNode::Text(s) => {
      buf.push(14);
      push_bytes(buf, s.as_bytes());
    }
    ExprNode::Bytea(b) => {
      buf.push(15);
      push_bytes(buf, b);
    }
    ExprNode::Uuid(u) => push_tag(buf, 16, u),
    ExprNode::Column(c) => push_tag(buf, 17, &c.to_le_bytes()),
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize) {
      Some(Slot::Literal(lit)) => {
        buf.extend_from_slice(&[18, 1]);
        encode_bound_key(lit, buf);
      }
      _ => {
        buf.extend_from_slice(&[18, 0]);
        buf.extend_from_slice(&slot.to_le_bytes());
      }
    },
    ExprNode::Unary { op, arg } => {
      buf.extend_from_slice(&[19, *op as u8]);
      return encode_expr_key(plan, *arg, next, buf);
    }
    ExprNode::Binary { op, left, right } => {
      buf.extend_from_slice(&[20, *op as u8]);
      return encode_expr_key(plan, *left, next, buf) && encode_expr_key(plan, *right, next, buf);
    }
    ExprNode::And(left, right) => {
      buf.push(21);
      return encode_expr_key(plan, *left, next, buf) && encode_expr_key(plan, *right, next, buf);
    }
    ExprNode::Or(left, right) => {
      buf.push(22);
      return encode_expr_key(plan, *left, next, buf) && encode_expr_key(plan, *right, next, buf);
    }
    ExprNode::Not(arg) => {
      buf.push(23);
      return encode_expr_key(plan, *arg, next, buf);
    }
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => {
      buf.extend_from_slice(&[24, u8::from(*negated)]);
      return encode_expr_key(plan, *left, next, buf) && encode_expr_key(plan, *right, next, buf);
    }
    ExprNode::Case { when_li, default } => {
      buf.push(25);
      return encode_expr_key(plan, *default, next, buf)
        && encode_arg_key(plan, when_li, next, buf);
    }
    ExprNode::Coalesce(range) => {
      buf.push(26);
      return encode_arg_key(plan, range, next, buf);
    }
    ExprNode::NullIf(left, right) => {
      buf.push(27);
      return encode_expr_key(plan, *left, next, buf) && encode_expr_key(plan, *right, next, buf);
    }
    ExprNode::Cast { arg, to, type_mod } => {
      push_tag(buf, 28, &to.type_id().to_le_bytes());
      buf.extend_from_slice(&type_mod.to_le_bytes());
      return encode_expr_key(plan, *arg, next, buf);
    }
    ExprNode::FuncCall { id: func, arg_li } => {
      buf.push(29);
      push_bytes(buf, func.sql_name().as_bytes());
      if let FuncId::SqlUdf(rid) = func {
        buf.extend_from_slice(&rid.get().to_le_bytes());
      }
      return encode_arg_key(plan, arg_li, next, buf);
    }
    ExprNode::SqlUdf(rid) => push_tag(buf, 30, &rid.get().to_le_bytes()),
  }
  true
}
