/// Iterative structural equality check between two expressions in the same plan.
fn expr_eq_plan(plan: &PlanRef<'_>, left: ExprId, right: ExprId) -> bool {
  let mut stack = vec![(left, right)];
  while let Some((a, b)) = stack.pop() {
    if a == b {
      continue;
    }
    let (Some(na), Some(nb)) = (plan.expr.node(a), plan.expr.node(b)) else {
      return false;
    };
    match (na, nb) {
      (ExprNode::Null, ExprNode::Null) => {}
      (ExprNode::Bool(x), ExprNode::Bool(y)) if x == y => {}
      (ExprNode::Int1(x), ExprNode::Int1(y)) if x == y => {}
      (ExprNode::Uint1(x), ExprNode::Uint1(y)) if x == y => {}
      (ExprNode::Int2(x), ExprNode::Int2(y)) if x == y => {}
      (ExprNode::Uint2(x), ExprNode::Uint2(y)) if x == y => {}
      (ExprNode::Int4(x), ExprNode::Int4(y)) if x == y => {}
      (ExprNode::Uint4(x), ExprNode::Uint4(y)) if x == y => {}
      (ExprNode::Int8(x), ExprNode::Int8(y)) if x == y => {}
      (ExprNode::Uint8(x), ExprNode::Uint8(y)) if x == y => {}
      (ExprNode::Int128(x), ExprNode::Int128(y)) if x == y => {}
      (ExprNode::Uint128(x), ExprNode::Uint128(y)) if x == y => {}
      (ExprNode::Float4(x), ExprNode::Float4(y)) if x.to_bits() == y.to_bits() => {}
      (ExprNode::Float8(x), ExprNode::Float8(y)) if x.to_bits() == y.to_bits() => {}
      (ExprNode::Text(x), ExprNode::Text(y)) if x == y => {}
      (ExprNode::Bytea(x), ExprNode::Bytea(y)) if x == y => {}
      (ExprNode::Uuid(x), ExprNode::Uuid(y)) if x == y => {}
      (ExprNode::Column(x), ExprNode::Column(y)) if x == y => {}
      (ExprNode::Param(x), ExprNode::Param(y)) if x == y => {}
      (ExprNode::Unary { op: oa, arg: aa }, ExprNode::Unary { op: ob, arg: ab }) if oa == ob => {
        stack.push((*aa, *ab));
      }
      (
        ExprNode::Binary { op: oa, left: la, right: ra },
        ExprNode::Binary { op: ob, left: lb, right: rb },
      ) if oa == ob => stack.extend([(*la, *lb), (*ra, *rb)]),
      (ExprNode::And(la, ra), ExprNode::And(lb, rb))
      | (ExprNode::Or(la, ra), ExprNode::Or(lb, rb))
      | (ExprNode::NullIf(la, ra), ExprNode::NullIf(lb, rb)) => {
        stack.extend([(*la, *lb), (*ra, *rb)]);
      }
      (ExprNode::Not(xa), ExprNode::Not(xb)) => stack.push((*xa, *xb)),
      (
        ExprNode::IsDistinct { left: la, right: ra, negated: na },
        ExprNode::IsDistinct { left: lb, right: rb, negated: nb },
      ) if na == nb => stack.extend([(*la, *lb), (*ra, *rb)]),
      (
        ExprNode::Cast { arg: aa, to: ta, type_mod: ma },
        ExprNode::Cast { arg: ab, to: tb, type_mod: mb },
      ) if ta == tb && ma == mb => stack.push((*aa, *ab)),
      (ExprNode::FuncCall { id: fa, arg_li: ra }, ExprNode::FuncCall { id: fb, arg_li: rb })
        if fa == fb =>
      {
        if !push_eq_arg_li(
          plan.expr.arg_slice(ra.clone()),
          plan.expr.arg_slice(rb.clone()),
          &mut stack,
        ) {
          return false;
        }
      }
      (ExprNode::Coalesce(ra), ExprNode::Coalesce(rb)) => {
        if !push_eq_arg_li(
          plan.expr.arg_slice(ra.clone()),
          plan.expr.arg_slice(rb.clone()),
          &mut stack,
        ) {
          return false;
        }
      }
      _ => return false,
    }
  }
  true
}

fn push_eq_arg_li(
  sa: Option<&[ExprId]>,
  sb: Option<&[ExprId]>,
  stack: &mut Vec<(ExprId, ExprId)>,
) -> bool {
  let (Some(sa), Some(sb)) = (sa, sb) else {
    return false;
  };
  if sa.len() != sb.len() {
    return false;
  }
  stack.extend(sa.iter().copied().zip(sb.iter().copied()));
  true
}
