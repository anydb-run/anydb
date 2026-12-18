// Expression-level analysis helpers.

fn agg_out_ty(func: AggFunc, arg: Option<SqlType>) -> SqlType {
  let arg = arg.unwrap_or(SqlType::Int8);
  match func {
    AggFunc::Count => SqlType::Int8,
    AggFunc::Sum => match arg {
      SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4 => SqlType::Int8,
      SqlType::Float4 => SqlType::Float4,
      SqlType::Float8 => SqlType::Float8,
      _ => SqlType::Numeric,
    },
    AggFunc::Avg | AggFunc::VarPop | AggFunc::VarSamp => match arg {
      SqlType::Float4 | SqlType::Float8 => SqlType::Float8,
      _ => SqlType::Numeric,
    },
    AggFunc::Min | AggFunc::Max => match arg {
      SqlType::Unknown => SqlType::Text,
      other => other,
    },
    AggFunc::ArrayAgg => {
      if arg == SqlType::Unknown {
        SqlType::TextArray
      } else {
        arg.array_of()
      }
    }
    AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => SqlType::Bool,
    AggFunc::BitAnd | AggFunc::BitOr | AggFunc::BitXor => match arg {
      SqlType::Unknown => SqlType::Int8,
      other => other,
    },
    AggFunc::StringAgg => SqlType::Text,
    AggFunc::JsonbAgg | AggFunc::JsonbObjectAgg => SqlType::Jsonb,
    AggFunc::JsonAgg | AggFunc::JsonObjectAgg => SqlType::Json,
    AggFunc::PercentileCont => match arg {
      SqlType::Interval => SqlType::Interval,
      _ => SqlType::Float8,
    },
    AggFunc::PercentileDisc => match arg {
      SqlType::Unknown => SqlType::Text,
      other => other,
    },
  }
}

impl<B: KvClient> From<Box<PhysExec<B>>> for PhysExec<B> {
  fn from(value: Box<PhysExec<B>>) -> Self {
    *value
  }
}

/// Walks every `Slot` index reachable from `root` in an expression DAG.
fn walk_expr_slot(
  plan: &PlanRef<'_>,
  root: ExprId,
  mut on_col: impl FnMut(u32) -> bool,
  mut on_slot: impl FnMut(&Slot) -> bool,
) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Column(col) => {
        if on_col(*col) {
          return true;
        }
      }
      ExprNode::Param(slot) => {
        if let Some(entry) = plan.slot_li.get(*slot as usize)
          && on_slot(entry)
        {
          return true;
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(slice) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(slice) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      _ => {}
    }
  }
  false
}

fn expr_reads_inner_col(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  walk_expr_slot(plan, expr_id, |_| true, |_| false)
}

/// Whether `expr` reads one column slot directly.
pub(crate) fn expr_reads_col(plan: &PlanRef<'_>, expr_id: ExprId, col: u32) -> bool {
  walk_expr_slot(plan, expr_id, |slot| slot == col, |_| false)
}

/// Whether `expr` is side-effect-free and independent of subqueries/outer refs,
/// so evaluating it during a batch FK prefetch never mutates sequences or state.
pub(crate) fn expr_is_pure(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    match node {
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::Column(_) => {}
      ExprNode::Param(slot) => {
        if matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Subquery(_) | Slot::OuterRef(_))
        ) {
          return false;
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(slice) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      ExprNode::Coalesce(range) => {
        if let Some(slice) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      _ => return false,
    }
  }
  true
}

/// Whether `expr` or one of its `IN` operands references a subquery result.
pub(crate) fn expr_has_subquery(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  let mut left_extra = Vec::new();
  let found = walk_expr_slot(
    plan,
    expr_id,
    |_| false,
    |entry| {
      if let Slot::Subquery(reference) = entry {
        if let Some(left_li) = plan.expr.arg_slice(reference.left_li.clone()) {
          left_extra.extend_from_slice(left_li);
        }
        return true;
      }
      false
    },
  );
  found || left_extra.iter().any(|expr| expr_has_subquery(plan, *expr))
}

/// Collects every subquery reference reachable from `expr`.
pub fn expr_subquery_li(plan: &PlanRef<'_>, expr_id: ExprId) -> Vec<SubqueryRef> {
  let mut out = Vec::new();
  collect_expr_subquery_li(plan, expr_id, &mut out);
  out
}

fn collect_expr_subquery_li(plan: &PlanRef<'_>, expr_id: ExprId, out: &mut Vec<SubqueryRef>) {
  let mut left_extra = Vec::new();
  walk_expr_slot(
    plan,
    expr_id,
    |_| false,
    |entry| {
      if let Slot::Subquery(reference) = entry
        && !out.iter().any(|existing| existing.plan == reference.plan)
      {
        out.push(reference.clone());
        if let Some(left_li) = plan.expr.arg_slice(reference.left_li.clone()) {
          left_extra.extend_from_slice(left_li);
        }
      }
      false
    },
  );
  for extra in left_extra {
    collect_expr_subquery_li(plan, extra, out);
  }
}

fn expr_uses_outer(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  walk_expr_slot(
    plan,
    expr_id,
    |_| false,
    |entry| matches!(entry, Slot::OuterRef(_)),
  )
}

fn expr_uses_outer_or_col(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  walk_expr_slot(
    plan,
    expr_id,
    |_| true,
    |entry| matches!(entry, Slot::OuterRef(_)),
  )
}
