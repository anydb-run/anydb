//! Legacy Oracle `(+)` outer-join lowering.
//!
//! The expression parser records every `(+)` operand as a `$oracle_outer$`
//! call. This pass splits the filter on `AND`, classifies each marked
//! comparison, rejects two-sided and same-table markers, folds the comparison
//! into the matching join step and leaves unmarked predicates in `WHERE`.
//!
//! Oracle semantics: the table whose column carries `(+)` supplies NULL rows.
//! When that table is the right input of the join step the result is a `LEFT`
//! join, otherwise it is a `RIGHT` join.

use anydb_sql_ir::{
  BinaryOp, Error as IrError, FromItem, FuncCall, Ident, IrExpr, JoinCondition, JoinKind,
  Result as IrResult,
};

use crate::expr::MARK_OUTER;

/// Rewritten `FROM` list and the remaining filter.
type Lowered = (Vec<FromItem>, Option<Box<IrExpr>>);

/// Rewrites legacy `(+)` predicates into a join tree.
///
/// # Errors
///
/// Reports a syntax diagnostic at `offset` when a marker is two-sided,
/// references one table on both sides, appears without two base tables, or
/// conflicts with an explicit ANSI join.
pub(crate) fn lower(
  from_li: Vec<FromItem>,
  where_clause: Option<Box<IrExpr>>,
  offset: usize,
) -> IrResult<Lowered> {
  let Some(where_clause) = where_clause else {
    return Ok((from_li, None));
  };
  if !has_marker(&where_clause) {
    return Ok((from_li, Some(where_clause)));
  }
  if from_li.len() < 2 {
    return Err(syntax(
      offset,
      "outer join operator (+) requires two tables",
    ));
  }
  if from_li
    .iter()
    .any(|item| matches!(item, FromItem::Join { .. }))
  {
    return Err(syntax(
      offset,
      "outer join operator (+) cannot combine with explicit joins",
    ));
  }
  let mut conjunct_li = Vec::new();
  split_and(*where_clause, &mut conjunct_li);
  let mut keep_li = Vec::new();
  let mut step_li = vec![None; from_li.len()];
  for conjunct in conjunct_li {
    if !has_marker(&conjunct) {
      keep_li.push(conjunct);
      continue;
    }
    let (step, kind, condition) = classify(&conjunct, &from_li, offset)?;
    merge_step(&mut step_li[step], kind, condition, offset)?;
  }
  let mut item_li = from_li.into_iter();
  let Some(first) = item_li.next() else {
    return Err(syntax(
      offset,
      "outer join operator (+) requires two tables",
    ));
  };
  let mut tree = first;
  for (position, right) in item_li.enumerate() {
    let step = position + 1;
    let (kind, condition) = match step_li[step].take() {
      Some((kind, condition)) => (kind, JoinCondition::On(Box::new(condition))),
      None => (JoinKind::Cross, JoinCondition::None),
    };
    tree = FromItem::Join {
      kind,
      left: Box::new(tree),
      right: Box::new(right),
      condition,
    };
  }
  Ok((vec![tree], join_and(keep_li)))
}

/// Classifies one marked conjunct into its join step, direction and condition.
fn classify(
  conjunct: &IrExpr,
  from_li: &[FromItem],
  offset: usize,
) -> IrResult<(usize, JoinKind, IrExpr)> {
  let IrExpr::Binary { op, left, right } = conjunct else {
    return Err(syntax(offset, "(+) requires a comparison predicate"));
  };
  if !matches!(
    op,
    BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
  ) {
    return Err(syntax(offset, "(+) requires a comparison predicate"));
  }
  let left_mark = has_marker(left);
  let right_mark = has_marker(right);
  if left_mark == right_mark {
    return Err(syntax(
      offset,
      "outer join operator (+) must appear on exactly one side",
    ));
  }
  let marked = if left_mark { left } else { right };
  let other = if left_mark { right } else { left };
  let Some(mark_idx) = marker_table(marked, from_li) else {
    return Err(syntax(offset, "(+) column does not resolve to a table"));
  };
  let Some(other_idx) = outside_table(other, from_li) else {
    return Err(syntax(offset, "(+) predicate must compare two tables"));
  };
  if mark_idx == other_idx {
    return Err(syntax(
      offset,
      "(+) cannot reference the same table on both sides",
    ));
  }
  let step = mark_idx.max(other_idx);
  let kind = if mark_idx == step {
    JoinKind::Left
  } else {
    JoinKind::Right
  };
  Ok((step, kind, strip_marker(conjunct.clone())))
}

/// Merges one predicate into a join step, rejecting conflicting directions.
fn merge_step(
  slot: &mut Option<(JoinKind, IrExpr)>,
  kind: JoinKind,
  condition: IrExpr,
  offset: usize,
) -> IrResult<()> {
  match slot.take() {
    None => {
      *slot = Some((kind, condition));
      Ok(())
    }
    Some((existing_kind, existing)) => {
      if existing_kind != kind {
        *slot = Some((existing_kind, existing));
        return Err(syntax(
          offset,
          "conflicting (+) outer join directions on one table",
        ));
      }
      *slot = Some((
        existing_kind,
        IrExpr::Binary {
          op: BinaryOp::And,
          left: Box::new(existing),
          right: Box::new(condition),
        },
      ));
      Ok(())
    }
  }
}

/// Whether the expression carries at least one `(+)` marker.
fn has_marker(expr: &IrExpr) -> bool {
  match expr {
    IrExpr::Binary { left, right, .. } => has_marker(left) || has_marker(right),
    IrExpr::Unary { expr, .. } | IrExpr::IsNull { expr, .. } | IrExpr::Cast { expr, .. } => {
      has_marker(expr)
    }
    IrExpr::Like {
      expr,
      pattern,
      escape,
      ..
    } => has_marker(expr) || has_marker(pattern) || escape.as_deref().is_some_and(has_marker),
    IrExpr::Between {
      expr, low, high, ..
    } => has_marker(expr) || has_marker(low) || has_marker(high),
    IrExpr::InList { expr, item_li, .. } => has_marker(expr) || item_li.iter().any(has_marker),
    IrExpr::InSubquery { expr, .. } => has_marker(expr),
    IrExpr::FuncCall(call) => {
      is_outer(call)
        || call.arg_li.iter().any(has_marker)
        || call.filter.as_deref().is_some_and(has_marker)
        || call.order_by_li.iter().any(|item| has_marker(&item.expr))
    }
    IrExpr::Case {
      operand,
      when_li,
      else_expr,
    } => {
      operand.as_deref().is_some_and(has_marker)
        || when_li
          .iter()
          .any(|clause| has_marker(&clause.when) || has_marker(&clause.then))
        || else_expr.as_deref().is_some_and(has_marker)
    }
    IrExpr::Row { field_li } => field_li.iter().any(has_marker),
    IrExpr::Array { elem_li } => elem_li.iter().any(has_marker),
    _ => false,
  }
}

/// Returns the first plain column reference outside any `(+)` marker.
fn find_plain_column(expr: &IrExpr) -> Option<&IrExpr> {
  match expr {
    IrExpr::Column { .. } => Some(expr),
    IrExpr::Binary { left, right, .. } => {
      find_plain_column(left).or_else(|| find_plain_column(right))
    }
    IrExpr::Unary { expr, .. } | IrExpr::IsNull { expr, .. } | IrExpr::Cast { expr, .. } => {
      find_plain_column(expr)
    }
    IrExpr::FuncCall(call) => {
      if is_outer(call) {
        return None;
      }
      call
        .arg_li
        .iter()
        .find_map(find_plain_column)
        .or_else(|| call.filter.as_deref().and_then(find_plain_column))
    }
    _ => None,
  }
}

/// Returns the column wrapped by the first `(+)` marker.
fn find_marker_column(expr: &IrExpr) -> Option<&IrExpr> {
  match expr {
    IrExpr::FuncCall(call) => {
      if is_outer(call) {
        return call.arg_li.first();
      }
      call
        .arg_li
        .iter()
        .find_map(find_marker_column)
        .or_else(|| call.filter.as_deref().and_then(find_marker_column))
    }
    IrExpr::Binary { left, right, .. } => {
      find_marker_column(left).or_else(|| find_marker_column(right))
    }
    IrExpr::Unary { expr, .. } | IrExpr::IsNull { expr, .. } | IrExpr::Cast { expr, .. } => {
      find_marker_column(expr)
    }
    _ => None,
  }
}

/// Resolves the table index of a marked column.
fn marker_table(expr: &IrExpr, from_li: &[FromItem]) -> Option<usize> {
  item_index(from_li, find_marker_column(expr)?)
}

/// Resolves the table index of the first unmarked column.
fn outside_table(expr: &IrExpr, from_li: &[FromItem]) -> Option<usize> {
  item_index(from_li, find_plain_column(expr)?)
}

/// Resolves a column qualifier to a table factor index.
fn item_index(from_li: &[FromItem], expr: &IrExpr) -> Option<usize> {
  let IrExpr::Column { qualifier_li, .. } = expr else {
    return None;
  };
  let qualifier = qualifier_li.last()?;
  from_li.iter().position(|item| item_match(item, qualifier))
}

/// Whether a table factor is named or aliased as `qualifier`.
fn item_match(item: &FromItem, qualifier: &Ident) -> bool {
  match item {
    FromItem::Table { name, alias } => match alias {
      Some(alias) => alias.as_str() == qualifier.as_str(),
      None => name
        .last()
        .is_some_and(|part| part.as_str() == qualifier.as_str()),
    },
    FromItem::Subquery { alias, .. } | FromItem::FuncCall { alias, .. } => alias
      .as_ref()
      .is_some_and(|alias| alias.as_str() == qualifier.as_str()),
    FromItem::Join { .. } => false,
  }
}

/// Removes every `(+)` marker while rebuilding the expression tree.
fn strip_marker(expr: IrExpr) -> IrExpr {
  match expr {
    IrExpr::FuncCall(boxed) => {
      let call = *boxed;
      if is_outer(&call) {
        let Some(operand) = call.arg_li.into_iter().next() else {
          return IrExpr::Null;
        };
        return strip_marker(operand);
      }
      let arg_li = call.arg_li.into_iter().map(strip_marker).collect();
      let filter = call
        .filter
        .map(|predicate| Box::new(strip_marker(*predicate)));
      let order_by_li = call
        .order_by_li
        .into_iter()
        .map(|mut item| {
          item.expr = strip_marker(item.expr);
          item
        })
        .collect();
      IrExpr::FuncCall(Box::new(FuncCall {
        name: call.name,
        arg_li,
        distinct: call.distinct,
        filter,
        order_by_li,
        over: call.over,
      }))
    }
    IrExpr::Binary { op, left, right } => IrExpr::Binary {
      op,
      left: Box::new(strip_marker(*left)),
      right: Box::new(strip_marker(*right)),
    },
    IrExpr::Unary { op, expr } => IrExpr::Unary {
      op,
      expr: Box::new(strip_marker(*expr)),
    },
    IrExpr::IsNull { expr, negated } => IrExpr::IsNull {
      expr: Box::new(strip_marker(*expr)),
      negated,
    },
    IrExpr::Cast { expr, to, implicit } => IrExpr::Cast {
      expr: Box::new(strip_marker(*expr)),
      to,
      implicit,
    },
    IrExpr::Like {
      expr,
      pattern,
      escape,
      negated,
      case_insensitive,
    } => IrExpr::Like {
      expr: Box::new(strip_marker(*expr)),
      pattern: Box::new(strip_marker(*pattern)),
      escape: escape.map(|item| Box::new(strip_marker(*item))),
      negated,
      case_insensitive,
    },
    IrExpr::Between {
      expr,
      low,
      high,
      negated,
      symmetric,
    } => IrExpr::Between {
      expr: Box::new(strip_marker(*expr)),
      low: Box::new(strip_marker(*low)),
      high: Box::new(strip_marker(*high)),
      negated,
      symmetric,
    },
    IrExpr::InList {
      expr,
      item_li,
      negated,
    } => IrExpr::InList {
      expr: Box::new(strip_marker(*expr)),
      item_li: item_li.into_iter().map(strip_marker).collect(),
      negated,
    },
    IrExpr::Row { field_li } => IrExpr::Row {
      field_li: field_li.into_iter().map(strip_marker).collect(),
    },
    IrExpr::Array { elem_li } => IrExpr::Array {
      elem_li: elem_li.into_iter().map(strip_marker).collect(),
    },
    other => other,
  }
}

/// Whether one call node is the `(+)` marker.
fn is_outer(call: &FuncCall) -> bool {
  call
    .name
    .last()
    .is_some_and(|part| part.as_str() == MARK_OUTER)
}

/// Splits a predicate into its top-level `AND` conjuncts.
fn split_and(expr: IrExpr, out_li: &mut Vec<IrExpr>) {
  match expr {
    IrExpr::Binary {
      op: BinaryOp::And,
      left,
      right,
    } => {
      split_and(*left, out_li);
      split_and(*right, out_li);
    }
    other => out_li.push(other),
  }
}

/// Conjoins the remaining conjuncts back into one predicate.
fn join_and(mut item_li: Vec<IrExpr>) -> Option<Box<IrExpr>> {
  let mut iter = item_li.drain(..);
  let first = iter.next()?;
  Some(Box::new(iter.fold(first, |acc, item| IrExpr::Binary {
    op: BinaryOp::And,
    left: Box::new(acc),
    right: Box::new(item),
  })))
}

/// Builds a syntax error at `offset`.
fn syntax(offset: usize, message: &str) -> IrError {
  IrError::Syntax {
    offset,
    message: message.to_owned(),
  }
}
