//! Legacy Oracle `(+)` outer-join lowering.
//!
//! The expression parser records every `(+)` operand as an
//! [`IrExpr::OuterMark`] node. [`lower`] splits a `SELECT ... WHERE` filter on `AND`, classifies each
//! marked predicate, rejects two-sided and unsupported markers, and rewrites
//! the `FROM` list into a left-deep join tree.
//!
//! Oracle semantics: the table whose column carries `(+)` supplies NULL rows.
//! Join predicates define directed dependencies from the base table to the
//! NULL-supplying table, so the table order is a topological order of those
//! dependencies. That order always places the marked table on the right input,
//! therefore every folded predicate becomes a `LEFT JOIN ... ON` condition.
//!
//! The companion `outer_mark` module rejects leftover markers in every clause
//! that cannot host a legacy marker, so the internal marker never leaves the
//! parser.

use anydb_sql_ir::{
  BinaryOp, Error as IrError, FromItem, FuncCall, Ident, IrExpr, JoinCondition, JoinKind,
  OrderByItem, Result as IrResult, WindowFrameBound, WindowSpec,
};

use crate::outer_mark::contains_marker;

/// Rewritten `FROM` list and the remaining filter.
type Lowered = (Vec<FromItem>, Option<Box<IrExpr>>);

/// One classified `(+)` predicate.
struct OuterPredicate {
  /// Index of the NULL-supplying table.
  outer: usize,
  /// Index of the base table when the other operand references one.
  base: Option<usize>,
  /// Predicate with every `(+)` marker removed.
  condition: IrExpr,
}

/// Join tree order and the condition attached to each table.
struct JoinPlan {
  /// Tables in dependency order.
  order_li: Vec<usize>,
  /// Per-table `ON` condition.
  slot_li: Vec<Option<IrExpr>>,
}

/// Rewrites legacy `(+)` predicates into a join tree.
///
/// # Errors
///
/// Reports a syntax diagnostic at `offset` when a marker is two-sided,
/// references one table on both sides, appears without two base tables,
/// conflicts with an explicit ANSI join, depends on an unsupported expression,
/// or forms a dependency cycle.
pub(crate) fn lower(
  from_li: Vec<FromItem>,
  where_clause: Option<Box<IrExpr>>,
  offset: usize,
) -> IrResult<Lowered> {
  let Some(where_clause) = where_clause else {
    return Ok((from_li, None));
  };
  if !contains_marker(&where_clause) {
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
  let mut predicate_li = Vec::new();
  for conjunct in conjunct_li {
    if !contains_marker(&conjunct) {
      keep_li.push(conjunct);
      continue;
    }
    predicate_li.push(classify(&conjunct, &from_li, offset)?);
  }
  let plan = plan_joins(&from_li, &predicate_li, offset)?;
  let item_li = from_li.into_iter().map(Some).collect();
  let tree = plan.build(item_li, offset)?;
  Ok((vec![tree], join_and(keep_li)))
}

/// Classifies one marked conjunct into its dependency and join condition.
fn classify(conjunct: &IrExpr, from_li: &[FromItem], offset: usize) -> IrResult<OuterPredicate> {
  match conjunct {
    IrExpr::Binary { op, .. } if is_comparison(*op) => {
      classify_comparison(conjunct, from_li, offset)
    }
    IrExpr::IsNull { expr, negated } => {
      let outer = marked_table(expr, from_li, offset)?;
      Ok(OuterPredicate {
        outer,
        base: None,
        condition: IrExpr::IsNull {
          expr: Box::new(strip_marker((**expr).clone())),
          negated: *negated,
        },
      })
    }
    IrExpr::Like {
      expr,
      pattern,
      escape,
      negated,
      case_insensitive,
    } => {
      if contains_marker(pattern) || escape.as_deref().is_some_and(contains_marker) {
        return Err(syntax(
          offset,
          "outer join operator (+) must appear on exactly one side",
        ));
      }
      let outer = marked_table(expr, from_li, offset)?;
      let mut table_li = Vec::new();
      collect_table_li(pattern, from_li, offset, &mut table_li)?;
      if let Some(escape) = escape {
        collect_table_li(escape, from_li, offset, &mut table_li)?;
      }
      let base = single_table(&table_li, offset)?;
      if base == Some(outer) {
        return Err(syntax(
          offset,
          "(+) cannot reference the same table on both sides",
        ));
      }
      Ok(OuterPredicate {
        outer,
        base,
        condition: IrExpr::Like {
          expr: Box::new(strip_marker((**expr).clone())),
          pattern: pattern.clone(),
          escape: escape.clone(),
          negated: *negated,
          case_insensitive: *case_insensitive,
        },
      })
    }
    IrExpr::Between {
      expr,
      low,
      high,
      negated,
      symmetric,
    } => {
      if contains_marker(low) || contains_marker(high) {
        return Err(syntax(
          offset,
          "outer join operator (+) must appear on exactly one side",
        ));
      }
      let outer = marked_table(expr, from_li, offset)?;
      let mut table_li = Vec::new();
      collect_table_li(low, from_li, offset, &mut table_li)?;
      collect_table_li(high, from_li, offset, &mut table_li)?;
      let base = single_table(&table_li, offset)?;
      if base == Some(outer) {
        return Err(syntax(
          offset,
          "(+) cannot reference the same table on both sides",
        ));
      }
      Ok(OuterPredicate {
        outer,
        base,
        condition: IrExpr::Between {
          expr: Box::new(strip_marker((**expr).clone())),
          low: low.clone(),
          high: high.clone(),
          negated: *negated,
          symmetric: *symmetric,
        },
      })
    }
    IrExpr::InList {
      expr,
      item_li,
      negated,
    } => {
      if item_li.iter().any(contains_marker) {
        return Err(syntax(offset, "(+) must wrap the tested column of IN"));
      }
      let outer = marked_table(expr, from_li, offset)?;
      let mut table_li = Vec::new();
      for item in item_li {
        collect_table_li(item, from_li, offset, &mut table_li)?;
      }
      let base = single_table(&table_li, offset)?;
      if base == Some(outer) {
        return Err(syntax(
          offset,
          "(+) cannot reference the same table on both sides",
        ));
      }
      Ok(OuterPredicate {
        outer,
        base,
        condition: IrExpr::InList {
          expr: Box::new(strip_marker((**expr).clone())),
          item_li: item_li.clone(),
          negated: *negated,
        },
      })
    }
    _ => Err(syntax(
      offset,
      "(+) requires a comparison, LIKE, BETWEEN, IS NULL or IN predicate",
    )),
  }
}

/// Classifies a marked comparison between two operands.
fn classify_comparison(
  conjunct: &IrExpr,
  from_li: &[FromItem],
  offset: usize,
) -> IrResult<OuterPredicate> {
  let IrExpr::Binary { left, right, .. } = conjunct else {
    return Err(syntax(offset, "(+) requires a comparison predicate"));
  };
  let left_mark = contains_marker(left);
  let right_mark = contains_marker(right);
  if left_mark == right_mark {
    return Err(syntax(
      offset,
      "outer join operator (+) must appear on exactly one side",
    ));
  }
  let (marked, other) = if left_mark {
    (left, right)
  } else {
    (right, left)
  };
  let outer = marked_table(marked, from_li, offset)?;
  let base = operand_table(other, from_li, offset)?;
  if base == Some(outer) {
    return Err(syntax(
      offset,
      "(+) cannot reference the same table on both sides",
    ));
  }
  Ok(OuterPredicate {
    outer,
    base,
    condition: strip_marker(conjunct.clone()),
  })
}

/// Returns whether a binary operator is a supported comparison.
fn is_comparison(op: BinaryOp) -> bool {
  matches!(
    op,
    BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
  )
}

/// Resolves the table index of a marker that wraps a column reference.
fn marked_table(expr: &IrExpr, from_li: &[FromItem], offset: usize) -> IrResult<usize> {
  let IrExpr::OuterMark { expr: operand } = expr else {
    return Err(syntax(offset, "(+) must wrap a column reference"));
  };
  if !matches!(operand.as_ref(), IrExpr::Column { .. }) {
    return Err(syntax(offset, "(+) must wrap a column reference"));
  }
  item_index(from_li, operand)
    .ok_or_else(|| syntax(offset, "(+) column does not resolve to a table"))
}

/// Resolves the single table referenced by the unmarked operand, if any.
fn operand_table(expr: &IrExpr, from_li: &[FromItem], offset: usize) -> IrResult<Option<usize>> {
  let mut table_li = Vec::new();
  collect_table_li(expr, from_li, offset, &mut table_li)?;
  single_table(&table_li, offset)
}

/// Reduces the referenced table set to an optional single table.
fn single_table(table_li: &[usize], offset: usize) -> IrResult<Option<usize>> {
  match table_li {
    [] => Ok(None),
    [index] => Ok(Some(*index)),
    _ => Err(syntax(
      offset,
      "(+) predicate compares more than two tables",
    )),
  }
}

/// Collects every distinct table index referenced by an expression.
fn collect_table_li(
  expr: &IrExpr,
  from_li: &[FromItem],
  offset: usize,
  out_li: &mut Vec<usize>,
) -> IrResult<()> {
  match expr {
    IrExpr::Column { .. } => {
      let Some(index) = item_index(from_li, expr) else {
        return Err(syntax(
          offset,
          "(+) predicate column does not resolve to a table",
        ));
      };
      if !out_li.contains(&index) {
        out_li.push(index);
      }
    }
    IrExpr::Binary { left, right, .. } => {
      collect_table_li(left, from_li, offset, out_li)?;
      collect_table_li(right, from_li, offset, out_li)?;
    }
    IrExpr::Unary { expr, .. } | IrExpr::Cast { expr, .. } | IrExpr::IsNull { expr, .. } => {
      collect_table_li(expr, from_li, offset, out_li)?;
    }
    IrExpr::Like {
      expr,
      pattern,
      escape,
      ..
    } => {
      collect_table_li(expr, from_li, offset, out_li)?;
      collect_table_li(pattern, from_li, offset, out_li)?;
      if let Some(escape) = escape {
        collect_table_li(escape, from_li, offset, out_li)?;
      }
    }
    IrExpr::Between {
      expr, low, high, ..
    } => {
      collect_table_li(expr, from_li, offset, out_li)?;
      collect_table_li(low, from_li, offset, out_li)?;
      collect_table_li(high, from_li, offset, out_li)?;
    }
    IrExpr::InList { expr, item_li, .. } => {
      collect_table_li(expr, from_li, offset, out_li)?;
      for item in item_li {
        collect_table_li(item, from_li, offset, out_li)?;
      }
    }
    IrExpr::InSubquery { expr, .. } => {
      collect_table_li(expr, from_li, offset, out_li)?;
    }
    IrExpr::OuterMark { .. } => {
      return Err(syntax(
        offset,
        "outer join operator (+) must appear on exactly one side",
      ));
    }
    IrExpr::OrderSibling { item_li } => {
      for item in item_li {
        collect_table_li(&item.expr, from_li, offset, out_li)?;
      }
    }
    IrExpr::Prior { expr } => collect_table_li(expr, from_li, offset, out_li)?,
    IrExpr::FuncCall(call) => {
      for arg in &call.arg_li {
        collect_table_li(arg, from_li, offset, out_li)?;
      }
      if let Some(filter) = &call.filter {
        collect_table_li(filter, from_li, offset, out_li)?;
      }
      for item in &call.order_by_li {
        collect_table_li(&item.expr, from_li, offset, out_li)?;
      }
      if let Some(over) = &call.over {
        collect_window_li(over, from_li, offset, out_li)?;
      }
    }
    IrExpr::Case {
      operand,
      when_li,
      else_expr,
    } => {
      if let Some(operand) = operand {
        collect_table_li(operand, from_li, offset, out_li)?;
      }
      for clause in when_li {
        collect_table_li(&clause.when, from_li, offset, out_li)?;
        collect_table_li(&clause.then, from_li, offset, out_li)?;
      }
      if let Some(else_expr) = else_expr {
        collect_table_li(else_expr, from_li, offset, out_li)?;
      }
    }
    IrExpr::Row { field_li } => {
      for field in field_li {
        collect_table_li(field, from_li, offset, out_li)?;
      }
    }
    IrExpr::Array { elem_li } => {
      for elem in elem_li {
        collect_table_li(elem, from_li, offset, out_li)?;
      }
    }
    _ => {}
  }
  Ok(())
}

/// Collects the tables referenced by one window specification.
fn collect_window_li(
  spec: &WindowSpec,
  from_li: &[FromItem],
  offset: usize,
  out_li: &mut Vec<usize>,
) -> IrResult<()> {
  for expr in &spec.partition_by_li {
    collect_table_li(expr, from_li, offset, out_li)?;
  }
  for item in &spec.order_by_li {
    collect_table_li(&item.expr, from_li, offset, out_li)?;
  }
  if let Some(bound) = &spec.start {
    collect_bound_li(bound, from_li, offset, out_li)?;
  }
  if let Some(bound) = &spec.end {
    collect_bound_li(bound, from_li, offset, out_li)?;
  }
  Ok(())
}

/// Collects the tables referenced by one window frame bound.
fn collect_bound_li(
  bound: &WindowFrameBound,
  from_li: &[FromItem],
  offset: usize,
  out_li: &mut Vec<usize>,
) -> IrResult<()> {
  match bound {
    WindowFrameBound::Preceding(expr) | WindowFrameBound::Following(expr) => {
      collect_table_li(expr, from_li, offset, out_li)
    }
    _ => Ok(()),
  }
}

/// Builds the dependency graph, rejects cycles and orders the join tree.
fn plan_joins(
  from_li: &[FromItem],
  predicate_li: &[OuterPredicate],
  offset: usize,
) -> IrResult<JoinPlan> {
  let table_cnt = from_li.len();
  let mut marked_li = vec![false; table_cnt];
  for predicate in predicate_li {
    marked_li[predicate.outer] = true;
  }
  let mut edge_li = Vec::new();
  for predicate in predicate_li {
    if let Some(base) = predicate.base {
      push_edge(&mut edge_li, base, predicate.outer);
    }
  }
  for index in 0..table_cnt {
    let mut has_constant = false;
    let mut has_table = false;
    for predicate in predicate_li {
      if predicate.outer == index {
        if predicate.base.is_some() {
          has_table = true;
        } else {
          has_constant = true;
        }
      }
    }
    if !has_constant || has_table {
      continue;
    }
    let mut source_li = Vec::new();
    for (other, &marked) in marked_li.iter().enumerate() {
      if other != index && !marked {
        source_li.push(other);
      }
    }
    if source_li.is_empty() {
      return Err(syntax(offset, "conflicting (+) outer join directions"));
    }
    for source in source_li {
      push_edge(&mut edge_li, source, index);
    }
  }
  let order_li = topo_order(table_cnt, &edge_li, offset)?;
  let mut slot_li = vec![None; table_cnt];
  for predicate in predicate_li {
    let slot = &mut slot_li[predicate.outer];
    let existing = slot.take();
    *slot = Some(match existing {
      Some(existing) => IrExpr::Binary {
        op: BinaryOp::And,
        left: Box::new(existing),
        right: Box::new(predicate.condition.clone()),
      },
      None => predicate.condition.clone(),
    });
  }
  Ok(JoinPlan { order_li, slot_li })
}

/// Adds an edge unless the same dependency is already present.
fn push_edge(edge_li: &mut Vec<(usize, usize)>, from: usize, to: usize) {
  let edge = (from, to);
  if !edge_li.contains(&edge) {
    edge_li.push(edge);
  }
}

/// Orders tables so every base table precedes the table it outer-joins.
fn topo_order(table_cnt: usize, edge_li: &[(usize, usize)], offset: usize) -> IrResult<Vec<usize>> {
  let mut indegree_li = vec![0usize; table_cnt];
  let mut next_li: Vec<Vec<usize>> = vec![Vec::new(); table_cnt];
  for &(from, to) in edge_li {
    indegree_li[to] += 1;
    next_li[from].push(to);
  }
  let mut done_li = vec![false; table_cnt];
  let mut order_li = Vec::with_capacity(table_cnt);
  while order_li.len() < table_cnt {
    let next = (0..table_cnt).find(|&index| !done_li[index] && indegree_li[index] == 0);
    let Some(index) = next else {
      return Err(syntax(offset, "(+) outer joins form a dependency cycle"));
    };
    done_li[index] = true;
    order_li.push(index);
    for &child in &next_li[index] {
      indegree_li[child] -= 1;
    }
  }
  Ok(order_li)
}

impl JoinPlan {
  /// Builds the left-deep join tree in dependency order.
  fn build(mut self, mut item_li: Vec<Option<FromItem>>, offset: usize) -> IrResult<FromItem> {
    let mut order = self.order_li.into_iter();
    let Some(first) = order.next() else {
      return Err(syntax(
        offset,
        "outer join operator (+) requires two tables",
      ));
    };
    let Some(first_item) = item_li.get_mut(first).and_then(Option::take) else {
      return Err(syntax(offset, "invalid outer join plan"));
    };
    let mut tree = first_item;
    for index in order {
      let Some(right) = item_li.get_mut(index).and_then(Option::take) else {
        return Err(syntax(offset, "invalid outer join plan"));
      };
      let (kind, condition) = match self.slot_li[index].take() {
        Some(condition) => (JoinKind::Left, JoinCondition::On(Box::new(condition))),
        None => (JoinKind::Cross, JoinCondition::None),
      };
      tree = FromItem::Join {
        kind,
        left: Box::new(tree),
        right: Box::new(right),
        condition,
      };
    }
    Ok(tree)
  }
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
    IrExpr::OuterMark { expr } => strip_marker(*expr),
    IrExpr::Prior { expr } => IrExpr::Prior {
      expr: Box::new(strip_marker(*expr)),
    },
    IrExpr::OrderSibling { item_li } => IrExpr::OrderSibling {
      item_li: item_li.into_iter().map(strip_order_item).collect(),
    },
    IrExpr::FuncCall(boxed) => {
      let call = *boxed;
      let arg_li = call.arg_li.into_iter().map(strip_marker).collect();
      let filter = call
        .filter
        .map(|predicate| Box::new(strip_marker(*predicate)));
      let order_by_li = call.order_by_li.into_iter().map(strip_order_item).collect();
      let over = call.over.map(|spec| Box::new(strip_window(*spec)));
      IrExpr::FuncCall(Box::new(FuncCall {
        name: call.name,
        arg_li,
        distinct: call.distinct,
        filter,
        order_by_li,
        over,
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
    IrExpr::InSubquery {
      expr,
      query,
      negated,
    } => IrExpr::InSubquery {
      expr: Box::new(strip_marker(*expr)),
      query,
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

/// Strips markers from one `ORDER BY` item.
fn strip_order_item(mut item: OrderByItem) -> OrderByItem {
  item.expr = strip_marker(item.expr);
  item
}

/// Strips markers from one window specification.
fn strip_window(mut spec: WindowSpec) -> WindowSpec {
  spec.partition_by_li = spec.partition_by_li.into_iter().map(strip_marker).collect();
  spec.order_by_li = spec.order_by_li.into_iter().map(strip_order_item).collect();
  spec.start = spec.start.map(strip_bound);
  spec.end = spec.end.map(strip_bound);
  spec
}

/// Strips markers from one window frame bound.
fn strip_bound(bound: WindowFrameBound) -> WindowFrameBound {
  match bound {
    WindowFrameBound::Preceding(expr) => WindowFrameBound::Preceding(Box::new(strip_marker(*expr))),
    WindowFrameBound::Following(expr) => WindowFrameBound::Following(Box::new(strip_marker(*expr))),
    other => other,
  }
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
