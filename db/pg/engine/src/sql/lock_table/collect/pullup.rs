//! Scalar pull-up eligibility checks for `FROM` subqueries during lock collection.

use anydb_pg_parser::{
  AstArena, Distinct, Expr, ExprAstId, GroupingSet, Node, NodeId, NodeList, SetExpr, Stmt, StmtId,
};

/// Whether a `FROM` subquery can be pulled up so an outer row-locking clause
/// reaches its base relations.
pub(super) fn from_subquery_pullup(arena: &AstArena<'_>, stmt_id: StmtId) -> bool {
  let Stmt::Select(select) = arena.stmt(stmt_id) else {
    return false;
  };
  if select.with.is_some()
    || !arena.list_slice(select.order_li).is_empty()
    || select.limit.is_some()
    || select.offset.is_some()
    || select.fetch.is_some()
  {
    return false;
  }
  let Node::SetExpr(SetExpr::Select(core)) = arena.node(select.body) else {
    return false;
  };
  if !matches!(core.distinct, Distinct::All)
    || core.into.is_some()
    || !arena.list_slice(core.group_li).is_empty()
    || core.having.is_some()
    || !arena.list_slice(core.window_li).is_empty()
    || core.qualify.is_some()
  {
    return false;
  }
  !node_list_blocks_pullup(arena, core.target_li)
}

/// Whether any node in a list contains a call that cannot be confirmed scalar
/// at lock collection time.
fn node_list_blocks_pullup(arena: &AstArena<'_>, list: NodeList) -> bool {
  arena
    .list_slice(list)
    .iter()
    .any(|&id| node_blocks_pullup(arena, id))
}

/// Whether one node contains a call that cannot be confirmed scalar at the
/// current query level; nested subqueries are deliberately not entered.
fn node_blocks_pullup(arena: &AstArena<'_>, id: NodeId) -> bool {
  match arena.node(id) {
    Node::Expr(_) => expr_blocks_pullup(arena, ExprAstId(id.0)),
    Node::Target(target) => expr_blocks_pullup(arena, target.expr),
    Node::OrderBy(item) => expr_blocks_pullup(arena, item.expr),
    Node::NamedArg(arg) => expr_blocks_pullup(arena, arg.value),
    Node::When(when) => {
      expr_blocks_pullup(arena, when.when) || expr_blocks_pullup(arena, when.then)
    }
    Node::Window(window) => {
      node_list_blocks_pullup(arena, window.partition_li)
        || node_list_blocks_pullup(arena, window.order_li)
    }
    Node::Grouping(GroupingSet::Expr { expr, .. }) => expr_blocks_pullup(arena, *expr),
    Node::Grouping(
      GroupingSet::Rollup { item_li, .. }
      | GroupingSet::Cube { item_li, .. }
      | GroupingSet::SetList { item_li, .. },
    ) => node_list_blocks_pullup(arena, *item_li),
    Node::Assign(assign) => {
      expr_blocks_pullup(arena, assign.target) || expr_blocks_pullup(arena, assign.value)
    }
    Node::FuncArg(arg) => arg
      .default
      .is_some_and(|default| expr_blocks_pullup(arena, default)),
    _ => false,
  }
}

/// Whether one expression contains a function call without descending into
/// scalar subqueries. Aggregates and set-returning functions cannot be
/// identified reliably before binding, so every call conservatively blocks
/// pull-up.
fn expr_blocks_pullup(arena: &AstArena<'_>, id: ExprAstId) -> bool {
  match arena.expr(id) {
    Expr::ColumnRef { .. }
    | Expr::Literal { .. }
    | Expr::Param { .. }
    | Expr::NamedParam { .. }
    | Expr::Default { .. }
    | Expr::Subquery { .. }
    | Expr::Exists { .. } => false,
    Expr::Unary { expr, .. }
    | Expr::IsNull { expr, .. }
    | Expr::IsBool { expr, .. }
    | Expr::IsPredicate { expr, .. }
    | Expr::Cast { expr, .. }
    | Expr::Field { expr, .. }
    | Expr::Collate { expr, .. } => expr_blocks_pullup(arena, *expr),
    Expr::Binary { left, right, .. } => {
      expr_blocks_pullup(arena, *left) || expr_blocks_pullup(arena, *right)
    }
    Expr::IsDistinct { expr, other, .. } => {
      expr_blocks_pullup(arena, *expr) || expr_blocks_pullup(arena, *other)
    }
    Expr::Between {
      expr, low, high, ..
    } => {
      expr_blocks_pullup(arena, *expr)
        || expr_blocks_pullup(arena, *low)
        || expr_blocks_pullup(arena, *high)
    }
    Expr::InList { expr, value_li, .. } => {
      expr_blocks_pullup(arena, *expr) || node_list_blocks_pullup(arena, *value_li)
    }
    Expr::InSubquery { expr, .. } => expr_blocks_pullup(arena, *expr),
    Expr::Quantified { expr, array, .. } => {
      expr_blocks_pullup(arena, *expr) || expr_blocks_pullup(arena, *array)
    }
    Expr::Like {
      expr,
      pattern,
      escape,
      ..
    }
    | Expr::Similar {
      expr,
      pattern,
      escape,
      ..
    } => {
      expr_blocks_pullup(arena, *expr)
        || expr_blocks_pullup(arena, *pattern)
        || escape.is_some_and(|escape| expr_blocks_pullup(arena, escape))
    }
    Expr::Subscript {
      expr, lower, upper, ..
    } => {
      expr_blocks_pullup(arena, *expr)
        || lower.is_some_and(|lower| expr_blocks_pullup(arena, lower))
        || upper.is_some_and(|upper| expr_blocks_pullup(arena, upper))
    }
    Expr::Func { .. } => true,
    Expr::Case {
      operand,
      when_li,
      else_expr,
      ..
    } => {
      operand.is_some_and(|operand| expr_blocks_pullup(arena, operand))
        || node_list_blocks_pullup(arena, *when_li)
        || else_expr.is_some_and(|else_expr| expr_blocks_pullup(arena, else_expr))
    }
    Expr::Array { element_li, .. } => node_list_blocks_pullup(arena, *element_li),
    Expr::Row { element_li, .. } => node_list_blocks_pullup(arena, *element_li),
    Expr::AtTimeZone { expr, zone, .. } => {
      expr_blocks_pullup(arena, *expr) || zone.is_some_and(|zone| expr_blocks_pullup(arena, zone))
    }
  }
}
