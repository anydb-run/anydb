//! `VALUES(col)` rewriting for the generic conflict binder.
//!
//! MariaDB `ON DUPLICATE KEY UPDATE` refers to the incoming row with
//! `VALUES(col)`. The conflict executor lays its input out as
//! `existing || proposed`, so the binder rewrites every reference addressable
//! on the proposed row into a synthetic name bound at the proposed column
//! slot; a reference to a not-yet-public column keeps the user's spelling so
//! its rejection reports that name.

use super::*;

/// Prefix that hides a proposed conflict row from ordinary name resolution.
const VALUES_PREFIX: char = '\u{0}';

/// Synthetic lookup name of one proposed conflict column.
pub(super) fn synthetic_values_name<D: SqlDialect>(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 8);
  out.push(VALUES_PREFIX);
  out.push_str("values.");
  out.push_str(&fold_name::<D>(name));
  out
}

/// Rewrites every `VALUES(col)` reference into the synthetic proposed slot.
///
/// A reference whose proposed column only exists as a hidden slot keeps its
/// original spelling, so the later resolution failure reports the user's name.
pub(super) fn rewrite_values<D: SqlDialect>(expr: &IrExpr, proposed: &Scope) -> IrExpr {
  match expr {
    IrExpr::FuncCall(call) => {
      if call.name.last().is_some_and(|name| {
        name.as_str().eq_ignore_ascii_case("values") && call.name.part_li.len() == 1
      }) && call.arg_li.len() == 1
        && let Some(arg) = call.arg_li.first()
        && let IrExpr::Column { name, .. } = arg
      {
        let folded = fold_name::<D>(name.as_str());
        if proposed.has_name(&synthetic_values_name::<D>(&folded)) {
          return IrExpr::Column {
            qualifier_li: Vec::new(),
            name: Ident::new(synthetic_values_name::<D>(&folded)),
          };
        }
        // The proposed slot exists in the executor layout but is hidden from
        // name resolution (an online `ADD COLUMN` in flight). Keeping the
        // user's column lets the later resolution failure report the user's
        // spelling instead of the internal synthetic name, while the error
        // type stays `UndefinedColumn`.
        return arg.clone();
      }
      IrExpr::FuncCall(Box::new(FuncCall {
        name: call.name.clone(),
        arg_li: call
          .arg_li
          .iter()
          .map(|arg| rewrite_values::<D>(arg, proposed))
          .collect(),
        distinct: call.distinct,
        filter: call
          .filter
          .as_ref()
          .map(|expr| Box::new(rewrite_values::<D>(expr, proposed))),
        order_by_li: call
          .order_by_li
          .iter()
          .map(|item| OrderByItem {
            expr: rewrite_values::<D>(&item.expr, proposed),
            ..item.clone()
          })
          .collect(),
        over: call.over.clone(),
      }))
    }
    IrExpr::Unary { op, expr } => IrExpr::Unary {
      op: *op,
      expr: Box::new(rewrite_values::<D>(expr, proposed)),
    },
    IrExpr::Binary { op, left, right } => IrExpr::Binary {
      op: *op,
      left: Box::new(rewrite_values::<D>(left, proposed)),
      right: Box::new(rewrite_values::<D>(right, proposed)),
    },
    IrExpr::Like {
      expr,
      pattern,
      escape,
      negated,
      case_insensitive,
    } => IrExpr::Like {
      expr: Box::new(rewrite_values::<D>(expr, proposed)),
      pattern: Box::new(rewrite_values::<D>(pattern, proposed)),
      escape: escape
        .as_ref()
        .map(|item| Box::new(rewrite_values::<D>(item, proposed))),
      negated: *negated,
      case_insensitive: *case_insensitive,
    },
    IrExpr::Cast { expr, to, implicit } => IrExpr::Cast {
      expr: Box::new(rewrite_values::<D>(expr, proposed)),
      to: to.clone(),
      implicit: *implicit,
    },
    IrExpr::Case {
      operand,
      when_li,
      else_expr,
    } => IrExpr::Case {
      operand: operand
        .as_ref()
        .map(|expr| Box::new(rewrite_values::<D>(expr, proposed))),
      when_li: when_li
        .iter()
        .map(|arm| WhenClause {
          when: rewrite_values::<D>(&arm.when, proposed),
          then: rewrite_values::<D>(&arm.then, proposed),
        })
        .collect(),
      else_expr: else_expr
        .as_ref()
        .map(|expr| Box::new(rewrite_values::<D>(expr, proposed))),
    },
    IrExpr::IsNull { expr, negated } => IrExpr::IsNull {
      expr: Box::new(rewrite_values::<D>(expr, proposed)),
      negated: *negated,
    },
    IrExpr::Between {
      expr,
      low,
      high,
      negated,
      symmetric,
    } => IrExpr::Between {
      expr: Box::new(rewrite_values::<D>(expr, proposed)),
      low: Box::new(rewrite_values::<D>(low, proposed)),
      high: Box::new(rewrite_values::<D>(high, proposed)),
      negated: *negated,
      symmetric: *symmetric,
    },
    IrExpr::InList {
      expr,
      item_li,
      negated,
    } => IrExpr::InList {
      expr: Box::new(rewrite_values::<D>(expr, proposed)),
      item_li: item_li
        .iter()
        .map(|item| rewrite_values::<D>(item, proposed))
        .collect(),
      negated: *negated,
    },
    IrExpr::Array { elem_li } => IrExpr::Array {
      elem_li: elem_li
        .iter()
        .map(|item| rewrite_values::<D>(item, proposed))
        .collect(),
    },
    IrExpr::Row { field_li } => IrExpr::Row {
      field_li: field_li
        .iter()
        .map(|item| rewrite_values::<D>(item, proposed))
        .collect(),
    },
    IrExpr::InSubquery {
      expr,
      query,
      negated,
    } => IrExpr::InSubquery {
      expr: Box::new(rewrite_values::<D>(expr, proposed)),
      query: Box::new(rewrite_query::<D>(query, proposed)),
      negated: *negated,
    },
    IrExpr::Exists { query, negated } => IrExpr::Exists {
      query: Box::new(rewrite_query::<D>(query, proposed)),
      negated: *negated,
    },
    IrExpr::Subquery(query) => IrExpr::Subquery(Box::new(rewrite_query::<D>(query, proposed))),
    other => other.clone(),
  }
}

/// Rewrites `VALUES(col)` inside one nested query.
fn rewrite_query<D: SqlDialect>(query: &QueryStmt, proposed: &Scope) -> QueryStmt {
  QueryStmt {
    with: query.with.clone(),
    body: rewrite_set_expr::<D>(&query.body, proposed),
    hierarchy: query.hierarchy.clone(),
    sibling_order: query.sibling_order,
    order_by_li: query
      .order_by_li
      .iter()
      .map(|item| OrderByItem {
        expr: rewrite_values::<D>(&item.expr, proposed),
        ..item.clone()
      })
      .collect(),
    limit: query
      .limit
      .as_ref()
      .map(|expr| Box::new(rewrite_values::<D>(expr, proposed))),
    offset: query
      .offset
      .as_ref()
      .map(|expr| Box::new(rewrite_values::<D>(expr, proposed))),
    locking_li: query.locking_li.clone(),
  }
}

/// Rewrites `VALUES(col)` inside one query body.
fn rewrite_set_expr<D: SqlDialect>(body: &SetExpr, proposed: &Scope) -> SetExpr {
  match body {
    SetExpr::Select(core) => SetExpr::Select(Box::new(SelectCore {
      distinct: core.distinct,
      item_li: core
        .item_li
        .iter()
        .map(|item| SelectItem {
          expr: rewrite_values::<D>(&item.expr, proposed),
          alias: item.alias.clone(),
        })
        .collect(),
      from_li: core
        .from_li
        .iter()
        .map(|item| rewrite_from_item::<D>(item, proposed))
        .collect(),
      where_clause: core
        .where_clause
        .as_ref()
        .map(|expr| Box::new(rewrite_values::<D>(expr, proposed))),
      group_by_li: core
        .group_by_li
        .iter()
        .map(|expr| rewrite_values::<D>(expr, proposed))
        .collect(),
      having: core
        .having
        .as_ref()
        .map(|expr| Box::new(rewrite_values::<D>(expr, proposed))),
    })),
    SetExpr::SetOp {
      op,
      all,
      left,
      right,
    } => SetExpr::SetOp {
      op: *op,
      all: *all,
      left: Box::new(rewrite_set_expr::<D>(left, proposed)),
      right: Box::new(rewrite_set_expr::<D>(right, proposed)),
    },
    SetExpr::Values(row_li) => SetExpr::Values(
      row_li
        .iter()
        .map(|row| {
          row
            .iter()
            .map(|expr| rewrite_values::<D>(expr, proposed))
            .collect()
        })
        .collect(),
    ),
  }
}

/// Rewrites `VALUES(col)` inside one `FROM` item.
fn rewrite_from_item<D: SqlDialect>(item: &FromItem, proposed: &Scope) -> FromItem {
  match item {
    FromItem::Table { .. } => item.clone(),
    FromItem::Subquery { query, alias } => FromItem::Subquery {
      query: Box::new(rewrite_query::<D>(query, proposed)),
      alias: alias.clone(),
    },
    FromItem::FuncCall {
      name,
      arg_li,
      alias,
    } => FromItem::FuncCall {
      name: name.clone(),
      arg_li: arg_li
        .iter()
        .map(|expr| rewrite_values::<D>(expr, proposed))
        .collect(),
      alias: alias.clone(),
    },
    FromItem::Join {
      kind,
      left,
      right,
      condition,
    } => FromItem::Join {
      kind: *kind,
      left: Box::new(rewrite_from_item::<D>(left, proposed)),
      right: Box::new(rewrite_from_item::<D>(right, proposed)),
      condition: match condition {
        JoinCondition::On(expr) => JoinCondition::On(Box::new(rewrite_values::<D>(expr, proposed))),
        other => other.clone(),
      },
    },
  }
}
