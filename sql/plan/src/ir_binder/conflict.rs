//! `VALUES(col)` rewriting for the generic conflict binder.
//!
//! MariaDB `ON DUPLICATE KEY UPDATE` refers to the incoming row with
//! `VALUES(col)`. The conflict executor lays its input out as
//! `existing || proposed`, so the binder rewrites every such reference into a
//! synthetic name bound at the proposed column slot.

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
pub(super) fn rewrite_values<D: SqlDialect>(expr: &IrExpr, proposed: &Scope) -> IrExpr {
  match expr {
    IrExpr::FuncCall(call) => {
      if call.name.last().is_some_and(|name| {
        name.as_str().eq_ignore_ascii_case("values") && call.name.part_li.len() == 1
      }) && call.arg_li.len() == 1
        && let Some(IrExpr::Column { name, .. }) = call.arg_li.first()
      {
        let folded = fold_name::<D>(name.as_str());
        if proposed.has_name(&synthetic_values_name::<D>(&folded)) {
          return IrExpr::Column {
            qualifier_li: Vec::new(),
            name: Ident::new(synthetic_values_name::<D>(&folded)),
          };
        }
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
    other => other.clone(),
  }
}
