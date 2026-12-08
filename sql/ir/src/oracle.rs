//! Typed Oracle clauses that used to travel as marker function names.
//!
//! Oracle-only syntax cannot widen the shared [`IrExpr`] or [`crate::QueryStmt`]
//! node set, because the PostgreSQL and MariaDB binders must stay exhaustive.
//! These wrapper types give a front end a typed home for `START WITH`,
//! `CONNECT BY`, `PRIOR`, `ORDER SIBLINGS BY` and the legacy `(+)` outer-join
//! mark, so a binder never has to recognise a `$oracle_*` call name or re-parse
//! rendered SQL text.

use crate::{BinaryOp, Error, FuncCall, IrExpr, OrderByItem, QueryStmt, Result};

/// Marker wrapped around a `(+)`-annotated operand.
pub const MARK_OUTER: &str = "$oracle_outer$";
/// Marker wrapped around a `CONNECT BY ... PRIOR` operand.
pub const MARK_PRIOR: &str = "$oracle_prior$";
/// Marker call naming `START WITH`.
pub const MARK_START_WITH: &str = "start_with";
/// Marker call naming `CONNECT BY`.
pub const MARK_CONNECT_BY: &str = "connect_by";
/// Marker call naming `CONNECT BY NOCYCLE`.
pub const MARK_CONNECT_BY_NOCYCLE: &str = "connect_by_nocycle";
/// Marker call naming `ORDER SIBLINGS BY`.
pub const MARK_ORDER_SIBLINGS: &str = "$oracle_order_siblings$";

/// Oracle-only call marker carried by the shared expression tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OracleMarker {
  /// `PRIOR` operand of a `CONNECT BY` predicate.
  Prior,
  /// `START WITH` clause.
  StartWith,
  /// `CONNECT BY` clause.
  ConnectBy,
  /// `CONNECT BY NOCYCLE` clause.
  ConnectByNoCycle,
  /// `ORDER SIBLINGS BY` clause.
  OrderSiblings,
  /// Legacy `(+)` outer-join mark.
  Outer,
}

impl OracleMarker {
  /// Decodes one call name, ignoring the dialect identifier fold.
  pub fn of_name(name: &str) -> Option<Self> {
    let marker = if name.eq_ignore_ascii_case(MARK_PRIOR) {
      Self::Prior
    } else if name.eq_ignore_ascii_case(MARK_START_WITH) {
      Self::StartWith
    } else if name.eq_ignore_ascii_case(MARK_CONNECT_BY) {
      Self::ConnectBy
    } else if name.eq_ignore_ascii_case(MARK_CONNECT_BY_NOCYCLE) {
      Self::ConnectByNoCycle
    } else if name.eq_ignore_ascii_case(MARK_ORDER_SIBLINGS) {
      Self::OrderSiblings
    } else if name.eq_ignore_ascii_case(MARK_OUTER) {
      Self::Outer
    } else {
      return None;
    };
    Some(marker)
  }

  /// Decodes the marker of one function call, if it is a marker call.
  pub fn of_call(call: &FuncCall) -> Option<Self> {
    call
      .name
      .last()
      .and_then(|name| Self::of_name(name.as_str()))
  }

  /// Whether the marker names a hierarchy clause.
  #[inline]
  pub const fn is_hierarchy(self) -> bool {
    matches!(
      self,
      Self::StartWith | Self::ConnectBy | Self::ConnectByNoCycle
    )
  }
}

/// `START WITH ... CONNECT BY` clause of a hierarchical query.
#[derive(Debug, Clone, PartialEq)]
pub struct ConnectByClause {
  /// Root-row predicate; `None` makes every input row a root.
  pub start_with: Option<Box<IrExpr>>,
  /// Parent-to-child predicate.
  pub connect_by: Box<IrExpr>,
  /// Whether `NOCYCLE` suppresses the cycle diagnostic.
  pub nocycle: bool,
}

/// Residual predicate and typed hierarchy clause of one filter.
pub type HierarchySplit = (Option<IrExpr>, Option<ConnectByClause>);

impl ConnectByClause {
  /// Extracts a hierarchy clause from a predicate that carries marker calls.
  ///
  /// Returns the residual predicate with every marker removed and the typed
  /// clause. A marker nested under a non-conjunctive operator has no defined
  /// Oracle evaluation order and is rejected. The residual is rebuilt from the
  /// conjunction leaves iteratively, so a long `AND` chain cannot overflow the
  /// stack.
  pub fn from_filter(filter: Option<&IrExpr>) -> Result<HierarchySplit> {
    let mut start_with: Option<Box<IrExpr>> = None;
    let mut connect_by: Option<Box<IrExpr>> = None;
    let mut nocycle = false;
    let mut residual_li = Vec::new();
    let mut stack: Vec<&IrExpr> = filter.into_iter().collect();
    while let Some(expr) = stack.pop() {
      if let IrExpr::Binary {
        op: BinaryOp::And,
        left,
        right,
      } = expr
      {
        // Pop the left operand first so the residual keeps source order.
        stack.push(right);
        stack.push(left);
        continue;
      }
      if let IrExpr::FuncCall(call) = expr {
        match OracleMarker::of_call(call) {
          Some(OracleMarker::StartWith) => {
            if start_with.is_some() || call.arg_li.len() != 1 {
              return Err(Error::Unsupported(
                "duplicate START WITH over the generic binder".into(),
              ));
            }
            start_with = call.arg_li.first().cloned().map(Box::new);
            continue;
          }
          Some(OracleMarker::ConnectBy | OracleMarker::ConnectByNoCycle) => {
            if connect_by.is_some() || call.arg_li.len() != 1 {
              return Err(Error::Unsupported(
                "duplicate CONNECT BY over the generic binder".into(),
              ));
            }
            nocycle = OracleMarker::of_call(call) == Some(OracleMarker::ConnectByNoCycle);
            connect_by = call.arg_li.first().cloned().map(Box::new);
            continue;
          }
          _ => {}
        }
      }
      if contains_hierarchy_marker(expr) {
        return Err(Error::Unsupported(
          "hierarchical marker outside a conjunction".into(),
        ));
      }
      residual_li.push(expr.clone());
    }
    let clause = match connect_by {
      Some(connect_by) => Some(Self {
        start_with,
        connect_by,
        nocycle,
      }),
      None => {
        if start_with.is_some() {
          return Err(Error::Unsupported(
            "START WITH without CONNECT BY over the generic binder".into(),
          ));
        }
        None
      }
    };
    Ok((fold_and(residual_li), clause))
  }
}

/// Folds conjunction leaves back into a left-deep `AND` chain.
fn fold_and(residual_li: Vec<IrExpr>) -> Option<IrExpr> {
  let mut iter = residual_li.into_iter();
  let mut acc = iter.next()?;
  for expr in iter {
    acc = IrExpr::Binary {
      op: BinaryOp::And,
      left: Box::new(acc),
      right: Box::new(expr),
    };
  }
  Some(acc)
}

/// Whether an expression contains a hierarchy marker call.
fn contains_hierarchy_marker(root: &IrExpr) -> bool {
  let mut stack = vec![root];
  while let Some(expr) = stack.pop() {
    if let IrExpr::FuncCall(call) = expr
      && OracleMarker::of_call(call).is_some_and(OracleMarker::is_hierarchy)
    {
      return true;
    }
    push_child_li(expr, &mut stack);
  }
  false
}

/// Appends the direct subexpressions of `expr` to `out`.
fn push_child_li<'a>(expr: &'a IrExpr, out: &mut Vec<&'a IrExpr>) {
  match expr {
    IrExpr::Unary { expr, .. } | IrExpr::IsNull { expr, .. } | IrExpr::Cast { expr, .. } => {
      out.push(expr);
    }
    IrExpr::Binary { left, right, .. } => {
      out.push(left);
      out.push(right);
    }
    IrExpr::Like {
      expr,
      pattern,
      escape,
      ..
    } => {
      out.push(expr);
      out.push(pattern);
      if let Some(escape) = escape {
        out.push(escape);
      }
    }
    IrExpr::Between {
      expr, low, high, ..
    } => {
      out.push(expr);
      out.push(low);
      out.push(high);
    }
    IrExpr::InList { expr, item_li, .. } => {
      out.push(expr);
      out.extend(item_li);
    }
    IrExpr::FuncCall(call) => out.extend(&call.arg_li),
    IrExpr::Case {
      operand,
      when_li,
      else_expr,
    } => {
      if let Some(operand) = operand {
        out.push(operand);
      }
      for arm in when_li {
        out.push(&arm.when);
        out.push(&arm.then);
      }
      if let Some(else_expr) = else_expr {
        out.push(else_expr);
      }
    }
    IrExpr::Array { elem_li } => out.extend(elem_li),
    IrExpr::Row { field_li } => out.extend(field_li),
    IrExpr::Null
    | IrExpr::Bool(_)
    | IrExpr::Int(_)
    | IrExpr::Uint(_)
    | IrExpr::Float(_)
    | IrExpr::Numeric(_)
    | IrExpr::Text(_)
    | IrExpr::Bytea(_)
    | IrExpr::Column { .. }
    | IrExpr::Param(_)
    | IrExpr::Subquery(_)
    | IrExpr::InSubquery { .. }
    | IrExpr::Exists { .. }
    | IrExpr::Star
    | IrExpr::QualifiedStar { .. } => {}
  }
}

/// Operand of a `CONNECT BY` predicate that reads the parent row.
#[derive(Debug, Clone, PartialEq)]
pub struct PriorOperand {
  /// Expression evaluated on the parent row.
  expr: Box<IrExpr>,
}

impl PriorOperand {
  /// Wraps one parent-row expression.
  pub fn new(expr: IrExpr) -> Self {
    Self {
      expr: Box::new(expr),
    }
  }

  /// Borrows the parent-row expression.
  #[inline]
  pub fn expr(&self) -> &IrExpr {
    &self.expr
  }

  /// Unwraps the parent-row expression.
  #[inline]
  pub fn into_expr(self) -> IrExpr {
    *self.expr
  }

  /// Decodes a `$oracle_prior$` marker call.
  ///
  /// A marker call with a non-single argument list is malformed and decodes to
  /// `None`, so the caller can fall back to an ordinary function call.
  pub fn from_call(call: &FuncCall) -> Option<Self> {
    if OracleMarker::of_call(call) != Some(OracleMarker::Prior) || call.arg_li.len() != 1 {
      return None;
    }
    call.arg_li.first().cloned().map(Self::new)
  }
}

/// Operand of a comparison that carries the legacy `(+)` null-extension mark.
///
/// `a.col = b.col(+)` preserves `a` and null-extends `b`, so the wrapper
/// records which operand may be missing instead of leaving a call marker for a
/// later pass to unwrap.
#[derive(Debug, Clone, PartialEq)]
pub struct OuterJoinMark {
  /// Operand that may be null-extended.
  operand: Box<IrExpr>,
}

impl OuterJoinMark {
  /// Marks one null-extended operand.
  pub fn new(operand: IrExpr) -> Self {
    Self {
      operand: Box::new(operand),
    }
  }

  /// Borrows the null-extended operand.
  #[inline]
  pub fn operand(&self) -> &IrExpr {
    &self.operand
  }

  /// Unwraps the null-extended operand.
  #[inline]
  pub fn into_operand(self) -> IrExpr {
    *self.operand
  }

  /// Decodes a `$oracle_outer$` marker call.
  pub fn from_call(call: &FuncCall) -> Option<Self> {
    if OracleMarker::of_call(call) != Some(OracleMarker::Outer) || call.arg_li.len() != 1 {
      return None;
    }
    call.arg_li.first().cloned().map(Self::new)
  }
}

/// Query body together with its hierarchical clauses.
#[derive(Debug, Clone, PartialEq)]
pub struct HierarchyQuery {
  /// Query whose `WHERE` predicate is complete without the hierarchy clause.
  pub query: QueryStmt,
  /// `START WITH ... CONNECT BY` clause.
  pub connect_by: ConnectByClause,
  /// `ORDER SIBLINGS BY` keys evaluated on the base row.
  pub sibling_key_li: Vec<OrderByItem>,
}
