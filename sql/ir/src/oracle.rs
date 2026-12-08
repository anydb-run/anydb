//! Typed Oracle clauses that used to travel as marker function names.
//!
//! Oracle-only syntax cannot widen the shared [`IrExpr`] or [`crate::QueryStmt`]
//! node set, because the PostgreSQL and MariaDB binders must stay exhaustive.
//! These wrapper types give a front end a typed home for `START WITH`,
//! `CONNECT BY`, `PRIOR`, `ORDER SIBLINGS BY` and the legacy `(+)` outer-join
//! mark, so a binder never has to recognise a `$oracle_*` call name or re-parse
//! rendered SQL text.

use crate::{IrExpr, OrderByItem, QueryStmt};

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
