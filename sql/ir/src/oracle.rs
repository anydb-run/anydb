//! Typed Oracle-only clauses.
//!
//! `QueryStmt::hierarchy` carries `START WITH ... CONNECT BY`, and
//! `QueryStmt::sibling_order` flags `ORDER SIBLINGS BY` so its sort keeps the
//! hierarchy scope. [`IrExpr`] exposes `Prior` and `OuterMark` as strong typed
//! nodes for the parent-row reference and the legacy `(+)` outer-join mark.
//! These wrapper types give a front end a typed home for the clause operands,
//! so the binder consumes them instead of re-parsing rendered SQL text.

use crate::IrExpr;

/// `START WITH ... CONNECT BY` clause of a hierarchical query.
#[derive(Debug, Clone, PartialEq)]
pub struct HierarchyQuery {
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

  /// Decodes one typed `PRIOR` node.
  pub fn from_expr(expr: &IrExpr) -> Option<Self> {
    match expr {
      IrExpr::Prior { expr } => Some(Self { expr: expr.clone() }),
      _ => None,
    }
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

  /// Decodes one typed `(+)` operand.
  pub fn from_expr(expr: &IrExpr) -> Option<Self> {
    match expr {
      IrExpr::OuterMark { expr } => Some(Self {
        operand: expr.clone(),
      }),
      _ => None,
    }
  }
}
