//! Predicate, row-comparison and `IN` binding.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode, FuncId, UnaryOp, can_cast};
use anydb_parser::{AstArena, Expr, ExprAstId, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{ExprTy, Slot, SubqueryKind, SubqueryRef},
};

use super::{BetweenFlag, Binder, BoundRowLhs};

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn bind_is_bool(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    value: Option<bool>,
    negated: bool,
  ) -> Result<ExprId> {
    let arg = self.bind_expr(arena, expr)?;
    let arg = self.coerce_bool(arg)?;
    let op = match value {
      Some(true) => UnaryOp::IsTrue,
      Some(false) => UnaryOp::IsFalse,
      None => UnaryOp::IsUnknown,
    };
    let node = self.make_expr(
      ExprNode::Unary { op, arg },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: false,
      },
    )?;
    if negated {
      self.make_expr(
        ExprNode::Not(node),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        },
      )
    } else {
      Ok(node)
    }
  }

  pub(super) fn bind_between(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    low: ExprAstId,
    high: ExprAstId,
    flag: BetweenFlag,
  ) -> Result<ExprId> {
    let BetweenFlag { negated, symmetric } = flag;
    let value = self.bind_expr(arena, expr)?;
    let low = self.bind_expr(arena, low)?;
    let high = self.bind_expr(arena, high)?;
    let (value_low, low, _) = self.unify_pair(value, low, CastContext::Implicit, None)?;
    let (value_high, high, _) = self.unify_pair(value, high, CastContext::Implicit, None)?;
    let (lo_op, hi_op) = if negated {
      (BinaryOp::Lt, BinaryOp::Gt)
    } else {
      (BinaryOp::Ge, BinaryOp::Le)
    };
    let lower = self.make_bool_binary(lo_op, value_low, low)?;
    let upper = self.make_bool_binary(hi_op, value_high, high)?;
    if !symmetric {
      return if negated {
        self.make_bool_or(lower, upper)
      } else {
        self.make_bool_and(lower, upper)
      };
    }
    // `BETWEEN SYMMETRIC` also accepts the bounds in reverse order.
    let ge_high = self.make_bool_binary(BinaryOp::Ge, value_high, high)?;
    let le_low = self.make_bool_binary(BinaryOp::Le, value_low, low)?;
    let lt_low = self.make_bool_binary(BinaryOp::Lt, value_low, low)?;
    let gt_high = self.make_bool_binary(BinaryOp::Gt, value_high, high)?;
    let lt_high = self.make_bool_binary(BinaryOp::Lt, value_high, high)?;
    let gt_low = self.make_bool_binary(BinaryOp::Gt, value_low, low)?;
    if negated {
      let first = self.make_bool_or(lt_low, gt_high)?;
      let second = self.make_bool_or(lt_high, gt_low)?;
      self.make_bool_and(first, second)
    } else {
      let first = self.make_bool_and(lower, upper)?;
      let second = self.make_bool_and(ge_high, le_low)?;
      self.make_bool_or(first, second)
    }
  }

  pub(super) fn make_bool_binary(
    &mut self,
    op: BinaryOp,
    left: ExprId,
    right: ExprId,
  ) -> Result<ExprId> {
    self.make_expr(
      ExprNode::Binary { op, left, right },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )
  }

  pub(super) fn make_bool_and(&mut self, left: ExprId, right: ExprId) -> Result<ExprId> {
    self.make_expr(
      ExprNode::And(left, right),
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )
  }

  pub(super) fn make_bool_or(&mut self, left: ExprId, right: ExprId) -> Result<ExprId> {
    self.make_expr(
      ExprNode::Or(left, right),
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )
  }

  pub(super) fn bind_in_list(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    value_li: NodeList,
    negated: bool,
  ) -> Result<ExprId> {
    let item_ast_li: Vec<ExprAstId> = arena
      .list_slice(value_li)
      .iter()
      .filter(|&&item_id| matches!(arena.node(item_id), Node::Expr(_)))
      .map(|&item_id| ExprAstId(item_id.0))
      .collect();
    let node = if matches!(arena.expr(expr), Expr::Row { .. }) {
      let lhs = self.bind_row_lhs(arena, expr)?;
      let mut eq_li = Vec::with_capacity(item_ast_li.len());
      for item_id in item_ast_li {
        eq_li.push(self.bind_row_item(arena, &lhs, item_id, false)?);
      }
      self.fold_bool_slice(&eq_li, true, false)?
    } else {
      let value = self.bind_expr(arena, expr)?;
      let mut eq_li = Vec::with_capacity(item_ast_li.len());
      for item_id in item_ast_li {
        let item = self.bind_expr(arena, item_id)?;
        eq_li.push(self.bind_eq_pair(value, item, BinaryOp::Eq)?);
      }
      self.fold_bool_slice(&eq_li, true, false)?
    };
    if negated {
      let nullable = self.ty_of(node).nullable;
      self.make_expr(
        ExprNode::Not(node),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable,
        },
      )
    } else {
      Ok(node)
    }
  }

  pub(super) fn row_elem_li(arena: &AstArena<'_>, expr: ExprAstId) -> Option<Vec<ExprAstId>> {
    let Expr::Row { element_li, .. } = arena.expr(expr) else {
      return None;
    };
    Some(
      arena
        .list_slice(*element_li)
        .iter()
        .filter(|&&id| matches!(arena.node(id), Node::Expr(_)))
        .map(|&id| ExprAstId(id.0))
        .collect(),
    )
  }

  pub(super) fn bind_row_lhs(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
  ) -> Result<Vec<BoundRowLhs>> {
    let elem_li = Self::row_elem_li(arena, expr).ok_or(Error::Unsupported("row constructor"))?;
    if elem_li.is_empty() {
      return Err(Error::Unsupported("empty row constructor"));
    }
    let mut bound_li = Vec::with_capacity(elem_li.len());
    for elem in elem_li {
      if matches!(arena.expr(elem), Expr::Row { .. }) {
        bound_li.push(BoundRowLhs::Nested(self.bind_row_lhs(arena, elem)?));
      } else {
        bound_li.push(BoundRowLhs::Scalar(self.bind_expr(arena, elem)?));
      }
    }
    Ok(bound_li)
  }

  pub(super) fn bind_row_cmp(
    &mut self,
    arena: &AstArena<'_>,
    left: ExprAstId,
    right: ExprAstId,
    negated: bool,
  ) -> Result<ExprId> {
    let lhs = self.bind_row_lhs(arena, left)?;
    self.bind_row_item(arena, &lhs, right, negated)
  }

  /// Binds lexicographic ordered row comparison (`<`, `<=`, `>`, `>=`) in O(n) AST nodes.
  pub(super) fn bind_row_ord_cmp(
    &mut self,
    arena: &AstArena<'_>,
    left: ExprAstId,
    right: ExprAstId,
    op: BinaryOp,
  ) -> Result<ExprId> {
    let lhs = self.bind_row_lhs(arena, left)?;
    let mut pair_li = Vec::with_capacity(lhs.len());
    self.collect_row_pair_li(arena, &lhs, right, &mut pair_li)?;
    for &(l_expr, r_expr) in &pair_li[..pair_li.len().saturating_sub(1)] {
      if self.expr_has_volatile(l_expr) || self.expr_has_volatile(r_expr) {
        return Err(Error::Unsupported(
          "volatile expression in ordered row comparison",
        ));
      }
    }
    let strict_op = match op {
      BinaryOp::Lt | BinaryOp::Le => BinaryOp::Lt,
      _ => BinaryOp::Gt,
    };
    let mut acc: Option<ExprId> = None;
    for &(l_expr, r_expr) in pair_li.iter().rev() {
      acc = Some(match acc {
        None => self.bind_eq_pair(l_expr, r_expr, op)?,
        Some(rest) => {
          let strict = self.bind_eq_pair(l_expr, r_expr, strict_op)?;
          let eq = self.bind_eq_pair(l_expr, r_expr, BinaryOp::Eq)?;
          let eq_rest_null = self.ty_of(eq).nullable || self.ty_of(rest).nullable;
          let and = self.make_expr(
            ExprNode::And(eq, rest),
            ExprTy {
              sql_type: SqlType::Bool,
              nullable: eq_rest_null,
            },
          )?;
          let or_null = self.ty_of(strict).nullable || eq_rest_null;
          self.make_expr(
            ExprNode::Or(strict, and),
            ExprTy {
              sql_type: SqlType::Bool,
              nullable: or_null,
            },
          )?
        }
      });
    }
    acc.ok_or(Error::Unsupported("empty row constructor"))
  }

  fn expr_has_volatile(&self, root: ExprId) -> bool {
    let ir = self.plan.expr_ir();
    let mut stack = vec![root];
    while let Some(cur) = stack.pop() {
      let Some(node) = ir.node(cur) else {
        continue;
      };
      match node {
        ExprNode::FuncCall { id, arg_li } => {
          let volatile_builtin = matches!(
            id,
            FuncId::Random
              | FuncId::ClockTimestamp
              | FuncId::UuidV4
              | FuncId::UuidV7
              | FuncId::GenRandomUuid
              | FuncId::Sleep
              | FuncId::Notify
          );
          if volatile_builtin {
            return true;
          }
          if *id == FuncId::ExtFunc {
            let known_non_volatile = self.plan.func_name(cur).is_some_and(|name| {
              matches!(
                name,
                "hashtext"
                  | "hashtextextended"
                  | "format"
                  | "format_type"
                  | "quote_ident"
                  | "quote_literal"
                  | "pg_typeof"
                  | "version"
                  | "current_database"
                  | "current_schema"
                  | "current_schemas"
                  | "current_user"
                  | "session_user"
                  | "current_role"
                  | "current_tenant"
                  | "current_setting"
                  | "to_regclass"
                  | "pg_encoding_to_char"
              )
            });
            if !known_non_volatile {
              return true;
            }
          }
          if let Some(slice) = ir.arg_slice(arg_li.clone()) {
            stack.extend_from_slice(slice);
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
          if let Some(slice) = ir.arg_slice(when_li.clone()) {
            stack.extend_from_slice(slice);
          }
        }
        ExprNode::Coalesce(arg_li) => {
          if let Some(slice) = ir.arg_slice(arg_li.clone()) {
            stack.extend_from_slice(slice);
          }
        }
        _ => {}
      }
    }
    false
  }

  fn collect_row_pair_li(
    &mut self,
    arena: &AstArena<'_>,
    lhs_li: &[BoundRowLhs],
    rhs: ExprAstId,
    out_li: &mut Vec<(ExprId, ExprId)>,
  ) -> Result<()> {
    let rhs_li = Self::row_elem_li(arena, rhs).ok_or(Error::Unsupported("row constructor"))?;
    if lhs_li.len() != rhs_li.len() {
      return Err(Error::ColumnCount {
        expected: lhs_li.len(),
        found: rhs_li.len(),
      });
    }
    if lhs_li.is_empty() {
      return Err(Error::Unsupported("empty row constructor"));
    }
    for (l_item, r_id) in lhs_li.iter().zip(rhs_li) {
      match l_item {
        BoundRowLhs::Nested(sub_lhs) => self.collect_row_pair_li(arena, sub_lhs, r_id, out_li)?,
        BoundRowLhs::Scalar(l_expr) => {
          if matches!(arena.expr(r_id), Expr::Row { .. }) {
            return Err(Error::Unsupported("row constructor"));
          }
          let r_expr = self.bind_expr(arena, r_id)?;
          out_li.push((*l_expr, r_expr));
        }
      }
    }
    Ok(())
  }

  pub(super) fn bind_row_item(
    &mut self,
    arena: &AstArena<'_>,
    lhs_li: &[BoundRowLhs],
    rhs: ExprAstId,
    negated: bool,
  ) -> Result<ExprId> {
    let rhs_li = Self::row_elem_li(arena, rhs).ok_or(Error::Unsupported("row constructor"))?;
    if lhs_li.len() != rhs_li.len() {
      return Err(Error::ColumnCount {
        expected: lhs_li.len(),
        found: rhs_li.len(),
      });
    }
    if lhs_li.is_empty() {
      return Err(Error::Unsupported("empty row constructor"));
    }
    let op = if negated { BinaryOp::Ne } else { BinaryOp::Eq };
    let mut pair_li = Vec::with_capacity(lhs_li.len());
    for (l_item, r_id) in lhs_li.iter().zip(rhs_li) {
      let expr = match l_item {
        BoundRowLhs::Nested(sub_lhs) => self.bind_row_item(arena, sub_lhs, r_id, negated)?,
        BoundRowLhs::Scalar(l_expr) => {
          if matches!(arena.expr(r_id), Expr::Row { .. }) {
            return Err(Error::Unsupported("row constructor"));
          }
          let r_expr = self.bind_expr(arena, r_id)?;
          self.bind_eq_pair(*l_expr, r_expr, op)?
        }
      };
      pair_li.push(expr);
    }
    self.fold_bool_slice(&pair_li, negated, !negated)
  }

  pub(super) fn bind_eq_pair(
    &mut self,
    left: ExprId,
    right: ExprId,
    op: BinaryOp,
  ) -> Result<ExprId> {
    let (left, right, _) = self.unify_pair(left, right, CastContext::Implicit, None)?;
    let left_ty = self.ty_of(left);
    let right_ty = self.ty_of(right);
    self.make_expr(
      ExprNode::Binary { op, left, right },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: left_ty.nullable || right_ty.nullable,
      },
    )
  }

  pub(super) fn fold_bool_slice(
    &mut self,
    expr_li: &[ExprId],
    is_or: bool,
    empty_value: bool,
  ) -> Result<ExprId> {
    let mut acc: Option<ExprId> = None;
    for &expr in expr_li {
      let nullable = self.ty_of(expr).nullable;
      acc = Some(match acc {
        Some(prev) => {
          let prev_nullable = self.ty_of(prev).nullable;
          let node = if is_or {
            ExprNode::Or(prev, expr)
          } else {
            ExprNode::And(prev, expr)
          };
          self.make_expr(
            node,
            ExprTy {
              sql_type: SqlType::Bool,
              nullable: prev_nullable || nullable,
            },
          )?
        }
        None => expr,
      });
    }
    match acc {
      Some(expr) => Ok(expr),
      None => self.make_expr(
        ExprNode::Bool(empty_value),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        },
      ),
    }
  }

  pub(super) fn bind_in_subquery(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    query: anydb_parser::StmtId,
    negated: bool,
  ) -> Result<ExprId> {
    let out = self.bind_query_stmt(arena, query)?;
    if out.col_li.len() != 1 {
      return Err(Error::ColumnCount {
        expected: 1,
        found: out.col_li.len(),
      });
    }
    let target = out
      .col_li
      .first()
      .ok_or(Error::Internal("subquery output vanished"))?;
    let left = self.bind_expr(arena, expr)?;
    let left_ty = self.ty_of(left).sql_type;
    // PostgreSQL resolves `left IN (subquery)` to a common comparison type
    // instead of forcing the left operand down to the subquery output type.
    // Keep the left width when the subquery type widens into it; the runtime
    // comparison handles the remaining numeric width pairs.
    let left =
      if left_ty == SqlType::Unknown || can_cast(left_ty, target.sql_type, CastContext::Implicit) {
        self.cast_expr(left, target.sql_type, CastContext::Implicit)?
      } else if can_cast(target.sql_type, left_ty, CastContext::Implicit) {
        left
      } else {
        return Err(Error::TypeMismatch {
          from: left_ty.name(),
          to: target.sql_type.name(),
        });
      };
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    let left_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let slot = self.make_slot(Slot::Subquery(SubqueryRef {
      plan: out.plan,
      kind: SubqueryKind::In,
      left_li,
      elem_ty: SqlType::Unknown,
    }))?;
    let node = self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )?;
    if negated {
      self.make_expr(
        ExprNode::Not(node),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      )
    } else {
      Ok(node)
    }
  }
}
