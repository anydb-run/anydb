//! Shared expression helpers: literals, CASE and predicate expansion.

use super::*;

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  /// Builds `subject >= low AND subject <= high`.
  pub(super) fn push_between_arm(
    &mut self,
    subject: ExprId,
    low: ExprId,
    high: ExprId,
    bool_ty: ExprTy,
  ) -> Result<ExprId> {
    let lower = self.plan.push_expr(
      ExprNode::Binary {
        op: PlanBinaryOp::Ge,
        left: subject,
        right: low,
      },
      bool_ty,
    )?;
    let upper = self.plan.push_expr(
      ExprNode::Binary {
        op: PlanBinaryOp::Le,
        left: subject,
        right: high,
      },
      bool_ty,
    )?;
    self.plan.push_expr(ExprNode::And(lower, upper), bool_ty)
  }

  pub(super) fn literal(&mut self, node: ExprNode, sql_type: SqlType) -> Result<(ExprId, ExprTy)> {
    let ty = ExprTy {
      sql_type,
      nullable: false,
    };
    Ok((self.plan.push_expr(node, ty)?, ty))
  }

  pub(super) fn lower_int(&mut self, value: i128) -> Result<(ExprId, ExprTy)> {
    if let Ok(value) = i32::try_from(value) {
      return self.literal(ExprNode::Int4(value), SqlType::Int4);
    }
    if let Ok(value) = i64::try_from(value) {
      return self.literal(ExprNode::Int8(value), SqlType::Int8);
    }
    self.literal(ExprNode::Int128(value.into()), SqlType::Int128)
  }

  pub(super) fn lower_uint(&mut self, value: u128) -> Result<(ExprId, ExprTy)> {
    if let Ok(value) = u64::try_from(value) {
      return self.literal(ExprNode::Uint8(value), SqlType::Uint8);
    }
    self.literal(ExprNode::Uint128(value.into()), SqlType::Uint128)
  }

  pub(super) fn lower_text(&mut self, value: &str) -> Result<(ExprId, ExprTy)> {
    let ty = ExprTy {
      sql_type: SqlType::Text,
      nullable: true,
    };
    // Oracle folds the empty string to `NULL`.
    if D::is_empty_str_null(value) {
      return Ok((self.plan.push_expr(ExprNode::Null, ty)?, ty));
    }
    let slot = self
      .plan
      .push_slot(Slot::Literal(BoundValue::Text(String::from(value))))?;
    let ty = ExprTy {
      sql_type: SqlType::Text,
      nullable: false,
    };
    Ok((self.plan.push_expr(ExprNode::Param(slot), ty)?, ty))
  }

  pub(super) fn lower_expr_list(
    &mut self,
    arg_li: &[IrExpr],
    scope: &Scope,
    depth: u16,
  ) -> Result<Vec<ExprId>> {
    let mut out = Vec::with_capacity(arg_li.len());
    for arg in arg_li {
      out.push(self.lower_expr_at(arg, scope, depth)?.0);
    }
    Ok(out)
  }

  pub(super) fn push_arg_range(&mut self, arg_expr_li: &[ExprId]) -> Result<Range<u32>> {
    let start = self.plan.mark_expr_arg();
    for &arg in arg_expr_li {
      self.plan.push_expr_arg(arg)?;
    }
    self.plan.expr_arg_range_tail(start)
  }

  pub(super) fn lower_coalesce(&mut self, arg_expr_li: &[ExprId]) -> Result<(ExprId, ExprTy)> {
    let mut result = SqlType::Unknown;
    for &arg in arg_expr_li {
      result = common_binary_type(result, self.plan.expr_ty(arg).sql_type);
    }
    if result == SqlType::Unknown {
      result = SqlType::Text;
    }
    let arg_range = self.push_arg_range(arg_expr_li)?;
    let ty = ExprTy {
      sql_type: result,
      nullable: true,
    };
    let id = self.plan.push_expr(ExprNode::Coalesce(arg_range), ty)?;
    Ok((id, ty))
  }

  pub(super) fn lower_if_call(
    &mut self,
    arg_li: &[IrExpr],
    scope: &Scope,
    depth: u16,
  ) -> Result<(ExprId, ExprTy)> {
    let (cond, _) = self.lower_expr_at(&arg_li[0], scope, depth)?;
    let (then_id, then_ty) = self.lower_expr_at(&arg_li[1], scope, depth)?;
    let (else_id, else_ty) = self.lower_expr_at(&arg_li[2], scope, depth)?;
    let mut result = common_binary_type(then_ty.sql_type, else_ty.sql_type);
    if result == SqlType::Unknown {
      result = SqlType::Text;
    }
    let when_li = self.push_arg_range(&[cond, then_id])?;
    let ty = ExprTy {
      sql_type: result,
      nullable: true,
    };
    let id = self.plan.push_expr(
      ExprNode::Case {
        when_li,
        default: else_id,
      },
      ty,
    )?;
    Ok((id, ty))
  }

  pub(super) fn lower_case(
    &mut self,
    operand: Option<&IrExpr>,
    when_li: &[WhenClause],
    else_expr: Option<&IrExpr>,
    scope: &Scope,
    depth: u16,
  ) -> Result<(ExprId, ExprTy)> {
    let operand_id = match operand {
      Some(expr) => Some(self.lower_expr_at(expr, scope, depth)?.0),
      None => None,
    };
    let mut pair_li = Vec::with_capacity(when_li.len().saturating_mul(2));
    let bool_ty = ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    };
    let mut result = SqlType::Unknown;
    for clause in when_li {
      let (raw_cond, _) = self.lower_expr_at(&clause.when, scope, depth)?;
      let cond = match operand_id {
        Some(lhs) => self.plan.push_expr(
          ExprNode::Binary {
            op: PlanBinaryOp::Eq,
            left: lhs,
            right: raw_cond,
          },
          bool_ty,
        )?,
        None => raw_cond,
      };
      let (then_id, then_ty) = self.lower_expr_at(&clause.then, scope, depth)?;
      result = common_binary_type(result, then_ty.sql_type);
      pair_li.push(cond);
      pair_li.push(then_id);
    }
    let (default, default_ty) = match else_expr {
      Some(expr) => self.lower_expr_at(expr, scope, depth)?,
      None => (
        self.plan.push_expr(ExprNode::Null, ExprTy::UNKNOWN)?,
        ExprTy::UNKNOWN,
      ),
    };
    result = common_binary_type(result, default_ty.sql_type);
    if result == SqlType::Unknown {
      result = SqlType::Text;
    }
    let when_range = self.push_arg_range(&pair_li)?;
    let ty = ExprTy {
      sql_type: result,
      nullable: true,
    };
    let id = self.plan.push_expr(
      ExprNode::Case {
        when_li: when_range,
        default,
      },
      ty,
    )?;
    Ok((id, ty))
  }

  pub(super) fn lower_in_list(
    &mut self,
    subject_ir: &IrExpr,
    item_li: &[IrExpr],
    negated: bool,
    scope: &Scope,
    depth: u16,
  ) -> Result<(ExprId, ExprTy)> {
    if item_li.is_empty() {
      return self.literal(ExprNode::Bool(negated), SqlType::Bool);
    }
    let (subject, _) = self.lower_expr_at(subject_ir, scope, depth)?;
    let bool_ty = ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    };
    let mut acc: Option<ExprId> = None;
    for item_ir in item_li {
      let (rhs, _) = self.lower_expr_at(item_ir, scope, depth)?;
      let eq = self.plan.push_expr(
        ExprNode::Binary {
          op: PlanBinaryOp::Eq,
          left: subject,
          right: rhs,
        },
        bool_ty,
      )?;
      acc = Some(match acc {
        Some(prev) => self.plan.push_expr(ExprNode::Or(prev, eq), bool_ty)?,
        None => eq,
      });
    }
    let Some(mut out) = acc else {
      return self.literal(ExprNode::Bool(negated), SqlType::Bool);
    };
    if negated {
      out = self.plan.push_expr(ExprNode::Not(out), bool_ty)?;
    }
    Ok((out, bool_ty))
  }
}
