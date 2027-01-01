use anydb_expr::CastContext;

use super::{super::expr_ops::temporal_binary_type, *};
use crate::TypeMismatchError;

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  pub(super) fn enter_ir_expr<'e>(
    &mut self,
    expr: &'e IrExpr,
    scope: &Scope,
    depth: u16,
    stack: &mut Vec<BindExprFrame<'e>>,
  ) -> Result<StepNext<'e>> {
    let next = depth.saturating_add(1);
    match expr {
      IrExpr::Null => Ok(StepNext::Done((
        self.plan.push_expr(ExprNode::Null, ExprTy::UNKNOWN)?,
        ExprTy::UNKNOWN,
      ))),
      IrExpr::Bool(value) => Ok(StepNext::Done(
        self.literal(ExprNode::Bool(*value), SqlType::Bool)?,
      )),
      IrExpr::Int(value) => Ok(StepNext::Done(self.lower_int(*value)?)),
      IrExpr::Uint(value) => Ok(StepNext::Done(self.lower_uint(*value)?)),
      IrExpr::Float(value) => Ok(StepNext::Done(
        self.literal(ExprNode::Float8(*value), SqlType::Float8)?,
      )),
      IrExpr::Numeric(value) => {
        let slot = self.plan.push_slot(Slot::Literal(BoundValue::Numeric(
          value.as_str().to_owned(),
        )))?;
        Ok(StepNext::Done(
          self.literal(ExprNode::Param(slot), SqlType::Numeric)?,
        ))
      }
      IrExpr::Text(value) => Ok(StepNext::Done(self.lower_text(value.as_str())?)),
      IrExpr::Bytea(value) => {
        let slot = self
          .plan
          .push_slot(Slot::Literal(BoundValue::Bytea(value.clone())))?;
        Ok(StepNext::Done(
          self.literal(ExprNode::Param(slot), SqlType::Bytea)?,
        ))
      }
      IrExpr::Column { qualifier_li, name } => Ok(StepNext::Done(self.lower_column(
        qualifier_li,
        name,
        scope,
      )?)),
      IrExpr::Param(reference) => Ok(StepNext::Done(self.lower_param(reference)?)),
      IrExpr::Unary { op, expr } => {
        stack.push(BindExprFrame::Unary { op: *op });
        Ok(StepNext::Child(expr, next))
      }
      IrExpr::Binary { op, left, right } => {
        stack.push(BindExprFrame::Binary {
          op: *op,
          right,
          left_val: None,
          depth: next,
        });
        Ok(StepNext::Child(left, next))
      }
      IrExpr::Like {
        expr,
        pattern,
        escape,
        negated,
        case_insensitive,
      } => {
        if *case_insensitive || escape.is_some() {
          return Err(Error::Unsupported("LIKE modifier over the generic binder"));
        }
        stack.push(BindExprFrame::Like {
          pattern,
          negated: *negated,
          left_val: None,
          depth: next,
        });
        Ok(StepNext::Child(expr, next))
      }
      IrExpr::Prior { expr } => {
        let Some(hier) = self.hier_out.as_ref() else {
          return Err(Error::Unsupported("PRIOR outside CONNECT BY"));
        };
        let shift = hier.base_width;
        let previous = self.prior_offset.replace(shift);
        stack.push(BindExprFrame::Prior {
          prev_prior: previous,
        });
        Ok(StepNext::Child(expr, next))
      }
      IrExpr::OuterMark { .. } => Err(Error::Unsupported(
        "outer join marker outside a legacy join predicate",
      )),
      IrExpr::FuncCall(call) => self.enter_func_call(call, scope, next, stack),
      IrExpr::Cast {
        expr,
        to,
        implicit: _,
      } => {
        stack.push(BindExprFrame::Cast { to: to.sql_type });
        Ok(StepNext::Child(expr, next))
      }
      IrExpr::Case {
        operand,
        when_li,
        else_expr,
      } => {
        if let Some(op_expr) = operand.as_deref() {
          stack.push(BindExprFrame::Case(Box::new(LowerCaseFrame {
            when_li,
            else_expr: else_expr.as_deref(),
            operand_id: None,
            pending_cond: None,
            pair_li: Vec::with_capacity(when_li.len().saturating_mul(2)),
            result: SqlType::Unknown,
            stage: CaseStage::Operand,
            depth: next,
          })));
          return Ok(StepNext::Child(op_expr, next));
        }
        if let Some(first) = when_li.first() {
          stack.push(BindExprFrame::Case(Box::new(LowerCaseFrame {
            when_li,
            else_expr: else_expr.as_deref(),
            operand_id: None,
            pending_cond: None,
            pair_li: Vec::with_capacity(when_li.len().saturating_mul(2)),
            result: SqlType::Unknown,
            stage: CaseStage::WhenCond(0),
            depth: next,
          })));
          return Ok(StepNext::Child(&first.when, next));
        }
        if let Some(el_expr) = else_expr.as_deref() {
          stack.push(BindExprFrame::Case(Box::new(LowerCaseFrame {
            when_li,
            else_expr: None,
            operand_id: None,
            pending_cond: None,
            pair_li: Vec::new(),
            result: SqlType::Unknown,
            stage: CaseStage::Else,
            depth: next,
          })));
          return Ok(StepNext::Child(el_expr, next));
        }
        let default = self.plan.push_expr(ExprNode::Null, ExprTy::UNKNOWN)?;
        Ok(StepNext::Done(self.finish_case(
          &[],
          default,
          ExprTy::UNKNOWN,
          SqlType::Unknown,
        )?))
      }
      IrExpr::IsNull { expr, negated } => {
        stack.push(BindExprFrame::IsNull { negated: *negated });
        Ok(StepNext::Child(expr, next))
      }
      IrExpr::Between {
        expr,
        low,
        high,
        negated,
        symmetric,
      } => {
        stack.push(BindExprFrame::Between {
          low,
          high,
          negated: *negated,
          symmetric: *symmetric,
          subject: None,
          low_val: None,
          depth: next,
        });
        Ok(StepNext::Child(expr, next))
      }
      IrExpr::InList {
        expr,
        item_li,
        negated,
      } => {
        if item_li.is_empty() {
          return Ok(StepNext::Done(
            self.literal(ExprNode::Bool(*negated), SqlType::Bool)?,
          ));
        }
        stack.push(BindExprFrame::InList {
          item_li,
          negated: *negated,
          subject: None,
          next_idx: 0,
          acc: None,
          depth: next,
        });
        Ok(StepNext::Child(expr, next))
      }
      IrExpr::Subquery(query) => {
        let out = self.bind_subquery(query, scope)?;
        let col = out
          .col_li
          .first()
          .ok_or_else(|| Error::Unsupported("subquery without an output column"))?;
        let id = emit_scalar_subquery(self, out.plan, col.sql_type)?;
        let ty = self.plan.try_expr_ty(id)?;
        Ok(StepNext::Done((id, ty)))
      }
      IrExpr::InSubquery {
        expr,
        query,
        negated,
      } => {
        stack.push(BindExprFrame::InSubquery {
          query,
          negated: *negated,
        });
        Ok(StepNext::Child(expr, next))
      }
      IrExpr::Exists { query, negated } => {
        let out = self.bind_subquery(query, scope)?;
        let id = emit_exists_subquery(self, out.plan, *negated)?;
        let bool_ty = self.plan.try_expr_ty(id)?;
        Ok(StepNext::Done((id, bool_ty)))
      }
      IrExpr::Array { .. } | IrExpr::Row { .. } | IrExpr::SystemVar { .. } | IrExpr::UserVar(_) => {
        Err(Error::Unsupported("expression over the generic binder"))
      }
      IrExpr::Star | IrExpr::QualifiedStar { .. } => {
        Err(Error::Unsupported("star outside a target list"))
      }
    }
  }

  pub(super) fn finish_ir_frame<'e>(
    &mut self,
    frame: BindExprFrame<'e>,
    val: (ExprId, ExprTy),
    scope: &Scope,
    stack: &mut Vec<BindExprFrame<'e>>,
  ) -> Result<StepNext<'e>> {
    match frame {
      BindExprFrame::Unary { op } => {
        let (arg, mut ty) = val;
        if matches!(op, UnaryOp::Plus) {
          return Ok(StepNext::Done((arg, ty)));
        }
        if matches!(op, UnaryOp::Not) && ty.sql_type == SqlType::Unknown {
          self.constrain_param_expr(arg, SqlType::Bool)?;
          ty.sql_type = SqlType::Bool;
        }
        let (op, out_ty) = match op {
          UnaryOp::Plus => (PlanUnaryOp::Abs, ty),
          UnaryOp::Minus => (PlanUnaryOp::Neg, ty),
          UnaryOp::Not => (
            PlanUnaryOp::Not,
            ExprTy {
              sql_type: SqlType::Bool,
              nullable: ty.nullable,
            },
          ),
          UnaryOp::BitNot => (PlanUnaryOp::BitNot, ty),
        };
        let id = self.plan.push_expr(ExprNode::Unary { op, arg }, out_ty)?;
        Ok(StepNext::Done((id, out_ty)))
      }
      BindExprFrame::Binary {
        op,
        right,
        left_val,
        depth,
      } => {
        let Some((mut left, mut left_ty)) = left_val else {
          stack.push(BindExprFrame::Binary {
            op,
            right,
            left_val: Some(val),
            depth,
          });
          return Ok(StepNext::Child(right, depth));
        };
        let (mut right, mut right_ty) = val;
        if matches!(
          op,
          BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
            | BinaryOp::IsDistinctFrom
            | BinaryOp::IsNotDistinctFrom
            | BinaryOp::Concat
        ) {
          if left_ty.sql_type == SqlType::Bpchar {
            left = emit_bpchar_text(self, left)?;
            left_ty.sql_type = SqlType::Text;
          }
          if right_ty.sql_type == SqlType::Bpchar {
            right = emit_bpchar_text(self, right)?;
            right_ty.sql_type = SqlType::Text;
          }
        }
        let result_ty = match op {
          BinaryOp::Concat => {
            (left, left_ty) =
              self.coerce_operand(left, left_ty, SqlType::Text, CastContext::Assignment)?;
            (right, right_ty) =
              self.coerce_operand(right, right_ty, SqlType::Text, CastContext::Assignment)?;
            SqlType::Text
          }
          BinaryOp::And | BinaryOp::Or => {
            let ctx = if D::INT_AS_BOOL {
              CastContext::Explicit
            } else {
              CastContext::Implicit
            };
            (left, left_ty) = self.coerce_operand(left, left_ty, SqlType::Bool, ctx)?;
            (right, right_ty) = self.coerce_operand(right, right_ty, SqlType::Bool, ctx)?;
            SqlType::Bool
          }
          BinaryOp::Add | BinaryOp::Sub
            if let Some(temporal) =
              temporal_binary_type(op, left_ty.sql_type, right_ty.sql_type) =>
          {
            temporal
          }
          BinaryOp::Mul | BinaryOp::Div
            if left_ty.sql_type == SqlType::Interval || right_ty.sql_type == SqlType::Interval =>
          {
            let valid = match op {
              BinaryOp::Mul => {
                left_ty.sql_type == SqlType::Interval || right_ty.sql_type == SqlType::Interval
              }
              _ => {
                left_ty.sql_type == SqlType::Interval
                  && (right_ty.sql_type.is_numeric() || right_ty.sql_type == SqlType::Unknown)
              }
            };
            let other = if left_ty.sql_type == SqlType::Interval {
              right_ty.sql_type
            } else {
              left_ty.sql_type
            };
            if !valid || (!other.is_numeric() && other != SqlType::Unknown) {
              return Err(Error::TypeMismatch(Box::new(TypeMismatchError {
                from: other.name(),
                to: SqlType::Numeric.name(),
              })));
            }
            if left_ty.sql_type == SqlType::Unknown {
              (left, left_ty) =
                self.coerce_operand(left, left_ty, SqlType::Float8, CastContext::Implicit)?;
            }
            if right_ty.sql_type == SqlType::Unknown {
              (right, right_ty) =
                self.coerce_operand(right, right_ty, SqlType::Float8, CastContext::Implicit)?;
            }
            SqlType::Interval
          }
          BinaryOp::Add
          | BinaryOp::Sub
          | BinaryOp::Mul
          | BinaryOp::Div
          | BinaryOp::Rem
          | BinaryOp::BitAnd
          | BinaryOp::BitOr
          | BinaryOp::BitXor => {
            let bitwise = matches!(op, BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor);
            let (target, ctx) =
              self.binary_arith_target(left_ty.sql_type, right_ty.sql_type, bitwise)?;
            (left, left_ty) = self.coerce_operand(left, left_ty, target, ctx)?;
            (right, right_ty) = self.coerce_operand(right, right_ty, target, ctx)?;
            target
          }
          _ => {
            let (target, ctx) = self.binary_cmp_target(left_ty.sql_type, right_ty.sql_type)?;
            (left, left_ty) = self.coerce_operand(left, left_ty, target, ctx)?;
            (right, right_ty) = self.coerce_operand(right, right_ty, target, ctx)?;
            SqlType::Bool
          }
        };
        let nullable = left_ty.nullable || right_ty.nullable;
        let node = match op {
          BinaryOp::And => ExprNode::And(left, right),
          BinaryOp::Or => ExprNode::Or(left, right),
          BinaryOp::IsDistinctFrom => ExprNode::IsDistinct {
            left,
            right,
            negated: false,
          },
          BinaryOp::IsNotDistinctFrom => ExprNode::IsDistinct {
            left,
            right,
            negated: true,
          },
          other => ExprNode::Binary {
            op: lower_binary_op(other),
            left,
            right,
          },
        };
        let ty = if matches!(op, BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom) {
          // `IS [NOT] DISTINCT FROM` never returns `NULL`.
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: false,
          }
        } else {
          ExprTy {
            sql_type: result_ty,
            nullable,
          }
        };
        let id = self.plan.push_expr(node, ty)?;
        Ok(StepNext::Done((id, ty)))
      }
      BindExprFrame::Like {
        pattern,
        negated,
        left_val,
        depth,
      } => {
        let Some(left) = left_val else {
          stack.push(BindExprFrame::Like {
            pattern,
            negated,
            left_val: Some(val.0),
            depth,
          });
          return Ok(StepNext::Child(pattern, depth));
        };
        self.constrain_param_expr(left, SqlType::Text)?;
        self.constrain_param_expr(val.0, SqlType::Text)?;
        let left = emit_bpchar_text(self, left)?;
        let right = emit_bpchar_text(self, val.0)?;
        let bool_ty = ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        };
        let like = self.plan.push_expr(
          ExprNode::Binary {
            op: PlanBinaryOp::Like,
            left,
            right,
          },
          bool_ty,
        )?;
        let id = if negated {
          emit_not(self, like, true)?
        } else {
          like
        };
        Ok(StepNext::Done((id, bool_ty)))
      }
      BindExprFrame::Prior { prev_prior } => {
        self.prior_offset = prev_prior;
        Ok(StepNext::Done(val))
      }
      BindExprFrame::Cast { to } => {
        let (mut arg, arg_ty) = val;
        self.constrain_param_expr(arg, to)?;
        if D::KIND == EngineId::MARIADB
          && let Some(res) = self.lower_mariadb_bytes_cast(arg, arg_ty.sql_type, to)?
        {
          return Ok(StepNext::Done(res));
        }
        if arg_ty.sql_type == SqlType::Bpchar
          && matches!(
            to,
            SqlType::Text
              | SqlType::Varchar
              | SqlType::Char
              | SqlType::Name
              | SqlType::Cstring
              | SqlType::Clob
              | SqlType::Citext
          )
        {
          arg = emit_bpchar_text(self, arg)?;
        }
        let ty = ExprTy {
          sql_type: to,
          nullable: true,
        };
        let id = self.plan.push_expr(
          ExprNode::Cast {
            arg,
            to,
            type_mod: -1,
          },
          ty,
        )?;
        Ok(StepNext::Done((id, ty)))
      }
      BindExprFrame::IsNull { negated } => {
        let arg = val.0;
        let op = if negated {
          PlanUnaryOp::IsNotNull
        } else {
          PlanUnaryOp::IsNull
        };
        let ty = ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        };
        Ok(StepNext::Done((
          self.plan.push_expr(ExprNode::Unary { op, arg }, ty)?,
          ty,
        )))
      }
      BindExprFrame::Between {
        low,
        high,
        negated,
        symmetric,
        subject,
        low_val,
        depth,
      } => {
        let Some(subject) = subject else {
          stack.push(BindExprFrame::Between {
            low,
            high,
            negated,
            symmetric,
            subject: Some(val.0),
            low_val: None,
            depth,
          });
          return Ok(StepNext::Child(low, depth));
        };
        let Some(low_val) = low_val else {
          stack.push(BindExprFrame::Between {
            low,
            high,
            negated,
            symmetric,
            subject: Some(subject),
            low_val: Some(val.0),
            depth,
          });
          return Ok(StepNext::Child(high, depth));
        };
        let high_val = val.0;
        let subject_ty = self.plan.try_expr_ty(subject)?.sql_type;
        let low_ty = self.plan.try_expr_ty(low_val)?.sql_type;
        let high_ty = val.1.sql_type;
        if subject_ty != SqlType::Unknown {
          self.constrain_param_expr(low_val, subject_ty)?;
          self.constrain_param_expr(high_val, subject_ty)?;
        } else {
          let bound_ty = if low_ty != SqlType::Unknown {
            low_ty
          } else {
            high_ty
          };
          self.constrain_param_expr(subject, bound_ty)?;
        }
        let id = emit_between(
          self,
          BetweenExpr {
            low_subject: subject,
            high_subject: subject,
            low: low_val,
            high: high_val,
            negated,
            symmetric,
          },
        )?;
        let bool_ty = self.plan.try_expr_ty(id)?;
        Ok(StepNext::Done((id, bool_ty)))
      }
      BindExprFrame::InList {
        item_li,
        negated,
        subject,
        next_idx,
        mut acc,
        depth,
      } => {
        let subject = match subject {
          Some(subject) => {
            let subject_ty = self.plan.try_expr_ty(subject)?.sql_type;
            if subject_ty != SqlType::Unknown {
              self.constrain_param_expr(val.0, subject_ty)?;
            } else if val.1.sql_type != SqlType::Unknown {
              self.constrain_param_expr(subject, val.1.sql_type)?;
            }
            let eq = emit_bool_binary(self, PlanBinaryOp::Eq, subject, val.0)?;
            acc = Some(match acc {
              Some(prev) => emit_or(self, prev, eq)?,
              None => eq,
            });
            subject
          }
          None => val.0,
        };
        if next_idx < item_li.len() {
          let next_item = &item_li[next_idx];
          stack.push(BindExprFrame::InList {
            item_li,
            negated,
            subject: Some(subject),
            next_idx: next_idx + 1,
            acc,
            depth,
          });
          return Ok(StepNext::Child(next_item, depth));
        }
        let Some(mut out) = acc else {
          return Ok(StepNext::Done(
            self.literal(ExprNode::Bool(negated), SqlType::Bool)?,
          ));
        };
        if negated {
          out = emit_not(self, out, true)?;
        }
        let bool_ty = self.plan.try_expr_ty(out)?;
        Ok(StepNext::Done((out, bool_ty)))
      }
      BindExprFrame::InSubquery { query, negated } => {
        let left = val.0;
        let out = self.bind_subquery(query, scope)?;
        let col = out
          .col_li
          .first()
          .ok_or_else(|| Error::Unsupported("IN subquery without an output column"))?;
        let id = emit_in_subquery(self, left, out.plan, col.sql_type, negated)?;
        let bool_ty = self.plan.try_expr_ty(id)?;
        Ok(StepNext::Done((id, bool_ty)))
      }
      BindExprFrame::Case(mut case) => match case.stage {
        CaseStage::Operand => {
          case.operand_id = Some(val.0);
          if let Some(first) = case.when_li.first() {
            case.stage = CaseStage::WhenCond(0);
            let depth = case.depth;
            stack.push(BindExprFrame::Case(case));
            return Ok(StepNext::Child(&first.when, depth));
          }
          if let Some(el_expr) = case.else_expr.take() {
            case.stage = CaseStage::Else;
            let depth = case.depth;
            stack.push(BindExprFrame::Case(case));
            return Ok(StepNext::Child(el_expr, depth));
          }
          let default = self.plan.push_expr(ExprNode::Null, ExprTy::UNKNOWN)?;
          Ok(StepNext::Done(self.finish_case(
            &case.pair_li,
            default,
            ExprTy::UNKNOWN,
            case.result,
          )?))
        }
        CaseStage::WhenCond(idx) => {
          let cond = match case.operand_id {
            Some(lhs) => emit_bool_binary(self, PlanBinaryOp::Eq, lhs, val.0)?,
            None => val.0,
          };
          case.pending_cond = Some(cond);
          case.stage = CaseStage::WhenThen(idx);
          let then_expr = &case.when_li[idx].then;
          let depth = case.depth;
          stack.push(BindExprFrame::Case(case));
          Ok(StepNext::Child(then_expr, depth))
        }
        CaseStage::WhenThen(idx) => {
          let cond = case
            .pending_cond
            .take()
            .ok_or(Error::Internal("CASE condition missing"))?;
          case.result = common_numeric_type(case.result, val.1.sql_type);
          case.pair_li.push(cond);
          case.pair_li.push(val.0);
          let next_idx = idx + 1;
          if next_idx < case.when_li.len() {
            case.stage = CaseStage::WhenCond(next_idx);
            let when_expr = &case.when_li[next_idx].when;
            let depth = case.depth;
            stack.push(BindExprFrame::Case(case));
            return Ok(StepNext::Child(when_expr, depth));
          }
          if let Some(el_expr) = case.else_expr.take() {
            case.stage = CaseStage::Else;
            let depth = case.depth;
            stack.push(BindExprFrame::Case(case));
            return Ok(StepNext::Child(el_expr, depth));
          }
          let default = self.plan.push_expr(ExprNode::Null, ExprTy::UNKNOWN)?;
          Ok(StepNext::Done(self.finish_case(
            &case.pair_li,
            default,
            ExprTy::UNKNOWN,
            case.result,
          )?))
        }
        CaseStage::Else => Ok(StepNext::Done(self.finish_case(
          &case.pair_li,
          val.0,
          val.1,
          case.result,
        )?)),
      },
      BindExprFrame::Func(mut func) => {
        func.bound.push(val.0);
        if func.bound.len() < func.arg_li.len() {
          let next_arg = &func.arg_li[func.bound.len()];
          let depth = func.depth;
          stack.push(BindExprFrame::Func(func));
          return Ok(StepNext::Child(next_arg, depth));
        }
        Ok(StepNext::Done(
          self.finish_func_call(func.kind, func.bound)?,
        ))
      }
    }
  }
}
