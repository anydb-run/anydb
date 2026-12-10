//! Expression lowering for the shared IR binder.

use super::{
  oracle::{is_oracle, pseudo_fn_slot, sequence_call},
  oracle_func::{SessionValue, oracle_func_id, session_value},
  *,
};

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  // --- expressions --------------------------------------------------------

  pub(super) fn lower_expr(&mut self, expr: &IrExpr, scope: &Scope) -> Result<(ExprId, ExprTy)> {
    self.lower_expr_at(expr, scope, 0)
  }

  pub(super) fn lower_expr_at(
    &mut self,
    expr: &IrExpr,
    scope: &Scope,
    depth: u16,
  ) -> Result<(ExprId, ExprTy)> {
    if depth >= MAX_DEPTH {
      return Err(Error::StackDepthExceeded);
    }
    let next = depth.saturating_add(1);
    match expr {
      IrExpr::Null => Ok((
        self.plan.push_expr(ExprNode::Null, ExprTy::UNKNOWN)?,
        ExprTy::UNKNOWN,
      )),
      IrExpr::Bool(value) => self.literal(ExprNode::Bool(*value), SqlType::Bool),
      IrExpr::Int(value) => self.lower_int(*value),
      IrExpr::Uint(value) => self.lower_uint(*value),
      IrExpr::Float(value) => self.literal(ExprNode::Float8(*value), SqlType::Float8),
      IrExpr::Numeric(value) => {
        let slot = self.plan.push_slot(Slot::Literal(BoundValue::Numeric(
          value.as_str().to_owned(),
        )))?;
        self.literal(ExprNode::Param(slot), SqlType::Numeric)
      }
      IrExpr::Text(value) => self.lower_text(value.as_str()),
      IrExpr::Bytea(value) => {
        let slot = self
          .plan
          .push_slot(Slot::Literal(BoundValue::Bytea(value.clone())))?;
        self.literal(ExprNode::Param(slot), SqlType::Bytea)
      }
      IrExpr::Column { qualifier_li, name } => {
        let qualifier_li: Vec<String> = qualifier_li.iter().map(fold::<D>).collect();
        let name = fold::<D>(name);
        let col = scope.resolve(&qualifier_li, &name, D::COLUMN_CASE_SENSITIVE)?;
        let ty = ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        };
        // Inside a `PRIOR` operand every column reads the parent row, which
        // the hierarchy operator appends after the child columns.
        let slot = col.slot.saturating_add(self.prior_offset.unwrap_or(0));
        let id = self.plan.push_expr(ExprNode::Column(slot), ty)?;
        Ok((id, ty))
      }
      IrExpr::Param(reference) => {
        let ParamRef::Positional(index) = reference else {
          return Err(Error::Unsupported(
            "named parameter over the generic binder",
          ));
        };
        let position = index.get();
        if position > MAX_PARAM_POSITION {
          return Err(Error::InvalidParameter("parameter number exceeds 65535"));
        }
        let slot_index = position - 1;
        while self.plan.param_li.len() <= slot_index as usize {
          let id = u32::try_from(self.plan.param_li.len())
            .map_err(|_| Error::Internal("parameter count exceeds u32"))?;
          self.plan.param_li.push(ParamInfo {
            id,
            name_id: None,
            sql_type: SqlType::Unknown,
            nullable: true,
          });
        }
        let slot = self.plan.push_slot(Slot::Param(slot_index))?;
        let ty = ExprTy {
          sql_type: SqlType::Unknown,
          nullable: true,
        };
        Ok((self.plan.push_expr(ExprNode::Param(slot), ty)?, ty))
      }
      IrExpr::Unary { op, expr } => {
        let (arg, ty) = self.lower_expr_at(expr, scope, next)?;
        if matches!(op, UnaryOp::Plus) {
          return Ok((arg, ty));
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
        Ok((id, out_ty))
      }
      IrExpr::Binary { op, left, right } => {
        let (left, left_ty) = self.lower_expr_at(left, scope, next)?;
        let (right, right_ty) = self.lower_expr_at(right, scope, next)?;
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
            op: lower_binary_op(*other),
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
        } else if is_predicate(*op) || matches!(op, BinaryOp::And | BinaryOp::Or) {
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          }
        } else if matches!(op, BinaryOp::Concat) {
          ExprTy {
            sql_type: SqlType::Text,
            nullable,
          }
        } else {
          ExprTy {
            sql_type: common_binary_type(left_ty.sql_type, right_ty.sql_type),
            nullable,
          }
        };
        let id = self.plan.push_expr(node, ty)?;
        Ok((id, ty))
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
        let (left, _) = self.lower_expr_at(expr, scope, next)?;
        let (right, _) = self.lower_expr_at(pattern, scope, next)?;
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
        let id = if *negated {
          self.plan.push_expr(ExprNode::Not(like), bool_ty)?
        } else {
          like
        };
        Ok((id, bool_ty))
      }
      IrExpr::Prior { expr } => {
        let Some(hier) = self.hier_out.as_ref() else {
          return Err(Error::Unsupported("PRIOR outside CONNECT BY"));
        };
        let shift = hier.base_width;
        let previous = self.prior_offset.replace(shift);
        let out = self.lower_expr_at(expr, scope, next);
        self.prior_offset = previous;
        out
      }
      IrExpr::OuterMark { .. } => Err(Error::Unsupported(
        "outer join marker outside a legacy join predicate",
      )),
      IrExpr::OrderSibling { .. } => Err(Error::Unsupported(
        "ORDER SIBLINGS BY outside a hierarchical query",
      )),
      IrExpr::FuncCall(call) => {
        if is_oracle::<D>() {
          let pseudo = match self.hier_out.as_ref() {
            Some(hier) => pseudo_fn_slot(hier, call)?,
            None => None,
          };
          if let Some((slot, sql_type)) = pseudo {
            let ty = ExprTy {
              sql_type,
              nullable: true,
            };
            let id = self.plan.push_expr(ExprNode::Column(slot), ty)?;
            return Ok((id, ty));
          }
          if let Some(slot) = self.path_slot(call, scope)? {
            let ty = ExprTy {
              sql_type: SqlType::Text,
              nullable: true,
            };
            let id = self.plan.push_expr(ExprNode::Column(slot), ty)?;
            return Ok((id, ty));
          }
          if let Some((kind, seq_name)) = sequence_call(call) {
            let slot = {
              let Some(seq) = self.seq_slot.as_mut() else {
                return Err(Error::Unsupported(
                  "sequence pseudocolumn outside a target list",
                ));
              };
              let index = seq.cursor;
              let Some(expected) = seq.call_li.get(index) else {
                return Err(Error::Unsupported(
                  "sequence pseudocolumn occurrence exceeds the plan",
                ));
              };
              if expected.kind != kind || expected.name != seq_name {
                return Err(Error::Unsupported(
                  "sequence pseudocolumn order differs from the plan",
                ));
              }
              seq.cursor = seq.cursor.saturating_add(1);
              seq.base.saturating_add(index as u32)
            };
            let ty = ExprTy {
              sql_type: SqlType::Int8,
              nullable: true,
            };
            let id = self.plan.push_expr(ExprNode::Column(slot), ty)?;
            return Ok((id, ty));
          }
          let uid = i64::try_from(self.role.role_id.get()).unwrap_or(1);
          if let Some(value) = session_value::<D>(
            call,
            self.ctx.user_name.as_str(),
            self.ctx.current_db_name.as_str(),
            uid,
          ) {
            return match value? {
              SessionValue::Text(text) => self.lower_text(&text),
              SessionValue::Int(value) => self.lower_int(value),
            };
          }
        }
        if call.distinct
          || call.filter.is_some()
          || !call.order_by_li.is_empty()
          || call.over.is_some()
        {
          return Err(Error::Unsupported("function call over the generic binder"));
        }
        let arg_li = &call.arg_li;
        let Some(name_text) = call.name.last().map(fold::<D>) else {
          return Err(Error::Unsupported("function name"));
        };
        // Built-in function names are case-insensitive regardless of the
        // dialect's identifier folding, so a preserve-case dialect such as
        // MariaDB must still resolve `LOWER` to `lower`. Oracle-only names
        // that collide with a PostgreSQL built-in keep a dedicated id.
        let Some(func) = oracle_func_id::<D>(&name_text)
          .or_else(|| FuncId::from_name(&name_text.to_ascii_lowercase()))
        else {
          return Err(Error::Unsupported("unknown function"));
        };
        let mut arg_expr_li = Vec::with_capacity(arg_li.len());
        for arg in arg_li {
          arg_expr_li.push(self.lower_expr_at(arg, scope, next)?.0);
        }
        let start = self.plan.mark_expr_arg();
        for &arg in &arg_expr_li {
          self.plan.push_expr_arg(arg)?;
        }
        let arg_range = self.plan.expr_arg_range_tail(start)?;
        // `COALESCE` is a short-circuit node, not an eager function call: the
        // later arguments must not be evaluated once an earlier one is
        // non-NULL.
        if func == FuncId::Coalesce {
          let mut result = SqlType::Unknown;
          for &arg in &arg_expr_li {
            result = common_binary_type(result, self.plan.expr_ty(arg).sql_type);
          }
          if result == SqlType::Unknown {
            result = SqlType::Text;
          }
          let ty = ExprTy {
            sql_type: result,
            nullable: true,
          };
          let id = self.plan.push_expr(ExprNode::Coalesce(arg_range), ty)?;
          return Ok((id, ty));
        }
        let sig = func.signature();
        // `ADD_MONTHS` preserves the calendar type of its first operand, so a
        // `date` stays a `date` and a `timestamp` stays a `timestamp`.
        // Numeric `TRUNC` always yields `float8`, matching `trunc_number`.
        let ret = if func == FuncId::AddMonths {
          arg_expr_li
            .first()
            .map_or(sig.ret, |expr| self.plan.expr_ty(*expr).sql_type)
        } else if func == FuncId::OracleTrunc {
          let first = arg_expr_li
            .first()
            .map_or(sig.ret, |expr| self.plan.expr_ty(*expr).sql_type);
          if first.is_numeric() {
            SqlType::Float8
          } else {
            first
          }
        } else {
          sig.ret
        };
        let ty = ExprTy {
          sql_type: ret,
          nullable: true,
        };
        let id = self.plan.push_expr(
          ExprNode::FuncCall {
            id: func,
            arg_li: arg_range,
          },
          ty,
        )?;
        self.plan.set_func_name(id, func.sql_name())?;
        Ok((id, ty))
      }
      IrExpr::Cast {
        expr,
        to,
        implicit: _,
      } => {
        let (arg, _) = self.lower_expr_at(expr, scope, next)?;
        let ty = ExprTy {
          sql_type: to.sql_type,
          nullable: true,
        };
        let id = self.plan.push_expr(
          ExprNode::Cast {
            arg,
            to: to.sql_type,
            type_mod: -1,
          },
          ty,
        )?;
        Ok((id, ty))
      }
      IrExpr::IsNull { expr, negated } => {
        let (arg, _) = self.lower_expr_at(expr, scope, next)?;
        let op = if *negated {
          PlanUnaryOp::IsNotNull
        } else {
          PlanUnaryOp::IsNull
        };
        let ty = ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        };
        Ok((self.plan.push_expr(ExprNode::Unary { op, arg }, ty)?, ty))
      }
      IrExpr::Between {
        expr,
        low,
        high,
        negated,
        symmetric,
      } => {
        let (subject, _) = self.lower_expr_at(expr, scope, next)?;
        let (low, _) = self.lower_expr_at(low, scope, next)?;
        let (high, _) = self.lower_expr_at(high, scope, next)?;
        let bool_ty = ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        };
        let mut between = self.push_between_arm(subject, low, high, bool_ty)?;
        if *symmetric {
          // `BETWEEN SYMMETRIC` admits either bound order, which expands to
          // the union of both non-symmetric tests.
          let swapped = self.push_between_arm(subject, high, low, bool_ty)?;
          between = self
            .plan
            .push_expr(ExprNode::Or(between, swapped), bool_ty)?;
        }
        let id = if *negated {
          self.plan.push_expr(ExprNode::Not(between), bool_ty)?
        } else {
          between
        };
        Ok((id, bool_ty))
      }
      IrExpr::InList { .. }
      | IrExpr::InSubquery { .. }
      | IrExpr::Exists { .. }
      | IrExpr::Array { .. }
      | IrExpr::Row { .. }
      | IrExpr::Subquery(_)
      | IrExpr::Case { .. } => Err(Error::Unsupported("expression over the generic binder")),
      IrExpr::Star | IrExpr::QualifiedStar { .. } => {
        Err(Error::Unsupported("star outside a target list"))
      }
    }
  }

  /// Builds `subject >= low AND subject <= high`.
  fn push_between_arm(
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
}
