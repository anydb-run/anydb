//! Expression lowering for the shared IR binder.

use super::{
  agg::resolve_agg_func,
  oracle::{is_oracle, pseudo_fn_slot, sequence_call},
  oracle_func::{SessionValue, oracle_func_id, session_value},
  *,
};

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  // --- expressions --------------------------------------------------------

  /// Binds one expression subquery with the current scope as its parent.
  fn bind_subquery(&mut self, query: &QueryStmt, scope: &Scope) -> Result<SelectOut> {
    self.outer_scope_li.push(scope.clone());
    let out = self.bind_select(query);
    self.outer_scope_li.pop();
    out
  }

  pub(super) fn lower_expr(&mut self, expr: &IrExpr, scope: &Scope) -> Result<(ExprId, ExprTy)> {
    self.lower_expr_at(expr, scope, 0)
  }

  /// Casts one operand to the common operator type when they differ.
  fn coerce_operand(
    &mut self,
    expr: ExprId,
    ty: ExprTy,
    target: SqlType,
  ) -> Result<(ExprId, ExprTy)> {
    if ty.sql_type == target || target == SqlType::Unknown || ty.sql_type == SqlType::Unknown {
      return Ok((expr, ty));
    }
    let out = ExprTy {
      sql_type: target,
      nullable: ty.nullable,
    };
    let id = self.plan.push_expr(
      ExprNode::Cast {
        arg: expr,
        to: target,
        type_mod: -1,
      },
      out,
    )?;
    Ok((id, out))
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
    if let Some((slot, ty)) = self.match_group_key(expr) {
      let id = self.plan.push_expr(ExprNode::Column(slot), ty)?;
      return Ok((id, ty));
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
        if self.agg_ctx.is_some() {
          return Err(Error::Grouping {
            name: name.as_str().into(),
          });
        }
        let qualifier_li: Vec<String> = qualifier_li.iter().map(fold::<D>).collect();
        let name = fold::<D>(name);
        self.validate_qualifier_li(&qualifier_li)?;
        let local = scope.resolve(
          &qualifier_li,
          &name,
          D::COLUMN_CASE_SENSITIVE,
          D::TABLE_CASE_SENSITIVE,
        );
        let col = match local {
          Ok(col) => col.clone(),
          Err(Error::UndefinedColumn { .. }) => {
            let mut resolved = None;
            for (index, outer) in self.outer_scope_li.iter().rev().enumerate() {
              if let Ok(col) = outer.resolve(
                &qualifier_li,
                &name,
                D::COLUMN_CASE_SENSITIVE,
                D::TABLE_CASE_SENSITIVE,
              ) {
                resolved = Some((
                  u16::try_from(index.saturating_add(1))
                    .map_err(|_| Error::Internal("outer query depth exceeds u16"))?,
                  col.clone(),
                ));
                break;
              }
            }
            let Some((depth, col)) = resolved else {
              return Err(Error::UndefinedColumn { name: name.into() });
            };
            let slot = self.plan.push_slot(Slot::OuterRef(OuterRef {
              depth,
              col_slot: col.slot,
            }))?;
            let ty = ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            };
            let id = self.plan.push_expr(ExprNode::Param(slot), ty)?;
            return Ok((id, ty));
          }
          Err(err) => return Err(err),
        };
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
        let (mut left, mut left_ty) = self.lower_expr_at(left, scope, next)?;
        let (mut right, mut right_ty) = self.lower_expr_at(right, scope, next)?;
        // MariaDB coerces mixed operand types to the common comparison or
        // arithmetic domain before evaluating the operator. A text column in
        // `i + s` therefore enters the integer operator as a number.
        let target = match op {
          BinaryOp::Concat => SqlType::Text,
          BinaryOp::And | BinaryOp::Or => SqlType::Bool,
          _ => common_binary_type(left_ty.sql_type, right_ty.sql_type),
        };
        (left, left_ty) = self.coerce_operand(left, left_ty, target)?;
        (right, right_ty) = self.coerce_operand(right, right_ty, target)?;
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
        if let Some(agg_func) = resolve_agg_func::<D>(call)
          && self.agg_ctx.is_some()
        {
          return self.lower_agg_call(call, agg_func);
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
        // MariaDB aliases that have no PostgreSQL spelling.
        if D::KIND == EngineKind::MariaDb {
          match name_text.to_ascii_lowercase().as_str() {
            "isnull" if arg_li.len() == 1 => {
              let (arg, _) = self.lower_expr_at(&arg_li[0], scope, next)?;
              let ty = ExprTy {
                sql_type: SqlType::Bool,
                nullable: false,
              };
              let id = self.plan.push_expr(
                ExprNode::Unary {
                  op: PlanUnaryOp::IsNull,
                  arg,
                },
                ty,
              )?;
              return Ok((id, ty));
            }
            "date" if arg_li.len() == 1 => {
              let (arg, _) = self.lower_expr_at(&arg_li[0], scope, next)?;
              let ty = ExprTy {
                sql_type: SqlType::Date,
                nullable: true,
              };
              let id = self.plan.push_expr(
                ExprNode::Cast {
                  arg,
                  to: SqlType::Date,
                  type_mod: -1,
                },
                ty,
              )?;
              return Ok((id, ty));
            }
            "timestamp" if arg_li.len() == 1 => {
              let (arg, _) = self.lower_expr_at(&arg_li[0], scope, next)?;
              let ty = ExprTy {
                sql_type: SqlType::Timestamp,
                nullable: true,
              };
              let id = self.plan.push_expr(
                ExprNode::Cast {
                  arg,
                  to: SqlType::Timestamp,
                  type_mod: -1,
                },
                ty,
              )?;
              return Ok((id, ty));
            }
            _ => {}
          }
        }
        if name_text.eq_ignore_ascii_case("ifnull") && arg_li.len() == 2 {
          let arg_expr_li = self.lower_expr_list(arg_li, scope, next)?;
          return self.lower_coalesce(&arg_expr_li);
        }
        if name_text.eq_ignore_ascii_case("nullif") && arg_li.len() == 2 {
          let arg_expr_li = self.lower_expr_list(arg_li, scope, next)?;
          let first_ty = self.plan.expr_ty(arg_expr_li[0]);
          let ty = ExprTy {
            sql_type: first_ty.sql_type,
            nullable: true,
          };
          let id = self
            .plan
            .push_expr(ExprNode::NullIf(arg_expr_li[0], arg_expr_li[1]), ty)?;
          return Ok((id, ty));
        }
        if name_text.eq_ignore_ascii_case("if") && arg_li.len() == 3 {
          return self.lower_if_call(arg_li, scope, next);
        }
        // Built-in function names are case-insensitive regardless of the
        // dialect's identifier folding, so a preserve-case dialect such as
        // MariaDB must still resolve `LOWER` to `lower`. Oracle-only names
        // that collide with a PostgreSQL built-in keep a dedicated id.
        let Some(func) = oracle_func_id::<D>(&name_text)
          .or_else(|| FuncId::from_name(&name_text.to_ascii_lowercase()))
          .filter(|func| !func.is_internal())
        else {
          return Err(Error::Unsupported("unknown function"));
        };
        let arg_expr_li = self.lower_expr_list(arg_li, scope, next)?;
        // `COALESCE` is a short-circuit node, not an eager function call: the
        // later arguments must not be evaluated once an earlier one is
        // non-NULL.
        if func == FuncId::Coalesce {
          return self.lower_coalesce(&arg_expr_li);
        }
        let arg_range = self.push_arg_range(&arg_expr_li)?;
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
        let (arg, arg_ty) = self.lower_expr_at(expr, scope, next)?;
        if D::KIND == EngineKind::MariaDb
          && let Some(res) = self.lower_mariadb_bytes_cast(arg, arg_ty.sql_type, to.sql_type)?
        {
          return Ok(res);
        }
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
      IrExpr::Case {
        operand,
        when_li,
        else_expr,
      } => self.lower_case(
        operand.as_deref(),
        when_li,
        else_expr.as_deref(),
        scope,
        next,
      ),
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
      IrExpr::InList {
        expr,
        item_li,
        negated,
      } => self.lower_in_list(expr, item_li, *negated, scope, next),
      IrExpr::Subquery(query) => {
        let out = self.bind_subquery(query, scope)?;
        let col = out
          .col_li
          .first()
          .ok_or_else(|| Error::Unsupported("subquery without an output column"))?;
        let slot = self.plan.push_slot(Slot::Subquery(SubqueryRef {
          plan: out.plan,
          kind: SubqueryKind::Scalar,
          left_li: 0..0,
          elem_ty: SqlType::Unknown,
        }))?;
        let ty = ExprTy {
          sql_type: col.sql_type,
          nullable: true,
        };
        let id = self.plan.push_expr(ExprNode::Param(slot), ty)?;
        Ok((id, ty))
      }
      IrExpr::InSubquery {
        expr,
        query,
        negated,
      } => {
        let (left, _) = self.lower_expr_at(expr, scope, next)?;
        let start = self.plan.mark_expr_arg();
        self.plan.push_expr_arg(left)?;
        let left_li = self.plan.expr_arg_range_tail(start)?;
        let out = self.bind_subquery(query, scope)?;
        let col = out
          .col_li
          .first()
          .ok_or_else(|| Error::Unsupported("IN subquery without an output column"))?;
        let slot = self.plan.push_slot(Slot::Subquery(SubqueryRef {
          plan: out.plan,
          kind: SubqueryKind::In,
          left_li,
          elem_ty: col.sql_type,
        }))?;
        let bool_ty = ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        };
        let id = self.plan.push_expr(ExprNode::Param(slot), bool_ty)?;
        let id = if *negated {
          self.plan.push_expr(ExprNode::Not(id), bool_ty)?
        } else {
          id
        };
        Ok((id, bool_ty))
      }
      IrExpr::Exists { query, negated } => {
        let out = self.bind_subquery(query, scope)?;
        let slot = self.plan.push_slot(Slot::Subquery(SubqueryRef {
          plan: out.plan,
          kind: SubqueryKind::Exists,
          left_li: 0..0,
          elem_ty: SqlType::Unknown,
        }))?;
        let bool_ty = ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        };
        let id = self.plan.push_expr(ExprNode::Param(slot), bool_ty)?;
        let id = if *negated {
          self.plan.push_expr(ExprNode::Not(id), bool_ty)?
        } else {
          id
        };
        Ok((id, bool_ty))
      }
      IrExpr::Array { .. } | IrExpr::Row { .. } | IrExpr::SystemVar { .. } | IrExpr::UserVar(_) => {
        Err(Error::Unsupported("expression over the generic binder"))
      }
      IrExpr::Star | IrExpr::QualifiedStar { .. } => {
        Err(Error::Unsupported("star outside a target list"))
      }
    }
  }

  fn lower_mariadb_bytes_cast(
    &mut self,
    arg: ExprId,
    from_ty: SqlType,
    to_ty: SqlType,
  ) -> Result<Option<(ExprId, ExprTy)>> {
    let func = if is_char_family(from_ty) && to_ty == SqlType::Bytea {
      FuncId::ConvertTo
    } else if from_ty == SqlType::Bytea && is_char_family(to_ty) {
      FuncId::ConvertFrom
    } else {
      return Ok(None);
    };
    let (enc, _) = self.lower_text("UTF8")?;
    let arg_range = self.push_arg_range(&[arg, enc])?;
    let ty = ExprTy {
      sql_type: func.signature().ret,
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
    Ok(Some((id, ty)))
  }
}

const fn is_char_family(sql_type: SqlType) -> bool {
  matches!(
    sql_type,
    SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::Name
  )
}
