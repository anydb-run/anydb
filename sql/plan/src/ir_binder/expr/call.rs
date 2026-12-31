use super::*;

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  pub(super) fn lower_column(
    &mut self,
    qualifier_li: &[Ident],
    name: &Ident,
    scope: &Scope,
  ) -> Result<(ExprId, ExprTy)> {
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
          match outer.resolve(
            &qualifier_li,
            &name,
            D::COLUMN_CASE_SENSITIVE,
            D::TABLE_CASE_SENSITIVE,
          ) {
            Ok(col) => {
              resolved = Some((
                u16::try_from(index.saturating_add(1))
                  .map_err(|_| Error::Internal("outer query depth exceeds u16"))?,
                col.clone(),
              ));
              break;
            }
            Err(Error::UndefinedColumn { .. }) => {}
            Err(err) => return Err(err),
          }
        }
        let Some((depth, col)) = resolved else {
          return Err(Error::UndefinedColumn { name: name.into() });
        };
        let ty = ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        };
        let id = emit_column_ref(self, col.slot, depth, col.sql_type, col.nullable)?;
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
    let id = emit_column_ref(self, slot, 0, col.sql_type, col.nullable)?;
    Ok((id, ty))
  }

  pub(super) fn enter_func_call<'e>(
    &mut self,
    call: &'e FuncCall,
    scope: &Scope,
    next_depth: u16,
    stack: &mut Vec<BindExprFrame<'e>>,
  ) -> Result<StepNext<'e>> {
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
        return Ok(StepNext::Done((id, ty)));
      }
      if let Some(slot) = self.path_slot(call, scope)? {
        let ty = ExprTy {
          sql_type: SqlType::Text,
          nullable: true,
        };
        let id = self.plan.push_expr(ExprNode::Column(slot), ty)?;
        return Ok(StepNext::Done((id, ty)));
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
        return Ok(StepNext::Done((id, ty)));
      }
      if call
        .name
        .last()
        .is_some_and(|name| name.as_str().eq_ignore_ascii_case("uid"))
      {
        return Ok(StepNext::Done(
          self.lower_int(i128::from(self.role.role_id.get()))?,
        ));
      }
      if let Some(value) = session_value::<D>(
        call,
        self.ctx.user_name.as_str(),
        self.ctx.current_db_name.as_str(),
        0,
      ) {
        return Ok(StepNext::Done(match value? {
          SessionValue::Text(text) => self.lower_text(&text)?,
          SessionValue::Int(value) => self.lower_int(value)?,
        }));
      }
    }
    if call.over.is_some() {
      return Ok(StepNext::Done(self.lower_window_call(call, scope)?));
    }
    if let Some(agg_func) = resolve_agg_func::<D>(call)
      && self.agg_ctx.is_some()
    {
      return Ok(StepNext::Done(self.lower_agg_call(call, agg_func)?));
    }
    if call.distinct || call.filter.is_some() || !call.order_by_li.is_empty() || call.over.is_some()
    {
      return Err(Error::Unsupported("function call over the generic binder"));
    }
    let arg_li = &call.arg_li;
    let Some(name_text) = call.name.last().map(fold::<D>) else {
      return Err(Error::Unsupported("function name"));
    };
    let kind = if D::KIND == EngineId::MARIADB {
      match name_text.to_ascii_lowercase().as_str() {
        "isnull" if arg_li.len() == 1 => Some(LowerFuncKind::MariaIsNull),
        "date" if arg_li.len() == 1 => Some(LowerFuncKind::MariaDate),
        "timestamp" if arg_li.len() == 1 => Some(LowerFuncKind::MariaTimestamp),
        _ => None,
      }
    } else {
      None
    };
    let kind = if let Some(kind) = kind {
      kind
    } else if name_text.eq_ignore_ascii_case("ifnull") && arg_li.len() == 2 {
      LowerFuncKind::IfNull
    } else if name_text.eq_ignore_ascii_case("nullif") && arg_li.len() == 2 {
      LowerFuncKind::NullIf
    } else if name_text.eq_ignore_ascii_case("if") && arg_li.len() == 3 {
      LowerFuncKind::IfCall
    } else {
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
      LowerFuncKind::Builtin(func)
    };
    if let Some(first) = arg_li.first() {
      stack.push(BindExprFrame::Func(Box::new(LowerFuncFrame {
        kind,
        arg_li,
        bound: Vec::with_capacity(arg_li.len()),
        depth: next_depth,
      })));
      Ok(StepNext::Child(first, next_depth))
    } else {
      Ok(StepNext::Done(self.finish_func_call(kind, Vec::new())?))
    }
  }

  pub(super) fn finish_func_call(
    &mut self,
    kind: LowerFuncKind,
    arg_expr_li: Vec<ExprId>,
  ) -> Result<(ExprId, ExprTy)> {
    match kind {
      LowerFuncKind::MariaIsNull => {
        let ty = ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        };
        let id = self.plan.push_expr(
          ExprNode::Unary {
            op: PlanUnaryOp::IsNull,
            arg: arg_expr_li[0],
          },
          ty,
        )?;
        Ok((id, ty))
      }
      LowerFuncKind::MariaDate => {
        let ty = ExprTy {
          sql_type: SqlType::Date,
          nullable: true,
        };
        let id = self.plan.push_expr(
          ExprNode::Cast {
            arg: arg_expr_li[0],
            to: SqlType::Date,
            type_mod: -1,
          },
          ty,
        )?;
        Ok((id, ty))
      }
      LowerFuncKind::MariaTimestamp => {
        let ty = ExprTy {
          sql_type: SqlType::Timestamp,
          nullable: true,
        };
        let id = self.plan.push_expr(
          ExprNode::Cast {
            arg: arg_expr_li[0],
            to: SqlType::Timestamp,
            type_mod: -1,
          },
          ty,
        )?;
        Ok((id, ty))
      }
      LowerFuncKind::IfNull => self.lower_coalesce(&arg_expr_li),
      LowerFuncKind::NullIf => {
        let first_ty = self.plan.expr_ty(arg_expr_li[0]);
        let ty = ExprTy {
          sql_type: first_ty.sql_type,
          nullable: true,
        };
        let id = self
          .plan
          .push_expr(ExprNode::NullIf(arg_expr_li[0], arg_expr_li[1]), ty)?;
        Ok((id, ty))
      }
      LowerFuncKind::IfCall => self.finish_if_call(&arg_expr_li),
      LowerFuncKind::Builtin(func) => {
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
    }
  }
}
