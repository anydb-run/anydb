//! Expression lowering for the shared IR binder.

use super::{
  agg::resolve_agg_func,
  oracle::{is_oracle, pseudo_fn_slot, sequence_call},
  oracle_func::{SessionValue, oracle_func_id, session_value},
  *,
};

enum CaseStage {
  Operand,
  WhenCond(usize),
  WhenThen(usize),
  Else,
}

struct LowerCaseFrame<'e> {
  when_li: &'e [WhenClause],
  else_expr: Option<&'e IrExpr>,
  operand_id: Option<ExprId>,
  pending_cond: Option<ExprId>,
  pair_li: Vec<ExprId>,
  result: SqlType,
  stage: CaseStage,
  depth: u16,
}

enum LowerFuncKind {
  MariaIsNull,
  MariaDate,
  MariaTimestamp,
  IfNull,
  NullIf,
  IfCall,
  Builtin(FuncId),
}

struct LowerFuncFrame<'e> {
  kind: LowerFuncKind,
  arg_li: &'e [IrExpr],
  bound: Vec<ExprId>,
  depth: u16,
}

enum BindExprFrame<'e> {
  Unary {
    op: UnaryOp,
  },
  Binary {
    op: BinaryOp,
    right: &'e IrExpr,
    left_val: Option<(ExprId, ExprTy)>,
    depth: u16,
  },
  Like {
    pattern: &'e IrExpr,
    negated: bool,
    left_val: Option<ExprId>,
    depth: u16,
  },
  Prior {
    prev_prior: Option<u32>,
  },
  Cast {
    to: SqlType,
  },
  IsNull {
    negated: bool,
  },
  Between {
    low: &'e IrExpr,
    high: &'e IrExpr,
    negated: bool,
    symmetric: bool,
    subject: Option<ExprId>,
    low_val: Option<ExprId>,
    depth: u16,
  },
  InList {
    item_li: &'e [IrExpr],
    negated: bool,
    subject: Option<ExprId>,
    next_idx: usize,
    acc: Option<ExprId>,
    depth: u16,
  },
  InSubquery {
    query: &'e QueryStmt,
    negated: bool,
  },
  Case(Box<LowerCaseFrame<'e>>),
  Func(Box<LowerFuncFrame<'e>>),
}

enum StepNext<'e> {
  Child(&'e IrExpr, u16),
  Done((ExprId, ExprTy)),
}

mod call;
mod step;
mod window;

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  #[inline(never)]
  fn bind_subquery(&mut self, query: &QueryStmt, scope: &Scope) -> Result<SelectOut> {
    self.outer_scope_li.push(scope.clone());
    let out = self.bind_select(query);
    self.outer_scope_li.pop();
    out
  }

  pub(super) fn lower_expr(&mut self, expr: &IrExpr, scope: &Scope) -> Result<(ExprId, ExprTy)> {
    let base_depth = self.expr_depth;
    let mut stack: Vec<BindExprFrame<'_>> = Vec::new();
    let res = self.lower_expr_loop(expr, scope, base_depth, &mut stack);
    self.expr_depth = base_depth;
    if res.is_err() {
      while let Some(frame) = stack.pop() {
        if let BindExprFrame::Prior { prev_prior } = frame {
          self.prior_offset = prev_prior;
        }
      }
    }
    res
  }

  fn lower_expr_loop<'e>(
    &mut self,
    root: &'e IrExpr,
    scope: &Scope,
    base_depth: u16,
    stack: &mut Vec<BindExprFrame<'e>>,
  ) -> Result<(ExprId, ExprTy)> {
    let mut step = Some((root, base_depth));
    loop {
      let mut val = loop {
        let Some((cur, depth)) = step.take() else {
          return Err(Error::Internal("expression lowerer lost step"));
        };
        if depth >= MAX_EXPR_DEPTH {
          return Err(Error::StackDepthExceeded);
        }
        if let Some((slot, ty)) = self.match_group_key(cur) {
          let id = self.plan.push_expr(ExprNode::Column(slot), ty)?;
          break (id, ty);
        }
        self.expr_depth = depth;
        match self.enter_ir_expr(cur, scope, depth, stack)? {
          StepNext::Child(child, next_depth) => {
            step = Some((child, next_depth));
          }
          StepNext::Done(result) => break result,
        }
      };

      loop {
        let Some(frame) = stack.pop() else {
          return Ok(val);
        };
        match self.finish_ir_frame(frame, val, scope, stack)? {
          StepNext::Child(child, next_depth) => {
            step = Some((child, next_depth));
            break;
          }
          StepNext::Done(next_val) => {
            val = next_val;
          }
        }
      }
    }
  }

  fn lower_param(&mut self, reference: &ParamRef) -> Result<(ExprId, ExprTy)> {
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
    let expr = if ty.sql_type == SqlType::Bpchar
      && matches!(
        target,
        SqlType::Text
          | SqlType::Varchar
          | SqlType::Char
          | SqlType::Name
          | SqlType::Cstring
          | SqlType::Clob
          | SqlType::Citext
      ) {
      emit_bpchar_text(self, expr)?
    } else {
      expr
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
