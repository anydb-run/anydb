//! Aggregate and grouping lowering for the shared IR binder.
//!
//! Split from `expr.rs` to keep each binder file within the size budget;
//! the logic is unchanged.

use super::{oracle::is_oracle, oracle_func::is_listagg, *};
use crate::ir::{AggFunc, AggItem};

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  pub(super) fn match_group_key(&self, expr: &IrExpr) -> Option<(u32, ExprTy)> {
    let agg = self.agg_ctx.as_ref()?;
    for key in &agg.group_li {
      if same_ir_expr::<D>(expr, &key.expr, &agg.input_scope) {
        return Some((key.slot, key.ty));
      }
    }
    None
  }

  pub(super) fn lower_agg_call(
    &mut self,
    call: &FuncCall,
    func: AggFunc,
  ) -> Result<(ExprId, ExprTy)> {
    if call.over.is_some() {
      return Err(Error::Unsupported(
        "window aggregate over the generic binder",
      ));
    }
    let mut agg = self
      .agg_ctx
      .take()
      .ok_or_else(|| Error::Internal("aggregate context disappeared"))?;
    let res = self.lower_agg_inner(call, func, &mut agg);
    self.agg_ctx = Some(agg);
    res
  }

  fn lower_agg_inner(
    &mut self,
    call: &FuncCall,
    func: AggFunc,
    agg: &mut AggState,
  ) -> Result<(ExprId, ExprTy)> {
    let scope = &agg.input_scope;
    let is_star_count =
      func == AggFunc::Count && matches!(call.arg_li.as_slice(), [] | [IrExpr::Star]);
    let arg_cnt = if is_star_count { 0 } else { call.arg_li.len() };
    let (min_arg, max_arg) = agg_arg_bounds(func);
    if arg_cnt < min_arg || arg_cnt > max_arg {
      return Err(Error::Unsupported("aggregate argument count"));
    }
    let (arg, arg_ty) = if is_star_count {
      (None, None)
    } else {
      let Some(first) = call.arg_li.first() else {
        return Err(Error::Unsupported("aggregate missing argument"));
      };
      let (id, ty) = self.lower_expr(first, scope)?;
      (Some(id), Some(ty.sql_type))
    };
    let delim = if matches!(
      func,
      AggFunc::StringAgg | AggFunc::JsonObjectAgg | AggFunc::JsonbObjectAgg
    ) {
      match call.arg_li.get(1) {
        Some(expr) => Some(self.lower_expr(expr, scope)?.0),
        None if func == AggFunc::StringAgg => Some(self.lower_text(",")?.0),
        None => None,
      }
    } else {
      None
    };
    let filter = match &call.filter {
      Some(expr) => Some(self.lower_expr(expr, scope)?.0),
      None => None,
    };
    let order_start = self.plan.mark_sort_key();
    for item in &call.order_by_li {
      let (expr, _) = self.lower_expr(&item.expr, scope)?;
      self.plan.push_sort_key(SortKey {
        expr,
        dir: item.direction,
        null_order: resolve_null_order::<D>(item.direction, item.null_order),
      })?;
    }
    let order_li = self.plan.sort_range_tail(order_start)?;
    let agg_index = self.plan.push_agg_item(AggItem {
      func,
      arg,
      delim,
      distinct: call.distinct,
      filter,
      order_li,
      within_group_dir: None,
    })?;
    self.plan.push_agg_ref(agg_index)?;
    let slot = agg.group_cnt.saturating_add(agg.agg_cnt);
    agg.agg_cnt = agg.agg_cnt.saturating_add(1);
    let ty = ExprTy {
      sql_type: agg_result_type(func, arg_ty.unwrap_or(SqlType::Int8)),
      nullable: func != AggFunc::Count,
    };
    let id = self.plan.push_expr(ExprNode::Column(slot), ty)?;
    Ok((id, ty))
  }
}

pub(super) fn resolve_agg_func<D: SqlDialect>(call: &FuncCall) -> Option<AggFunc> {
  if call.over.is_some() {
    return None;
  }
  let name = call.name.last()?.as_str();
  if name.eq_ignore_ascii_case("group_concat") || (is_oracle::<D>() && is_listagg(name)) {
    return Some(AggFunc::StringAgg);
  }
  AggFunc::from_name(name)
}

pub(super) fn has_agg_call<D: SqlDialect>(expr: &IrExpr) -> bool {
  let mut stack = vec![expr];
  while let Some(cur) = stack.pop() {
    match cur {
      IrExpr::Unary { expr, .. } | IrExpr::Cast { expr, .. } | IrExpr::IsNull { expr, .. } => {
        stack.push(expr);
      }
      IrExpr::Binary { left, right, .. } => {
        stack.push(right);
        stack.push(left);
      }
      IrExpr::Like {
        expr,
        pattern,
        escape,
        ..
      } => {
        if let Some(escape) = escape.as_deref() {
          stack.push(escape);
        }
        stack.push(pattern);
        stack.push(expr);
      }
      IrExpr::Between {
        expr, low, high, ..
      } => {
        stack.push(high);
        stack.push(low);
        stack.push(expr);
      }
      IrExpr::InList { expr, item_li, .. } => {
        stack.extend(item_li.iter().rev());
        stack.push(expr);
      }
      IrExpr::Case {
        operand,
        when_li,
        else_expr,
      } => {
        if let Some(else_expr) = else_expr.as_deref() {
          stack.push(else_expr);
        }
        for clause in when_li.iter().rev() {
          stack.push(&clause.then);
          stack.push(&clause.when);
        }
        if let Some(operand) = operand.as_deref() {
          stack.push(operand);
        }
      }
      IrExpr::FuncCall(call) => {
        if resolve_agg_func::<D>(call).is_some() {
          return true;
        }
        stack.extend(call.arg_li.iter().rev());
      }
      _ => {}
    }
  }
  false
}

fn same_ir_expr<D: SqlDialect>(left: &IrExpr, right: &IrExpr, scope: &Scope) -> bool {
  match (left, right) {
    (
      IrExpr::Column {
        qualifier_li: lq,
        name: ln,
      },
      IrExpr::Column {
        qualifier_li: rq,
        name: rn,
      },
    ) => {
      let l_qual: Vec<String> = lq.iter().map(fold::<D>).collect();
      let r_qual: Vec<String> = rq.iter().map(fold::<D>).collect();
      match (
        scope.resolve(
          &l_qual,
          &fold::<D>(ln),
          D::COLUMN_CASE_SENSITIVE,
          D::TABLE_CASE_SENSITIVE,
        ),
        scope.resolve(
          &r_qual,
          &fold::<D>(rn),
          D::COLUMN_CASE_SENSITIVE,
          D::TABLE_CASE_SENSITIVE,
        ),
      ) {
        (Ok(lc), Ok(rc)) => lc.slot == rc.slot,
        _ => left == right,
      }
    }
    (IrExpr::Unary { op: lo, expr: le }, IrExpr::Unary { op: ro, expr: re }) => {
      lo == ro && same_ir_expr::<D>(le, re, scope)
    }
    (
      IrExpr::Binary {
        op: lo,
        left: ll,
        right: lr,
      },
      IrExpr::Binary {
        op: ro,
        left: rl,
        right: rr,
      },
    ) => lo == ro && same_ir_expr::<D>(ll, rl, scope) && same_ir_expr::<D>(lr, rr, scope),
    (
      IrExpr::Cast {
        expr: le,
        to: lt,
        implicit: _,
      },
      IrExpr::Cast {
        expr: re,
        to: rt,
        implicit: _,
      },
    ) => lt.sql_type == rt.sql_type && same_ir_expr::<D>(le, re, scope),
    (
      IrExpr::IsNull {
        expr: le,
        negated: ln,
      },
      IrExpr::IsNull {
        expr: re,
        negated: rn,
      },
    ) => ln == rn && same_ir_expr::<D>(le, re, scope),
    (IrExpr::FuncCall(lc), IrExpr::FuncCall(rc)) => {
      lc.name == rc.name
        && lc.distinct == rc.distinct
        && lc.arg_li.len() == rc.arg_li.len()
        && lc
          .arg_li
          .iter()
          .zip(&rc.arg_li)
          .all(|(la, ra)| same_ir_expr::<D>(la, ra, scope))
    }
    _ => left == right,
  }
}
