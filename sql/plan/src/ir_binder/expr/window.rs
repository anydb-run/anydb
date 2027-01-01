//! Window call lowering over the shared IR binder.

use anydb_expr::CastContext;
use anydb_sql_ir::WindowFrameBound;

use super::*;
use crate::{
  UndefinedFunctionError,
  ir::{AggFunc, FrameBoundKind, WindowFrame, WindowItem},
  shared::{window_arg_bounds, window_func, window_result_type},
};

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  pub(super) fn lower_window_call(
    &mut self,
    call: &FuncCall,
    scope: &Scope,
  ) -> Result<(ExprId, ExprTy)> {
    if call.distinct {
      return Err(Error::Unsupported(
        "DISTINCT is not implemented for window functions",
      ));
    }
    if !call.order_by_li.is_empty() {
      return Err(Error::Unsupported(
        "aggregate ORDER BY is not implemented for window functions",
      ));
    }
    let name = call.name.last().map(fold::<D>).ok_or_else(|| {
      Error::UndefinedFunction(Box::new(UndefinedFunctionError {
        name: String::from("?").into(),
        arg_li: String::new().into(),
      }))
    })?;
    let undefined = || {
      Error::UndefinedFunction(Box::new(UndefinedFunctionError {
        name: name.as_str().into(),
        arg_li: String::new().into(),
      }))
    };
    let func = window_func(&name).ok_or_else(undefined)?;
    if self.agg_ctx.is_some() {
      return Err(Error::Unsupported(
        "window over aggregate over the generic binder",
      ));
    }
    let spec = call
      .over
      .as_deref()
      .ok_or_else(|| Error::Internal("window specification missing"))?;
    let arg_cnt = call.arg_li.len();
    let (min_arg, max_arg) = window_arg_bounds(func);
    if arg_cnt < min_arg || arg_cnt > max_arg {
      return Err(undefined());
    }
    let mut arg = None;
    let mut offset = None;
    let mut default = None;
    for (index, expr) in call.arg_li.iter().enumerate() {
      let bound = self.lower_expr(expr, scope)?;
      match index {
        0 => arg = Some(bound),
        1 => offset = Some(bound),
        2 => default = Some(bound),
        _ => {}
      }
    }
    if matches!(func, WindowFunc::Lag | WindowFunc::Lead)
      && let (Some((_, first_ty)), Some((value, value_ty))) = (arg, default)
    {
      let target = first_ty.sql_type;
      if target != SqlType::Unknown && value_ty.sql_type != target {
        let (cast, ty) = self.coerce_operand(value, value_ty, target, CastContext::Assignment)?;
        default = Some((cast, ty));
      } else {
        default = Some((value, value_ty));
      }
    }
    if func == WindowFunc::NthValue {
      let Some((offset_id, offset_ty)) = offset else {
        return Err(undefined());
      };
      if offset_ty.sql_type == SqlType::Unknown {
        let (cast, ty) =
          self.coerce_operand(offset_id, offset_ty, SqlType::Int4, CastContext::Assignment)?;
        offset = Some((cast, ty));
      } else if !offset_ty.sql_type.is_integer() {
        return Err(undefined());
      }
    }
    if let WindowFunc::Aggregate(agg) = func {
      match agg {
        AggFunc::StringAgg => {
          if let Some((value, value_ty)) = arg
            && value_ty.sql_type != SqlType::Text
          {
            let (cast, ty) =
              self.coerce_operand(value, value_ty, SqlType::Text, CastContext::Assignment)?;
            arg = Some((cast, ty));
          }
          if let Some((value, value_ty)) = offset
            && value_ty.sql_type != SqlType::Text
          {
            let (cast, ty) =
              self.coerce_operand(value, value_ty, SqlType::Text, CastContext::Assignment)?;
            offset = Some((cast, ty));
          }
        }
        AggFunc::JsonbObjectAgg | AggFunc::JsonObjectAgg => {
          if let Some((value, value_ty)) = arg
            && value_ty.sql_type != SqlType::Text
          {
            let (cast, ty) =
              self.coerce_operand(value, value_ty, SqlType::Text, CastContext::Assignment)?;
            arg = Some((cast, ty));
          }
        }
        _ => {}
      }
    }
    let filter = match &call.filter {
      Some(expr) => {
        if !matches!(func, WindowFunc::Aggregate(_)) {
          return Err(Error::Unsupported(
            "FILTER is not implemented for non-aggregate window functions",
          ));
        }
        Some(self.lower_expr(expr, scope)?.0)
      }
      None => None,
    };
    let part_start = self.plan.mark_expr_ref();
    for expr in &spec.partition_by_li {
      let (id, _) = self.lower_expr(expr, scope)?;
      self.plan.push_expr_ref(id)?;
    }
    let partition_li = self.plan.range_tail(part_start)?;
    let order_start = self.plan.mark_sort_key();
    for item in &spec.order_by_li {
      let (expr, _) = self.lower_expr(&item.expr, scope)?;
      self.plan.push_sort_key(SortKey {
        expr,
        dir: item.direction,
        null_order: resolve_null_order::<D>(item.direction, item.null_order),
      })?;
    }
    let order_li = self.plan.sort_range_tail(order_start)?;
    let frame = self.lower_window_frame(spec, scope)?;
    let width = scope.width();
    let position = u32::try_from(self.window_ref_li.len())
      .map_err(|_| Error::Internal("window count exceeds u32"))?;
    let result = window_result_type(func, arg.map(|(_, ty)| ty.sql_type));
    let index = self.plan.push_window_item(WindowItem {
      func,
      arg: arg.map(|(id, _)| id),
      offset: offset.map(|(id, _)| id),
      default: default.map(|(id, _)| id),
      filter,
      partition_li,
      order_li,
      frame,
    })?;
    self.window_ref_li.push(index);
    let ty = ExprTy {
      sql_type: result,
      nullable: true,
    };
    let slot = width.saturating_add(position);
    let id = self.plan.push_expr(ExprNode::Column(slot), ty)?;
    Ok((id, ty))
  }

  fn lower_window_frame(
    &mut self,
    spec: &anydb_sql_ir::WindowSpec,
    scope: &Scope,
  ) -> Result<Option<WindowFrame>> {
    if spec.start.is_none() && spec.end.is_none() {
      return Ok(None);
    }
    let start = match spec.start.as_ref() {
      Some(bound) => self.lower_frame_bound(bound, scope)?,
      None => FrameBoundKind::CurrentRow,
    };
    let end = match spec.end.as_ref() {
      Some(bound) => Some(self.lower_frame_bound(bound, scope)?),
      None => None,
    };
    Ok(Some(WindowFrame {
      unit: spec.unit,
      start,
      end,
      exclusion: spec.exclusion,
    }))
  }

  fn lower_frame_bound(
    &mut self,
    bound: &WindowFrameBound,
    scope: &Scope,
  ) -> Result<FrameBoundKind> {
    Ok(match bound {
      WindowFrameBound::UnboundedPreceding => FrameBoundKind::UnboundedPreceding,
      WindowFrameBound::Preceding(expr) => {
        let (id, _) = self.lower_expr(expr, scope)?;
        FrameBoundKind::Preceding(Some(id))
      }
      WindowFrameBound::CurrentRow => FrameBoundKind::CurrentRow,
      WindowFrameBound::Following(expr) => {
        let (id, _) = self.lower_expr(expr, scope)?;
        FrameBoundKind::Following(Some(id))
      }
      WindowFrameBound::UnboundedFollowing => FrameBoundKind::UnboundedFollowing,
    })
  }
}
