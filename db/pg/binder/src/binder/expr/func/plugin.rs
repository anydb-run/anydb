use anydb_expr::{CastContext, can_cast};
use anydb_pg_sysview::{ANYDB_SCHEMA, CRON_SCHEMA, is_system_schema};

use super::*;

impl<C: CatalogView> Binder<'_, C> {
  #[inline(never)]
  pub(in super::super) fn finish_plugin_func(
    &mut self,
    arena: &AstArena<'_>,
    call: PluginFuncCall<'_>,
    mut arg_id_li: Vec<ExprId>,
  ) -> Result<ExprId> {
    let PluginFuncCall {
      schema_name,
      func_name,
      name_li,
      arg_li,
    } = call;
    let arg_ty_li: Vec<SqlType> = arg_id_li
      .iter()
      .map(|expr| self.ty_of(*expr).sql_type)
      .collect();
    let resolved = self
      .resolve_plugin_func(schema_name.as_deref(), &func_name, &arg_ty_li)
      .map(|found| (found, vec![CastContext::Implicit; arg_ty_li.len()]))
      .or_else(|| {
        self.resolve_relaxed_param_func(schema_name.as_deref(), &func_name, &arg_id_li, &arg_ty_li)
      });
    let Some((plugin_fn, cast_ctx_li)) = resolved else {
      let arg_str = self.arg_name_li(arena, arg_li);
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: if schema_name.is_some() {
            name_li.join(".")
          } else {
            func_name
          }
          .into(),
          arg_li: arg_str.into(),
        },
      )));
    };
    let fixed = plugin_fn.arg_ty_li.len();
    if arg_id_li.len() < fixed || (!plugin_fn.variadic && arg_id_li.len() > fixed) {
      let arg_str = self.arg_name_li(arena, arg_li);
      return Err(Error::UndefinedFunction(Box::new(
        anydb_plan::UndefinedFunctionError {
          name: func_name.into(),
          arg_li: arg_str.into(),
        },
      )));
    }
    for (index, &raw_target) in plugin_fn.arg_ty_li.iter().enumerate() {
      let target = raw_target;
      let context = cast_ctx_li
        .get(index)
        .copied()
        .unwrap_or(CastContext::Implicit);
      if let Some(expr) = arg_id_li.get_mut(index) {
        let arg_ty = self.ty_of(*expr).sql_type;
        if matches!(target, SqlType::AnyArray | SqlType::AnyCompatibleArray)
          && !arg_ty.is_array()
          && !matches!(
            arg_ty,
            SqlType::AnyArray | SqlType::AnyCompatibleArray | SqlType::Unknown
          )
        {
          return Err(Error::TypeMismatch(Box::new(
            anydb_plan::TypeMismatchError {
              from: arg_ty.name(),
              to: target.name(),
            },
          )));
        }
        if !is_any(target) {
          *expr = self.cast_expr(*expr, target, context)?;
        }
      }
    }
    let raw_ret_ty = plugin_fn.ret_ty;
    let ret = if plugin_fn.out_col_li.len() > 1 {
      SqlType::Record
    } else if plugin_fn.out_col_li.len() == 1 && raw_ret_ty != SqlType::Record {
      plugin_fn.out_col_li[0].ty
    } else if is_any(raw_ret_ty) {
      self.resolve_polymorphic_ret(&plugin_fn.arg_ty_li, raw_ret_ty, &mut arg_id_li, false)?
    } else {
      raw_ret_ty
    };
    let nullable = arg_id_li.iter().any(|expr| self.ty_of(*expr).nullable);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(arg_id_li);
    let range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li: range,
      },
      ExprTy {
        sql_type: ret,
        nullable,
      },
    )?;
    self.canonicalize(node, &plugin_fn.name)?;
    self.attach_set_returning(node, &plugin_fn)?;
    Ok(node)
  }

  /// Resolves a call whose bare parameter keeps a client-declared type no
  /// overload accepts implicitly.
  ///
  /// The declaration fixes the parameter's wire type, so the call site may
  /// still adapt it to the routine parameter through an assignment cast.
  /// Every relaxed position must be a bare parameter whose declared type is
  /// an integer that the resolved parameter accepts in assignment context;
  /// anything else keeps reporting the routine as missing.
  fn resolve_relaxed_param_func(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_id_li: &[ExprId],
    arg_ty_li: &[SqlType],
  ) -> Option<(PluginFuncDef, Vec<CastContext>)> {
    let bare_li: Vec<bool> = arg_id_li
      .iter()
      .map(|expr| self.param_of(*expr).is_some())
      .collect();
    let relaxed_ty_li: Vec<SqlType> = arg_ty_li
      .iter()
      .enumerate()
      .map(|(index, ty)| {
        if bare_li.get(index).copied().unwrap_or(false) && *ty != SqlType::Unknown {
          SqlType::Unknown
        } else {
          *ty
        }
      })
      .collect();
    if relaxed_ty_li == arg_ty_li {
      return None;
    }
    let found = self.resolve_plugin_func(schema, name, &relaxed_ty_li)?;
    let mut cast_ctx_li = Vec::with_capacity(arg_ty_li.len());
    for (index, ty) in arg_ty_li.iter().enumerate() {
      let target = found
        .arg_ty_li
        .get(index)
        .copied()
        .unwrap_or(SqlType::Unknown);
      // Positions the relaxed lookup already accepts implicitly, including an
      // untyped literal, keep the implicit match instead of demanding an
      // exact type match.
      if *ty == SqlType::Unknown || is_any(target) || can_cast(*ty, target, CastContext::Implicit) {
        cast_ctx_li.push(CastContext::Implicit);
        continue;
      }
      if !bare_li.get(index).copied().unwrap_or(false)
        || !ty.is_integer()
        || !target.is_integer()
        || !can_cast(*ty, target, CastContext::Assignment)
      {
        return None;
      }
      cast_ctx_li.push(CastContext::Assignment);
    }
    Some((found, cast_ctx_li))
  }

  /// Resolves a plugin or user SQL function respecting `schema` and `search_path`.
  pub(crate) fn resolve_plugin_func(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    if let Some(schema) = schema {
      return self
        .catalog
        .resolve_plugin_func(Some(schema), name, arg_ty_li);
    }
    for entry in &self.ctx.search_path {
      let raw = entry.as_str();
      let candidate = if raw == "\"$user\"" || raw == "$user" {
        let user = self.ctx.user_name.as_str();
        if is_system_schema(user)
          || user.eq_ignore_ascii_case(ANYDB_SCHEMA)
          || user.eq_ignore_ascii_case(CRON_SCHEMA)
        {
          continue;
        }
        user
      } else {
        raw
      };
      if let Some(found) = self
        .catalog
        .resolve_plugin_func(Some(candidate), name, arg_ty_li)
      {
        return Some(found);
      }
    }
    self.catalog.resolve_plugin_func(None, name, arg_ty_li)
  }
}
