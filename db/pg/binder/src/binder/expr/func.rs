//! Function overload resolution and `COALESCE`/`NULLIF`.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId};
use anydb_parser::{AstArena, ExprAstId, Node, NodeList};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{AggFunc, ExprTy},
};
use anydb_plugin_spi::PluginFuncDef;

use super::{
  Binder, CallMod,
  agg::{is_any, variadic_arg_count_valid},
};
use crate::binder::{name_text, select::common_type, sys_func::PgSysFunc};

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn bind_func(
    &mut self,
    arena: &AstArena<'_>,
    name: NodeList,
    arg_li: NodeList,
    modifier: CallMod,
  ) -> Result<ExprId> {
    let name_li = name_text(arena, name);
    let func_name = name_li
      .last()
      .map(|name| name.to_ascii_lowercase())
      .unwrap_or_default();
    let schema_name = if name_li.len() == 2 {
      Some(name_li[0].to_ascii_lowercase())
    } else {
      None
    };
    if name_li.len() > 2 {
      return Err(Error::UndefinedFunction {
        name: name_li.join("."),
        arg_li: self.arg_name_li(arena, arg_li),
      });
    }
    if let Some(schema) = &schema_name
      && !schema.eq_ignore_ascii_case("pg_catalog")
      && !schema.eq_ignore_ascii_case("public")
      && self
        .catalog
        .schema_by_name(self.ctx.db_id, schema)
        .is_none()
    {
      return Err(Error::UndefinedFunction {
        name: name_li.join("."),
        arg_li: self.arg_name_li(arena, arg_li),
      });
    }
    let allow_builtin = schema_name
      .as_deref()
      .is_none_or(|s| s.eq_ignore_ascii_case("pg_catalog") || s.eq_ignore_ascii_case("public"));
    if let Some(over) = modifier.over {
      return self.bind_window(arena, &func_name, arg_li, modifier, over);
    }
    if allow_builtin && func_name == "coalesce" {
      return self.bind_coalesce(arena, arg_li);
    }
    if allow_builtin && func_name == "nullif" {
      return self.bind_nullif(arena, arg_li);
    }
    if allow_builtin && func_name == "row_to_json" {
      // `row_to_json(alias)` converts one whole row into a JSON object.
      let node_li = arena.list_slice(arg_li);
      if let [id] = node_li
        && matches!(arena.node(*id), Node::Expr(_))
        && let Some(col_li) = self.whole_row_ref(arena, ExprAstId(id.0))
      {
        return self.build_row_object(col_li, true);
      }
      return Err(Error::UndefinedFunction {
        name: func_name,
        arg_li: self.arg_name_li(arena, arg_li),
      });
    }
    if allow_builtin && let Some(func) = AggFunc::from_name(&func_name) {
      return self.bind_aggregate(arena, func, arg_li, modifier);
    }
    // PostgreSQL spells a few engine-neutral built-ins with a `pg_` prefix.
    let builtin_name = match func_name.as_str() {
      "pg_sleep" => "sleep",
      "pg_notify" => "notify",
      other => other,
    };
    if allow_builtin && let Some(mut func) = FuncId::from_name(builtin_name) {
      let mut signature = func.signature();
      let mut arg_id_li = Vec::new();
      for &item_id in arena.list_slice(arg_li) {
        match arena.node(item_id) {
          Node::Expr(_) => arg_id_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?),
          Node::NamedArg(arg) => arg_id_li.push(self.bind_expr(arena, arg.value)?),
          Node::Star(_) => return Err(Error::Unsupported("star as function argument")),
          _ => {}
        }
      }
      let arg_cnt = arg_id_li.len();
      let fixed = signature.arg_li.len();
      if (arg_cnt < fixed && !signature.variadic)
        || (arg_cnt > fixed && !signature.variadic)
        || !variadic_arg_count_valid(func, arg_cnt)
      {
        let arg_li = self.arg_name_li(arena, arg_li);
        return Err(Error::UndefinedFunction {
          name: func_name,
          arg_li,
        });
      }
      if func == FuncId::DateBin
        && arg_id_li.len() >= 3
        && self.ty_of(arg_id_li[1]).sql_type == SqlType::Timestamp
        && self.ty_of(arg_id_li[2]).sql_type != SqlType::TimestampTz
      {
        func = FuncId::DateBinTs;
        signature = func.signature();
      } else if func == FuncId::Timezone
        && arg_id_li.len() == 2
        && self.ty_of(arg_id_li[1]).sql_type == SqlType::Timestamp
      {
        func = FuncId::TimestampToTz;
        signature = func.signature();
      }
      // PostgreSQL resolves every `greatest`/`least` argument to one common
      // supertype before comparing, so the runtime never mixes widths.
      let mut extremum_ty = SqlType::Unknown;
      match func {
        FuncId::Greatest | FuncId::Least if !arg_id_li.is_empty() => {
          let mut common = SqlType::Unknown;
          let mut merged = true;
          for &expr in &arg_id_li {
            match common_type(common, self.ty_of(expr).sql_type) {
              Ok(next) => common = next,
              Err(_) => {
                merged = false;
                break;
              }
            }
          }
          if !merged {
            // A text literal can only join the other side through an explicit
            // cast, which `unify_pair` already applies.
            let mut acc = arg_id_li[0];
            for slot in arg_id_li.iter_mut().skip(1) {
              let (left, right, ty) = self.unify_pair(acc, *slot, CastContext::Implicit, None)?;
              *slot = right;
              acc = left;
              common = ty;
            }
            arg_id_li[0] = acc;
          }
          // PostgreSQL types an unadorned decimal literal as `numeric`, while
          // our parser tags it `float8`. When such a literal meets an integer
          // or numeric argument, keep PostgreSQL's `numeric` common type so
          // the later explicit cast truncates instead of rounding.
          if common == SqlType::Float8
            && arg_id_li.iter().any(|expr| self.is_float_literal(*expr))
            && arg_id_li.iter().any(|expr| {
              let ty = self.ty_of(*expr).sql_type;
              ty != SqlType::Unknown && !matches!(ty, SqlType::Float4 | SqlType::Float8)
            })
            && arg_id_li.iter().all(|expr| {
              !matches!(
                self.ty_of(*expr).sql_type,
                SqlType::Float4 | SqlType::Float8
              ) || self.is_float_literal(*expr)
            })
          {
            common = SqlType::Numeric;
          }
          if common != SqlType::Unknown {
            for expr in &mut arg_id_li {
              let context = if self.is_text_literal(*expr) {
                CastContext::Explicit
              } else if common == SqlType::Numeric && self.is_float_literal(*expr) {
                CastContext::Assignment
              } else {
                CastContext::Implicit
              };
              *expr = self.cast_expr(*expr, common, context)?;
            }
          }
          extremum_ty = common;
        }
        FuncId::Abs => {
          if let Some(arg) = arg_id_li.first_mut() {
            *arg = self.coerce_numeric(*arg)?;
          }
        }
        FuncId::Mod if arg_id_li.len() >= 2 => {
          let (left, right, common) = self.unify_pair(
            arg_id_li[0],
            arg_id_li[1],
            CastContext::Implicit,
            Some(SqlType::Numeric),
          )?;
          if common != SqlType::Unknown && !common.is_numeric() {
            return Err(Error::TypeMismatch {
              from: common.name(),
              to: SqlType::Numeric.name(),
            });
          }
          arg_id_li[0] = left;
          arg_id_li[1] = right;
        }
        _ => {}
      }
      // `json` already is a JSON text document, so `to_json` keeps it as-is
      // and `to_jsonb` parses it instead of quoting it as a string scalar.
      if arg_id_li.len() == 1 && self.ty_of(arg_id_li[0]).sql_type == SqlType::Json {
        match func {
          FuncId::ToJson => return Ok(arg_id_li[0]),
          FuncId::ToJsonb => {
            arg_id_li[0] =
              self.cast_expr_mod(arg_id_li[0], SqlType::Jsonb, -1, CastContext::Assignment)?;
          }
          _ => {}
        }
      }
      self.strip_fts_config(func, &arg_id_li)?;
      // `trunc` and `round` keep a `numeric` first argument exact; only the
      // optional scale becomes `int4`. Widening to `float8` would lose digits.
      let numeric_math = matches!(func, FuncId::Trunc | FuncId::Round)
        && arg_id_li
          .first()
          .is_some_and(|expr| self.ty_of(*expr).sql_type == SqlType::Numeric);
      if numeric_math && let Some(scale) = arg_id_li.get_mut(1) {
        *scale = self.cast_expr(*scale, SqlType::Int4, CastContext::Implicit)?;
      }
      if !numeric_math {
        for (index, &target) in signature.arg_li.iter().enumerate() {
          if let Some(expr) = arg_id_li.get_mut(index) {
            let arg_ty = self.ty_of(*expr).sql_type;
            // A polymorphic array parameter only accepts an array; PostgreSQL
            // reports no matching overload for a scalar argument.
            if matches!(target, SqlType::AnyArray | SqlType::AnyCompatibleArray)
              && !arg_ty.is_array()
              && !matches!(
                arg_ty,
                SqlType::AnyArray | SqlType::AnyCompatibleArray | SqlType::Unknown
              )
            {
              return Err(Error::TypeMismatch {
                from: arg_ty.name(),
                to: target.name(),
              });
            }
            if !is_any(target)
              && !(matches!(func, FuncId::OctetLength | FuncId::BitLength)
                && arg_ty == SqlType::Bytea)
            {
              *expr = self.cast_expr(*expr, target, CastContext::Implicit)?;
            }
          }
        }
        if signature.variadic
          && let Some(&target) = signature.arg_li.last()
          && !is_any(target)
        {
          let var_target = if matches!(func, FuncId::TsRank | FuncId::TsRankCd) {
            SqlType::Int4
          } else if matches!(func, FuncId::JsonbSet | FuncId::JsonbInsert) {
            SqlType::Bool
          } else if matches!(func, FuncId::Lpad | FuncId::Rpad) {
            SqlType::Text
          } else {
            target
          };
          for expr in arg_id_li.iter_mut().skip(fixed) {
            *expr = self.cast_expr(*expr, var_target, CastContext::Implicit)?;
          }
        }
      }
      let ret = if func == FuncId::StringToArray {
        // The result array always has text elements, not the first argument's
        // type.
        SqlType::TextArray
      } else if func == FuncId::Unnest {
        // `unnest` is a set-returning function whose result type is the array
        // element type. The projection executor expands the rows.
        arg_id_li
          .first()
          .and_then(|expr| self.ty_of(*expr).sql_type.array_element())
          .unwrap_or(SqlType::Text)
      } else if matches!(func, FuncId::Greatest | FuncId::Least) {
        // The result follows the common supertype of every argument.
        if extremum_ty != SqlType::Unknown {
          extremum_ty
        } else {
          arg_id_li
            .iter()
            .map(|expr| self.ty_of(*expr).sql_type)
            .find(|ty| *ty != SqlType::Unknown)
            .unwrap_or(SqlType::Text)
        }
      } else if numeric_math {
        SqlType::Numeric
      } else if is_any(signature.ret) {
        arg_id_li
          .first()
          .map(|expr| self.ty_of(*expr).sql_type)
          .unwrap_or(SqlType::Text)
      } else {
        signature.ret
      };
      let nullable = arg_id_li.iter().any(|expr| self.ty_of(*expr).nullable);
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.extend(arg_id_li);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      let node = self.make_expr(
        ExprNode::FuncCall { id: func, arg_li },
        ExprTy {
          sql_type: ret,
          nullable,
        },
      )?;
      self.canonicalize(node, &format!("pg_catalog.{}", func.sql_name()))?;
      return Ok(node);
    }
    if allow_builtin && let Some(func) = PgSysFunc::from_name(&func_name) {
      return self.bind_pg_sys_func(arena, func, arg_li);
    }

    let mut arg_id_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      match arena.node(item_id) {
        Node::Expr(_) => arg_id_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?),
        Node::NamedArg(arg) => arg_id_li.push(self.bind_expr(arena, arg.value)?),
        Node::Star(_) => return Err(Error::Unsupported("star as function argument")),
        _ => {}
      }
    }
    let arg_ty_li: Vec<SqlType> = arg_id_li
      .iter()
      .map(|expr| self.ty_of(*expr).sql_type)
      .collect();
    let Some(plugin_fn) = self.resolve_plugin_func(schema_name.as_deref(), &func_name, &arg_ty_li)
    else {
      let arg_str = self.arg_name_li(arena, arg_li);
      return Err(Error::UndefinedFunction {
        name: if schema_name.is_some() {
          name_li.join(".")
        } else {
          func_name
        },
        arg_li: arg_str,
      });
    };
    let fixed = plugin_fn.arg_ty_li.len();
    if arg_id_li.len() < fixed || (!plugin_fn.variadic && arg_id_li.len() > fixed) {
      let arg_str = self.arg_name_li(arena, arg_li);
      return Err(Error::UndefinedFunction {
        name: func_name,
        arg_li: arg_str,
      });
    }
    for (index, &target) in plugin_fn.arg_ty_li.iter().enumerate() {
      if let Some(expr) = arg_id_li.get_mut(index)
        && !is_any(target)
      {
        *expr = self.cast_expr(*expr, target, CastContext::Implicit)?;
      }
    }
    let ret = if is_any(plugin_fn.ret_ty) {
      arg_id_li
        .first()
        .map(|expr| self.ty_of(*expr).sql_type)
        .unwrap_or(SqlType::Text)
    } else {
      plugin_fn.ret_ty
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
    Ok(node)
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
        self.ctx.user_name.as_str()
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

  pub(super) fn bind_coalesce(&mut self, arena: &AstArena<'_>, arg_li: NodeList) -> Result<ExprId> {
    let mut value_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      match arena.node(item_id) {
        Node::Expr(_) => value_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?),
        Node::NamedArg(arg) => value_li.push(self.bind_expr(arena, arg.value)?),
        _ => {}
      }
    }
    if value_li.is_empty() {
      return Err(Error::UndefinedFunction {
        name: String::from("coalesce"),
        arg_li: String::new(),
      });
    }
    let mut result = SqlType::Unknown;
    for expr in &value_li {
      result = common_type(result, self.ty_of(*expr).sql_type)?;
    }
    for expr in &mut value_li {
      *expr = self.cast_expr(*expr, result, CastContext::Implicit)?;
    }
    let nullable = value_li.iter().all(|expr| self.ty_of(*expr).nullable);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.extend(value_li);
    let range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::Coalesce(range),
      ExprTy {
        sql_type: result,
        nullable,
      },
    )
  }

  pub(super) fn bind_nullif(&mut self, arena: &AstArena<'_>, arg_li: NodeList) -> Result<ExprId> {
    let mut value_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      match arena.node(item_id) {
        Node::Expr(_) => value_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?),
        Node::NamedArg(arg) => value_li.push(self.bind_expr(arena, arg.value)?),
        _ => {}
      }
    }
    if value_li.len() != 2 {
      return Err(Error::UndefinedFunction {
        name: String::from("nullif"),
        arg_li: String::new(),
      });
    }
    let left = value_li
      .first()
      .copied()
      .ok_or(Error::Internal("nullif left"))?;
    let right = value_li
      .get(1)
      .copied()
      .ok_or(Error::Internal("nullif right"))?;
    let (left, right, result) = self.unify_pair(left, right, CastContext::Implicit, None)?;
    self.make_expr(
      ExprNode::NullIf(left, right),
      ExprTy {
        sql_type: result,
        nullable: true,
      },
    )
  }
}
