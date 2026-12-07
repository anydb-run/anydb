//! Literal, system-constant and number binding.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, FuncId};
use anydb_parser::{AstArena, ExprAstId, Literal, Node, NodeList, NumKind, StrKind};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{BoundValue, ExprTy, Slot},
};

use super::{Binder, agg::is_any};
use crate::binder::sys_func::PgSysFunc;

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn bind_literal(&mut self, lit: &Literal<'_>) -> Result<ExprId> {
    match lit {
      Literal::Bool(value) => self.make_expr(
        ExprNode::Bool(*value),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        },
      ),
      Literal::Null => self.make_expr(
        ExprNode::Null,
        ExprTy {
          sql_type: SqlType::Unknown,
          nullable: true,
        },
      ),
      Literal::String { value, kind } => {
        // Bit-string literals carry an integer bit pattern. Without a BIT
        // datum type, map them to an exact unsigned integer so the bitwise
        // operators stay well-typed instead of failing with a text shift.
        if matches!(kind, StrKind::Bit | StrKind::Hex)
          && let Some(bits) = bit_literal_int(value.as_str(), *kind)
        {
          return self.make_expr(
            ExprNode::Uint128(bits.into()),
            ExprTy {
              sql_type: SqlType::Uint128,
              nullable: false,
            },
          );
        }
        let slot = self.make_slot(Slot::Literal(BoundValue::Text(value.as_str().to_owned())))?;
        self.make_expr(
          ExprNode::Param(slot),
          ExprTy {
            sql_type: SqlType::Text,
            nullable: false,
          },
        )
      }
      Literal::Number { text, kind } => self.bind_number(text, *kind),
    }
  }

  /// Folds a session-constant niladic function into a plan literal.
  ///
  /// Aggregate and window arguments are evaluated without a system-view host,
  /// so functions such as `pg_backend_pid()` must not survive binding inside
  /// those expressions.
  pub(super) fn bind_sys_niladic_const(&mut self, func: PgSysFunc) -> Result<Option<ExprId>> {
    let text_value = |binder: &mut Self, text: String, ty: SqlType| -> Result<ExprId> {
      let slot = binder.make_slot(Slot::Literal(BoundValue::Text(text)))?;
      binder.make_expr(
        ExprNode::Param(slot),
        ExprTy {
          sql_type: ty,
          nullable: false,
        },
      )
    };
    let expr = match func {
      // `pg_backend_pid()` must resolve the live session PID at runtime, so it
      // deliberately falls through to the system-function call path.
      PgSysFunc::Version => self.make_expr(
        ExprNode::Text("PostgreSQL 19.0 on anydb 0.1"),
        ExprTy {
          sql_type: SqlType::Text,
          nullable: false,
        },
      )?,
      PgSysFunc::CurrentDatabase | PgSysFunc::CurrentCatalog => {
        let text = self.ctx.current_db_name.to_string();
        text_value(self, text, SqlType::Name)?
      }
      PgSysFunc::CurrentUser | PgSysFunc::SessionUser | PgSysFunc::CurrentRole => {
        let text = self.ctx.user_name.to_string();
        text_value(self, text, SqlType::Name)?
      }
      PgSysFunc::CurrentSchema => {
        let schema = self.ctx.search_path.iter().find_map(|entry| {
          let name = if entry == "$user" || entry == "\"$user\"" {
            self.ctx.user_name.as_str()
          } else {
            entry.as_str()
          };
          self
            .catalog
            .schema_by_name(self.ctx.db_id, name)
            .map(|_| name.to_owned())
        });
        let Some(schema) = schema else {
          return Ok(None);
        };
        text_value(self, schema, SqlType::Name)?
      }
      PgSysFunc::PgIsInRecovery | PgSysFunc::PgIsOtherTempSchema => self.make_expr(
        ExprNode::Bool(false),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        },
      )?,
      _ => return Ok(None),
    };
    Ok(Some(expr))
  }

  /// Builds one dialect system-function call as an extension node.
  pub(super) fn make_pg_sys_call(
    &mut self,
    func: PgSysFunc,
    arg_id_li: Vec<ExprId>,
  ) -> Result<ExprId> {
    let signature = func.signature();
    let ret = if func == PgSysFunc::CurrentSchemas {
      // PostgreSQL returns `name[]`; the runtime packs the visible schemas into
      // a real array so subscripts behave like any other array.
      SqlType::AnyArray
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
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      ExprTy {
        sql_type: ret,
        nullable,
      },
    )?;
    self.plan.set_func_name(node, func.sql_name())?;
    Ok(node)
  }

  /// Binds one dialect system function with PostgreSQL coercion rules.
  pub(super) fn bind_pg_sys_func(
    &mut self,
    arena: &AstArena<'_>,
    func: PgSysFunc,
    arg_li: NodeList,
  ) -> Result<ExprId> {
    let signature = func.signature();
    let mut arg_id_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      match arena.node(item_id) {
        Node::Expr(_) => arg_id_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?),
        Node::Star(_) => return Err(Error::Unsupported("star as function argument")),
        _ => {}
      }
    }
    let arg_cnt = arg_id_li.len();
    if arg_cnt == 0
      && let Some(expr) = self.bind_sys_niladic_const(func)?
    {
      return Ok(expr);
    }
    let fixed = signature.arg_li.len();
    if (arg_cnt < fixed && !signature.variadic)
      || (arg_cnt > fixed && !signature.variadic)
      || !func.variadic_arg_count_valid(arg_cnt)
    {
      return Err(Error::UndefinedFunction {
        name: String::from(func.sql_name()),
        arg_li: self.arg_name_li(arena, arg_li),
      });
    }
    for (index, expr) in arg_id_li.iter_mut().enumerate() {
      if let Some(target) = func.arg_target(index, arg_cnt)
        && !is_any(target)
      {
        *expr = self.cast_expr(*expr, target, CastContext::Implicit)?;
      }
    }
    self.make_pg_sys_call(func, arg_id_li)
  }

  pub(super) fn bind_number(&mut self, text: &str, kind: NumKind) -> Result<ExprId> {
    if kind == NumKind::Float {
      let value = text.replace('_', "");
      let value = value
        .parse::<f64>()
        .map_err(|_| Error::InvalidParameter("invalid floating-point literal"))?;
      return self.make_expr(
        ExprNode::Float8(value),
        ExprTy {
          sql_type: SqlType::Float8,
          nullable: false,
        },
      );
    }
    let cleaned = text.replace('_', "");
    let (radix, digits) = match cleaned.get(..2) {
      Some("0x") | Some("0X") => (16, &cleaned[2..]),
      Some("0o") | Some("0O") => (8, &cleaned[2..]),
      Some("0b") | Some("0B") => (2, &cleaned[2..]),
      _ => (10, cleaned.as_str()),
    };
    if let Ok(value) = i128::from_str_radix(digits, radix) {
      if value >= i32::MIN as i128 && value <= i32::MAX as i128 {
        return self.make_expr(
          ExprNode::Int4(value as i32),
          ExprTy {
            sql_type: SqlType::Int4,
            nullable: false,
          },
        );
      }
      if value >= i64::MIN as i128 && value <= i64::MAX as i128 {
        return self.make_expr(
          ExprNode::Int8(value as i64),
          ExprTy {
            sql_type: SqlType::Int8,
            nullable: false,
          },
        );
      }
      return self.make_expr(
        ExprNode::Int128(value.into()),
        ExprTy {
          sql_type: SqlType::Int128,
          nullable: false,
        },
      );
    }
    if let Ok(value) = u128::from_str_radix(digits, radix) {
      return self.make_expr(
        ExprNode::Uint128(value.into()),
        ExprTy {
          sql_type: SqlType::Uint128,
          nullable: false,
        },
      );
    }
    let slot = self.make_slot(Slot::Literal(BoundValue::Numeric(cleaned)))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Numeric,
        nullable: false,
      },
    )
  }

  pub(super) fn try_bind_negated_large_int(&mut self, text: &str) -> Result<Option<ExprId>> {
    let cleaned = text.replace('_', "");
    let (radix, digits) = match cleaned.get(..2) {
      Some("0x") | Some("0X") => (16, &cleaned[2..]),
      Some("0o") | Some("0O") => (8, &cleaned[2..]),
      Some("0b") | Some("0B") => (2, &cleaned[2..]),
      _ => (10, cleaned.as_str()),
    };
    if i128::from_str_radix(digits, radix).is_ok() {
      return Ok(None);
    }
    if u128::from_str_radix(digits, radix) == Ok(i128::MIN.unsigned_abs()) {
      return Ok(Some(self.make_expr(
        ExprNode::Int128(i128::MIN.into()),
        ExprTy {
          sql_type: SqlType::Int128,
          nullable: false,
        },
      )?));
    }
    if radix == 10 {
      let neg_text = format!("-{cleaned}");
      let slot = self.make_slot(Slot::Literal(BoundValue::Numeric(neg_text)))?;
      return Ok(Some(self.make_expr(
        ExprNode::Param(slot),
        ExprTy {
          sql_type: SqlType::Numeric,
          nullable: false,
        },
      )?));
    }
    Ok(None)
  }
}

/// Strips the `pg_catalog.` schema qualifier, ignoring its case.
pub(super) fn strip_pg_catalog(name: &str) -> Option<&str> {
  let name = name.trim();
  let prefix = name.as_bytes().get(..11)?;
  prefix
    .eq_ignore_ascii_case(b"pg_catalog.")
    .then(|| &name[11..])
}

/// Parses one bit-string literal into its exact integer bit pattern.
pub(super) fn bit_literal_int(value: &str, kind: StrKind) -> Option<u128> {
  let radix = match kind {
    StrKind::Bit => 2,
    StrKind::Hex => 16,
    _ => return None,
  };
  let mut out = 0_u128;
  for ch in value.chars() {
    let digit = ch.to_digit(radix)?;
    out = out
      .checked_mul(u128::from(radix))?
      .checked_add(u128::from(digit))?;
  }
  Some(out)
}

/// Constant value for one implicit system column outside a scan scope.
pub(super) fn system_column_const(name: &str) -> Option<(ExprNode, ExprTy)> {
  match name {
    "xmax" | "xmin" | "cmin" | "cmax" => Some((
      ExprNode::Int8(0),
      ExprTy {
        sql_type: SqlType::Xid,
        nullable: false,
      },
    )),
    "tableoid" => Some((
      ExprNode::Int8(0),
      ExprTy {
        sql_type: SqlType::Oid,
        nullable: false,
      },
    )),
    "ctid" => Some((
      ExprNode::Text("(0,0)"),
      ExprTy {
        sql_type: SqlType::Tid,
        nullable: false,
      },
    )),
    _ => None,
  }
}

pub(super) fn niladic_sys_func(name: &str) -> Option<FuncId> {
  match name.to_ascii_lowercase().as_str() {
    "current_date" => Some(FuncId::CurrentDate),
    "current_time" => Some(FuncId::CurrentTime),
    "current_timestamp" => Some(FuncId::CurrentTimestamp),
    "localtime" => Some(FuncId::LocalTime),
    "localtimestamp" => Some(FuncId::LocalTimestamp),
    _ => None,
  }
}
