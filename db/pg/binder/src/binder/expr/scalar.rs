//! Column references, `CASE`, type names and argument rendering.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode, FuncId};
use anydb_parser::{AstArena, Expr, ExprAstId, Literal, Node, NodeId, NodeList, TypeName, UnaryOp};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{BoundValue, ExprTy, OuterRef, Slot},
};

use super::{
  Binder,
  literal::{niladic_sys_func, strip_pg_catalog},
};
use crate::{
  binder::{name_text, select::common_type, sys_func::PgSysFunc},
  resolve_type_text,
};

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn bind_column_ref(
    &mut self,
    arena: &AstArena<'_>,
    field_li: NodeList,
  ) -> Result<ExprId> {
    if self.deny_excluded {
      let text_li = name_text(arena, field_li);
      let qualified = text_li.len() >= 2 && text_li.get(text_li.len() - 2) == Some(&"excluded");
      let bare = text_li.len() == 1 && text_li.last() == Some(&"excluded");
      if qualified || bare {
        return Err(Error::ExcludedInReturning);
      }
    }
    let has_star = arena
      .list_slice(field_li)
      .iter()
      .any(|&id| matches!(arena.node(id), Node::Star(_)));
    if has_star {
      return Err(Error::Unsupported("star in a scalar expression"));
    }
    let col = match self.resolve_column(arena, field_li) {
      Ok(col) => col,
      Err(err @ Error::UndefinedColumn { .. }) => {
        let text_li = name_text(arena, field_li);
        // A bare relation alias is a whole-row reference in PostgreSQL.
        if text_li.len() == 1
          && let Ok(col_li) = self.expand_star(Some(text_li[0]))
          && !col_li.is_empty()
        {
          return self.bind_row_value(col_li);
        }
        if text_li.len() == 1 {
          if let Some(func) = niladic_sys_func(text_li[0]) {
            let sig = func.signature();
            let start = self.plan.expr_arg_li.len();
            let arg_li = self.plan.range_to(start, start)?;
            let node = self.make_expr(
              ExprNode::FuncCall { id: func, arg_li },
              ExprTy {
                sql_type: sig.ret,
                nullable: false,
              },
            )?;
            self.canonicalize(node, &format!("pg_catalog.{}", func.sql_name()))?;
            return Ok(node);
          }
          let lower = text_li[0].to_ascii_lowercase();
          if let Some(func) = PgSysFunc::from_name(&lower)
            && func.is_niladic()
          {
            if let Some(expr) = self.bind_sys_niladic_const(func)? {
              return Ok(expr);
            }
            return self.make_pg_sys_call(func, Vec::new());
          }
        }
        return Err(err);
      }
      Err(err) => return Err(err),
    };
    if col.depth == 0 {
      let expr = self.make_expr(
        ExprNode::Column(col.slot),
        ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        },
      )?;
      self.set_expr_record(expr, col.record_key);
      return Ok(expr);
    }
    self.uses_outer = true;
    let slot = self.make_slot(Slot::OuterRef(OuterRef {
      depth: col.depth,
      col_slot: col.slot,
    }))?;
    let expr = self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: col.sql_type,
        nullable: col.nullable,
      },
    )?;
    self.set_expr_record(expr, col.record_key);
    Ok(expr)
  }

  /// Strips a `pg_catalog.` qualifier from a literal text-search configuration.
  ///
  /// The engine-neutral expression kernel only knows bare configuration names,
  /// so the PostgreSQL schema spelling is resolved here.
  pub(super) fn strip_fts_config(&mut self, func: FuncId, arg_id_li: &[ExprId]) -> Result<()> {
    if arg_id_li.len() != 2
      || !matches!(
        func,
        FuncId::ToTsvector
          | FuncId::ToTsquery
          | FuncId::PlaintoTsquery
          | FuncId::PhrasetoTsquery
          | FuncId::WebsearchToTsquery
      )
    {
      return Ok(());
    }
    let slot = match self.plan.expr_node_li.get(arg_id_li[0].index()) {
      Some(ExprNode::Param(slot)) => *slot,
      _ => return Ok(()),
    };
    let Some(Slot::Literal(BoundValue::Text(raw))) = self.plan.slot_li.get_mut(slot as usize)
    else {
      return Ok(());
    };
    let Some(text) = strip_pg_catalog(raw).map(str::to_owned) else {
      return Ok(());
    };
    *raw = text;
    Ok(())
  }

  pub(super) fn bind_case(
    &mut self,
    arena: &AstArena<'_>,
    operand: Option<ExprAstId>,
    when_li: NodeList,
    else_expr: Option<ExprAstId>,
  ) -> Result<ExprId> {
    let operand = match operand {
      Some(id) => Some(self.bind_expr(arena, id)?),
      None => None,
    };
    let mut arm_li = Vec::new();
    for &when_id in arena.list_slice(when_li) {
      let Node::When(when) = arena.node(when_id) else {
        continue;
      };
      let condition = self.bind_expr(arena, when.when)?;
      let condition = match operand {
        Some(operand) => {
          let (left, right, _) =
            self.unify_pair(operand, condition, CastContext::Implicit, None)?;
          self.make_expr(
            ExprNode::Binary {
              op: BinaryOp::Eq,
              left,
              right,
            },
            ExprTy {
              sql_type: SqlType::Bool,
              nullable: true,
            },
          )?
        }
        None => self.coerce_bool(condition)?,
      };
      let value = self.bind_expr(arena, when.then)?;
      arm_li.push((condition, value));
    }
    let default = match else_expr {
      Some(id) => self.bind_expr(arena, id)?,
      None => self.make_expr(ExprNode::Null, ExprTy::UNKNOWN)?,
    };
    let mut result = self.ty_of(default).sql_type;
    for (_, value) in &arm_li {
      result = common_type(result, self.ty_of(*value).sql_type)?;
    }
    for (_, value) in &mut arm_li {
      *value = self.cast_expr(*value, result, CastContext::Implicit)?;
    }
    let default = self.cast_expr(default, result, CastContext::Implicit)?;
    let start = self.plan.expr_arg_li.len();
    for (condition, value) in &arm_li {
      self.plan.expr_arg_li.push(*condition);
      self.plan.expr_arg_li.push(*value);
    }
    let when_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::Case { when_li, default },
      ExprTy {
        sql_type: result,
        nullable: true,
      },
    )
  }

  pub(super) fn type_name_of(
    &self,
    arena: &AstArena<'_>,
    node_id: NodeId,
  ) -> Result<(SqlType, i32)> {
    let Node::Type(TypeName {
      builtin,
      name,
      array_dim,
      typmod_li,
      ..
    }) = arena.node(node_id)
    else {
      return Err(Error::Internal("type name node expected"));
    };
    let base = match builtin {
      Some(builtin) => *builtin,
      None => {
        let part_li = name_text(arena, *name);
        if self.is_enum_type(&part_li) {
          // User-defined enums keep the `text` wire representation.
          return Ok((
            if *array_dim > 0 {
              SqlType::Text.array_of()
            } else {
              SqlType::Text
            },
            -1,
          ));
        }
        // A qualified builtin (`pg_catalog.int4`) is written with a dot while
        // a multi-word type (`timestamp with time zone`) uses spaces; the AST
        // stores both as identifier parts, so try both spellings.
        let text = part_li.join(" ");
        resolve_type_text(&text)
          .or_else(|| resolve_type_text(&part_li.join(".")))
          .or_else(|| self.catalog.plugin_type(&text).map(|t| t.base_ty))
          .ok_or(Error::Unsupported("unresolved type name"))?
      }
    };
    if *array_dim > 0 {
      return Ok((
        match base {
          SqlType::AclItem => SqlType::Text,
          _ => base.array_of(),
        },
        -1,
      ));
    }
    Ok((base, self.type_mod_of(arena, *typmod_li, base)?))
  }

  /// Resolves the modifier of `bit`/`varbit`, where `bit` defaults to one bit.
  pub(crate) fn type_mod_of(
    &self,
    arena: &AstArena<'_>,
    typmod_li: NodeList,
    base: SqlType,
  ) -> Result<i32> {
    // A negative literal arrives as unary minus and an oversized one fails
    // `i32` parsing; both must be rejected instead of silently dropping the
    // modifier and falling back to the type's default width.
    fn width_of(arena: &AstArena<'_>, id: NodeId) -> Result<i32> {
      match arena.node(id) {
        Node::Expr(Expr::Literal {
          lit: Literal::Number { text, .. },
          ..
        }) => text
          .replace('_', "")
          .parse::<i32>()
          .map_err(|_| Error::InvalidParameter("invalid bit length")),
        Node::Expr(Expr::Unary {
          op: UnaryOp::Plus,
          expr,
          ..
        }) => width_of(arena, expr.node()),
        Node::Expr(Expr::Unary {
          op: UnaryOp::Minus,
          expr,
          ..
        }) => width_of(arena, expr.node())?
          .checked_neg()
          .ok_or_else(|| Error::InvalidParameter("bit length must be at least 1")),
        _ => Err(Error::InvalidParameter("bit length must be an integer")),
      }
    }
    let explicit = match base {
      SqlType::Bit | SqlType::VarBit => arena
        .list_slice(typmod_li)
        .first()
        .map(|&id| width_of(arena, id))
        .transpose()?,
      _ => return Ok(-1),
    };
    match base {
      SqlType::Bit => {
        let width = explicit.unwrap_or(1);
        if width < 1 {
          return Err(Error::InvalidParameter("bit length must be at least 1"));
        }
        Ok(width)
      }
      SqlType::VarBit => match explicit {
        Some(width) if width < 1 => Err(Error::InvalidParameter(
          "bit varying length must be at least 1",
        )),
        Some(width) => Ok(width),
        None => Ok(-1),
      },
      _ => Ok(-1),
    }
  }

  /// Resolves a (possibly qualified) type name through `search_path` to a
  /// user-defined enum type.
  pub(super) fn is_enum_type(&self, part_li: &[&str]) -> bool {
    match part_li {
      [name] => {
        for entry in &self.ctx.search_path {
          let raw = entry.as_str();
          let schema_name = if raw == "\"$user\"" || raw == "$user" {
            self.ctx.user_name.as_str()
          } else {
            raw
          };
          let Some(schema) = self.catalog.schema_by_name(self.ctx.db_id, schema_name) else {
            continue;
          };
          if self.catalog.enum_by_name(schema.schema_id, name).is_some() {
            return true;
          }
        }
        false
      }
      [schema_name, name] => self
        .catalog
        .schema_by_name(self.ctx.db_id, schema_name)
        .is_some_and(|schema| self.catalog.enum_by_name(schema.schema_id, name).is_some()),
      [_db, _schema, _name] => false,
      _ => false,
    }
  }

  /// Returns the declared labels of a user-defined enum type.
  pub(super) fn enum_label_li(&self, part_li: &[&str]) -> Option<Vec<String>> {
    let lookup = |schema_name: &str, name: &str| {
      let schema = self.catalog.schema_by_name(self.ctx.db_id, schema_name)?;
      self
        .catalog
        .enum_by_name(schema.schema_id, name)
        .map(|meta| {
          meta
            .label_li
            .iter()
            .map(|l| l.name.as_str().to_owned())
            .collect()
        })
    };
    match part_li {
      [name] => {
        for entry in &self.ctx.search_path {
          let raw = entry.as_str();
          let schema_name = if raw == "\"$user\"" || raw == "$user" {
            self.ctx.user_name.as_str()
          } else {
            raw
          };
          if let Some(label_li) = lookup(schema_name, name) {
            return Some(label_li);
          }
        }
        None
      }
      [schema_name, name] => lookup(schema_name, name),
      _ => None,
    }
  }

  pub(crate) fn arg_name_li(&self, arena: &AstArena<'_>, arg_li: NodeList) -> String {
    let mut name_li = Vec::new();
    for &item_id in arena.list_slice(arg_li) {
      let expr = match arena.node(item_id) {
        Node::Expr(expr) => expr,
        Node::NamedArg(arg) => arena.expr(arg.value),
        _ => continue,
      };
      {
        let name = match expr {
          Expr::Cast { type_name, .. } => match arena.node(*type_name) {
            Node::Type(ty) => ty
              .builtin
              .map(|ty| ty.name().to_owned())
              .unwrap_or_else(|| String::from("?")),
            _ => String::from("?"),
          },
          Expr::ColumnRef { field_li, .. } => name_text(arena, *field_li)
            .last()
            .map(|name| String::from(*name))
            .unwrap_or_else(|| String::from("?")),
          Expr::Literal { lit, .. } => match lit {
            Literal::Number { .. } => String::from("integer"),
            Literal::String { .. } => String::from("text"),
            Literal::Bool(_) => String::from("bool"),
            Literal::Null => String::from("unknown"),
          },
          _ => String::from("?"),
        };
        name_li.push(name);
      }
    }
    name_li.join(", ")
  }
}

/// Reorders one call argument list that may mix positional and named notation.
///
/// Positional arguments must precede every named one, and a name must match a
/// declared parameter exactly once. `None` marks an omitted positional slot the
/// caller fills from the function's default metadata.
pub(crate) fn order_named_arg(
  arena: &AstArena<'_>,
  arg_li: NodeList,
  name_li: &[&str],
  func_name: &str,
) -> Result<Vec<Option<NodeId>>> {
  let raw_li = arena.list_slice(arg_li);
  if !raw_li
    .iter()
    .any(|item| matches!(arena.node(*item), Node::NamedArg(_)))
  {
    return Ok(raw_li.iter().map(|item| Some(*item)).collect());
  }
  if name_li.is_empty() {
    // Without declared parameter names the call cannot be validated, so bind
    // every named value positionally, which is the pre-existing behavior for
    // extension functions that do not expose their parameter table.
    return Ok(
      raw_li
        .iter()
        .map(|item| match arena.node(*item) {
          Node::NamedArg(arg) => Some(arg.value.node()),
          _ => Some(*item),
        })
        .collect(),
    );
  }
  let slot_len = name_li.len().max(raw_li.len());
  let mut slot_li: Vec<Option<NodeId>> = vec![None; slot_len];
  let mut next_pos = 0_usize;
  let mut named_seen = false;
  for &item_id in raw_li {
    match arena.node(item_id) {
      Node::NamedArg(arg) => {
        named_seen = true;
        let Some(index) = name_li
          .iter()
          .position(|name| name.eq_ignore_ascii_case(arg.name.as_str()))
        else {
          return Err(Error::NamedArgument {
            message: format!(
              "function {func_name} has no parameter named \"{}\"",
              arg.name.as_str()
            )
            .into(),
          });
        };
        if slot_li.get(index).is_some_and(Option::is_some) {
          return Err(Error::NamedArgument {
            message: format!(
              "argument name \"{}\" used more than once",
              arg.name.as_str()
            )
            .into(),
          });
        }
        if let Some(slot) = slot_li.get_mut(index) {
          *slot = Some(arg.value.node());
        }
      }
      Node::Expr(_) => {
        if named_seen {
          return Err(Error::NamedArgument {
            message: format!("positional argument cannot follow named argument in {func_name}")
              .into(),
          });
        }
        if next_pos >= slot_len {
          return Err(Error::NamedArgument {
            message: format!("too many arguments for function {func_name}").into(),
          });
        }
        if let Some(slot) = slot_li.get_mut(next_pos) {
          *slot = Some(item_id);
        }
        next_pos += 1;
      }
      _ => {}
    }
  }
  Ok(slot_li)
}
