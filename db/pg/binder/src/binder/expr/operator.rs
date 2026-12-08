//! Operator, arithmetic and comparison binding.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode, FuncId, UnaryOp};
use anydb_parser::{AstArena, Expr, ExprAstId, Literal, NumKind, UnaryOp as AstUnaryOp};
use anydb_plan::{Error, Result, catalog::CatalogView, ir::ExprTy};
use anydb_plugin_spi::PluginOpDef;

use super::{Binder, OPERATOR_MAP};

impl<C: CatalogView> Binder<'_, C> {
  pub(super) fn bind_unary(
    &mut self,
    arena: &AstArena<'_>,
    op: &AstUnaryOp<'_>,
    expr: ExprAstId,
  ) -> Result<ExprId> {
    let arg = self.bind_expr(arena, expr)?;
    match op {
      AstUnaryOp::Plus => Ok(arg),
      AstUnaryOp::Minus => {
        if let Expr::Literal {
          lit: Literal::Number { text, kind },
          ..
        } = arena.expr(expr)
          && *kind != NumKind::Float
          && let Some(folded) = self.try_bind_negated_large_int(text)?
        {
          return Ok(folded);
        }
        let ty = self.ty_of(arg);
        if ty.sql_type != SqlType::Unknown && !ty.sql_type.is_numeric() {
          return Err(Error::TypeMismatch {
            from: ty.sql_type.name(),
            to: SqlType::Numeric.name(),
          });
        }
        self.make_expr(
          ExprNode::Unary {
            op: UnaryOp::Neg,
            arg,
          },
          ty,
        )
      }
      AstUnaryOp::Not => {
        let arg = self.coerce_bool(arg)?;
        let ty = self.ty_of(arg);
        self.make_expr(
          ExprNode::Not(arg),
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: ty.nullable,
          },
        )
      }
      AstUnaryOp::BitNot => {
        let ty = self.ty_of(arg);
        if ty.sql_type != SqlType::Unknown && !ty.sql_type.is_integer() {
          return Err(Error::TypeMismatch {
            from: ty.sql_type.name(),
            to: SqlType::Int8.name(),
          });
        }
        self.make_expr(
          ExprNode::Unary {
            op: UnaryOp::BitNot,
            arg,
          },
          ty,
        )
      }
      AstUnaryOp::Other(sym) => {
        let arg_ty = self.ty_of(arg);
        if let Some(op_def) = self.catalog.plugin_op(sym, None, arg_ty.sql_type) {
          let start = self.plan.expr_arg_li.len();
          self.plan.expr_arg_li.push(arg);
          let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
          let node = self.make_expr(
            ExprNode::FuncCall {
              id: FuncId::ExtFunc,
              arg_li,
            },
            ExprTy {
              sql_type: op_def.ret_ty,
              nullable: arg_ty.nullable,
            },
          )?;
          self.canonicalize(node, &op_def.func_name)?;
          return Ok(node);
        }
        Err(Error::Unsupported("prefix operator"))
      }
    }
  }

  pub(super) fn bind_binary(
    &mut self,
    arena: &AstArena<'_>,
    op: &str,
    left: ExprAstId,
    right: ExprAstId,
  ) -> Result<ExprId> {
    let lower = op.to_ascii_lowercase();
    if matches!(lower.as_str(), "=" | "<>" | "!=")
      && (matches!(arena.expr(left), Expr::Row { .. })
        || matches!(arena.expr(right), Expr::Row { .. }))
    {
      return self.bind_row_cmp(arena, left, right, lower != "=");
    }
    let left = self.bind_expr(arena, left)?;
    let right = self.bind_expr(arena, right)?;
    let left_sql_ty = self.ty_of(left).sql_type;
    let right_sql_ty = self.ty_of(right).sql_type;
    if let Some(spec) = OPERATOR_MAP.get(lower.as_str()) {
      let prefers_vector = left_sql_ty == SqlType::Vector || right_sql_ty == SqlType::Vector;
      if !prefers_vector
        && let Some(op_def) = self
          .catalog
          .plugin_op(&lower, Some(left_sql_ty), right_sql_ty)
      {
        return self.emit_plugin_binary_op(left, right, op_def);
      }
      let left = self.cast_expr(left, SqlType::Vector, CastContext::Implicit)?;
      let right = self.cast_expr(right, SqlType::Vector, CastContext::Implicit)?;
      let left_ty = self.ty_of(left);
      let right_ty = self.ty_of(right);
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.push(left);
      self.plan.expr_arg_li.push(right);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      let node = self.make_expr(
        ExprNode::FuncCall {
          id: spec.func,
          arg_li,
        },
        ExprTy {
          sql_type: spec.result,
          nullable: left_ty.nullable || right_ty.nullable,
        },
      )?;
      self.canonicalize(node, &format!("pg_catalog.{}", spec.func.sql_name()))?;
      return Ok(node);
    }
    match lower.as_str() {
      "and" | "or" => {
        let left = self.coerce_bool(left)?;
        let right = self.coerce_bool(right)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let nullable = left_ty.nullable || right_ty.nullable;
        let node = if lower == "and" {
          ExprNode::And(left, right)
        } else {
          ExprNode::Or(left, right)
        };
        self.make_expr(
          node,
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )
      }
      "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=" => {
        let (left, right, _) = self.unify_pair(left, right, CastContext::Implicit, None)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let op = match lower.as_str() {
          "=" => BinaryOp::Eq,
          "<>" | "!=" => BinaryOp::Ne,
          "<" => BinaryOp::Lt,
          "<=" => BinaryOp::Le,
          ">" => BinaryOp::Gt,
          _ => BinaryOp::Ge,
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "%" if !left_sql_ty.is_numeric() && !right_sql_ty.is_numeric() => {
        if let Some(op_def) = self.catalog.plugin_op("%", Some(left_sql_ty), right_sql_ty) {
          return self.emit_plugin_binary_op(left, right, op_def);
        }
        Err(Error::Unsupported("modulo on non-numeric operands"))
      }
      "+" | "-"
        if let Some(result) = temporal_binary_type(lower.as_str(), left_sql_ty, right_sql_ty) =>
      {
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let op = if lower == "+" {
          BinaryOp::Add
        } else {
          BinaryOp::Sub
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "+" | "-" | "*" | "/" | "%" => {
        let (left, right, result) =
          self.unify_pair(left, right, CastContext::Implicit, Some(SqlType::Numeric))?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let op = match lower.as_str() {
          "+" => BinaryOp::Add,
          "-" => BinaryOp::Sub,
          "*" => BinaryOp::Mul,
          "/" => BinaryOp::Div,
          _ => BinaryOp::Mod,
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "&" | "|" | "#" => {
        // Bit strings only define integer bitwise operators, so their exact
        // width is interpreted as a base-2 integer (`B'101' & B'011'` is 1).
        let left = self.int_operand(left)?;
        let right = self.int_operand(right)?;
        if !self.ty_of(left).sql_type.is_integer() && self.ty_of(left).sql_type != SqlType::Unknown
        {
          return Err(Error::TypeMismatch {
            from: self.ty_of(left).sql_type.name(),
            to: SqlType::Int8.name(),
          });
        }
        let (left, right, result) =
          self.unify_pair(left, right, CastContext::Implicit, Some(SqlType::Int8))?;
        let op = match lower.as_str() {
          "&" => BinaryOp::BitAnd,
          "|" => BinaryOp::BitOr,
          _ => BinaryOp::BitXor,
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: true,
          },
        )
      }
      "<<" | ">>" => {
        let left = self.int_operand(left)?;
        let right = self.int_operand(right)?;
        let (left, right, result) =
          self.unify_pair(left, right, CastContext::Implicit, Some(SqlType::Int8))?;
        let op = if lower == "<<" {
          BinaryOp::Shl
        } else {
          BinaryOp::Shr
        };
        self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: result,
            nullable: true,
          },
        )
      }
      "^" => {
        let left = self.cast_expr(left, SqlType::Float8, CastContext::Implicit)?;
        let right = self.cast_expr(right, SqlType::Float8, CastContext::Implicit)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.push(left);
        self.plan.expr_arg_li.push(right);
        let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let node = self.make_expr(
          ExprNode::FuncCall {
            id: FuncId::Power,
            arg_li,
          },
          ExprTy {
            sql_type: SqlType::Float8,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.power")?;
        Ok(node)
      }
      "||" => {
        if self.ty_of(left).sql_type == SqlType::Jsonb
          || self.ty_of(right).sql_type == SqlType::Jsonb
        {
          // `jsonb || jsonb` merges objects instead of concatenating text.
          let left = self.cast_expr(left, SqlType::Jsonb, CastContext::Assignment)?;
          let right = self.cast_expr(right, SqlType::Jsonb, CastContext::Assignment)?;
          let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
          let start = self.plan.expr_arg_li.len();
          self.plan.expr_arg_li.push(left);
          self.plan.expr_arg_li.push(right);
          let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
          let node = self.make_expr(
            ExprNode::FuncCall {
              id: FuncId::JsonbConcat,
              arg_li,
            },
            ExprTy {
              sql_type: SqlType::Jsonb,
              nullable,
            },
          )?;
          self.canonicalize(node, "pg_catalog.jsonb_concat")?;
          return Ok(node);
        }
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        self.make_expr(
          ExprNode::Binary {
            op: BinaryOp::Concat,
            left,
            right,
          },
          ExprTy {
            sql_type: SqlType::Text,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )
      }
      "@@" => {
        // PostgreSQL's text-search match; the kernel takes two text operands.
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.push(left);
        self.plan.expr_arg_li.push(right);
        let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let node = self.make_expr(
          ExprNode::FuncCall {
            id: FuncId::TsvectorMatch,
            arg_li,
          },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: left_ty.nullable || right_ty.nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.tsvector_match")?;
        Ok(node)
      }
      "~" | "~*" | "!~" | "!~*" => {
        let negated = lower.starts_with('!');
        let insensitive = lower.ends_with('*');
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let nullable = left_ty.nullable || right_ty.nullable;
        let op = if insensitive {
          BinaryOp::RegexMatchInsensitive
        } else {
          BinaryOp::RegexMatch
        };
        let node = self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.regex_match")?;
        self.negate_if(negated, node, nullable)
      }
      "~~" | "~~*" | "!~~" | "!~~*" => {
        let negated = lower.starts_with('!');
        let insensitive = lower.ends_with('*');
        let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let left_ty = self.ty_of(left);
        let right_ty = self.ty_of(right);
        let nullable = left_ty.nullable || right_ty.nullable;
        let op = if insensitive {
          BinaryOp::LikeInsensitive
        } else {
          BinaryOp::Like
        };
        let node = self.make_expr(
          ExprNode::Binary { op, left, right },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.like")?;
        self.negate_if(negated, node, nullable)
      }
      "?" => {
        // Extensions may declare their own `?` (for example `hstore`); their
        // operator definition wins over the built-in JSONB one.
        if let Some(op_def) = self.catalog.plugin_op("?", Some(left_sql_ty), right_sql_ty) {
          return self.emit_plugin_binary_op(left, right, op_def);
        }
        // PostgreSQL's JSONB key-existence operator; plain `json` has no
        // counterpart and must not be silently retyped into jsonb.
        if left_sql_ty == SqlType::Json {
          return Err(Error::Unsupported("operator does not exist: json ? text"));
        }
        let left = self.cast_expr(left, SqlType::Jsonb, CastContext::Assignment)?;
        let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
        let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.push(left);
        self.plan.expr_arg_li.push(right);
        let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let node = self.make_expr(
          ExprNode::FuncCall {
            id: FuncId::JsonbExists,
            arg_li,
          },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable,
          },
        )?;
        self.canonicalize(node, "pg_catalog.jsonb_exists")?;
        Ok(node)
      }
      _ => {
        if let Some(op_def) = self
          .catalog
          .plugin_op(&lower, Some(left_sql_ty), right_sql_ty)
        {
          return self.emit_plugin_binary_op(left, right, op_def);
        }
        Err(Error::Unsupported("binary operator"))
      }
    }
  }

  pub(super) fn emit_plugin_binary_op(
    &mut self,
    left: ExprId,
    right: ExprId,
    op_def: PluginOpDef,
  ) -> Result<ExprId> {
    let left = match op_def.left_ty {
      Some(ty)
        if !matches!(
          ty,
          SqlType::AnyElement | SqlType::AnyArray | SqlType::Unknown
        ) =>
      {
        self.cast_expr(left, ty, CastContext::Implicit)?
      }
      _ => left,
    };
    let right = if !matches!(
      op_def.right_ty,
      SqlType::AnyElement | SqlType::AnyArray | SqlType::Unknown
    ) {
      self.cast_expr(right, op_def.right_ty, CastContext::Implicit)?
    } else {
      right
    };
    let left_ty = self.ty_of(left);
    let right_ty = self.ty_of(right);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(right);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      ExprTy {
        sql_type: op_def.ret_ty,
        nullable: left_ty.nullable || right_ty.nullable,
      },
    )?;
    self.canonicalize(node, &op_def.func_name)?;
    Ok(node)
  }
}

/// Resolves the result type of PostgreSQL calendar arithmetic.
///
/// Only `+` and `-` reach here; unsupported pairs fall through to the numeric
/// coercion path so the usual type error is reported.
pub(super) fn temporal_binary_type(op: &str, left: SqlType, right: SqlType) -> Option<SqlType> {
  let add = op == "+";
  let sub = op == "-";
  match (left, right) {
    (SqlType::Date, SqlType::Date) if sub => Some(SqlType::Int4),
    (SqlType::Time, SqlType::Time) if sub => Some(SqlType::Interval),
    (SqlType::Date, SqlType::Timestamp) if sub => Some(SqlType::Interval),
    (SqlType::Timestamp, SqlType::Date) if sub => Some(SqlType::Interval),
    (SqlType::Date, other) if other.is_integer() => Some(SqlType::Date),
    (other, SqlType::Date) if add && other.is_integer() => Some(SqlType::Date),
    (SqlType::Date, SqlType::Interval) => Some(SqlType::Timestamp),
    (SqlType::Interval, SqlType::Date) if add => Some(SqlType::Timestamp),
    (SqlType::Timestamp, SqlType::Timestamp) if sub => Some(SqlType::Interval),
    (SqlType::TimestampTz, SqlType::TimestampTz) if sub => Some(SqlType::Interval),
    (SqlType::Timestamp, SqlType::Interval) => Some(SqlType::Timestamp),
    (SqlType::Interval, SqlType::Timestamp) if add => Some(SqlType::Timestamp),
    (SqlType::TimestampTz, SqlType::Interval) => Some(SqlType::TimestampTz),
    (SqlType::Interval, SqlType::TimestampTz) if add => Some(SqlType::TimestampTz),
    (SqlType::Time, SqlType::Interval) => Some(SqlType::Time),
    (SqlType::Interval, SqlType::Time) if add => Some(SqlType::Time),
    (SqlType::Interval, SqlType::Interval) => Some(SqlType::Interval),
    _ => None,
  }
}
