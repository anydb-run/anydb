//! AST expression to shared IR conversion.

use std::num::NonZeroU32;

use anydb_sql_ir as ir;
use anydb_sql_ir::{BinaryOp, FuncCall, IrExpr, ParamRef, UnaryOp as IrUnaryOp};
use hipstr::LocalHipStr;

use super::{
  convert_ident, convert_name, convert_order_li, convert_stmt_query, convert_type, numeric_literal,
  unsupported,
};
use crate::{Expr, ExprAstId, Literal, Node, NodeList, NumKind, Parsed, UnaryOp};

pub(super) fn convert_expr(parsed: &Parsed<'_>, id: ExprAstId) -> ir::Result<IrExpr> {
  convert_ast_expr(parsed, parsed.arena.expr(id))
}

pub(super) fn convert_ast_expr(parsed: &Parsed<'_>, expr: &Expr<'_>) -> ir::Result<IrExpr> {
  match expr {
    Expr::ColumnRef { field_li, .. } => convert_column_ref(parsed, *field_li),
    Expr::Literal { lit, .. } => convert_literal(lit),
    Expr::Param { id, .. } => {
      let position = NonZeroU32::new(*id).ok_or_else(|| numeric_literal("$0"))?;
      Ok(IrExpr::Param(ParamRef::Positional(position)))
    }
    Expr::NamedParam { name, .. } => Ok(IrExpr::Param(ParamRef::Named(LocalHipStr::from(
      name.as_str().to_owned(),
    )))),
    Expr::Unary { op, expr, .. } => Ok(IrExpr::Unary {
      op: match op {
        UnaryOp::Plus => IrUnaryOp::Plus,
        UnaryOp::Minus => IrUnaryOp::Minus,
        UnaryOp::Not => IrUnaryOp::Not,
        UnaryOp::BitNot => IrUnaryOp::BitNot,
        UnaryOp::Other(_) => return Err(unsupported("prefix operator")),
      },
      expr: Box::new(convert_expr(parsed, *expr)?),
    }),
    Expr::Binary {
      op, left, right, ..
    } => Ok(IrExpr::Binary {
      op: convert_binary_op(op.as_str())?,
      left: Box::new(convert_expr(parsed, *left)?),
      right: Box::new(convert_expr(parsed, *right)?),
    }),
    Expr::IsNull { expr, negated, .. } => Ok(IrExpr::IsNull {
      expr: Box::new(convert_expr(parsed, *expr)?),
      negated: *negated,
    }),
    Expr::IsDistinct {
      expr,
      other,
      negated,
      ..
    } => Ok(IrExpr::Binary {
      op: if *negated {
        BinaryOp::IsNotDistinctFrom
      } else {
        BinaryOp::IsDistinctFrom
      },
      left: Box::new(convert_expr(parsed, *expr)?),
      right: Box::new(convert_expr(parsed, *other)?),
    }),
    Expr::Between {
      expr,
      low,
      high,
      negated,
      symmetric,
      ..
    } => Ok(IrExpr::Between {
      expr: Box::new(convert_expr(parsed, *expr)?),
      low: Box::new(convert_expr(parsed, *low)?),
      high: Box::new(convert_expr(parsed, *high)?),
      negated: *negated,
      symmetric: *symmetric,
    }),
    Expr::InList {
      expr,
      value_li,
      negated,
      ..
    } => {
      let mut item_li = Vec::with_capacity(value_li.len());
      for &item in parsed.arena.list_slice(*value_li) {
        let Node::Expr(item) = parsed.arena.node(item) else {
          continue;
        };
        item_li.push(convert_ast_expr(parsed, item)?);
      }
      Ok(IrExpr::InList {
        expr: Box::new(convert_expr(parsed, *expr)?),
        item_li,
        negated: *negated,
      })
    }
    Expr::Like {
      expr,
      pattern,
      negated,
      case_insensitive,
      escape,
      ..
    } => Ok(IrExpr::Like {
      expr: Box::new(convert_expr(parsed, *expr)?),
      pattern: Box::new(convert_expr(parsed, *pattern)?),
      escape: match escape {
        Some(escape) => Some(Box::new(convert_expr(parsed, *escape)?)),
        None => None,
      },
      negated: *negated,
      case_insensitive: *case_insensitive,
    }),
    Expr::Cast {
      expr, type_name, ..
    } => {
      let Node::Type(ty) = parsed.arena.node(*type_name) else {
        return Err(unsupported("cast type"));
      };
      Ok(IrExpr::Cast {
        expr: Box::new(convert_expr(parsed, *expr)?),
        to: Box::new(convert_type(parsed, ty)),
        implicit: false,
      })
    }
    Expr::Func {
      name,
      arg_li,
      distinct,
      variadic,
      order_li,
      filter,
      over,
      ..
    } => {
      if *variadic || over.is_some() {
        return Err(unsupported("function modifier"));
      }
      let mut arg_li_out = Vec::with_capacity(arg_li.len());
      for &arg in parsed.arena.list_slice(*arg_li) {
        match parsed.arena.node(arg) {
          Node::Expr(arg) => arg_li_out.push(convert_ast_expr(parsed, arg)?),
          Node::NamedArg(arg) => arg_li_out.push(convert_expr(parsed, arg.value)?),
          Node::Star(_) => arg_li_out.push(IrExpr::Star),
          _ => {}
        }
      }
      Ok(IrExpr::FuncCall(Box::new(FuncCall {
        name: convert_name(parsed, *name)?,
        arg_li: arg_li_out,
        distinct: *distinct,
        filter: match filter {
          Some(filter) => Some(Box::new(convert_expr(parsed, *filter)?)),
          None => None,
        },
        order_by_li: convert_order_li(parsed, *order_li)?,
        over: None,
      })))
    }
    Expr::Case {
      operand,
      when_li,
      else_expr,
      ..
    } => {
      let mut out_li = Vec::with_capacity(when_li.len());
      for &when_id in parsed.arena.list_slice(*when_li) {
        let Node::When(when) = parsed.arena.node(when_id) else {
          continue;
        };
        out_li.push(ir::WhenClause {
          when: convert_expr(parsed, when.when)?,
          then: convert_expr(parsed, when.then)?,
        });
      }
      Ok(IrExpr::Case {
        operand: match operand {
          Some(expr) => Some(Box::new(convert_expr(parsed, *expr)?)),
          None => None,
        },
        when_li: out_li,
        else_expr: match else_expr {
          Some(expr) => Some(Box::new(convert_expr(parsed, *expr)?)),
          None => None,
        },
      })
    }
    Expr::Array {
      element_li, query, ..
    } => {
      if query.is_some() {
        return Err(unsupported("ARRAY subquery"));
      }
      let mut elem_li = Vec::with_capacity(element_li.len());
      for &item in parsed.arena.list_slice(*element_li) {
        let Node::Expr(item) = parsed.arena.node(item) else {
          continue;
        };
        elem_li.push(convert_ast_expr(parsed, item)?);
      }
      Ok(IrExpr::Array { elem_li })
    }
    Expr::Row { element_li, .. } => {
      let mut field_li = Vec::with_capacity(element_li.len());
      for &item in parsed.arena.list_slice(*element_li) {
        let Node::Expr(item) = parsed.arena.node(item) else {
          continue;
        };
        field_li.push(convert_ast_expr(parsed, item)?);
      }
      Ok(IrExpr::Row { field_li })
    }
    Expr::Subquery { query, .. } => Ok(IrExpr::Subquery(Box::new(convert_stmt_query(
      parsed, *query,
    )?))),
    Expr::InSubquery {
      expr,
      query,
      negated,
      ..
    } => Ok(IrExpr::InSubquery {
      expr: Box::new(convert_expr(parsed, *expr)?),
      query: Box::new(convert_stmt_query(parsed, *query)?),
      negated: *negated,
    }),
    Expr::Exists { query, negated, .. } => Ok(IrExpr::Exists {
      query: Box::new(convert_stmt_query(parsed, *query)?),
      negated: *negated,
    }),
    Expr::Collate { .. } => Err(unsupported("COLLATE")),
    _ => Err(unsupported("expression")),
  }
}

fn convert_column_ref(parsed: &Parsed<'_>, field_li: NodeList) -> ir::Result<IrExpr> {
  let mut part_li = Vec::with_capacity(field_li.len());
  let mut star = false;
  for &id in parsed.arena.list_slice(field_li) {
    match parsed.arena.node(id) {
      Node::Ident(ident) => part_li.push(convert_ident(ident.as_str(), ident.quoted)),
      Node::Star(_) => star = true,
      _ => {}
    }
  }
  if star {
    if part_li.is_empty() {
      return Ok(IrExpr::Star);
    }
    return Ok(IrExpr::QualifiedStar {
      qualifier_li: part_li,
    });
  }
  let Some(name) = part_li.pop() else {
    return Err(unsupported("column reference"));
  };
  Ok(IrExpr::Column {
    qualifier_li: part_li,
    name,
  })
}

fn convert_literal(lit: &Literal<'_>) -> ir::Result<IrExpr> {
  match lit {
    Literal::Bool(value) => Ok(IrExpr::Bool(*value)),
    Literal::Null => Ok(IrExpr::Null),
    Literal::String { value, .. } => Ok(IrExpr::Text(LocalHipStr::from(value.as_str().to_owned()))),
    Literal::Number { text, kind } => {
      let cleaned = text.replace('_', "");
      let (radix, digits) = match cleaned.get(..2) {
        Some("0x") | Some("0X") => (16, &cleaned[2..]),
        Some("0o") | Some("0O") => (8, &cleaned[2..]),
        Some("0b") | Some("0B") => (2, &cleaned[2..]),
        _ => (10, cleaned.as_str()),
      };
      if *kind == NumKind::Float {
        // PostgreSQL and MariaDB treat fractional literals as exact NUMERIC
        // values; keeping the source text avoids any binary float rounding.
        return Ok(IrExpr::Numeric(LocalHipStr::from(cleaned)));
      }
      if let Ok(value) = i128::from_str_radix(digits, radix) {
        return Ok(IrExpr::Int(value));
      }
      if let Ok(value) = u128::from_str_radix(digits, radix) {
        return Ok(IrExpr::Uint(value));
      }
      Err(numeric_literal(text))
    }
  }
}

/// Maps a parsed operator spelling to the shared infix operator.
fn convert_binary_op(op: &str) -> ir::Result<ir::BinaryOp> {
  Ok(match op {
    "+" => BinaryOp::Add,
    "-" => BinaryOp::Sub,
    "*" => BinaryOp::Mul,
    "/" => BinaryOp::Div,
    "%" => BinaryOp::Rem,
    "||" => BinaryOp::Concat,
    "=" => BinaryOp::Eq,
    "<>" | "!=" => BinaryOp::NotEq,
    "<" => BinaryOp::Lt,
    "<=" => BinaryOp::LtEq,
    ">" => BinaryOp::Gt,
    ">=" => BinaryOp::GtEq,
    "AND" | "and" => BinaryOp::And,
    "OR" | "or" => BinaryOp::Or,
    "&" => BinaryOp::BitAnd,
    "|" => BinaryOp::BitOr,
    "#" => BinaryOp::BitXor,
    _ => return Err(unsupported("infix operator")),
  })
}
