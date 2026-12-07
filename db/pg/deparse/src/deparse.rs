//! AST to PostgreSQL 19 SQL rendering.
//!
//! Every recursive call appends to one [`SqlWriter`], so deparsing a whole
//! view allocates a single output buffer. Infix forms are fully parenthesized
//! and single-part calls to builtin functions are qualified with
//! `pg_catalog.`, which keeps the re-parsed tree semantically identical even
//! when `search_path` changes later.

use core::fmt::Write;

use anydb_base::{LockStrength, LockWait};
use anydb_parser::{
  Alias, AlterActionKind, AlterObject, AlterStmt, AlterTable, CommentStmt, ConflictAction,
  ConflictTarget, Constraint, CreateObject, Distinct, DropBehavior, DropKind, DropStmt, ErrorKind,
  Expr, ExprAstId, FrameBound, FrameClause, FromItem, FromKind, FunctionArg, GroupingSet,
  IndexElem, InsertSource, Join, Limit, Literal, MergeAction, MergeSource, MergeStmt, Node, NodeId,
  NodeList, OrderByItem, SelectCore, SelectStmt, SetExpr, SetOp, Stmt, StmtId, StrKind,
  TableConstraint, TenantAction, TriggerTiming, TruncateStmt, TypeName, UnaryOp, WindowDef, parse,
};
use anydb_sql_ir::{FrameExclusion, FrameUnit, JoinKind, MergeMatch, NullOrder, SortDir};

use crate::{
  Error, Result,
  writer::{
    SqlWriter, quote_ident, write_catalog_name, write_format_type, write_ident, write_literal,
  },
};

/// Builtin functions the deparser schema-qualifies with `pg_catalog.`.
static BUILTIN_FUNC: phf::Set<&'static str> = phf::phf_set! {
  "aclexplode", "array_agg", "array_to_string", "avg", "bool_and", "bool_or", "bytea_output",
  "col_description", "concat", "count", "current_database", "current_schema",
  "current_schemas", "current_setting", "current_tenant", "date_part", "date_trunc", "format",
  "format_type", "generate_series", "generate_subscripts", "has_database_privilege",
  "has_function_privilege", "has_schema_privilege", "has_sequence_privilege",
  "has_table_privilege", "json_agg", "jsonb_agg", "length", "lower", "max", "min", "now",
  "obj_description", "pg_backend_pid", "pg_blocking_pids", "pg_cancel_backend",
  "pg_database_size", "pg_encoding_to_char", "pg_get_constraintdef", "pg_get_expr",
  "pg_get_function_arguments", "pg_get_function_identity_arguments", "pg_get_function_result",
  "pg_get_functiondef", "pg_get_indexdef", "pg_get_keywords", "pg_get_partbounddef",
  "pg_get_partkeydef", "pg_get_ruledef", "pg_get_serial_sequence", "pg_get_statisticsobjdef",
  "pg_get_triggerdef", "pg_get_userbyid", "pg_get_viewdef", "pg_has_role", "pg_indexes_size",
  "pg_is_in_recovery", "pg_is_other_temp_schema", "pg_is_wal_replay_paused", "pg_relation_filenode",
  "pg_relation_is_publishable", "pg_relation_size", "pg_show_all_settings", "pg_size_pretty",
  "pg_table_size", "pg_tablespace_location", "pg_tablespace_size", "pg_terminate_backend",
  "pg_total_relation_size", "pg_typeof", "quote_ident", "quote_literal", "regexp_replace",
  "row_to_json", "set_config", "shobj_description", "split_part", "string_agg", "string_to_array",
  "substring", "sum", "to_char", "to_json", "to_jsonb", "to_regclass", "to_timestamp",
  "unnest", "upper", "version",
};

/// Maximum AST depth the deparser walks before reporting a stack limit.
const MAX_DEPTH: usize = anydb_parser::DEFAULT_MAX_DEPTH as usize;

/// Rejects a tree deeper than [`MAX_DEPTH`].
fn check_depth(depth: usize) -> Result<()> {
  if depth > MAX_DEPTH {
    return Err(Error::DepthLimit);
  }
  Ok(())
}

/// Maps a parser limit failure to `54001` and other failures to `42601`.
pub(crate) fn map_parse(error: anydb_parser::Error) -> Error {
  match error.kind {
    ErrorKind::Limit => Error::DepthLimit,
    _ => Error::Parse(error.to_string()),
  }
}

/// Deparses one expression into fresh SQL text.
pub fn deparse_expr(arena: &anydb_parser::AstArena, id: ExprAstId) -> Result<String> {
  let mut out = SqlWriter::new();
  write_expr(arena, id, &mut out)?;
  Ok(out.finish())
}

/// Deparses one statement into fresh SQL text.
pub fn deparse_stmt(arena: &anydb_parser::AstArena, id: StmtId) -> Result<String> {
  let mut out = SqlWriter::with_capacity(128);
  write_stmt(arena, id, &mut out)?;
  Ok(out.finish())
}

/// Parses `sql` as one statement and deparses it.
pub fn deparse_sql(sql: &str) -> Result<String> {
  let parsed = parse(sql).map_err(map_parse)?;
  let Some(id) = parsed.stmt_li.first().copied() else {
    return Err(Error::Parse(String::from("no statement")));
  };
  deparse_stmt(&parsed.arena, id)
}

/// Parses `sql` as one expression and deparses it.
pub fn deparse_expr_sql(sql: &str) -> Result<String> {
  let (arena, expr) = anydb_parser::parse_expression(sql).map_err(map_parse)?;
  deparse_expr(&arena, expr)
}

/// Deparses one `SELECT` node.
pub fn deparse_select(arena: &anydb_parser::AstArena, select: &SelectStmt) -> Result<String> {
  let mut out = SqlWriter::with_capacity(128);
  write_select(arena, select, &mut out)?;
  Ok(out.finish())
}

// --- expressions -----------------------------------------------------------

/// Appends one expression.
pub fn write_expr(
  arena: &anydb_parser::AstArena,
  id: ExprAstId,
  out: &mut SqlWriter,
) -> Result<()> {
  write_expr_at(arena, id, out, 0)
}

fn write_expr_at(
  arena: &anydb_parser::AstArena,
  id: ExprAstId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let expr = arena.expr(id);
  match expr {
    Expr::ColumnRef { field_li, .. } => {
      if let Some(keyword) = niladic_keyword(arena, *field_li) {
        out.push_str(keyword);
      } else {
        write_name_part_li(arena, *field_li, out);
      }
    }
    Expr::Literal { lit, .. } => write_literal_value(lit, out),
    Expr::Param { id, .. } => {
      let _ = write!(out, "${id}");
    }
    Expr::NamedParam { name, .. } => {
      out.push_char(':');
      out.push_str(name);
    }
    Expr::Unary { op, expr, .. } => {
      out.push_char('(');
      write_unary_op(op, out);
      out.push_char(' ');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Binary {
      op, left, right, ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *left, out, depth.saturating_add(1))?;
      out.push_char(' ');
      out.push_str(op);
      out.push_char(' ');
      write_expr_at(arena, *right, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::IsNull { expr, negated, .. } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(if *negated {
        " IS NOT NULL)"
      } else {
        " IS NULL)"
      });
    }
    Expr::IsBool {
      expr,
      value,
      negated,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(" IS ");
      if *negated {
        out.push_str("NOT ");
      }
      match value {
        Some(true) => out.push_str("TRUE)"),
        Some(false) => out.push_str("FALSE)"),
        None => out.push_str("UNKNOWN)"),
      }
    }
    Expr::IsDistinct {
      expr,
      other,
      negated,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(if *negated {
        " IS NOT DISTINCT FROM "
      } else {
        " IS DISTINCT FROM "
      });
      write_expr_at(arena, *other, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Between {
      expr,
      low,
      high,
      negated,
      symmetric,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" NOT");
      }
      out.push_str(" BETWEEN ");
      if *symmetric {
        out.push_str("SYMMETRIC ");
      }
      write_expr_at(arena, *low, out, depth.saturating_add(1))?;
      out.push_str(" AND ");
      write_expr_at(arena, *high, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::InList {
      expr,
      value_li,
      negated,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" NOT");
      }
      out.push_str(" IN (");
      write_expr_list_at(arena, *value_li, out, depth.saturating_add(1))?;
      out.push_str("))");
    }
    Expr::IsPredicate {
      expr,
      negated,
      kind,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" IS NOT ");
      } else {
        out.push_str(" IS ");
      }
      out.push_str(kind);
      if matches!(kind.as_str(), "nfc" | "nfd" | "nfkc" | "nfkd") {
        out.push_str(" NORMALIZED");
      }
      out.push_char(')');
    }
    Expr::InSubquery {
      expr,
      query,
      negated,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" NOT");
      }
      out.push_str(" IN (");
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_str("))");
    }
    Expr::Quantified {
      expr,
      op,
      all,
      array,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_char(' ');
      out.push_str(op.as_str());
      out.push_str(if *all { " ALL (" } else { " ANY (" });
      write_expr_at(arena, *array, out, depth.saturating_add(1))?;
      out.push_str("))");
    }
    Expr::Like {
      expr,
      pattern,
      negated,
      case_insensitive,
      escape,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" NOT");
      }
      out.push_str(if *case_insensitive {
        " ILIKE "
      } else {
        " LIKE "
      });
      write_expr_at(arena, *pattern, out, depth.saturating_add(1))?;
      write_escape_at(arena, *escape, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Similar {
      expr,
      pattern,
      negated,
      escape,
      ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      if *negated {
        out.push_str(" NOT");
      }
      out.push_str(" SIMILAR TO ");
      write_expr_at(arena, *pattern, out, depth.saturating_add(1))?;
      write_escape_at(arena, *escape, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Cast {
      expr, type_name, ..
    } => {
      out.push_str("CAST(");
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(" AS ");
      write_type_node_at(arena, *type_name, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Subscript {
      expr,
      lower,
      upper,
      is_slice,
      ..
    } => {
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_char('[');
      if let Some(lower) = lower {
        write_expr_at(arena, *lower, out, depth.saturating_add(1))?;
      }
      if *is_slice {
        out.push_char(':');
        if let Some(upper) = upper {
          write_expr_at(arena, *upper, out, depth.saturating_add(1))?;
        }
      }
      out.push_char(']');
    }
    Expr::Field {
      expr, field, star, ..
    } => {
      write_field_receiver_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_char('.');
      if *star {
        out.push_char('*');
      } else {
        write_ident(&mut out.out, field);
      }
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
      if !*distinct
        && !*variadic
        && order_li.is_empty()
        && filter.is_none()
        && over.is_none()
        && write_special_func_at(arena, *name, *arg_li, out, depth.saturating_add(1))?
      {
        return Ok(());
      }
      write_func_name(arena, *name, out);
      out.push_char('(');
      if *distinct {
        out.push_str("DISTINCT ");
      }
      write_func_arg_li_at(arena, *arg_li, *variadic, out, depth.saturating_add(1))?;
      if !order_li.is_empty() {
        out.push_str(" ORDER BY ");
        write_order_list_at(arena, *order_li, out, depth.saturating_add(1))?;
      }
      out.push_char(')');
      if let Some(filter) = filter {
        out.push_str(" FILTER (WHERE ");
        write_expr_at(arena, *filter, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      if let Some(over) = over {
        out.push_str(" OVER ");
        write_window_node_at(arena, *over, out, depth.saturating_add(1))?;
      }
    }
    Expr::Case {
      operand,
      when_li,
      else_expr,
      ..
    } => {
      out.push_str("CASE");
      if let Some(operand) = operand {
        out.push_char(' ');
        write_expr_at(arena, *operand, out, depth.saturating_add(1))?;
      }
      for when_id in arena.list_slice(*when_li) {
        if let Node::When(when) = arena.node(*when_id) {
          out.push_str(" WHEN ");
          write_expr_at(arena, when.when, out, depth.saturating_add(1))?;
          out.push_str(" THEN ");
          write_expr_at(arena, when.then, out, depth.saturating_add(1))?;
        }
      }
      if let Some(else_expr) = else_expr {
        out.push_str(" ELSE ");
        write_expr_at(arena, *else_expr, out, depth.saturating_add(1))?;
      }
      out.push_str(" END");
    }
    Expr::Array {
      element_li, query, ..
    } => {
      if let Some(query) = query {
        out.push_str("ARRAY(");
        write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
        out.push_char(')');
      } else {
        out.push_str("ARRAY[");
        write_expr_list_at(arena, *element_li, out, depth.saturating_add(1))?;
        out.push_char(']');
      }
    }
    Expr::Row { element_li, .. } => {
      out.push_str("ROW(");
      write_expr_list_at(arena, *element_li, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Subquery { query, .. } => {
      out.push_char('(');
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Exists { query, negated, .. } => {
      if *negated {
        out.push_str("NOT ");
      }
      out.push_str("EXISTS (");
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Expr::Collate {
      expr, collation, ..
    } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(" COLLATE ");
      write_name_part_li(arena, *collation, out);
      out.push_char(')');
    }
    Expr::AtTimeZone { expr, zone, .. } => {
      out.push_char('(');
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      match zone {
        Some(zone) => {
          out.push_str(" AT TIME ZONE ");
          write_expr_at(arena, *zone, out, depth.saturating_add(1))?;
        }
        None => out.push_str(" AT LOCAL"),
      }
      out.push_char(')');
    }
    Expr::Default { .. } => out.push_str("DEFAULT"),
  }
  Ok(())
}

/// Writes the receiver of a field selection, parenthesizing composite forms.
fn write_field_receiver_at(
  arena: &anydb_parser::AstArena,
  id: ExprAstId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let needs_paren = matches!(
    arena.expr(id),
    Expr::Cast { .. }
      | Expr::Row { .. }
      | Expr::Func { .. }
      | Expr::Case { .. }
      | Expr::Param { .. }
      | Expr::Array { .. }
  );
  if needs_paren {
    out.push_char('(');
    write_expr_at(arena, id, out, depth.saturating_add(1))?;
    out.push_char(')');
  } else {
    write_expr_at(arena, id, out, depth.saturating_add(1))?;
  }
  Ok(())
}

fn write_escape_at(
  arena: &anydb_parser::AstArena,
  escape: Option<ExprAstId>,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if let Some(escape) = escape {
    out.push_str(" ESCAPE ");
    write_expr_at(arena, escape, out, depth.saturating_add(1))?;
  }
  Ok(())
}

/// Niladic SQL value keywords that must stay unquoted and upper-case.
fn niladic_keyword(arena: &anydb_parser::AstArena, list: NodeList) -> Option<&'static str> {
  let node_li = arena.list_slice(list);
  let [id] = node_li else {
    return None;
  };
  let Node::Ident(ident) = arena.node(*id) else {
    return None;
  };
  if ident.quoted {
    return None;
  }
  Some(match ident.as_str() {
    "current_timestamp" => "CURRENT_TIMESTAMP",
    "current_date" => "CURRENT_DATE",
    "current_time" => "CURRENT_TIME",
    "localtime" => "LOCALTIME",
    "localtimestamp" => "LOCALTIMESTAMP",
    "current_user" => "CURRENT_USER",
    "session_user" => "SESSION_USER",
    "user" => "USER",
    "current_catalog" => "CURRENT_CATALOG",
    "current_schema" => "CURRENT_SCHEMA",
    "current_role" => "CURRENT_ROLE",
    "system_user" => "SYSTEM_USER",
    _ => return None,
  })
}

/// Keyword-separated function forms that must not use comma arguments.
#[derive(Clone, Copy)]
enum SpecialCall {
  Extract,
  Position,
  Overlay,
  Trim,
}

fn special_call(arena: &anydb_parser::AstArena, name: NodeList) -> Option<SpecialCall> {
  let node_li = arena.list_slice(name);
  let id = *node_li.last()?;
  let Node::Ident(ident) = arena.node(id) else {
    return None;
  };
  if ident.quoted {
    return None;
  }
  Some(match ident.as_str() {
    "extract" => SpecialCall::Extract,
    "position" => SpecialCall::Position,
    "overlay" => SpecialCall::Overlay,
    "trim" => SpecialCall::Trim,
    _ => return None,
  })
}

/// Writes `EXTRACT(year FROM ts)` and friends; returns whether it handled the call.
fn write_special_func_at(
  arena: &anydb_parser::AstArena,
  name: NodeList,
  arg_li: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<bool> {
  check_depth(depth)?;
  let Some(call) = special_call(arena, name) else {
    return Ok(false);
  };
  let arg_slice = arena.list_slice(arg_li);
  match call {
    SpecialCall::Extract if arg_slice.len() == 2 => {
      out.push_str("EXTRACT(");
      write_extract_field_at(arena, arg_slice[0], out, depth.saturating_add(1))?;
      out.push_str(" FROM ");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[1].0),
        out,
        depth.saturating_add(1),
      )?;
      out.push_char(')');
      Ok(true)
    }
    SpecialCall::Position if arg_slice.len() == 2 => {
      out.push_str("POSITION(");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[0].0),
        out,
        depth.saturating_add(1),
      )?;
      out.push_str(" IN ");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[1].0),
        out,
        depth.saturating_add(1),
      )?;
      out.push_char(')');
      Ok(true)
    }
    SpecialCall::Overlay if (3..=4).contains(&arg_slice.len()) => {
      out.push_str("OVERLAY(");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[0].0),
        out,
        depth.saturating_add(1),
      )?;
      out.push_str(" PLACING ");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[1].0),
        out,
        depth.saturating_add(1),
      )?;
      out.push_str(" FROM ");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[2].0),
        out,
        depth.saturating_add(1),
      )?;
      if let Some(id) = arg_slice.get(3) {
        out.push_str(" FOR ");
        write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?;
      }
      out.push_char(')');
      Ok(true)
    }
    SpecialCall::Trim if !arg_slice.is_empty() && arg_slice.len() <= 2 => {
      out.push_str("TRIM(");
      write_expr_at(
        arena,
        ExprAstId(arg_slice[0].0),
        out,
        depth.saturating_add(1),
      )?;
      if let Some(id) = arg_slice.get(1) {
        out.push_str(" FROM ");
        write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?;
      }
      out.push_char(')');
      Ok(true)
    }
    _ => Ok(false),
  }
}

fn write_extract_field_at(
  arena: &anydb_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if let Node::Expr(Expr::Literal {
    lit: Literal::String { value, .. },
    ..
  }) = arena.node(id)
  {
    out.push_str(value.as_str());
  } else {
    write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?;
  }
  Ok(())
}

/// Writes a function argument list, prefixing the last argument with `VARIADIC`.
fn write_func_arg_li_at(
  arena: &anydb_parser::AstArena,
  list: NodeList,
  variadic: bool,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let arg_slice = arena.list_slice(list);
  let last = arg_slice.len().saturating_sub(1);
  for (index, id) in arg_slice.iter().enumerate() {
    if index != 0 {
      out.push_str(", ");
    }
    if variadic && index == last {
      out.push_str("VARIADIC ");
    }
    match arena.node(*id) {
      Node::Star(_) => out.push_char('*'),
      Node::Expr(_) => write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?,
      _ => write_name_part(arena, *id, out),
    }
  }
  Ok(())
}

fn write_unary_op(op: &UnaryOp, out: &mut SqlWriter) {
  match op {
    UnaryOp::Plus => out.push_char('+'),
    UnaryOp::Minus => out.push_char('-'),
    UnaryOp::Not => out.push_str("NOT"),
    UnaryOp::BitNot => out.push_char('~'),
    UnaryOp::Other(text) => out.push_str(text),
  }
}

fn write_literal_value(lit: &Literal, out: &mut SqlWriter) {
  match lit {
    Literal::Number { text, .. } => out.push_str(text),
    Literal::String { value, kind } => match kind {
      StrKind::Bit => {
        out.push_str("B'");
        out.push_str(value.as_str());
        out.push_char('\'');
      }
      StrKind::Hex => {
        out.push_str("X'");
        out.push_str(value.as_str());
        out.push_char('\'');
      }
      StrKind::Standard | StrKind::Escape | StrKind::Unicode => {
        write_literal(&mut out.out, value);
      }
    },
    Literal::Bool(true) => out.push_str("TRUE"),
    Literal::Bool(false) => out.push_str("FALSE"),
    Literal::Null => out.push_str("NULL"),
  }
}

// --- names and types -------------------------------------------------------

fn write_name_part_li(arena: &anydb_parser::AstArena, list: NodeList, out: &mut SqlWriter) {
  let mut first = true;
  for id in arena.list_slice(list) {
    if !first {
      out.push_char('.');
    }
    first = false;
    write_name_part(arena, *id, out);
  }
}

fn write_name_part(arena: &anydb_parser::AstArena, id: NodeId, out: &mut SqlWriter) {
  match arena.node(id) {
    Node::Ident(ident) => out.ident(ident.as_str()),
    Node::Star(_) => out.push_char('*'),
    Node::Name { part_li, .. } => write_name_part_li(arena, *part_li, out),
    _ => out.push_char('*'),
  }
}

fn write_func_name(arena: &anydb_parser::AstArena, list: NodeList, out: &mut SqlWriter) {
  let part_li = arena.list_slice(list);
  let Some(single) = (part_li.len() == 1).then(|| *part_li.first().unwrap_or(&NodeId(0))) else {
    write_name_part_li(arena, list, out);
    return;
  };
  let Node::Ident(ident) = arena.node(single) else {
    write_name_part_li(arena, list, out);
    return;
  };
  if ident.quoted {
    out.ident(ident.as_str());
    return;
  }
  let text = ident.as_str();
  if BUILTIN_FUNC.contains(text) {
    write_catalog_name(out, text);
    return;
  }
  let Some(canonical) = BUILTIN_FUNC
    .iter()
    .find(|name| name.eq_ignore_ascii_case(text))
  else {
    out.ident(text);
    return;
  };
  write_catalog_name(out, canonical);
}

fn write_type_node_at(
  arena: &anydb_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let Node::Type(ty) = arena.node(id) else {
    out.push_str("unknown");
    return Ok(());
  };
  write_type_at(arena, ty, out, depth.saturating_add(1))
}

/// Appends a parsed type name.
pub fn write_type(
  arena: &anydb_parser::AstArena,
  ty: &TypeName,
  out: &mut SqlWriter,
) -> Result<()> {
  write_type_at(arena, ty, out, 0)
}

fn write_type_at(
  arena: &anydb_parser::AstArena,
  ty: &TypeName,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if let Some(builtin) = ty.builtin {
    let typmod = normalize_typmod(arena, builtin, ty.typmod_li);
    write_format_type(&mut out.out, builtin, typmod);
  } else {
    write_name_part_li(arena, ty.name, out);
    if !ty.typmod_li.is_empty() {
      out.push_char('(');
      let mut first = true;
      for id in arena.list_slice(ty.typmod_li) {
        let Node::Expr(_) = arena.node(*id) else {
          continue;
        };
        if !first {
          out.push_str(", ");
        }
        first = false;
        if let Node::Expr(Expr::Literal {
          lit: Literal::Number { text, .. },
          ..
        }) = arena.node(*id)
        {
          out.push_str(text);
        } else {
          write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?;
        }
      }
      out.push_char(')');
    }
  }
  for _ in 0..ty.array_dim {
    out.push_str("[]");
  }
  Ok(())
}

/// Converts parsed type modifiers to PostgreSQL's internal typmod encoding.
fn normalize_typmod(
  arena: &anydb_parser::AstArena,
  builtin: anydb_base::SqlType,
  list: NodeList,
) -> i32 {
  use anydb_base::SqlType;
  let mut iter = arena.list_slice(list).iter().filter_map(|id| {
    let Node::Expr(expr) = arena.node(*id) else {
      return None;
    };
    let Expr::Literal {
      lit: Literal::Number { text, .. },
      ..
    } = expr
    else {
      return None;
    };
    text.parse::<i32>().ok()
  });
  let Some(first) = iter.next() else {
    return -1;
  };
  match builtin {
    SqlType::Varchar | SqlType::Bpchar => first.saturating_add(4),
    // Bit lengths carry the length directly, without `VARHDRSZ`.
    SqlType::Bit | SqlType::VarBit => first,
    SqlType::Numeric => {
      let scale = iter.next().unwrap_or(0);
      ((first << 16) | (scale & 0xFFFF)).saturating_add(4)
    }
    _ => first,
  }
}

// --- statements ------------------------------------------------------------

/// Appends one statement.
pub fn write_stmt(arena: &anydb_parser::AstArena, id: StmtId, out: &mut SqlWriter) -> Result<()> {
  write_stmt_at(arena, id, out, 0)
}

fn write_stmt_at(
  arena: &anydb_parser::AstArena,
  id: StmtId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match arena.stmt(id) {
    Stmt::Select(select) => {
      write_select_at(arena, select, out, depth.saturating_add(1))?;
      Ok(())
    }
    Stmt::Insert(insert) => {
      write_with_at(arena, insert.with.as_ref(), out, depth.saturating_add(1))?;
      out.push_str("INSERT INTO ");
      write_name_part_li(arena, insert.relation, out);
      write_alias(arena, insert.alias.as_ref(), out);
      if !insert.column_li.is_empty() {
        out.push_char('(');
        write_expr_list_at(arena, insert.column_li, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      out.push_char(' ');
      match &insert.source {
        InsertSource::Values(row_li) => {
          out.push_str("VALUES ");
          for (index, row_id) in arena.list_slice(*row_li).iter().enumerate() {
            if index != 0 {
              out.push_str(", ");
            }
            write_values_row_at(arena, *row_id, out, depth.saturating_add(1))?;
          }
        }
        InsertSource::Query(query) => write_stmt_at(arena, *query, out, depth.saturating_add(1))?,
        InsertSource::DefaultValues => out.push_str("DEFAULT VALUES"),
      }
      if let Some(on_conflict) = &insert.on_conflict {
        out.push_str(" ON CONFLICT");
        match &on_conflict.target {
          ConflictTarget::None => {}
          ConflictTarget::Column(list) => {
            out.push_str(" (");
            let mut first = true;
            for id in arena.list_slice(*list) {
              if !first {
                out.push_str(", ");
              }
              first = false;
              if let Node::IndexElem(elem) = arena.node(*id) {
                write_index_elem_at(arena, elem, out, depth.saturating_add(1))?;
              }
            }
            out.push_char(')');
          }
          ConflictTarget::Constraint(list) => {
            out.push_str(" ON CONSTRAINT ");
            write_name_part_li(arena, *list, out);
          }
        }
        if let Some(where_clause) = on_conflict.where_clause {
          out.push_str(" WHERE ");
          write_expr_at(arena, where_clause, out, depth.saturating_add(1))?;
        }
        match &on_conflict.action {
          ConflictAction::Nothing => out.push_str(" DO NOTHING"),
          ConflictAction::Update {
            set_li,
            where_clause,
          } => {
            out.push_str(" DO UPDATE SET ");
            write_assign_list_at(arena, *set_li, out, depth.saturating_add(1))?;
            if let Some(where_clause) = where_clause {
              out.push_str(" WHERE ");
              write_expr_at(arena, *where_clause, out, depth.saturating_add(1))?;
            }
          }
          ConflictAction::Select {
            lock_mode,
            where_clause,
          } => {
            out.push_str(" DO SELECT");
            if let Some(strength) = lock_mode {
              out.push_str(" FOR ");
              out.push_str(lock_strength_text(*strength));
            }
            if let Some(where_clause) = where_clause {
              out.push_str(" WHERE ");
              write_expr_at(arena, *where_clause, out, depth.saturating_add(1))?;
            }
          }
        }
      }
      write_returning_at(
        arena,
        insert.returning_li,
        insert.returning.as_ref(),
        out,
        depth.saturating_add(1),
      )?;
      Ok(())
    }
    Stmt::Update(update) => {
      write_with_at(arena, update.with.as_ref(), out, depth.saturating_add(1))?;
      out.push_str("UPDATE ");
      write_name_part_li(arena, update.relation, out);
      write_alias(arena, update.alias.as_ref(), out);
      out.push_str(" SET ");
      write_assign_list_at(arena, update.set_li, out, depth.saturating_add(1))?;
      if !update.from_li.is_empty() {
        out.push_str(" FROM ");
        write_from_list_at(arena, update.from_li, out, depth.saturating_add(1))?;
      }
      if let Some(where_clause) = update.where_clause {
        out.push_str(" WHERE ");
        write_expr_at(arena, where_clause, out, depth.saturating_add(1))?;
      }
      write_returning_at(
        arena,
        update.returning_li,
        update.returning.as_ref(),
        out,
        depth.saturating_add(1),
      )?;
      Ok(())
    }
    Stmt::Delete(delete) => {
      write_with_at(arena, delete.with.as_ref(), out, depth.saturating_add(1))?;
      out.push_str("DELETE FROM ");
      write_name_part_li(arena, delete.relation, out);
      write_alias(arena, delete.alias.as_ref(), out);
      if !delete.using_li.is_empty() {
        out.push_str(" USING ");
        write_from_list_at(arena, delete.using_li, out, depth.saturating_add(1))?;
      }
      if let Some(where_clause) = delete.where_clause {
        out.push_str(" WHERE ");
        write_expr_at(arena, where_clause, out, depth.saturating_add(1))?;
      }
      write_returning_at(
        arena,
        delete.returning_li,
        delete.returning.as_ref(),
        out,
        depth.saturating_add(1),
      )?;
      Ok(())
    }
    Stmt::Merge(merge) => write_merge_at(arena, merge, out, depth.saturating_add(1)),
    Stmt::Create(create) => write_create_at(&create.object, arena, out, depth.saturating_add(1)),
    Stmt::Alter(alter) => write_alter_at(arena, alter, out, depth.saturating_add(1)),
    Stmt::Drop(drop) => write_drop(arena, drop, out),
    Stmt::Truncate(truncate) => {
      write_truncate(arena, truncate, out);
      Ok(())
    }
    Stmt::Comment(comment) => write_comment_at(arena, comment, out, depth.saturating_add(1)),
    Stmt::Explain(explain) => {
      out.push_str("EXPLAIN ");
      write_stmt_at(arena, explain.query, out, depth.saturating_add(1))
    }
    _ => write_generic_stmt(arena, id, out),
  }
}

fn write_comma_name_li(arena: &anydb_parser::AstArena, list: NodeList, out: &mut SqlWriter) {
  let mut first = true;
  for id in arena.list_slice(list) {
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_name_part(arena, *id, out);
  }
}

/// `INSERT OR UPDATE` style trigger events are keywords, never identifiers.
fn write_trigger_event_li(arena: &anydb_parser::AstArena, list: NodeList, out: &mut SqlWriter) {
  let mut first = true;
  for id in arena.list_slice(list) {
    if !first {
      out.push_str(" OR ");
    }
    first = false;
    let Node::Ident(ident) = arena.node(*id) else {
      continue;
    };
    out.push_str(match ident.as_str() {
      "insert" => "INSERT",
      "update" => "UPDATE",
      "delete" => "DELETE",
      "truncate" => "TRUNCATE",
      other => other,
    });
  }
}

fn write_merge_at(
  arena: &anydb_parser::AstArena,
  merge: &MergeStmt<'_>,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  write_with_at(arena, merge.with.as_ref(), out, depth.saturating_add(1))?;
  out.push_str("MERGE INTO ");
  write_name_part_li(arena, merge.target, out);
  write_alias(arena, merge.target_alias.as_ref(), out);
  out.push_str(" USING ");
  match &merge.source {
    MergeSource::Relation(list) => write_name_part_li(arena, *list, out),
    MergeSource::Item(id) => {
      if let Node::From(item) = arena.node(*id) {
        write_from_item_at(arena, item, out, depth.saturating_add(1))?;
      }
    }
    MergeSource::Query(query) => {
      out.push_char('(');
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
  }
  write_alias(arena, merge.source_alias.as_ref(), out);
  out.push_str(" ON ");
  write_expr_at(arena, merge.on, out, depth.saturating_add(1))?;
  for id in arena.list_slice(merge.when_li) {
    let Node::MergeWhen(when) = arena.node(*id) else {
      continue;
    };
    out.push_str(match when.matched {
      MergeMatch::Matched => " WHEN MATCHED",
      MergeMatch::NotMatchedByTarget => " WHEN NOT MATCHED",
      MergeMatch::NotMatchedBySource => " WHEN NOT MATCHED BY SOURCE",
    });
    if let Some(condition) = when.condition {
      out.push_str(" AND ");
      write_expr_at(arena, condition, out, depth.saturating_add(1))?;
    }
    out.push_str(" THEN ");
    match &when.action {
      MergeAction::Update(set_li) => {
        out.push_str("UPDATE SET ");
        write_assign_list_at(arena, *set_li, out, depth.saturating_add(1))?;
      }
      MergeAction::Delete => out.push_str("DELETE"),
      MergeAction::Insert {
        column_li,
        value_li,
        default_values,
      } => {
        out.push_str("INSERT");
        if !column_li.is_empty() {
          out.push_str(" (");
          write_expr_list_at(arena, *column_li, out, depth.saturating_add(1))?;
          out.push_char(')');
        }
        if *default_values {
          out.push_str(" DEFAULT VALUES");
        } else {
          out.push_str(" VALUES (");
          write_expr_list_at(arena, *value_li, out, depth.saturating_add(1))?;
          out.push_char(')');
        }
      }
      MergeAction::DoNothing => out.push_str("DO NOTHING"),
    }
  }
  write_returning_at(
    arena,
    merge.returning_li,
    merge.returning.as_ref(),
    out,
    depth.saturating_add(1),
  )?;
  Ok(())
}

fn write_alter_at(
  arena: &anydb_parser::AstArena,
  alter: &AlterStmt,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str("ALTER ");
  match &alter.object {
    AlterObject::Table(table) => write_alter_table_like_at(
      "TABLE",
      alter.if_exists,
      table,
      arena,
      out,
      depth.saturating_add(1),
    ),
    AlterObject::Index(table) => write_alter_table_like_at(
      "INDEX",
      alter.if_exists,
      table,
      arena,
      out,
      depth.saturating_add(1),
    ),
    AlterObject::View(table) => write_alter_table_like_at(
      "VIEW",
      alter.if_exists,
      table,
      arena,
      out,
      depth.saturating_add(1),
    ),
    AlterObject::Sequence(table) => write_alter_table_like_at(
      "SEQUENCE",
      alter.if_exists,
      table,
      arena,
      out,
      depth.saturating_add(1),
    ),
    AlterObject::Type(table) => write_alter_table_like_at(
      "TYPE",
      alter.if_exists,
      table,
      arena,
      out,
      depth.saturating_add(1),
    ),
    AlterObject::Schema(schema) => {
      out.push_str("SCHEMA ");
      write_name_part_li(arena, schema.name, out);
      Ok(())
    }
    AlterObject::Database(db) => {
      out.push_str("DATABASE ");
      write_name_part_li(arena, db.name, out);
      Ok(())
    }
    AlterObject::Tenant(tenant) => {
      out.push_str("TENANT ");
      write_name_part_li(arena, tenant.name, out);
      match tenant.action {
        TenantAction::Rename => {
          out.push_str(" RENAME TO ");
          if let Some(new_name) = tenant.new_name {
            write_name_part_li(arena, new_name, out);
          }
          Ok(())
        }
        TenantAction::Set | TenantAction::Generic => Err(Error::Parse(String::from(
          "unsupported alter tenant action",
        ))),
      }
    }
    _ => Err(Error::Parse(String::from("unsupported alter object"))),
  }
}

fn write_alter_table_like_at(
  kind: &str,
  if_exists: bool,
  table: &AlterTable,
  arena: &anydb_parser::AstArena,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str(kind);
  out.push_char(' ');
  if if_exists {
    out.push_str("IF EXISTS ");
  }
  write_name_part_li(arena, table.name, out);
  let mut first = true;
  for id in arena.list_slice(table.action_li) {
    let Node::AlterAction(action) = arena.node(*id) else {
      continue;
    };
    out.push_str(if first { " " } else { ", " });
    first = false;
    match action.kind {
      AlterActionKind::AddColumn => {
        let Some(def_id) = action.definition else {
          return Err(Error::Parse(String::from("missing column definition")));
        };
        let Node::Column(column) = arena.node(def_id) else {
          return Err(Error::Parse(String::from("invalid column definition")));
        };
        out.push_str("ADD COLUMN ");
        write_column_def_at(arena, column, out, depth.saturating_add(1))?;
      }
      AlterActionKind::DropColumn => {
        out.push_str("DROP COLUMN ");
        write_name_part_li(arena, action.name, out);
      }
      AlterActionKind::AlterColumn => {
        out.push_str("ALTER COLUMN ");
        write_name_part_li(arena, action.name, out);
      }
      AlterActionKind::AddConstraint => {
        let Some(def_id) = action.definition else {
          return Err(Error::Parse(String::from("missing constraint definition")));
        };
        let Node::TableConstraint(constraint) = arena.node(def_id) else {
          return Err(Error::Parse(String::from("invalid constraint definition")));
        };
        out.push_str("ADD ");
        write_table_constraint_at(arena, constraint, out, depth.saturating_add(1))?;
      }
      AlterActionKind::DropConstraint => {
        out.push_str("DROP CONSTRAINT ");
        write_name_part_li(arena, action.name, out);
      }
      _ => return Err(Error::Parse(String::from("unsupported alter table action"))),
    }
  }
  Ok(())
}

fn write_drop(arena: &anydb_parser::AstArena, drop: &DropStmt, out: &mut SqlWriter) -> Result<()> {
  let kind = match drop.kind {
    DropKind::Tenant => "TENANT",
    DropKind::Database => "DATABASE",
    DropKind::Schema => "SCHEMA",
    DropKind::Table => "TABLE",
    DropKind::Index => "INDEX",
    DropKind::View => "VIEW",
    DropKind::MaterializedView => "MATERIALIZED VIEW",
    DropKind::Sequence => "SEQUENCE",
    DropKind::Type => "TYPE",
    DropKind::Domain => "DOMAIN",
    DropKind::Role => "ROLE",
    DropKind::Policy => "POLICY",
    DropKind::Trigger => "TRIGGER",
    DropKind::Function => "FUNCTION",
    DropKind::Publication => "PUBLICATION",
    DropKind::Subscription => "SUBSCRIPTION",
    DropKind::Extension => "EXTENSION",
    DropKind::Generic => return Err(Error::Parse(String::from("unsupported drop object"))),
  };
  out.push_str("DROP ");
  out.push_str(kind);
  if drop.if_exists {
    out.push_str(" IF EXISTS");
  }
  out.push_char(' ');
  if matches!(drop.kind, DropKind::Trigger | DropKind::Policy) {
    // `DROP TRIGGER trig ON tbl` / `DROP POLICY p ON tbl`.
    let name_li = arena.list_slice(drop.name_li);
    if let [name, table] = name_li {
      write_name_part(arena, *name, out);
      out.push_str(" ON ");
      write_name_part(arena, *table, out);
    } else {
      write_comma_name_li(arena, drop.name_li, out);
    }
  } else {
    write_comma_name_li(arena, drop.name_li, out);
  }
  match drop.behavior {
    Some(DropBehavior::Cascade) => out.push_str(" CASCADE"),
    Some(DropBehavior::Restrict) => out.push_str(" RESTRICT"),
    None => {}
  }
  Ok(())
}

fn write_truncate(arena: &anydb_parser::AstArena, truncate: &TruncateStmt, out: &mut SqlWriter) {
  out.push_str("TRUNCATE ");
  write_comma_name_li(arena, truncate.table_li, out);
  if truncate.restart_identity {
    out.push_str(" RESTART IDENTITY");
  }
  if truncate.cascade {
    out.push_str(" CASCADE");
  }
}

fn write_comment_at(
  arena: &anydb_parser::AstArena,
  comment: &CommentStmt,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if comment.kind.is_empty() || comment.object.is_empty() {
    return Err(Error::Parse(String::from("incomplete comment target")));
  }
  out.push_str("COMMENT ON ");
  for (index, id) in arena.list_slice(comment.kind).iter().enumerate() {
    if index != 0 {
      out.push_char(' ');
    }
    // `TABLE`, `COLUMN`, ... are keywords, not identifiers.
    if let Node::Ident(ident) = arena.node(*id) {
      out.push_str(ident.as_str());
    } else {
      write_name_part(arena, *id, out);
    }
  }
  out.push_char(' ');
  write_name_part_li(arena, comment.object, out);
  out.push_str(" IS ");
  match comment.comment {
    Some(expr) => write_expr_at(arena, expr, out, depth.saturating_add(1))?,
    None => out.push_str("NULL"),
  }
  Ok(())
}

fn write_generic_stmt(
  _arena: &anydb_parser::AstArena,
  _id: StmtId,
  _out: &mut SqlWriter,
) -> Result<()> {
  Err(Error::Parse(String::from("unsupported statement family")))
}

fn write_create_at(
  object: &CreateObject,
  arena: &anydb_parser::AstArena,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match object {
    CreateObject::View(view) => {
      out.push_str("CREATE ");
      if view.materialized {
        out.push_str("MATERIALIZED ");
      }
      out.push_str("VIEW ");
      if view.if_not_exists {
        out.push_str("IF NOT EXISTS ");
      }
      write_name_part_li(arena, view.name, out);
      if !view.column_li.is_empty() {
        out.push_char('(');
        write_comma_name_li(arena, view.column_li, out);
        out.push_char(')');
      }
      out.push_str(" AS ");
      match view.query {
        Some(query) => write_stmt_at(arena, query, out, depth.saturating_add(1)),
        None => Err(Error::Parse(String::from("view without query"))),
      }
    }
    CreateObject::Table(table) => {
      out.push_str("CREATE ");
      if table.temporary {
        out.push_str("TEMPORARY ");
      }
      if table.unlogged {
        out.push_str("UNLOGGED ");
      }
      out.push_str("TABLE ");
      if table.if_not_exists {
        out.push_str("IF NOT EXISTS ");
      }
      write_name_part_li(arena, table.name, out);
      if !table.element_li.is_empty() {
        out.push_str(" (");
        let mut first = true;
        for id in arena.list_slice(table.element_li) {
          if !first {
            out.push_str(", ");
          }
          first = false;
          match arena.node(*id) {
            Node::Column(column) => {
              write_column_def_at(arena, column, out, depth.saturating_add(1))?
            }
            Node::TableConstraint(constraint) => {
              write_table_constraint_at(arena, constraint, out, depth.saturating_add(1))?
            }
            _ => {}
          }
        }
        out.push_char(')');
      }
      if let Some(query) = table.query {
        out.push_str(" AS ");
        return write_stmt_at(arena, query, out, depth.saturating_add(1));
      }
      Ok(())
    }
    CreateObject::Index(index) => write_index_def_at(index, arena, out, depth.saturating_add(1)),
    CreateObject::Trigger(trigger) => {
      out.push_str("CREATE TRIGGER ");
      write_name_part_li(arena, trigger.name, out);
      if let Some(timing) = trigger.timing {
        out.push_char(' ');
        out.push_str(match timing {
          TriggerTiming::Before => "BEFORE",
          TriggerTiming::After => "AFTER",
          TriggerTiming::InsteadOf => "INSTEAD OF",
        });
      }
      out.push_char(' ');
      write_trigger_event_li(arena, trigger.event_li, out);
      out.push_str(" ON ");
      write_name_part_li(arena, trigger.table, out);
      if trigger.for_each_row {
        out.push_str(" FOR EACH ROW");
      }
      if let Some(when) = trigger.when {
        out.push_str(" WHEN (");
        write_expr_at(arena, when, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      out.push_str(" EXECUTE FUNCTION ");
      write_name_part_li(arena, trigger.function, out);
      out.push_str("()");
      Ok(())
    }
    CreateObject::Function(func) => {
      write_function_def_at(func, arena, out, depth.saturating_add(1))
    }
    CreateObject::Sequence(seq) => {
      out.push_str("CREATE SEQUENCE ");
      if seq.if_not_exists {
        out.push_str("IF NOT EXISTS ");
      }
      write_name_part_li(arena, seq.name, out);
      Ok(())
    }
    CreateObject::Schema(schema) => {
      out.push_str("CREATE SCHEMA ");
      if schema.if_not_exists {
        out.push_str("IF NOT EXISTS ");
      }
      if !schema.authorization.is_empty() {
        out.push_str("AUTHORIZATION ");
        write_name_part_li(arena, schema.authorization, out);
        return Ok(());
      }
      write_name_part_li(arena, schema.name, out);
      Ok(())
    }
    CreateObject::Generic(_) | CreateObject::Type(_) | CreateObject::Role(_) => {
      Err(Error::Parse(String::from("unsupported create object")))
    }
    _ => Err(Error::Parse(String::from("unsupported create object"))),
  }
}

fn write_values_row_at(
  arena: &anydb_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match arena.node(id) {
    Node::Expr(Expr::Row { element_li, .. }) => {
      out.push_char('(');
      write_expr_list_at(arena, *element_li, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Node::Expr(_) => write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?,
    Node::Star(_) => out.push_char('*'),
    _ => {}
  }
  Ok(())
}

fn write_assign_list_at(
  arena: &anydb_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let mut first = true;
  for id in arena.list_slice(list) {
    let Node::Assign(assign) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_expr_at(arena, assign.target, out, depth.saturating_add(1))?;
    out.push_str(" = ");
    write_expr_at(arena, assign.value, out, depth.saturating_add(1))?;
  }
  Ok(())
}

fn write_returning_at(
  arena: &anydb_parser::AstArena,
  list: NodeList,
  returning: Option<&anydb_parser::Returning>,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if list.is_empty() {
    return Ok(());
  }
  out.push_str(" RETURNING");
  if let Some(returning) = returning {
    out.push_str(" WITH (");
    let mut first = true;
    if let Some(alias) = &returning.old_alias {
      out.push_str("OLD AS ");
      out.ident(alias.as_str());
      first = false;
    }
    if let Some(alias) = &returning.new_alias {
      if !first {
        out.push_str(", ");
      }
      out.push_str("NEW AS ");
      out.ident(alias.as_str());
    }
    out.push_char(')');
  }
  out.push_char(' ');
  for (index, id) in arena.list_slice(list).iter().enumerate() {
    if index != 0 {
      out.push_str(", ");
    }
    if let Node::Target(target) = arena.node(*id) {
      write_expr_at(arena, target.expr, out, depth.saturating_add(1))?;
      if let Some(alias) = &target.alias {
        out.push_str(" AS ");
        out.ident(alias.as_str());
      }
    }
  }
  Ok(())
}

// --- queries ---------------------------------------------------------------

/// Appends a `WITH [RECURSIVE]` clause and its trailing space.
fn write_with_at(
  arena: &anydb_parser::AstArena,
  with: Option<&anydb_parser::WithClause>,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let Some(with) = with else {
    return Ok(());
  };
  out.push_str("WITH ");
  if with.recursive {
    out.push_str("RECURSIVE ");
  }
  let mut first = true;
  for id in arena.list_slice(with.cte_li) {
    let Node::Cte(cte) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    out.ident(cte.name.as_str());
    if !cte.column_li.is_empty() {
      out.push_char('(');
      write_comma_name_li(arena, cte.column_li, out);
      out.push_char(')');
    }
    out.push_str(" AS ");
    if let Some(materialized) = cte.materialized {
      out.push_str(if materialized {
        "MATERIALIZED "
      } else {
        "NOT MATERIALIZED "
      });
    }
    out.push_char('(');
    write_stmt_at(arena, cte.query, out, depth.saturating_add(1))?;
    out.push_char(')');
  }
  out.push_char(' ');
  Ok(())
}

pub(crate) fn write_select(
  arena: &anydb_parser::AstArena,
  select: &SelectStmt,
  out: &mut SqlWriter,
) -> Result<()> {
  write_select_at(arena, select, out, 0)
}

fn write_select_at(
  arena: &anydb_parser::AstArena,
  select: &SelectStmt,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  write_with_at(arena, select.with.as_ref(), out, depth.saturating_add(1))?;
  write_set_expr_node_at(arena, select.body, out, depth.saturating_add(1))?;
  write_order_list_if_at(arena, select.order_li, out, depth.saturating_add(1))?;
  if let Some(limit) = &select.limit {
    match limit {
      Limit::All => out.push_str(" LIMIT ALL"),
      Limit::Expr(expr) => {
        out.push_str(" LIMIT ");
        write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      }
    }
  }
  if let Some(offset) = select.offset {
    out.push_str(" OFFSET ");
    write_expr_at(arena, offset, out, depth.saturating_add(1))?;
  }
  if let Some(fetch) = &select.fetch {
    out.push_str(" FETCH FIRST ");
    if let Some(count) = fetch.count {
      write_expr_at(arena, count, out, depth.saturating_add(1))?;
    } else {
      out.push_char('1');
    }
    out.push_str(if fetch.with_ties {
      " ROWS WITH TIES"
    } else {
      " ROWS ONLY"
    });
  }
  write_locking_li(arena, select.locking_li, out);
  Ok(())
}

/// Row-lock strength without the leading `FOR`.
fn lock_strength_text(strength: LockStrength) -> &'static str {
  match strength {
    LockStrength::Update => "UPDATE",
    LockStrength::NoKeyUpdate => "NO KEY UPDATE",
    LockStrength::Share => "SHARE",
    LockStrength::KeyShare => "KEY SHARE",
  }
}

/// Appends every `FOR UPDATE`/`FOR SHARE` row-locking clause.
fn write_locking_li(arena: &anydb_parser::AstArena, list: NodeList, out: &mut SqlWriter) {
  for id in arena.list_slice(list) {
    let Node::Locking(locking) = arena.node(*id) else {
      continue;
    };
    out.push_str(" FOR ");
    out.push_str(lock_strength_text(locking.strength));
    if !locking.of_li.is_empty() {
      out.push_str(" OF ");
      write_comma_name_li(arena, locking.of_li, out);
    }
    out.push_str(match locking.wait {
      LockWait::Block => "",
      LockWait::NoWait => " NOWAIT",
      LockWait::SkipLocked => " SKIP LOCKED",
    });
  }
}

fn write_set_expr_node_at(
  arena: &anydb_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match arena.node(id) {
    Node::SetExpr(SetExpr::Select(core)) => {
      write_select_core_at(arena, core, out, depth.saturating_add(1))?
    }
    Node::SetExpr(SetExpr::SetOp {
      op,
      all,
      left,
      right,
      ..
    }) => {
      write_set_expr_node_at(arena, *left, out, depth.saturating_add(1))?;
      out.push_str(match op {
        SetOp::Union => " UNION ",
        SetOp::Intersect => " INTERSECT ",
        SetOp::Except => " EXCEPT ",
      });
      if *all {
        out.push_str("ALL ");
      }
      write_set_expr_node_at(arena, *right, out, depth.saturating_add(1))?;
    }
    Node::SetExpr(SetExpr::Values { row_li, .. }) => {
      out.push_str("VALUES ");
      for (index, row_id) in arena.list_slice(*row_li).iter().enumerate() {
        if index != 0 {
          out.push_str(", ");
        }
        write_values_row_at(arena, *row_id, out, depth.saturating_add(1))?;
      }
    }
    Node::SetExpr(SetExpr::Paren { query, .. }) => {
      out.push_char('(');
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    _ => {}
  }
  Ok(())
}

fn write_select_core_at(
  arena: &anydb_parser::AstArena,
  core: &SelectCore,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str("SELECT ");
  match &core.distinct {
    Distinct::All => {}
    Distinct::Distinct => out.push_str("DISTINCT "),
    Distinct::On(list) => {
      out.push_str("DISTINCT ON (");
      write_expr_list_at(arena, *list, out, depth.saturating_add(1))?;
      out.push_str(") ");
    }
  }
  let mut first = true;
  for id in arena.list_slice(core.target_li) {
    match arena.node(*id) {
      Node::Target(target) => {
        if !first {
          out.push_str(", ");
        }
        first = false;
        write_expr_at(arena, target.expr, out, depth.saturating_add(1))?;
        if let Some(alias) = &target.alias {
          out.push_str(" AS ");
          out.ident(alias.as_str());
        }
      }
      Node::Expr(_) => {
        if !first {
          out.push_str(", ");
        }
        first = false;
        write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?;
      }
      _ => {}
    }
  }
  if let Some(into) = core.into {
    out.push_str(" INTO ");
    write_name_part_li(arena, into, out);
  }
  if !core.from_li.is_empty() {
    out.push_str(" FROM ");
    write_from_list_at(arena, core.from_li, out, depth.saturating_add(1))?;
  }
  if let Some(where_clause) = core.where_clause {
    out.push_str(" WHERE ");
    write_expr_at(arena, where_clause, out, depth.saturating_add(1))?;
  }
  if !core.group_li.is_empty() {
    out.push_str(" GROUP BY ");
    if core.group_distinct {
      out.push_str("DISTINCT ");
    }
    write_group_list_at(arena, core.group_li, false, out, depth.saturating_add(1))?;
  }
  if let Some(having) = core.having {
    out.push_str(" HAVING ");
    write_expr_at(arena, having, out, depth.saturating_add(1))?;
  }
  if !core.window_li.is_empty() {
    out.push_str(" WINDOW ");
    let mut first = true;
    for id in arena.list_slice(core.window_li) {
      let Node::Window(window) = arena.node(*id) else {
        continue;
      };
      if !first {
        out.push_str(", ");
      }
      first = false;
      if let Some(name) = &window.name {
        out.ident(name.as_str());
        out.push_str(" AS ");
      }
      write_window_at(arena, window, out, depth.saturating_add(1))?;
    }
  }
  if let Some(qualify) = core.qualify {
    out.push_str(" QUALIFY ");
    write_expr_at(arena, qualify, out, depth.saturating_add(1))?;
  }
  Ok(())
}

fn write_from_list_at(
  arena: &anydb_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let mut first = true;
  for id in arena.list_slice(list) {
    let Node::From(item) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_from_item_at(arena, item, out, depth.saturating_add(1))?;
  }
  Ok(())
}

fn write_from_item_at(
  arena: &anydb_parser::AstArena,
  item: &FromItem,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if item.lateral {
    out.push_str("LATERAL ");
  }
  match &item.kind {
    FromKind::Relation(list) => write_name_part_li(arena, *list, out),
    FromKind::Function(expr) => write_expr_at(arena, *expr, out, depth.saturating_add(1))?,
    FromKind::Subquery(query) => {
      out.push_char('(');
      write_stmt_at(arena, *query, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    FromKind::Join(join) => write_join_node_at(arena, *join, out, depth.saturating_add(1))?,
    FromKind::Values(node) => {
      out.push_char('(');
      write_set_expr_node_at(arena, *node, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    FromKind::RowsFrom(list) => {
      out.push_str("ROWS FROM (");
      write_expr_list_at(arena, *list, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    FromKind::Paren(node) => {
      out.push_char('(');
      if let Node::From(inner) = arena.node(*node) {
        write_from_item_at(arena, inner, out, depth.saturating_add(1))?;
      }
      out.push_char(')');
    }
  }
  if item.with_ordinality {
    out.push_str(" WITH ORDINALITY");
  }
  write_alias(arena, item.alias.as_ref(), out);
  Ok(())
}

fn write_join_node_at(
  arena: &anydb_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let Node::Join(join) = arena.node(id) else {
    return Ok(());
  };
  write_join_at(arena, join, out, depth.saturating_add(1))
}

fn write_join_at(
  arena: &anydb_parser::AstArena,
  join: &Join,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if let Node::From(left) = arena.node(join.left) {
    write_from_item_at(arena, left, out, depth.saturating_add(1))?;
  }
  if join.natural {
    out.push_str(" NATURAL");
  }
  out.push_str(match join.kind {
    JoinKind::Inner => " JOIN ",
    JoinKind::Left => " LEFT JOIN ",
    JoinKind::Right => " RIGHT JOIN ",
    JoinKind::Full => " FULL JOIN ",
    JoinKind::Cross => " CROSS JOIN ",
  });
  if let Node::From(right) = arena.node(join.right) {
    write_from_item_at(arena, right, out, depth.saturating_add(1))?;
  }
  if let Some(on) = join.on {
    out.push_str(" ON ");
    write_expr_at(arena, on, out, depth.saturating_add(1))?;
  } else if !join.using_li.is_empty() {
    out.push_str(" USING (");
    write_comma_name_li(arena, join.using_li, out);
    out.push_char(')');
  }
  Ok(())
}

fn write_alias(arena: &anydb_parser::AstArena, alias: Option<&Alias>, out: &mut SqlWriter) {
  let Some(alias) = alias else {
    return;
  };
  out.push_str(" AS ");
  if !alias.name.as_str().is_empty() {
    out.ident(alias.name.as_str());
  }
  if !alias.column_li.is_empty() {
    out.push_char('(');
    write_comma_name_li(arena, alias.column_li, out);
    out.push_char(')');
  }
}

fn write_order_list_if_at(
  arena: &anydb_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if list.is_empty() {
    return Ok(());
  }
  out.push_str(" ORDER BY ");
  write_order_list_at(arena, list, out, depth.saturating_add(1))
}

fn write_order_list_at(
  arena: &anydb_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let mut first = true;
  for id in arena.list_slice(list) {
    let Node::OrderBy(item) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_order_item_at(arena, item, out, depth.saturating_add(1))?;
  }
  Ok(())
}

fn write_order_item_at(
  arena: &anydb_parser::AstArena,
  item: &OrderByItem,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  write_expr_at(arena, item.expr, out, depth.saturating_add(1))?;
  if let Some(op) = &item.using_op {
    out.push_str(" USING ");
    out.push_str(op);
  } else {
    match item.dir {
      SortDir::Default => {}
      SortDir::Asc => out.push_str(" ASC"),
      SortDir::Desc => out.push_str(" DESC"),
    }
  }
  match item.nulls {
    NullOrder::Default => {}
    NullOrder::First => out.push_str(" NULLS FIRST"),
    NullOrder::Last => out.push_str(" NULLS LAST"),
  }
  Ok(())
}

fn write_window_node_at(
  arena: &anydb_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match arena.node(id) {
    Node::Window(window) => write_window_at(arena, window, out, depth.saturating_add(1)),
    Node::Ident(name) => {
      out.ident(name.as_str());
      Ok(())
    }
    _ => {
      out.push_str("()");
      Ok(())
    }
  }
}

fn write_window_at(
  arena: &anydb_parser::AstArena,
  window: &WindowDef,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_char('(');
  let mut first = true;
  if let Some(base) = &window.base {
    out.ident(base.as_str());
    first = false;
  }
  if !window.partition_li.is_empty() {
    if !first {
      out.push_char(' ');
    }
    first = false;
    out.push_str("PARTITION BY ");
    write_expr_list_at(arena, window.partition_li, out, depth.saturating_add(1))?;
  }
  if !window.order_li.is_empty() {
    if !first {
      out.push_char(' ');
    }
    first = false;
    out.push_str("ORDER BY ");
    write_order_list_at(arena, window.order_li, out, depth.saturating_add(1))?;
  }
  if let Some(frame) = &window.frame {
    if !first {
      out.push_char(' ');
    }
    write_frame_at(arena, frame, out, depth.saturating_add(1))?;
  }
  out.push_char(')');
  Ok(())
}

fn write_frame_at(
  arena: &anydb_parser::AstArena,
  frame: &FrameClause,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str(match frame.unit {
    FrameUnit::Rows => "ROWS ",
    FrameUnit::Range => "RANGE ",
    FrameUnit::Groups => "GROUPS ",
  });
  if frame.end.is_some() {
    out.push_str("BETWEEN ");
  }
  write_frame_bound_at(arena, &frame.start, out, depth.saturating_add(1))?;
  if let Some(end) = &frame.end {
    out.push_str(" AND ");
    write_frame_bound_at(arena, end, out, depth.saturating_add(1))?;
  }
  if let FrameExclusion::NoOthers = frame.exclusion {
  } else {
    out.push_str(match frame.exclusion {
      FrameExclusion::CurrentRow => " EXCLUDE CURRENT ROW",
      FrameExclusion::Group => " EXCLUDE GROUP",
      FrameExclusion::Ties => " EXCLUDE TIES",
      FrameExclusion::NoOthers => "",
    });
  }
  Ok(())
}

fn write_frame_bound_at(
  arena: &anydb_parser::AstArena,
  bound: &FrameBound,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match bound {
    FrameBound::UnboundedPreceding => out.push_str("UNBOUNDED PRECEDING"),
    FrameBound::Preceding(expr) => {
      if let Some(expr) = expr {
        write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
        out.push_char(' ');
      }
      out.push_str("PRECEDING");
    }
    FrameBound::CurrentRow => out.push_str("CURRENT ROW"),
    FrameBound::Following(expr) => {
      if let Some(expr) = expr {
        write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
        out.push_char(' ');
      }
      out.push_str("FOLLOWING");
    }
    FrameBound::UnboundedFollowing => out.push_str("UNBOUNDED FOLLOWING"),
  }
  Ok(())
}

fn write_group_list_at(
  arena: &anydb_parser::AstArena,
  list: NodeList,
  nested: bool,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let mut first = true;
  for id in arena.list_slice(list) {
    let Node::Grouping(grouping) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    match grouping {
      GroupingSet::Expr { expr, .. } => write_expr_at(arena, *expr, out, depth.saturating_add(1))?,
      GroupingSet::Rollup { item_li, .. } => {
        out.push_str("ROLLUP (");
        write_group_list_at(arena, *item_li, true, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      GroupingSet::Cube { item_li, .. } => {
        out.push_str("CUBE (");
        write_group_list_at(arena, *item_li, true, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      GroupingSet::SetList { item_li, .. } => {
        if nested {
          out.push_char('(');
        } else {
          out.push_str("GROUPING SETS (");
        }
        write_group_list_at(arena, *item_li, true, out, depth.saturating_add(1))?;
        out.push_char(')');
      }
      GroupingSet::Empty(_) => out.push_str("()"),
    }
  }
  Ok(())
}

fn write_expr_list_at(
  arena: &anydb_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  write_func_arg_li_at(arena, list, false, out, depth.saturating_add(1))
}

// --- index / constraint / trigger / function ------------------------------

fn write_index_def_at(
  index: &anydb_parser::IndexDef,
  arena: &anydb_parser::AstArena,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str("CREATE ");
  if index.unique {
    out.push_str("UNIQUE ");
  }
  out.push_str("INDEX ");
  if index.concurrently {
    out.push_str("CONCURRENTLY ");
  }
  if index.if_not_exists {
    out.push_str("IF NOT EXISTS ");
  }
  if let Some(name) = index.name {
    write_name_part_li(arena, name, out);
    out.push_char(' ');
  }
  out.push_str("ON ");
  if index.only {
    out.push_str("ONLY ");
  }
  write_name_part_li(arena, index.table, out);
  if !index.method.is_empty() {
    out.push_str(" USING ");
    write_name_part_li(arena, index.method, out);
    out.push_char(' ');
  }
  out.push_char('(');
  let mut first = true;
  for id in arena.list_slice(index.element_li) {
    let Node::IndexElem(elem) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_index_elem_at(arena, elem, out, depth.saturating_add(1))?;
  }
  out.push_char(')');
  if index.nulls_not_distinct {
    out.push_str(" NULLS NOT DISTINCT");
  }
  if !index.include_li.is_empty() {
    out.push_str(" INCLUDE (");
    write_comma_name_li(arena, index.include_li, out);
    out.push_char(')');
  }
  if let Some(where_clause) = index.where_clause {
    out.push_str(" WHERE ");
    write_expr_at(arena, where_clause, out, depth.saturating_add(1))?;
  }
  Ok(())
}

fn write_index_elem_at(
  arena: &anydb_parser::AstArena,
  elem: &IndexElem,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  write_expr_at(arena, elem.expr, out, depth.saturating_add(1))?;
  // The expression may already embed `COLLATE`; do not emit it twice.
  if !elem.collation.is_empty() && !matches!(arena.expr(elem.expr), Expr::Collate { .. }) {
    out.push_str(" COLLATE ");
    write_name_part_li(arena, elem.collation, out);
  }
  if !elem.opclass.is_empty() {
    out.push_char(' ');
    write_name_part_li(arena, elem.opclass, out);
  }
  match elem.dir {
    SortDir::Default => {}
    SortDir::Asc => out.push_str(" ASC"),
    SortDir::Desc => out.push_str(" DESC"),
  }
  match elem.nulls {
    NullOrder::Default => {}
    NullOrder::First => out.push_str(" NULLS FIRST"),
    NullOrder::Last => out.push_str(" NULLS LAST"),
  }
  Ok(())
}

fn write_column_def_at(
  arena: &anydb_parser::AstArena,
  column: &anydb_parser::ColumnDef<'_>,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.ident(column.name.as_str());
  out.push_char(' ');
  write_type_node_at(arena, column.type_name, out, depth.saturating_add(1))?;
  for con_id in arena.list_slice(column.constraint_li) {
    if let Node::Constraint { node, .. } = arena.node(*con_id) {
      write_constraint_body_at(arena, node, out, depth.saturating_add(1))?;
    }
  }
  Ok(())
}

fn write_table_constraint_at(
  arena: &anydb_parser::AstArena,
  constraint: &TableConstraint,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if let Some(name) = &constraint.name {
    out.push_str("CONSTRAINT ");
    out.ident(name.as_str());
    out.push_char(' ');
  }
  match &constraint.constraint {
    Constraint::References { .. } => {
      out.push_str("FOREIGN KEY (");
      write_comma_name_li(arena, constraint.column_li, out);
      out.push_str(")");
      write_constraint_body_at(arena, &constraint.constraint, out, depth.saturating_add(1))?;
    }
    Constraint::NotNull => {
      out.push_str("NOT NULL ");
      write_comma_name_li(arena, constraint.column_li, out);
    }
    _ => {
      write_constraint_body_at(arena, &constraint.constraint, out, depth.saturating_add(1))?;
      if !constraint.column_li.is_empty() {
        out.push_str(" (");
        write_comma_name_li(arena, constraint.column_li, out);
        out.push_char(')');
      }
    }
  }
  Ok(())
}

fn write_constraint_body_at(
  arena: &anydb_parser::AstArena,
  constraint: &anydb_parser::Constraint,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  use anydb_parser::Constraint;
  match constraint {
    Constraint::NotNull => out.push_str(" NOT NULL"),
    Constraint::Null => out.push_str(" NULL"),
    Constraint::Default(expr) => {
      out.push_str(" DEFAULT ");
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
    }
    Constraint::PrimaryKey => out.push_str(" PRIMARY KEY"),
    Constraint::Unique => out.push_str(" UNIQUE"),
    Constraint::Check(expr) => {
      out.push_str(" CHECK (");
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_char(')');
    }
    Constraint::References { table, column_li } => {
      out.push_str(" REFERENCES ");
      write_name_part_li(arena, *table, out);
      if !column_li.is_empty() {
        out.push_str(" (");
        write_comma_name_li(arena, *column_li, out);
        out.push_char(')');
      }
    }
    Constraint::Generated { expr, stored } => {
      out.push_str(" GENERATED ALWAYS AS (");
      write_expr_at(arena, *expr, out, depth.saturating_add(1))?;
      out.push_str(") ");
      out.push_str(if stored.unwrap_or(true) {
        "STORED"
      } else {
        "VIRTUAL"
      });
    }
    Constraint::Identity { always } => {
      out.push_str(if *always {
        " GENERATED ALWAYS AS IDENTITY"
      } else {
        " GENERATED BY DEFAULT AS IDENTITY"
      });
    }
    Constraint::Collate(list) => {
      out.push_str(" COLLATE ");
      write_name_part_li(arena, *list, out);
    }
    Constraint::Generic => {}
  }
  Ok(())
}

fn write_function_def_at(
  func: &anydb_parser::FunctionDef,
  arena: &anydb_parser::AstArena,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  out.push_str("CREATE OR REPLACE FUNCTION ");
  write_name_part_li(arena, func.name, out);
  out.push_char('(');
  let mut first = true;
  for id in arena.list_slice(func.arg_li) {
    let Node::FuncArg(arg) = arena.node(*id) else {
      continue;
    };
    if !first {
      out.push_str(", ");
    }
    first = false;
    write_function_arg_at(arena, arg, out, depth.saturating_add(1))?;
  }
  out.push_char(')');
  if let Some(return_type) = func.return_type {
    out.push_str(" RETURNS ");
    if func.returns_set {
      out.push_str("SETOF ");
    }
    write_type_node_at(arena, return_type, out, depth.saturating_add(1))?;
  }
  if !func.language.is_empty() {
    out.push_str(" LANGUAGE ");
    write_language_at(arena, func.language, out, depth.saturating_add(1))?;
  }
  if let Some(body) = func.body {
    out.push_str(" AS ");
    write_expr_at(arena, body, out, depth.saturating_add(1))?;
  }
  Ok(())
}

fn write_language_at(
  arena: &anydb_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let mut first = true;
  for id in arena.list_slice(list) {
    if !first {
      out.push_str(", ");
    }
    first = false;
    match arena.node(*id) {
      Node::Expr(Expr::Literal {
        lit: Literal::String { value, .. },
        ..
      }) => write_literal(&mut out.out, value),
      Node::Expr(_) => write_expr_at(arena, ExprAstId(id.0), out, depth.saturating_add(1))?,
      _ => write_name_part(arena, *id, out),
    }
  }
  Ok(())
}

fn write_function_arg_at(
  arena: &anydb_parser::AstArena,
  arg: &FunctionArg,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  if let Some(mode) = &arg.mode {
    out.push_str(match mode.as_str() {
      "in" => "IN",
      "out" => "OUT",
      "inout" => "INOUT",
      "variadic" => "VARIADIC",
      other => other,
    });
    out.push_char(' ');
  }
  if let Some(name) = &arg.name {
    out.ident(name.as_str());
    out.push_char(' ');
  }
  write_type_node_at(arena, arg.type_name, out, depth.saturating_add(1))?;
  if let Some(default) = arg.default {
    out.push_str(" DEFAULT ");
    write_expr_at(arena, default, out, depth.saturating_add(1))?;
  }
  Ok(())
}

/// Names one column of a table by identifier.
#[inline]
pub fn column_ident(name: &str) -> String {
  quote_ident(name)
}
