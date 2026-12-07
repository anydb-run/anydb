//! PostgreSQL-bound helpers over the dialect-aware shared writer.

use anydb_base::SqlType;
use anydb_parser::{Expr, ExprAstId, Literal, Node, NodeId, NodeList, TypeName};
use anydb_sql_dialect::PgDialect;

use crate::{
  Result,
  deparse::{check_depth, write_expr_at},
};

/// SQL text buffer bound to [`PgDialect`], kept internal to this crate.
pub(crate) type SqlWriter = anydb_gen::SqlWriter<PgDialect>;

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

/// Writes `name` as a PostgreSQL identifier, quoting only when required.
#[inline]
pub fn write_ident(out: &mut String, name: &str) {
  anydb_gen::write_ident::<PgDialect>(out, name);
}

/// Quotes `name` as a PostgreSQL identifier.
#[inline]
pub fn quote_ident(name: &str) -> String {
  anydb_gen::quote_ident::<PgDialect>(name)
}

/// Writes `text` as a PostgreSQL string literal.
#[inline]
pub fn write_literal(out: &mut String, text: &str) {
  anydb_gen::write_literal::<PgDialect>(out, text);
}

/// Quotes `text` as a PostgreSQL string literal.
#[inline]
pub fn quote_literal(text: &str) -> String {
  anydb_gen::quote_literal::<PgDialect>(text)
}

/// Names one column of a table by identifier.
#[inline]
pub fn column_ident(name: &str) -> String {
  quote_ident(name)
}

/// Appends `pg_catalog.` plus a quoted builtin name.
fn write_catalog_name(out: &mut SqlWriter, name: &str) {
  out.push_str("pg_catalog.");
  out.ident(name);
}

/// PostgreSQL `format_type(oid, typmod)` spelling of `sql_type`.
pub fn format_type(sql_type: SqlType, typmod: i32) -> String {
  let mut out = SqlWriter::new();
  write_format_type(&mut out, sql_type, typmod);
  out.finish()
}

/// Writes `format_type(oid, typmod)` into `out`.
///
/// Array types unwrap to their element type plus `[]`, and a time-zone
/// qualifier follows the type modifier (`timestamp(6) with time zone`).
pub(crate) fn write_format_type(out: &mut SqlWriter, sql_type: SqlType, typmod: i32) {
  if let Some(element) = sql_type.array_element() {
    write_format_type(out, element, typmod);
    out.push_str("[]");
    return;
  }
  match sql_type {
    SqlType::Timestamp => write_time_type(out, "timestamp", " without time zone", typmod),
    SqlType::TimestampTz => write_time_type(out, "timestamp", " with time zone", typmod),
    SqlType::Time => write_time_type(out, "time", " without time zone", typmod),
    SqlType::TimeTz => write_time_type(out, "time", " with time zone", typmod),
    _ => {
      let base = match sql_type {
        SqlType::Bool => "boolean",
        SqlType::Char => "\"char\"",
        SqlType::Int2 => "smallint",
        SqlType::Int4 => "integer",
        SqlType::Int8 => "bigint",
        SqlType::Bpchar => "character",
        SqlType::Varchar => "character varying",
        SqlType::Float4 => "real",
        SqlType::Float8 => "double precision",
        SqlType::VarBit => "bit varying",
        SqlType::Int4Range => "int4range",
        other => other.name(),
      };
      out.push_str(base);
      write_typmod(out, sql_type, typmod);
    }
  }
}

/// Writes `timestamp`/`time` with its typmod before the zone qualifier.
fn write_time_type(out: &mut SqlWriter, base: &str, zone: &str, typmod: i32) {
  out.push_str(base);
  if typmod >= 0 {
    out.push_char('(');
    out.int(typmod);
    out.push_char(')');
  }
  out.push_str(zone);
}

/// Writes a type modifier in PostgreSQL's `format_type` notation.
fn write_typmod(out: &mut SqlWriter, sql_type: SqlType, typmod: i32) {
  if typmod < 0 {
    return;
  }
  match sql_type {
    SqlType::Varchar | SqlType::Bpchar => {
      if typmod >= 4 {
        out.push_char('(');
        out.int(typmod - 4);
        out.push_char(')');
      }
    }
    // Bit lengths carry the length directly, without `VARHDRSZ`.
    SqlType::Bit | SqlType::VarBit => {
      out.push_char('(');
      out.int(typmod);
      out.push_char(')');
    }
    SqlType::Numeric => {
      if typmod >= 4 {
        let raw = typmod - 4;
        let precision = (raw >> 16) & 0xFFFF;
        // PostgreSQL 15+ stores a signed scale in the low 16 bits.
        let scale = (raw & 0xFFFF) as u16 as i16;
        out.push_char('(');
        out.int(precision);
        out.push_char(',');
        out.int(scale);
        out.push_char(')');
      }
    }
    SqlType::Vector | SqlType::Interval => {
      out.push_char('(');
      out.int(typmod);
      out.push_char(')');
    }
    _ => {}
  }
}

/// Appends a dotted name list.
pub(crate) fn write_name_part_li(
  arena: &anydb_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let mut first = true;
  for id in arena.list_slice(list) {
    if !first {
      out.push_char('.');
    }
    first = false;
    write_name_part(arena, *id, out, depth.saturating_add(1))?;
  }
  Ok(())
}

/// Appends one name part, recursing through nested qualified names.
pub(crate) fn write_name_part(
  arena: &anydb_parser::AstArena,
  id: NodeId,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  match arena.node(id) {
    Node::Ident(ident) => out.ident(ident.as_str()),
    Node::Star(_) => out.push_char('*'),
    Node::Name { part_li, .. } => {
      write_name_part_li(arena, *part_li, out, depth.saturating_add(1))?;
    }
    _ => out.push_char('*'),
  }
  Ok(())
}

/// Appends a comma-separated name list.
pub(crate) fn write_comma_name_li(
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
    write_name_part(arena, *id, out, depth.saturating_add(1))?;
  }
  Ok(())
}

/// Appends a function name, schema-qualifying known builtins.
pub(crate) fn write_func_name(
  arena: &anydb_parser::AstArena,
  list: NodeList,
  out: &mut SqlWriter,
  depth: usize,
) -> Result<()> {
  check_depth(depth)?;
  let part_li = arena.list_slice(list);
  let Some(single) = (part_li.len() == 1).then(|| *part_li.first().unwrap_or(&NodeId(0))) else {
    return write_name_part_li(arena, list, out, depth.saturating_add(1));
  };
  let Node::Ident(ident) = arena.node(single) else {
    return write_name_part_li(arena, list, out, depth.saturating_add(1));
  };
  if ident.quoted {
    out.ident(ident.as_str());
    return Ok(());
  }
  let text = ident.as_str();
  if BUILTIN_FUNC.contains(text) {
    write_catalog_name(out, text);
    return Ok(());
  }
  let Some(canonical) = BUILTIN_FUNC
    .iter()
    .find(|name| name.eq_ignore_ascii_case(text))
  else {
    out.ident(text);
    return Ok(());
  };
  write_catalog_name(out, canonical);
  Ok(())
}

/// Appends a parsed type reference node.
pub(crate) fn write_type_node_at(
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
    write_format_type(out, builtin, typmod);
  } else {
    write_name_part_li(arena, ty.name, out, depth.saturating_add(1))?;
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
fn normalize_typmod(arena: &anydb_parser::AstArena, builtin: SqlType, list: NodeList) -> i32 {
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

/// Preferred width of one `pretty` output line.
const PRETTY_WIDTH: usize = 78;

/// Wraps a long definition at unquoted spaces for `pretty` output.
///
/// Spaces inside single-quoted literals and double-quoted identifiers are
/// never chosen as break points, so the rendered text stays semantically
/// identical to the input.
pub(crate) fn wrap_pretty(text: &str) -> String {
  let mut out = String::with_capacity(text.len() + text.len() / 32);
  let mut column = 0_usize;
  let byte_li = text.as_bytes();
  let mut start = 0_usize;
  let mut index = 0_usize;
  let mut quote = 0_u8;
  while index < byte_li.len() {
    let byte = byte_li[index];
    let mut skip = false;
    match byte {
      b'\'' if quote == 0 => quote = b'\'',
      b'\'' if quote == b'\'' => {
        if byte_li.get(index + 1) == Some(&b'\'') {
          skip = true;
        } else {
          quote = 0;
        }
      }
      b'"' if quote == 0 => quote = b'"',
      b'"' if quote == b'"' => {
        if byte_li.get(index + 1) == Some(&b'"') {
          skip = true;
        } else {
          quote = 0;
        }
      }
      b'\\' if quote == b'\'' => skip = true,
      b' ' if quote == 0 => {
        push_pretty_segment(&mut out, &mut column, &text[start..index]);
        start = index + 1;
      }
      _ => {}
    }
    index += if skip { 2 } else { 1 };
  }
  push_pretty_segment(&mut out, &mut column, &text[start..]);
  out
}

fn push_pretty_segment(out: &mut String, column: &mut usize, segment: &str) {
  if segment.is_empty() {
    return;
  }
  let width = segment.len();
  if *column != 0 && *column + width + 1 > PRETTY_WIDTH {
    out.push('\n');
    *column = 0;
  } else if *column != 0 {
    out.push(' ');
    *column += 1;
  }
  out.push_str(segment);
  *column += width;
}
