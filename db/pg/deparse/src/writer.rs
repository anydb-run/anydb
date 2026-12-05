//! PostgreSQL-bound helpers over the dialect-aware shared writer.

use core::fmt::Write;

use anydb_base::SqlType;
use anydb_sql_dialect::PgDialect;

/// SQL text buffer bound to [`PgDialect`].
pub type SqlWriter = anydb_gen::SqlWriter<PgDialect>;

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

/// Appends `pg_catalog.` plus a quoted builtin name.
#[inline]
pub fn write_catalog_name(out: &mut SqlWriter, name: &str) {
  out.push_str("pg_catalog.");
  write_ident(&mut out.out, name);
}

/// PostgreSQL `format_type(oid, typmod)` spelling of `sql_type`.
pub fn format_type(sql_type: SqlType, typmod: i32) -> String {
  let mut out = String::new();
  write_format_type(&mut out, sql_type, typmod);
  out
}

/// Writes `format_type(oid, typmod)` into `out`.
pub fn write_format_type(out: &mut String, sql_type: SqlType, typmod: i32) {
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
    SqlType::Timestamp => "timestamp without time zone",
    SqlType::TimestampTz => "timestamp with time zone",
    SqlType::Time => "time without time zone",
    SqlType::TimeTz => "time with time zone",
    SqlType::VarBit => "bit varying",
    SqlType::Int4Range => "int4range",
    other => other.name(),
  };
  out.push_str(base);
  write_typmod(out, sql_type, typmod);
}

/// Writes a type modifier in PostgreSQL's `format_type` notation.
fn write_typmod(out: &mut String, sql_type: SqlType, typmod: i32) {
  if typmod < 0 {
    return;
  }
  match sql_type {
    SqlType::Varchar | SqlType::Bpchar | SqlType::Bit | SqlType::VarBit => {
      let _ = write!(out, "({})", typmod.saturating_sub(4));
    }
    SqlType::Numeric => {
      let raw = typmod - 4;
      let precision = (raw >> 16) & 0xFFFF;
      let scale = raw & 0xFFFF;
      let _ = write!(out, "({precision},{scale})");
    }
    SqlType::Timestamp | SqlType::TimestampTz | SqlType::Time | SqlType::TimeTz => {
      let _ = write!(out, "({typmod})");
    }
    _ => {}
  }
}
