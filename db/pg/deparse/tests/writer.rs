//! PostgreSQL identifier, literal and `format_type` rendering.

use anydb_base::SqlType;
use anydb_pg_gen::{format_type, quote_ident, quote_literal};

#[test]
fn postgres_identifier_quoting() {
  assert_eq!(quote_ident("orders"), "orders");
  assert_eq!(quote_ident("Order"), "\"Order\"");
  assert_eq!(quote_ident("select"), "\"select\"");
  assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
}

#[test]
fn literal_escapes() {
  assert_eq!(quote_literal("it's"), "'it''s'");
  assert_eq!(quote_literal("a\\b"), "E'a\\\\b'");
}

#[test]
fn format_type_spellings() {
  assert_eq!(format_type(SqlType::Varchar, 14), "character varying(10)");
  assert_eq!(
    format_type(SqlType::TimestampTz, -1),
    "timestamp with time zone"
  );
  assert_eq!(format_type(SqlType::Numeric, 65_540), "numeric(1,0)");
}
