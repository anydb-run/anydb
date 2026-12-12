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

#[test]
fn type_modifiers_follow_postgres_encoding() {
  // Typmod precedes the time-zone qualifier.
  assert_eq!(
    format_type(SqlType::TimestampTz, 6),
    "timestamp(6) with time zone"
  );
  assert_eq!(format_type(SqlType::Time, 3), "time(3) without time zone");
  // Array types unwrap to the element type.
  assert_eq!(format_type(SqlType::Int4Array, -1), "integer[]");
  assert_eq!(
    format_type(SqlType::VarcharArray, 14),
    "character varying(10)[]"
  );
  // Catalog vectors stay one-word names even though casts treat them as
  // arrays.
  assert_eq!(format_type(SqlType::Int2Vector, -1), "int2vector");
  assert_eq!(format_type(SqlType::OidVector, -1), "oidvector");
  // Bit lengths are stored directly.
  assert_eq!(format_type(SqlType::Bit, 8), "bit(8)");
  assert_eq!(format_type(SqlType::VarBit, 8), "bit varying(8)");
  // PostgreSQL 15+ negative numeric scale.
  let negative_scale = (((5_i32) << 16) | ((-2_i32) & 0xFFFF)) + 4;
  assert_eq!(
    format_type(SqlType::Numeric, negative_scale),
    "numeric(5,-2)"
  );
  // Vector and interval keep their modifiers.
  assert_eq!(format_type(SqlType::Vector, 1536), "vector(1536)");
  assert_eq!(format_type(SqlType::Interval, 3), "interval(3)");
}
