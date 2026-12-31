//! Dialect-aware identifier and literal rendering.

use anydb_gen::{escape_sql_literal, quote_ident, quote_ident_always, quote_literal};
use anydb_sql_dialect::PgDialect;

#[test]
fn bare_and_quoted_identifier() {
  assert_eq!(quote_ident::<PgDialect>("orders"), "orders");
  assert_eq!(quote_ident::<PgDialect>("Order"), "\"Order\"");
  assert_eq!(quote_ident::<PgDialect>("select"), "\"select\"");
  assert_eq!(quote_ident::<PgDialect>("a\"b"), "\"a\"\"b\"");
}

#[test]
fn literal_escapes() {
  assert_eq!(quote_literal::<PgDialect>("it's"), "'it''s'");
  assert_eq!(quote_literal::<PgDialect>("a\\b"), "E'a\\\\b'");
}

#[test]
fn always_quoted_identifier_and_standard_literal() {
  assert_eq!(quote_ident_always("plain"), "\"plain\"");
  assert_eq!(quote_ident_always("a\"b"), "\"a\"\"b\"");
  assert_eq!(escape_sql_literal("it's"), "'it''s'");
  assert_eq!(escape_sql_literal("a\\b"), "'a\\b'");
}
