//! Dialect-aware identifier and literal rendering.

use anydb_gen::{quote_ident, quote_literal};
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
