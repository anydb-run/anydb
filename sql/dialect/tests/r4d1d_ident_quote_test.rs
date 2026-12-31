//! Identifier rendering lives in the dialect adapter, not in the shared IR.

use anydb_sql_dialect::{MariaDbDialect, PgDialect, QuoteStyle, SqlDialect};

#[test]
fn pg_renders_double_quoted_identifiers_with_quote_doubling() {
  let mut out = String::new();
  PgDialect::QUOTE_STYLE.write_ident("a\"b", true, &mut out);
  assert_eq!(out, "\"a\"\"b\"");

  let mut plain = String::new();
  PgDialect::QUOTE_STYLE.write_ident("plain", false, &mut plain);
  assert_eq!(plain, "plain");
}

#[test]
fn maria_renders_backtick_quoted_identifiers_with_quote_doubling() {
  let mut out = String::new();
  MariaDbDialect::QUOTE_STYLE.write_ident("a`b", true, &mut out);
  assert_eq!(out, "`a``b`");

  let mut quoted = String::new();
  MariaDbDialect::QUOTE_STYLE.write_ident("order", true, &mut quoted);
  assert_eq!(quoted, "`order`");

  let mut plain = String::new();
  MariaDbDialect::QUOTE_STYLE.write_ident("col", false, &mut plain);
  assert_eq!(plain, "col");
}

#[test]
fn every_quote_style_carries_its_delimiter() {
  assert_eq!(QuoteStyle::DoubleQuote.quote_char(), '"');
  assert_eq!(QuoteStyle::Backtick.quote_char(), '`');
}
