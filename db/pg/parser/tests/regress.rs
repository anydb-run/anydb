//! Self-contained PostgreSQL parser regression unit tests.
//!
//! Full official PostgreSQL `src/test/regress/sql` corpus parsing lives in the
//! independent `compat` repository (`compat/pg/regress`).

use anydb_parser::{ErrorKind, parse};

#[test]
fn malformed_statements_are_rejected() {
  for sql in [
    "json_object(",
    "ANALYZE ((((",
    "WITH a AS (SELECT 1) bogus",
    "foo bar",
    "123",
    "SELEC 1",
    "CREATE FUNCTION f() RETURNS int BEGIN ATOMIC SELECT 1;",
  ] {
    let error = parse(sql).unwrap_err();
    assert_eq!(error.kind, ErrorKind::Syntax, "{sql}: {error}");
  }
}

#[test]
fn deep_nesting_hits_the_depth_limit() {
  let explain = "EXPLAIN ".repeat(300) + "SELECT 1";
  let prepare = "PREPARE p AS ".repeat(300) + "SELECT 1";
  let with = "WITH cte AS (".repeat(300) + "SELECT 1" + &")".repeat(300);
  for sql in [explain, prepare, with] {
    let error = parse(&sql).unwrap_err();
    assert_eq!(error.kind, ErrorKind::Limit, "{error}");
  }
}

#[test]
fn extension_types_and_named_parameters_parse() {
  let src = "SELECT i8 '1', u8 '2', u16 '3', u32 '4', u64 '5', i128 '6', u128 '7', \
             :name, $1, a::i64 + :n FROM t WHERE x = :name";
  let parsed = parse(src).expect("extension types and parameters");
  assert_eq!(parsed.stmt_li.len(), 1);
}
