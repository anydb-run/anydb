//! Parser recursion-depth guard: default normalization, custom limits and the
//! `54001` diagnostic returned when a statement nests too deeply.

use anydb_parser::{
  ErrorKind, ParseOpt, parse, parse_expression, parse_expression_with, parse_with,
};

/// Wraps `1` in `level_cnt` pairs of parentheses.
fn nested_paren_sql(level_cnt: usize) -> String {
  let mut sql = String::with_capacity(level_cnt * 2 + 1);
  for _ in 0..level_cnt {
    sql.push('(');
  }
  sql.push('1');
  for _ in 0..level_cnt {
    sql.push(')');
  }
  sql
}

/// Builds `SELECT (SELECT (... 1 ...))` nested `level_cnt` levels deep.
fn nested_select(level_cnt: usize) -> String {
  let mut sql = String::new();
  for _ in 0..level_cnt {
    sql.push_str("SELECT (");
  }
  sql.push('1');
  for _ in 0..level_cnt {
    sql.push(')');
  }
  sql
}

#[test]
fn default_entry_points_accept_plain_sql() {
  parse("SELECT 1").expect("a plain statement parses with the default options");
  parse_expression("1 + 1").expect("a plain expression parses with the default options");
}

#[test]
fn zero_max_depth_restores_the_default() {
  let sql = nested_paren_sql(12);
  let opt = ParseOpt { max_depth: 0 };
  parse_expression_with(&sql, opt).expect("zero depth normalizes to the default limit");

  let err = parse_expression_with(&sql, ParseOpt { max_depth: 4 })
    .expect_err("a shallow custom limit rejects the same input");
  assert_eq!(err.kind, ErrorKind::Limit);
}

#[test]
fn custom_shallow_limit_rejects_modest_nesting() {
  let sql = nested_paren_sql(12);
  parse_expression_with(&sql, ParseOpt::default())
    .expect("the default limit accepts modest nesting");
  let err = parse_expression_with(&sql, ParseOpt { max_depth: 4 })
    .expect_err("a limit of four rejects modest nesting");
  assert_eq!(err.kind, ErrorKind::Limit);
}

#[test]
fn deep_expression_nesting_returns_a_limit_error() {
  let sql = nested_paren_sql(400);
  let err = parse_expression_with(&sql, ParseOpt::default())
    .expect_err("deeply nested parentheses exceed the default limit");
  assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
  assert_eq!(err.sqlstate(), "54001", "{err:?}");
}

#[test]
fn deep_statement_nesting_returns_a_limit_error() {
  let sql = nested_select(400);
  let err = parse_with(&sql, ParseOpt::default())
    .expect_err("deeply nested subqueries exceed the default limit");
  assert_eq!(err.kind, ErrorKind::Limit, "{err:?}");
  assert_eq!(err.sqlstate(), "54001", "{err:?}");
}
