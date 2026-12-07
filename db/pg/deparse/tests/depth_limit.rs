//! Recursion depth guards for the PostgreSQL deparser.
//!
//! The parser already rejects input nested beyond
//! `anydb_parser::DEFAULT_MAX_DEPTH`. These tests pin two properties: a
//! parser depth failure must surface as `54001` instead of a generic syntax
//! error, and an AST that parses but is deeper than the deparser may walk must
//! be rejected by the deparser itself.

use anydb_gen::SqlWriter;
use anydb_pg_gen::{Error, deparse_expr_sql, deparse_sql, pg_get_viewdef, write_stored_expr};
use anydb_sql_dialect::PgDialect;

/// Builds `((...(inner)...))` with `level_cnt` parentheses on each side.
fn nested_paren(inner: &str, level_cnt: usize) -> String {
  let mut text = String::with_capacity(inner.len() + level_cnt * 2);
  for _ in 0..level_cnt {
    text.push('(');
  }
  text.push_str(inner);
  for _ in 0..level_cnt {
    text.push(')');
  }
  text
}

/// Builds `1+1+...+1` with `term_cnt` operands.
fn added_term(term_cnt: usize) -> String {
  let mut text = String::with_capacity(term_cnt * 2);
  text.push('1');
  for _ in 1..term_cnt {
    text.push_str("+1");
  }
  text
}

#[test]
fn deep_parenthesized_expression_reports_stack_limit() {
  let sql = nested_paren("1", 400);
  let error = deparse_expr_sql(&sql).expect_err("deep expression must fail");
  assert!(matches!(error, Error::DepthLimit), "{error}");
  assert_eq!(error.sqlstate(), "54001");
}

#[test]
fn deep_statement_reports_stack_limit() {
  let sql = format!("SELECT {}", nested_paren("1", 400));
  let error = deparse_sql(&sql).expect_err("deep statement must fail");
  assert!(matches!(error, Error::DepthLimit), "{error}");
  assert_eq!(error.sqlstate(), "54001");
}

#[test]
fn deep_view_definition_reports_stack_limit() {
  let sql = format!("SELECT {}", nested_paren("1", 400));
  let error = pg_get_viewdef(sql.as_bytes(), false).expect_err("deep view must fail");
  assert!(matches!(error, Error::DepthLimit), "{error}");
  assert_eq!(error.sqlstate(), "54001");
}

#[test]
fn deep_stored_expression_reports_stack_limit() {
  let (arena, _) = anydb_parser::parse_expression("1").expect("arena for stored expression");
  let sql = added_term(400);
  let mut writer = SqlWriter::<PgDialect>::new();
  let error = write_stored_expr(&arena, sql.as_bytes(), &mut writer)
    .expect_err("deep stored expression must fail");
  assert!(matches!(error, Error::DepthLimit), "{error}");
  assert_eq!(error.sqlstate(), "54001");
}

#[test]
fn parser_legal_but_deparser_deep_expression_reports_stack_limit() {
  // A left-associative operator chain parses iteratively, so it stays well
  // inside the parser limit while the deparser still walks one AST level per
  // operand.
  let sql = added_term(400);
  let error = deparse_expr_sql(&sql).expect_err("deep operator chain must fail");
  assert!(matches!(error, Error::DepthLimit), "{error}");
  assert_eq!(error.sqlstate(), "54001");
}

#[test]
fn legal_nesting_still_deparses() {
  let nested = nested_paren("1", 30);
  let text = deparse_expr_sql(&nested).expect("legal nesting");
  anydb_parser::parse_expression(&text).expect("deparsed nesting re-parses");

  let chain = added_term(30);
  let text = deparse_expr_sql(&chain).expect("legal operator chain");
  anydb_parser::parse_expression(&text).expect("deparsed chain re-parses");
}
