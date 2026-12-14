//! `MATCH ... AGAINST` parsing and lowering.

mod common;

use anydb_mariadb_parser::MariaDbParser;
use anydb_sql_ir::{FuncCall, IrExpr, IrStmt, SetExpr, SqlParserSpi};

/// Parses one `SELECT` and returns its first target expression.
fn first_expr(sql: &str) -> IrExpr {
  let mut stmt_li = common::parse(sql);
  let Some(IrStmt::Select(query)) = stmt_li.pop() else {
    panic!("expected a SELECT statement");
  };
  let query = *query;
  let SetExpr::Select(core) = query.body else {
    panic!("expected a select core");
  };
  let Some(item) = core.item_li.into_iter().next() else {
    panic!("expected a target item");
  };
  item.expr
}

/// Parses one `MATCH AGAINST` target and returns its lowered call.
fn match_call(sql: &str) -> FuncCall {
  let IrExpr::FuncCall(call) = first_expr(sql) else {
    panic!("expected a function call");
  };
  *call
}

fn text_of(expr: &IrExpr) -> &str {
  let IrExpr::Text(text) = expr else {
    panic!("expected a text literal");
  };
  text.as_str()
}

#[test]
fn default_mode_lowers_to_natural_language() {
  let call = match_call("SELECT MATCH(title, body) AGAINST ('quick fox') FROM article");
  assert_eq!(
    call.name.last().map(|name| name.as_str()),
    Some("match_against")
  );
  assert_eq!(call.arg_li.len(), 4);
  assert!(matches!(
    &call.arg_li[0],
    IrExpr::Column { name, .. } if name.as_str() == "title"
  ));
  assert!(matches!(
    &call.arg_li[1],
    IrExpr::Column { name, .. } if name.as_str() == "body"
  ));
  assert_eq!(text_of(&call.arg_li[2]), "quick fox");
  assert_eq!(text_of(&call.arg_li[3]), "natural");
}

#[test]
fn boolean_mode_is_carried_as_the_trailing_literal() {
  let call =
    match_call("SELECT MATCH(title) AGAINST ('+apple -macintosh' IN BOOLEAN MODE) FROM article");
  assert_eq!(call.arg_li.len(), 3);
  assert_eq!(text_of(&call.arg_li[1]), "+apple -macintosh");
  assert_eq!(text_of(&call.arg_li[2]), "boolean");
}

#[test]
fn natural_language_with_query_expansion_is_recognised() {
  let expanded = match_call(
    "SELECT MATCH(body) AGAINST ('fox' IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION) FROM t",
  );
  assert_eq!(text_of(&expanded.arg_li[2]), "natural_expansion");

  let direct = match_call("SELECT MATCH(body) AGAINST ('fox' WITH QUERY EXPANSION) FROM t");
  assert_eq!(text_of(&direct.arg_li[2]), "natural_expansion");
}

#[test]
fn match_against_can_appear_in_a_where_clause() {
  let mut stmt_li = common::parse(
    "SELECT id FROM article WHERE MATCH(title, body) AGAINST ('search' IN BOOLEAN MODE)",
  );
  let Some(IrStmt::Select(query)) = stmt_li.pop() else {
    panic!("expected a SELECT statement");
  };
  let query = *query;
  let SetExpr::Select(core) = query.body else {
    panic!("expected a select core");
  };
  let Some(predicate) = core.where_clause else {
    panic!("expected a WHERE predicate");
  };
  assert!(matches!(*predicate, IrExpr::FuncCall(_)));
}

#[test]
fn malformed_match_against_is_rejected() {
  for sql in [
    "SELECT MATCH() AGAINST ('x') FROM t",
    "SELECT MATCH(a) AGAINST ('x' IN BOOLEAN) FROM t",
    "SELECT MATCH(a) AGAINST ('x' IN NATURAL MODE) FROM t",
    "SELECT MATCH(a) AGAINST ('x' IN) FROM t",
  ] {
    assert!(MariaDbParser::parse_sql(sql).is_err(), "{sql}");
  }
}
