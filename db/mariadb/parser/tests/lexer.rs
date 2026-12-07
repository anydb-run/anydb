mod common;

use anydb_mariadb_parser::{MariaDbParser, ParseOpt};
use anydb_sql_ir::{BinaryOp, IrExpr, IrStmt, QueryStmt, SelectCore, SetExpr, SqlParserSpi};

fn parse_opt(sql: &str, opt: ParseOpt) -> Vec<IrStmt> {
  MariaDbParser::parse_sql_with(sql, &opt).expect("statement should parse")
}

fn select(sql: &str) -> QueryStmt {
  let mut stmt_li = common::parse(sql);
  let Some(IrStmt::Select(query)) = stmt_li.pop() else {
    panic!("expected a SELECT statement");
  };
  *query
}

fn core(query: &QueryStmt) -> &SelectCore {
  match &query.body {
    SetExpr::Select(core) => core,
    _ => panic!("expected a select core"),
  }
}

fn first_expr(query: &QueryStmt) -> &IrExpr {
  &core(query).item_li[0].expr
}

fn string_value(expr: &IrExpr) -> &str {
  match expr {
    IrExpr::Text(text) => text.as_str(),
    other => panic!("expected a text literal, got {other:?}"),
  }
}

fn column_name(expr: &IrExpr) -> (&str, bool) {
  match expr {
    IrExpr::Column { name, .. } => (name.as_str(), name.quoted),
    other => panic!("expected a column reference, got {other:?}"),
  }
}

#[test]
fn backtick_identifiers_preserve_case_and_special_characters() {
  let query = select(r"SELECT `Weird Name`, `a``b` FROM `T`");
  assert_eq!(
    column_name(&core(&query).item_li[0].expr),
    ("Weird Name", true)
  );
  assert_eq!(column_name(&core(&query).item_li[1].expr), ("a`b", true));
}

#[test]
fn ansi_quotes_turn_double_quotes_into_identifiers() {
  let opt = ParseOpt {
    ansi_quote: true,
    ..ParseOpt::default()
  };
  let stmt_li = parse_opt(r#"SELECT "Col" FROM "T""#, opt);
  let anydb_sql_ir::IrStmt::Select(query) = &stmt_li[0] else {
    panic!("expected SELECT");
  };
  let IrExpr::Column { name, .. } = first_expr(query) else {
    panic!("expected a column reference");
  };
  assert_eq!(name.as_str(), "Col");
  assert!(name.quoted);
}

#[test]
fn ordinary_double_quotes_remain_string_literals() {
  let query = select(r#"SELECT "abc""#);
  assert_eq!(string_value(first_expr(&query)), "abc");
}

#[test]
fn backslash_escapes_are_controlled_by_parse_options() {
  let escaped = select(r"SELECT 'a\nb'");
  assert_eq!(string_value(first_expr(&escaped)), "a\nb");
  let opt = ParseOpt {
    backslash_escape: false,
    ..ParseOpt::default()
  };
  let raw = parse_opt(r"SELECT 'a\nb'", opt);
  let anydb_sql_ir::IrStmt::Select(query) = &raw[0] else {
    panic!("expected SELECT");
  };
  assert_eq!(string_value(first_expr(query)), "a\\nb");
}

#[test]
fn charset_introducers_and_bit_literals_are_decoded() {
  let query = select("SELECT _utf8mb4'abc'");
  assert_eq!(string_value(first_expr(&query)), "abc");
  let query = select("SELECT X'41'");
  assert_eq!(first_expr(&query), &IrExpr::Bytea(vec![0x41]));
  let query = select("SELECT B'01000001'");
  assert_eq!(first_expr(&query), &IrExpr::Bytea(vec![0x41]));
}

#[test]
fn doubled_quotes_decode_to_one_quote() {
  let query = select(r"SELECT 'it''s'");
  assert_eq!(string_value(first_expr(&query)), "it's");
}

#[test]
fn line_hash_and_block_comments_are_ignored() {
  let query = select("SELECT 1 # trailing\n+ 2");
  assert!(matches!(
    first_expr(&query),
    IrExpr::Binary {
      op: BinaryOp::Add,
      ..
    }
  ));
  let query = select("SELECT 1 -- trailing\n+ 2");
  assert!(matches!(
    first_expr(&query),
    IrExpr::Binary {
      op: BinaryOp::Add,
      ..
    }
  ));
  let query = select("SELECT /* block */ 1");
  assert!(matches!(first_expr(&query), IrExpr::Int(1)));
}

#[test]
fn versioned_comments_execute_their_body() {
  let query = select("SELECT /*!40101 1 */ + 2");
  assert!(matches!(
    first_expr(&query),
    IrExpr::Binary {
      op: BinaryOp::Add,
      ..
    }
  ));
  let query = select("SELECT /*M!100100 3 */");
  assert!(matches!(first_expr(&query), IrExpr::Int(3)));
}

#[test]
fn versioned_set_statement_produces_no_ir_node() {
  let stmt_li = common::parse("/*!40101 SET NAMES utf8mb4 */; SELECT 1;");
  assert_eq!(stmt_li.len(), 1);
}

#[test]
fn semicolons_inside_strings_and_comments_do_not_split() {
  let stmt_li = common::parse("SELECT 'a;b'; SELECT 2 /* ; */;");
  assert_eq!(stmt_li.len(), 2);
}

#[test]
fn delimiter_directive_splits_on_the_client_delimiter() {
  let stmt_li = common::parse("DELIMITER $$\nSELECT 1$$\nSELECT 2$$\nDELIMITER ;\n");
  assert_eq!(stmt_li.len(), 2);
}

#[test]
fn limit_offset_count_swaps_into_limit_and_offset() {
  let query = select("SELECT * FROM t LIMIT 10, 20");
  assert_eq!(query.limit.as_deref(), Some(&IrExpr::Int(20)));
  assert_eq!(query.offset.as_deref(), Some(&IrExpr::Int(10)));
}

#[test]
fn limit_offset_keyword_form_matches_the_comma_form() {
  let query = select("SELECT * FROM t LIMIT 20 OFFSET 10");
  assert_eq!(query.limit.as_deref(), Some(&IrExpr::Int(20)));
  assert_eq!(query.offset.as_deref(), Some(&IrExpr::Int(10)));
}
