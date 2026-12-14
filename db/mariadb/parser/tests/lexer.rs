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
  let IrStmt::Select(query) = &stmt_li[0] else {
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
  let IrStmt::Select(query) = &raw[0] else {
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
fn doubled_double_quotes_decode_to_one_double_quote() {
  let query = select(r#"SELECT "it""s""#);
  assert_eq!(string_value(first_expr(&query)), "it\"s");
}

#[test]
fn unterminated_quotes_are_rejected() {
  for sql in [
    "SELECT 'abc",
    r#"SELECT "abc"#,
    "SELECT `abc",
    "SELECT /*!40101 'abc */",
  ] {
    assert!(MariaDbParser::parse_sql(sql).is_err(), "{sql}");
  }
}

#[test]
fn versioned_comment_end_inside_a_string_does_not_truncate() {
  let query = select("SELECT /*!40101 'a*/b' */");
  assert_eq!(string_value(first_expr(&query)), "a*/b");
}

#[test]
fn versioned_comment_body_supports_nested_comments() {
  let query = select("SELECT /*!40101 /* inner */ 1 */");
  assert!(matches!(first_expr(&query), IrExpr::Int(1)));
}

#[test]
fn comments_above_the_server_version_are_ignored() {
  for sql in [
    "SELECT 1 /*!80011 + 2 */",
    "SELECT 1 /*!999999 + 2 */",
    "SELECT 1 /*M!130202 + 2 */",
  ] {
    let query = select(sql);
    assert!(matches!(first_expr(&query), IrExpr::Int(1)), "{sql}");
  }
}

#[test]
fn comments_at_the_server_version_execute() {
  let query = select("SELECT /*M!130201 3 */");
  assert!(matches!(first_expr(&query), IrExpr::Int(3)));
}

#[test]
fn delimiter_word_inside_a_statement_is_not_a_directive() {
  let query = select("SELECT\ndelimiter AS d\nFROM t");
  let item = &core(&query).item_li[0];
  assert_eq!(column_name(&item.expr).0, "delimiter");
  assert_eq!(item.alias.as_ref().map(|alias| alias.as_str()), Some("d"));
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
fn versioned_set_statement_produces_a_typed_node() {
  let stmt_li = common::parse("/*!40101 SET NAMES utf8mb4 */; SELECT 1;");
  assert_eq!(stmt_li.len(), 2);
  assert!(matches!(stmt_li[0], IrStmt::Set(_)));
  assert!(matches!(stmt_li[1], IrStmt::Select(_)));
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
