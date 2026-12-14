mod common;

use anydb_base::EngineKind;
use anydb_mariadb_err::Error as MariaDbError;
use anydb_mariadb_parser::{ENGINE, MariaDbParser, ParseError, QUOTE_STYLE, parse_native};
use anydb_sql_dialect::QuoteStyle;
use anydb_sql_ir::{Error as IrError, IrExpr, IrStmt, SetExpr, SqlParserSpi};

#[test]
fn registration_constants_follow_the_mariadb_dialect() {
  assert_eq!(ENGINE, EngineKind::MariaDb);
  assert_eq!(QUOTE_STYLE, QuoteStyle::Backtick);
}

#[test]
fn empty_input_is_reported_before_grammar_coverage() {
  let err = MariaDbParser::parse_sql("   ").unwrap_err();
  assert_eq!(err, IrError::EmptyInput);
}

#[test]
fn native_mapping_preserves_the_empty_query_errno() {
  match parse_native(" ") {
    Err(ParseError::Db(MariaDbError::Native {
      code,
      vendor_errno,
      message,
    })) => {
      assert_eq!(code, "42000");
      assert_eq!(vendor_errno, 1065);
      assert_eq!(message, "Query was empty");
    }
    _ => panic!("expected a native empty-query diagnostic"),
  }
}

#[test]
fn syntax_failure_maps_to_the_native_1064_errno() {
  match parse_native("SELECT FROM") {
    Err(ParseError::Db(MariaDbError::Native {
      code,
      vendor_errno,
      message,
    })) => {
      assert_eq!(code, "42000");
      assert_eq!(vendor_errno, 1064);
      assert_eq!(message, "You have an error in your SQL syntax");
    }
    _ => panic!("expected a native syntax diagnostic"),
  }
}

#[test]
fn unsupported_family_is_reported_as_a_front_end_gap() {
  match parse_native("ALTER DATABASE d") {
    Err(ParseError::NotImplemented(feature)) => {
      assert_eq!(feature, "ALTER statement");
    }
    _ => panic!("expected the front end to report a grammar gap"),
  }
}

#[test]
fn select_expression_is_lowered_to_the_shared_ir() {
  let stmt_li = common::parse("SELECT 1");
  assert_eq!(stmt_li.len(), 1);
  let IrStmt::Select(query) = &stmt_li[0] else {
    panic!("expected a SELECT statement");
  };
  let SetExpr::Select(core) = &query.body else {
    panic!("expected a select core");
  };
  assert!(matches!(&core.item_li[0].expr, IrExpr::Int(1)));
  assert!(core.from_li.is_empty());
  assert!(query.limit.is_none());
}

#[test]
fn multi_statement_script_returns_every_statement() {
  let stmt_li = common::parse("SELECT 1; SELECT 2;");
  assert_eq!(stmt_li.len(), 2);
}
