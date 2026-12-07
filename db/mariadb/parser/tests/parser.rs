use anydb_base::EngineKind;
use anydb_mariadb_err::Error as MariaDbError;
use anydb_mariadb_parser::{ENGINE, MariaDbParser, ParseError, QUOTE_STYLE, parse_native};
use anydb_sql_dialect::QuoteStyle;
use anydb_sql_ir::{Error as IrError, SqlParserSpi};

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
fn unimplemented_grammar_is_reported_as_a_front_end_gap() {
  match parse_native("SELECT 1") {
    Err(ParseError::NotImplemented(feature)) => {
      assert_eq!(
        feature,
        "MariaDB SQL parser lands with the MariaDB parser wave"
      );
    }
    _ => panic!("expected the front end to report a grammar gap"),
  }
}
