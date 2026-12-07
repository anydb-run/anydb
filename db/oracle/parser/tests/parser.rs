use anydb_base::EngineKind;
use anydb_oracle_parser::{ENGINE, OracleParser, ParseError, ParseOpt, QUOTE_STYLE, parse_native};
use anydb_sql_dialect::{OracleDialect, QuoteStyle, SqlDialect};
use anydb_sql_ir::{Error as IrError, SqlParserSpi};

#[test]
fn parser_is_bound_to_the_oracle_dialect() {
  assert_eq!(ENGINE, EngineKind::Oracle);
  assert_eq!(QUOTE_STYLE, QuoteStyle::DoubleQuote);
  assert_eq!(QUOTE_STYLE, <OracleDialect as SqlDialect>::QUOTE_STYLE);
}

#[test]
fn empty_input_produces_no_statement() {
  for sql in ["", "   ", "\n\t"] {
    assert!(parse_native(sql).expect("empty input").is_empty());
  }
}

#[test]
fn non_empty_input_reports_the_unimplemented_front_end() {
  assert!(matches!(
    parse_native("SELECT 1 FROM DUAL"),
    Err(ParseError::NotImplemented(_))
  ));
  assert!(!ParseOpt::default().plsql);
  assert!(ParseOpt { plsql: true }.plsql);
}

#[test]
fn shared_ir_failures_map_onto_native_oracle_codes() {
  let err = ParseError::from(IrError::EmptyInput);
  assert_eq!(err.to_string(), "ORA-00900: invalid SQL statement");
  let err = ParseError::from(IrError::Unsupported("MERGE".into()));
  assert!(matches!(err, ParseError::NotImplemented(feature) if feature == "MERGE"));
}

#[test]
fn trait_default_options_parse_like_the_explicit_call() {
  assert_eq!(
    OracleParser::parse_sql("SELECT 1 FROM DUAL").is_err(),
    parse_native("SELECT 1 FROM DUAL").is_err()
  );
}
