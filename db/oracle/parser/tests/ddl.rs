use anydb_oracle_parser::{OracleParser, ParseError};
use anydb_sql_ir::{DdlAction, Error, FromItem, IrStmt, Result, SetExpr, SqlParserSpi, TxnStmt};

/// Parses with default options and returns the shared failure.
fn try_parse(sql: &str) -> Result<Vec<IrStmt>> {
  OracleParser::parse_sql(sql)
}

/// Parses with default options and panics on failure.
fn parse(sql: &str) -> Vec<IrStmt> {
  try_parse(sql).expect("statement should parse")
}

#[test]
fn create_sequence_maps_every_option() {
  let stmt_li = parse(
    "CREATE SEQUENCE seq START WITH 10 INCREMENT BY 2 \
     MINVALUE 1 MAXVALUE 100 CYCLE CACHE 20",
  );
  let [IrStmt::Ddl(stmt)] = stmt_li.as_slice() else {
    panic!("expected one DDL statement");
  };
  let DdlAction::CreateSequence { name, def, .. } = &stmt.action else {
    panic!("expected a create sequence action");
  };
  assert_eq!(name.to_dotted(), "SEQ");
  assert_eq!(def.start, 10);
  assert_eq!(def.increment, 2);
  assert_eq!(def.min_value, Some(1));
  assert_eq!(def.max_value, Some(100));
  assert!(def.cycle);
}

#[test]
fn sequence_defaults_and_reset_options_apply() {
  let stmt_li =
    parse("CREATE SEQUENCE seq INCREMENT BY -1 NOMINVALUE NOMAXVALUE NOCYCLE NOCACHE NOORDER");
  let [IrStmt::Ddl(stmt)] = stmt_li.as_slice() else {
    panic!("expected one DDL statement");
  };
  let DdlAction::CreateSequence { def, .. } = &stmt.action else {
    panic!("expected a create sequence action");
  };
  assert_eq!(def.start, 1);
  assert_eq!(def.increment, -1);
  assert_eq!(def.min_value, None);
  assert_eq!(def.max_value, None);
  assert!(!def.cycle);
}

#[test]
fn public_synonym_lowers_to_a_pass_through_view() {
  for (sql, expected, or_replace) in [
    (
      "CREATE PUBLIC SYNONYM emp FOR hr.employees",
      "PUBLIC.EMP",
      false,
    ),
    (
      "CREATE OR REPLACE PUBLIC SYNONYM emp FOR hr.employees",
      "PUBLIC.EMP",
      true,
    ),
    ("CREATE SYNONYM emp FOR hr.employees", "EMP", false),
  ] {
    let stmt_li = parse(sql);
    let [IrStmt::Ddl(stmt)] = stmt_li.as_slice() else {
      panic!("expected one DDL statement");
    };
    let DdlAction::CreateView { name, def, .. } = &stmt.action else {
      panic!("expected a create view action for {sql}");
    };
    assert_eq!(name.to_dotted(), expected);
    assert_eq!(def.or_replace, or_replace);
    let SetExpr::Select(core) = &def.query.body else {
      panic!("expected a select body");
    };
    let [FromItem::Table { name: target, .. }] = core.from_li.as_slice() else {
      panic!("expected a base-table source");
    };
    assert_eq!(target.to_dotted(), "HR.EMPLOYEES");
  }
}

#[test]
fn comment_on_is_validated_without_emitting_a_statement() {
  assert!(parse("COMMENT ON TABLE emp IS 'employees'").is_empty());
  assert!(parse("COMMENT ON COLUMN emp.sal IS 'salary'").is_empty());
  assert!(try_parse("COMMENT ON INDEX idx IS 'x'").is_err());
  assert!(try_parse("COMMENT ON TABLE emp 'employees'").is_err());
}

#[test]
fn transaction_control_lowers_directly() {
  for (sql, expected) in [("COMMIT", TxnStmt::Commit), ("ROLLBACK", TxnStmt::Rollback)] {
    let stmt_li = parse(sql);
    let [IrStmt::Transaction(stmt)] = stmt_li.as_slice() else {
      panic!("expected a transaction statement");
    };
    assert_eq!(*stmt, expected);
  }
  let stmt_li = parse("SAVEPOINT sp1");
  let [IrStmt::Transaction(stmt)] = stmt_li.as_slice() else {
    panic!("expected a transaction statement");
  };
  assert!(matches!(stmt, TxnStmt::Savepoint(ident) if ident.as_str() == "SP1"));
}

#[test]
fn unmodelled_ddl_reports_a_front_end_gap() {
  let err = try_parse("CREATE TABLE t (a NUMBER)").expect_err("unsupported DDL");
  assert!(matches!(err, Error::Unsupported(_)));
  assert!(matches!(
    ParseError::from(err),
    ParseError::NotImplemented(_)
  ));
}
