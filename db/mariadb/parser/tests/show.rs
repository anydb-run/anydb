mod common;

use anydb_mariadb_parser::{ParseError, parse_native};
use anydb_sql_ir::{IrStmt, ShowStmt, ShowTarget};

fn show(sql: &str) -> ShowStmt {
  let mut stmt_li = common::parse(sql);
  let Some(IrStmt::Show(show)) = stmt_li.pop() else {
    panic!("expected a SHOW statement");
  };
  *show
}

#[test]
fn show_tables_carries_schema_and_like_filter() {
  let show = show("SHOW TABLES FROM app LIKE 'user%'");
  assert_eq!(
    show.target,
    ShowTarget::TableList {
      schema: Some("app".into())
    }
  );
  assert_eq!(show.filter.as_deref(), Some("user%"));
}

#[test]
fn show_variables_uses_the_variable_list_target() {
  let show = show("SHOW VARIABLES LIKE 'max%'");
  assert_eq!(show.target, ShowTarget::VariableList);
  assert_eq!(show.filter.as_deref(), Some("max%"));
}

#[test]
fn show_database_and_schema_lists_are_distinct() {
  assert_eq!(show("SHOW DATABASES").target, ShowTarget::DatabaseList);
  assert_eq!(show("SHOW SCHEMAS").target, ShowTarget::SchemaList);
}

#[test]
fn show_database_and_schema_lists_carry_a_like_filter() {
  let database = show("SHOW DATABASES LIKE 'app%'");
  assert_eq!(database.target, ShowTarget::DatabaseList);
  assert_eq!(database.filter.as_deref(), Some("app%"));

  let schema = show("SHOW SCHEMAS LIKE 'tenant_%'");
  assert_eq!(schema.target, ShowTarget::SchemaList);
  assert_eq!(schema.filter.as_deref(), Some("tenant_%"));
}

#[test]
fn show_table_status_keeps_the_schema() {
  let show = show("SHOW TABLE STATUS FROM app");
  assert_eq!(
    show.target,
    ShowTarget::TableStatus {
      schema: Some("app".into())
    }
  );
}

#[test]
fn show_create_table_keeps_the_qualified_name() {
  let show = show("SHOW CREATE TABLE app.user");
  let ShowTarget::CreateTable(name) = show.target else {
    panic!("expected SHOW CREATE TABLE");
  };
  assert_eq!(name.to_dotted(), "app.user");
}

#[test]
fn show_single_variable_is_lowered_to_a_variable_target() {
  let show = show("SHOW sql_mode");
  assert_eq!(show.target, ShowTarget::Variable("sql_mode".into()));
}

#[test]
fn unimplemented_show_class_reports_a_front_end_gap() {
  match parse_native("SHOW WARNINGS") {
    Err(ParseError::NotImplemented(feature)) => assert_eq!(feature, "SHOW WARNINGS"),
    _ => panic!("expected SHOW WARNINGS to be unsupported"),
  }
}

#[test]
fn set_names_and_session_variables_validate_without_ir() {
  for sql in [
    "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci",
    "SET CHARACTER SET utf8mb4",
    "SET @@session.sql_mode = 'STRICT_TRANS_TABLES'",
    "SET @counter := 1",
    "SET SESSION autocommit = 0, sql_mode = 'ANSI_QUOTES'",
    "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
  ] {
    assert!(common::parse(sql).is_empty(), "{sql}");
  }
}
