use anydb_sql_ir::ShowScope;
mod common;

use anydb_mariadb_parser::{ParseError, parse_native};
use anydb_sql_ir::{Ident, IrStmt, ObjectName, ShowStmt, ShowTarget};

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
      schema: Some("app".into()),
      full: false
    }
  );
  assert_eq!(show.filter.as_deref(), Some("user%"));
}

#[test]
fn show_variables_uses_the_variable_list_target() {
  let show = show("SHOW VARIABLES LIKE 'max%'");
  assert_eq!(
    show.target,
    ShowTarget::VariableList {
      scope: ShowScope::Session
    }
  );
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
fn diagnostic_show_classes_are_lowered() {
  assert_eq!(show("SHOW WARNINGS").target, ShowTarget::WarningList);
  assert_eq!(show("SHOW ERRORS").target, ShowTarget::ErrorList);
  assert_eq!(
    show("SHOW FULL PROCESSLIST").target,
    ShowTarget::ProcessList { full: true }
  );
  assert_eq!(
    show("SHOW GLOBAL STATUS LIKE 'Threads%'").target,
    ShowTarget::StatusList {
      scope: ShowScope::Global
    }
  );
  assert_eq!(show("SHOW ENGINES").target, ShowTarget::EngineList);
}

#[test]
fn column_and_index_show_carry_the_relation() {
  assert_eq!(
    show("SHOW FULL COLUMNS FROM user FROM app").target,
    ShowTarget::ColumnList {
      table: ObjectName::simple("user"),
      schema: Some("app".into()),
      full: true,
    }
  );
  assert_eq!(
    show("SHOW INDEX FROM app.user").target,
    ShowTarget::IndexList {
      table: ObjectName::new(vec![Ident::new("app"), Ident::new("user")]),
      schema: None,
    }
  );
}

#[test]
fn current_user_grant_list_names_the_session() {
  assert_eq!(
    show("SHOW GRANTS FOR CURRENT_USER()").target,
    ShowTarget::GrantList {
      user: None,
      host: None,
    }
  );
}

#[test]
fn account_and_privilege_statements_are_lowered() {
  for (sql, marker) in [
    (
      "CREATE USER IF NOT EXISTS 'bob'@'%' IDENTIFIED BY 'pw'",
      "CreateUser",
    ),
    (
      "ALTER USER 'bob'@'localhost' IDENTIFIED BY 'pw2'",
      "AlterUser",
    ),
    ("DROP USER IF EXISTS 'bob'@'%'", "DropUser"),
    ("GRANT SELECT, INSERT ON app.* TO 'bob'@'%'", "Grant"),
    ("REVOKE SELECT ON app.* FROM 'bob'@'%'", "Revoke"),
    ("FLUSH PRIVILEGES", "FlushPrivileges"),
  ] {
    let stmt_li = common::parse(sql);
    let IrStmt::Ddl(ddl) = &stmt_li[0] else {
      panic!("expected a DDL statement for {sql}");
    };
    let rendered = format!("{:?}", ddl.action);
    assert!(rendered.contains(marker), "{sql}: {rendered}");
  }
}

#[test]
fn unimplemented_show_class_reports_a_front_end_gap() {
  match parse_native("SHOW PLUGINS") {
    Err(ParseError::NotImplemented(feature)) => assert_eq!(feature, "SHOW PLUGINS"),
    _ => panic!("expected SHOW PLUGINS to be unsupported"),
  }
}

#[test]
fn character_set_and_collation_keep_a_where_clause() {
  let character_set = show("SHOW CHARACTER SET WHERE Charset = 'utf8mb4'");
  assert_eq!(
    character_set.target,
    ShowTarget::CharsetList { pattern: None }
  );
  assert!(character_set.where_clause.is_some());

  let charset = show("SHOW CHARSET WHERE Maxlen = 4");
  assert!(charset.where_clause.is_some());

  let collation = show("SHOW COLLATION WHERE Charset = 'latin1'");
  assert_eq!(
    collation.target,
    ShowTarget::CollationList { pattern: None }
  );
  assert!(collation.where_clause.is_some());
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
