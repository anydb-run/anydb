mod common;

use anydb_mariadb_parser::{ParseError, parse_native};
use anydb_sql_ir::{
  Ident, IrExpr, IrStmt, ObjectName, SetExpr, SetScope, SetValue, ShowScope, ShowStmt, ShowTarget,
  UseStmt,
};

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

/// Parses one statement and returns its `SET` body.
fn set(sql: &str) -> anydb_sql_ir::SetStmt {
  let mut stmt_li = common::parse(sql);
  let Some(IrStmt::Set(set)) = stmt_li.pop() else {
    panic!("expected a SET statement for {sql}");
  };
  set
}

#[test]
fn set_names_lowers_to_charset_assignments() {
  let names = set("SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci");
  assert_eq!(names.scope, SetScope::Session);
  assert_eq!(names.assignment_li.len(), 4);
  assert_eq!(
    names.assignment_li[0].name.to_dotted(),
    "character_set_client"
  );
  assert_eq!(
    names.assignment_li[0].value,
    SetValue::Expr(IrExpr::Text("utf8mb4".into()))
  );
  assert_eq!(
    names.assignment_li[3].name.to_dotted(),
    "collation_connection"
  );
}

#[test]
fn set_character_set_lowers_to_three_charset_assignments() {
  let character_set = set("SET CHARACTER SET latin1");
  assert_eq!(character_set.assignment_li.len(), 3);
  for assignment in &character_set.assignment_li {
    assert_eq!(
      assignment.value,
      SetValue::Expr(IrExpr::Text("latin1".into()))
    );
  }
}

#[test]
fn set_scoped_and_user_variables_keep_their_targets() {
  let session = set("SET @@session.sql_mode = 'STRICT_TRANS_TABLES'");
  assert_eq!(session.scope, SetScope::Session);
  assert_eq!(
    session.assignment_li[0].name.to_dotted(),
    "@@session.sql_mode"
  );

  let global = set("SET @@global.sql_mode = 'ANSI_QUOTES'");
  assert_eq!(global.scope, SetScope::Global);
  assert_eq!(
    global.assignment_li[0].name.to_dotted(),
    "@@global.sql_mode"
  );

  let user = set("SET @x = 'a,b'");
  assert_eq!(user.assignment_li[0].name.to_dotted(), "@x");
  assert_eq!(
    user.assignment_li[0].value,
    SetValue::Expr(IrExpr::Text("a,b".into()))
  );

  let default = set("SET autocommit = DEFAULT");
  assert_eq!(default.assignment_li[0].value, SetValue::Default);

  let list = set("SET SESSION autocommit = 0, sql_mode = 'ANSI_QUOTES'");
  assert_eq!(list.scope, SetScope::Session);
  assert_eq!(list.assignment_li.len(), 2);
  assert_eq!(list.assignment_li[0].name.to_dotted(), "autocommit");
  assert_eq!(list.assignment_li[0].value, SetValue::Expr(IrExpr::Int(0)));
}

#[test]
fn set_transaction_lowers_to_typed_assignments() {
  let isolation = set("SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
  assert_eq!(
    isolation.assignment_li[0].name.to_dotted(),
    "transaction_isolation"
  );
  assert_eq!(
    isolation.assignment_li[0].value,
    SetValue::Expr(IrExpr::Text("READ-COMMITTED".into()))
  );

  let read_only = set("SET TRANSACTION READ ONLY");
  assert_eq!(
    read_only.assignment_li[0].name.to_dotted(),
    "transaction_read_only"
  );
  assert_eq!(
    read_only.assignment_li[0].value,
    SetValue::Expr(IrExpr::Bool(true))
  );
}

#[test]
fn set_password_is_rejected_instead_of_silently_accepted() {
  assert!(matches!(
    parse_native("SET PASSWORD = 'x'"),
    Err(ParseError::NotImplemented(feature)) if feature == "SET PASSWORD"
  ));
}

#[test]
fn use_lowers_to_its_typed_statement() {
  let mut stmt_li = common::parse("USE app");
  let Some(IrStmt::Use(UseStmt { database })) = stmt_li.pop() else {
    panic!("expected a USE statement");
  };
  assert_eq!(database.as_str(), "app");
}

#[test]
fn describe_and_explain_lower_to_show_columns() {
  for sql in ["DESC app.user", "DESCRIBE app.user", "EXPLAIN app.user"] {
    let mut stmt_li = common::parse(sql);
    let Some(IrStmt::Show(show)) = stmt_li.pop() else {
      panic!("expected SHOW COLUMNS for {sql}");
    };
    assert_eq!(
      show.target,
      ShowTarget::ColumnList {
        table: ObjectName::new(vec![Ident::new("app"), Ident::new("user")]),
        schema: None,
        full: false,
      },
      "{sql}"
    );
  }
}

#[test]
fn explain_select_lowers_to_the_described_query() {
  let mut stmt_li = common::parse("EXPLAIN SELECT 1");
  assert!(matches!(stmt_li.pop(), Some(IrStmt::Select(_))));
}

#[test]
fn routine_and_event_show_statements_lower() {
  let proc_stmt = show("SHOW PROCEDURE STATUS WHERE Db = 'anydb'");
  assert_eq!(proc_stmt.target, ShowTarget::ProcedureStatus);
  assert!(proc_stmt.where_clause.is_some());

  let func_stmt = show("SHOW FUNCTION STATUS LIKE 'my%'");
  assert_eq!(func_stmt.target, ShowTarget::FunctionStatus);
  assert_eq!(func_stmt.filter.as_deref(), Some("my%"));

  let events_stmt = show("SHOW EVENTS FROM app LIKE 'e%'");
  assert_eq!(
    events_stmt.target,
    ShowTarget::EventList {
      schema: Some(Ident::new("app"))
    }
  );
  assert_eq!(events_stmt.filter.as_deref(), Some("e%"));
}

#[test]
fn select_accepts_single_quoted_column_aliases() {
  let stmt_li = common::parse(
    "SELECT *, IF(`Password` = _latin1 '', 'N', 'Y') AS 'Password' FROM `mysql`.`user`",
  );
  let Some(IrStmt::Select(query)) = stmt_li.first() else {
    panic!("expected SELECT");
  };
  let SetExpr::Select(core) = &query.body else {
    panic!("expected select core");
  };
  assert_eq!(core.item_li.len(), 2);
  assert_eq!(
    core.item_li[1].alias.as_ref().map(Ident::as_str),
    Some("Password")
  );
}
