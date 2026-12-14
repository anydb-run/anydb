use anydb_sql_ir::SetScope;
mod common;

use anydb_mariadb_parser::MariaDbParser;
use anydb_sql_ir::{IrExpr, IrStmt, QueryStmt, SelectCore, SetExpr, SqlParserSpi};

fn parse_err(sql: &str) {
  assert!(MariaDbParser::parse_sql(sql).is_err(), "{sql}");
}

fn query(sql: &str) -> QueryStmt {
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

#[test]
fn scoped_variables_keep_their_typed_node() {
  let session = query("SELECT @@session.sql_mode");
  assert_eq!(
    core(&session).item_li[0].expr,
    IrExpr::SystemVar {
      scope: Some(SetScope::Session),
      name: "sql_mode".into(),
    }
  );

  let global = query("SELECT @@global.max_connections");
  assert_eq!(
    core(&global).item_li[0].expr,
    IrExpr::SystemVar {
      scope: Some(SetScope::Global),
      name: "max_connections".into(),
    }
  );

  let bare = query("SELECT @@sql_mode");
  assert_eq!(
    core(&bare).item_li[0].expr,
    IrExpr::SystemVar {
      scope: None,
      name: "sql_mode".into(),
    }
  );

  let user = query("SELECT @counter");
  assert_eq!(
    core(&user).item_li[0].expr,
    IrExpr::UserVar("counter".into())
  );
}

#[test]
fn comment_only_scripts_are_rejected() {
  parse_err("-- only a comment");
  parse_err("/* only a comment */");
}

#[test]
fn deeply_nested_expressions_are_rejected_by_the_depth_budget() {
  let deep = format!("SELECT {}1{}", "(".repeat(200), ")".repeat(200));
  parse_err(&deep);
  let shallow = format!("SELECT {}1{}", "(".repeat(20), ")".repeat(20));
  common::parse(&shallow);
}

#[test]
fn collate_without_a_collation_name_is_rejected() {
  parse_err("SELECT 'a' COLLATE");
  parse_err("CREATE TABLE t (a VARCHAR(10) COLLATE)");
}

#[test]
fn dangling_transaction_keywords_are_rejected() {
  parse_err("COMMIT AND");
  parse_err("COMMIT NO");
  parse_err("BEGIN WITH");
  parse_err("BEGIN READ");
  parse_err("ROLLBACK AND");
}

#[test]
fn complete_transaction_qualifiers_are_accepted() {
  common::parse("COMMIT AND NO CHAIN NO RELEASE");
  common::parse("COMMIT AND CHAIN RELEASE");
  common::parse("BEGIN READ ONLY");
  common::parse("BEGIN READ WRITE");
  common::parse("START TRANSACTION WITH CONSISTENT SNAPSHOT");
  common::parse("ROLLBACK WORK AND NO CHAIN NO RELEASE");
}

#[test]
fn dangling_group_by_rollup_is_rejected() {
  parse_err("SELECT * FROM t GROUP BY a WITH");
  common::parse("SELECT * FROM t GROUP BY a WITH ROLLUP");
}

#[test]
fn unterminated_partition_lists_and_index_hints_are_rejected() {
  parse_err("SELECT * FROM t PARTITION (p");
  parse_err("SELECT * FROM t USE INDEX (a");
  parse_err("SELECT * FROM t PARTITION p");
  common::parse("SELECT * FROM t PARTITION (p0)");
  common::parse("SELECT * FROM t USE INDEX (a)");
  common::parse("SELECT * FROM t FORCE INDEX FOR ORDER BY (a)");
}

#[test]
fn missing_column_and_option_identifiers_are_rejected() {
  parse_err("CREATE TABLE t (a INT CHARACTER SET)");
  parse_err("CREATE TABLE t (a INT SRID)");
  parse_err("CREATE TABLE t (a INT) ENGINE=");
  parse_err("CREATE TABLE t (a INT) COMMENT");
}
