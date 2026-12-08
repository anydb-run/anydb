//! MariaDB 13 type modifiers lowered by the front end.

mod common;

use anydb_base::SqlType;
use anydb_mariadb_parser::MariaDbParser;
use anydb_sql_dialect::MariaDbInt;
use anydb_sql_ir::{DdlAction, IrStmt, SqlParserSpi, TableDef, TypeMod};

fn table_def(sql: &str) -> TableDef {
  let mut stmt_li = common::parse(sql);
  let Some(IrStmt::Ddl(ddl)) = stmt_li.pop() else {
    panic!("expected a DDL statement");
  };
  let DdlAction::CreateTable { def, .. } = ddl.action else {
    panic!("expected CREATE TABLE");
  };
  *def
}

fn parse_err(sql: &str) {
  assert!(MariaDbParser::parse_sql(sql).is_err(), "{sql}");
}

#[test]
fn set_uses_the_set64_storage_and_keeps_members() {
  let def = table_def("CREATE TABLE t (a SET('r','g','b'))");
  let column = &def.column_li[0];
  assert_eq!(column.type_name.sql_type, SqlType::Set64);
  assert_eq!(column.type_name.member_li().len(), 3);
  assert_eq!(
    column.type_name.typmod,
    TypeMod::MemberList(vec!["r".into(), "g".into(), "b".into()])
  );
}

#[test]
fn enum_keeps_its_member_list_on_text_storage() {
  let def = table_def("CREATE TABLE t (a ENUM('small','large'))");
  let column = &def.column_li[0];
  assert_eq!(column.type_name.sql_type, SqlType::Text);
  assert_eq!(column.type_name.member_li().len(), 2);
}

#[test]
fn temporal_fractional_precision_and_vector_dimension_are_modelled() {
  let def = table_def("CREATE TABLE t (a DATETIME(6), b TIMESTAMP(3), c TIME(0), d VECTOR(384))");
  assert_eq!(def.column_li[0].type_name.fsp(), Some(6));
  assert_eq!(def.column_li[1].type_name.fsp(), Some(3));
  assert_eq!(def.column_li[2].type_name.fsp(), Some(0));
  assert_eq!(def.column_li[3].type_name.sql_type, SqlType::Vector);
  assert_eq!(def.column_li[3].type_name.vector_dim(), Some(384));
}

#[test]
fn mediumint_unsigned_and_year_keep_their_ranges() {
  let def = table_def("CREATE TABLE t (a MEDIUMINT, b MEDIUMINT UNSIGNED, c YEAR)");
  let medium = &def.column_li[0].type_name;
  assert_eq!(medium.sql_type, SqlType::Int4);
  let name = medium.name.as_ref().expect("mediumint name");
  assert_eq!(
    MariaDbInt::from_name(name.as_str()),
    Some(MariaDbInt::Medium)
  );
  assert_eq!(def.column_li[1].type_name.sql_type, SqlType::Uint4);
  assert_eq!(def.column_li[2].type_name.sql_type, SqlType::Year);
}

#[test]
fn invalid_precision_dimension_and_member_lists_are_rejected() {
  for sql in [
    "CREATE TABLE t (a DATETIME(7))",
    "CREATE TABLE t (a TIME(10))",
    "CREATE TABLE t (a VECTOR(0))",
    "CREATE TABLE t (a VECTOR(16384))",
    "CREATE TABLE t (a SET())",
    "CREATE TABLE t (a ENUM())",
  ] {
    parse_err(sql);
  }

  let mut member_li = String::new();
  for index in 0..65 {
    if index != 0 {
      member_li.push(',');
    }
    member_li.push_str(&format!("'m{index}'"));
  }
  parse_err(&format!("CREATE TABLE t (a SET({member_li}))"));
}

#[test]
fn case_insensitive_duplicate_members_are_rejected() {
  parse_err("CREATE TABLE t (a ENUM('red','RED'))");
  parse_err("CREATE TABLE t (a SET('a','A'))");
}
