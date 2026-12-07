mod common;

use anydb_base::SqlType;
use anydb_sql_ir::{AlterTableAction, DdlAction, IrExpr, IrStmt, SortDir, TableDef, TypeMod};

fn ddl_action(stmt: &IrStmt) -> &DdlAction {
  let IrStmt::Ddl(ddl) = stmt else {
    panic!("expected a DDL statement");
  };
  &ddl.action
}

fn create_parts(stmt_li: &[IrStmt]) -> (&str, bool, bool, &TableDef, Vec<&DdlAction>) {
  let DdlAction::CreateTable {
    table,
    def,
    if_not_exists,
  } = ddl_action(&stmt_li[0])
  else {
    panic!("expected CREATE TABLE");
  };
  let index_li = stmt_li[1..].iter().map(ddl_action).collect();
  (
    table.last().expect("table name").as_str(),
    *if_not_exists,
    def.temporary,
    def,
    index_li,
  )
}

#[test]
fn create_table_lowers_columns_types_and_column_options() {
  let sql = r"
CREATE TABLE `users` (
  `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  `name` VARCHAR(64) NOT NULL COMMENT 'user name',
  `created` TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  `score` DECIMAL(10,2) DEFAULT 0.00,
  `kind` ENUM('a','b') DEFAULT 'a',
  `full` VARCHAR(128) GENERATED ALWAYS AS (CONCAT(`name`, '!')) STORED,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_name` (`name`),
  KEY `idx_created` (`created`),
  FULLTEXT KEY `ft_name` (`name`),
  SPATIAL KEY `sp_name` (`name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='users';
";
  let stmt_li = common::parse(sql);
  let (name, if_not_exists, temporary, def, index_li) = create_parts(&stmt_li);
  assert_eq!(name, "users");
  assert!(!if_not_exists);
  assert!(!temporary);
  assert_eq!(def.column_li.len(), 6);
  assert_eq!(def.column_li[0].name.as_str(), "id");
  assert_eq!(def.column_li[0].type_name.sql_type, SqlType::Uint8);
  assert!(!def.column_li[0].nullable);
  assert_eq!(def.column_li[1].type_name.typmod, TypeMod::Length(64));
  assert_eq!(
    def.column_li[1].comment.as_ref().map(|text| text.as_str()),
    Some("user name")
  );
  assert!(matches!(
    &def.column_li[2].default,
    Some(IrExpr::FuncCall(_))
  ));
  assert_eq!(
    def.column_li[3].type_name.typmod,
    TypeMod::PrecisionScale {
      precision: 10,
      scale: 2
    }
  );
  assert!(matches!(
    &def.column_li[4].type_name.typmod,
    TypeMod::MemberList(_)
  ));
  assert_eq!(def.column_li[5].name.as_str(), "full");
  assert_eq!(def.constraint_li.len(), 1);
  assert_eq!(index_li.len(), 4);
}

#[test]
fn inline_indexes_lower_to_create_index_statements() {
  let sql = r"
CREATE TABLE t (
  id INT NOT NULL,
  body TEXT,
  PRIMARY KEY (id),
  UNIQUE KEY uk_body (body),
  KEY idx_body (body),
  FULLTEXT KEY ft_body (body),
  SPATIAL KEY sp_body (body)
);
";
  let stmt_li = common::parse(sql);
  let (_, _, _, _, index_li) = create_parts(&stmt_li);
  let mut unique = false;
  let mut fulltext = false;
  let mut spatial = false;
  for action in index_li {
    let DdlAction::CreateIndex { def, .. } = action else {
      panic!("expected CREATE INDEX");
    };
    unique |= def.unique;
    let method = def.method.as_ref().map(|text| text.as_str());
    fulltext |= method == Some("fulltext");
    spatial |= method == Some("spatial");
  }
  assert!(unique);
  assert!(fulltext);
  assert!(spatial);
}

#[test]
fn create_table_flags_are_preserved() {
  let stmt_li = common::parse("CREATE TEMPORARY TABLE IF NOT EXISTS t (a INT)");
  let (_, if_not_exists, temporary, def, _) = create_parts(&stmt_li);
  assert!(if_not_exists);
  assert!(temporary);
  assert_eq!(def.column_li[0].name.as_str(), "a");
}

#[test]
fn create_index_and_drop_index_round_trip() {
  let stmt_li = common::parse("CREATE UNIQUE INDEX idx ON t (a DESC)");
  let DdlAction::CreateIndex { def, .. } = ddl_action(&stmt_li[0]) else {
    panic!("expected CREATE INDEX");
  };
  assert!(def.unique);
  assert_eq!(def.name.as_ref().map(|name| name.as_str()), Some("idx"));
  assert_eq!(def.column_li[0].direction, SortDir::Desc);

  let stmt_li = common::parse("DROP INDEX IF EXISTS idx ON t");
  let DdlAction::DropIndex {
    index_li,
    if_exists,
    ..
  } = ddl_action(&stmt_li[0])
  else {
    panic!("expected DROP INDEX");
  };
  assert!(if_exists);
  assert_eq!(index_li[0].last().map(|name| name.as_str()), Some("idx"));
}

#[test]
fn alter_table_lowers_add_modify_change_and_drop_column() {
  let sql = "ALTER TABLE t \
    ADD COLUMN c INT NOT NULL, \
    MODIFY COLUMN a VARCHAR(10) NULL, \
    CHANGE COLUMN b d BIGINT, \
    DROP COLUMN e";
  let stmt_li = common::parse(sql);
  let DdlAction::AlterTable { table, action_li } = ddl_action(&stmt_li[0]) else {
    panic!("expected ALTER TABLE");
  };
  assert_eq!(table.to_dotted(), "t");
  assert_eq!(action_li.len(), 7);
  assert!(matches!(action_li[0], AlterTableAction::AddColumn(_)));
  assert!(matches!(
    action_li[1],
    AlterTableAction::AlterColumnType { .. }
  ));
  assert!(matches!(action_li[2], AlterTableAction::DropNotNull { .. }));
  assert!(matches!(
    action_li[3],
    AlterTableAction::RenameColumn { .. }
  ));
  assert!(matches!(action_li[6], AlterTableAction::DropColumn { .. }));
}

#[test]
fn truncate_and_rename_are_lowered() {
  let stmt_li = common::parse("TRUNCATE TABLE a, b");
  let DdlAction::Truncate { table_li, .. } = ddl_action(&stmt_li[0]) else {
    panic!("expected TRUNCATE");
  };
  assert_eq!(table_li.len(), 2);

  let stmt_li = common::parse("RENAME TABLE a TO b, c TO d");
  assert_eq!(stmt_li.len(), 2);
  for stmt in &stmt_li {
    let DdlAction::AlterTable { action_li, .. } = ddl_action(stmt) else {
      panic!("expected ALTER TABLE lowering");
    };
    assert!(matches!(action_li[0], AlterTableAction::RenameTable { .. }));
  }
}

#[test]
fn drop_table_preserves_exists_and_cascade() {
  let stmt_li = common::parse("DROP TABLE IF EXISTS a, b CASCADE");
  let DdlAction::DropTable {
    table_li,
    if_exists,
    cascade,
  } = ddl_action(&stmt_li[0])
  else {
    panic!("expected DROP TABLE");
  };
  assert!(if_exists);
  assert!(cascade);
  assert_eq!(table_li.len(), 2);
}
