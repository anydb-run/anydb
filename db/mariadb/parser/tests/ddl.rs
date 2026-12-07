mod common;

use anydb_base::SqlType;
use anydb_mariadb_parser::MariaDbParser;
use anydb_sql_ir::{
  AlterTableAction, DdlAction, IrExpr, IrStmt, SortDir, SqlParserSpi, TableDef, TypeMod,
};

fn parse_err(sql: &str) {
  assert!(MariaDbParser::parse_sql(sql).is_err(), "{sql}");
}

fn ddl_action(stmt: &IrStmt) -> &DdlAction {
  let IrStmt::Ddl(ddl) = stmt else {
    panic!("expected a DDL statement");
  };
  &ddl.action
}

fn create_part_li(stmt_li: &[IrStmt]) -> (&str, bool, bool, &TableDef, Vec<&DdlAction>) {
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
  let (name, if_not_exists, temporary, def, index_li) = create_part_li(&stmt_li);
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
  let (_, _, _, _, index_li) = create_part_li(&stmt_li);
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
  let (_, if_not_exists, temporary, def, _) = create_part_li(&stmt_li);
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

#[test]
fn create_table_parses_every_modelled_table_option() {
  let sql = "CREATE TABLE t (a INT) \
    ENGINE=InnoDB AUTO_INCREMENT=10 DEFAULT CHARSET=utf8mb4 \
    COLLATE=utf8mb4_bin COMMENT='rows' ROW_FORMAT=DYNAMIC \
    KEY_BLOCK_SIZE=8 COMPRESSION='zlib'";
  let stmt_li = common::parse(sql);
  assert_eq!(stmt_li.len(), 1);
  assert_eq!(create_part_li(&stmt_li).0, "t");
}

#[test]
fn create_table_accepts_partitioning_and_select_sources() {
  common::parse("CREATE TABLE t (a INT) PARTITION BY HASH(a) PARTITIONS 4");
  common::parse("CREATE TABLE t (a INT) AS SELECT 1");
  common::parse("CREATE TABLE t (a INT) SELECT 1");
}

#[test]
fn create_table_rejects_unknown_trailing_tokens() {
  parse_err("CREATE TABLE t (a INT) GARBAGE");
  parse_err("CREATE TABLE t (a INT) ENGINE");
  parse_err("CREATE TABLE t (a INT) DEFAULT");
}

#[test]
fn create_table_parses_trailing_index_options() {
  let sql = "CREATE TABLE t (
    a INT,
    KEY idx (a) USING BTREE COMMENT 'lookup' KEY_BLOCK_SIZE=8
  )";
  let stmt_li = common::parse(sql);
  let DdlAction::CreateIndex { def, .. } = ddl_action(&stmt_li[1]) else {
    panic!("expected CREATE INDEX");
  };
  assert_eq!(
    def.method.as_ref().map(|method| method.as_str()),
    Some("btree")
  );
  assert_eq!(def.name.as_ref().map(|name| name.as_str()), Some("idx"));
  parse_err("CREATE TABLE t (a INT, KEY idx (a) USING GARBAGE)");
}

#[test]
fn alter_table_parses_column_positioning_and_rejects_unknown_actions() {
  let sql = "ALTER TABLE t \
    ADD COLUMN c INT FIRST, \
    MODIFY COLUMN a INT AFTER b";
  let stmt_li = common::parse(sql);
  let DdlAction::AlterTable { action_li, .. } = ddl_action(&stmt_li[0]) else {
    panic!("expected ALTER TABLE");
  };
  assert_eq!(action_li.len(), 3);
  assert!(matches!(action_li[0], AlterTableAction::AddColumn(_)));
  common::parse("ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin");
  common::parse("ALTER TABLE t ALGORITHM=INPLACE, LOCK=NONE, ENGINE=InnoDB");
  parse_err("ALTER TABLE t FROBNICATE x");
  parse_err("ALTER TABLE t CONVERT TO CHARACTER utf8mb4");
}

#[test]
fn create_database_parses_options_and_rejects_unknown_trailing_tokens() {
  let sql = "CREATE DATABASE IF NOT EXISTS app \
    DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin COMMENT 'main'";
  let stmt_li = common::parse(sql);
  let DdlAction::CreateSchema {
    name,
    if_not_exists,
  } = ddl_action(&stmt_li[0])
  else {
    panic!("expected CREATE SCHEMA");
  };
  assert!(if_not_exists);
  assert_eq!(name.to_dotted(), "app");
  parse_err("CREATE DATABASE app GARBAGE");
}

#[test]
fn create_sequence_parses_options_and_rejects_unknown_trailing_tokens() {
  let sql = "CREATE SEQUENCE s START WITH 5 INCREMENT BY 2 \
    MINVALUE 1 MAXVALUE 100 CACHE 10 CYCLE";
  let stmt_li = common::parse(sql);
  let DdlAction::CreateSequence { def, .. } = ddl_action(&stmt_li[0]) else {
    panic!("expected CREATE SEQUENCE");
  };
  assert_eq!(def.start, 5);
  assert_eq!(def.increment, 2);
  assert_eq!(def.min_value, Some(1));
  assert_eq!(def.max_value, Some(100));
  assert!(def.cycle);

  let stmt_li = common::parse("CREATE SEQUENCE s NO MINVALUE NO MAXVALUE NOCYCLE NOCACHE");
  let DdlAction::CreateSequence { def, .. } = ddl_action(&stmt_li[0]) else {
    panic!("expected CREATE SEQUENCE");
  };
  assert_eq!(def.min_value, None);
  assert_eq!(def.max_value, None);
  assert!(!def.cycle);

  parse_err("CREATE SEQUENCE s GARBAGE");
  parse_err("CREATE SEQUENCE s CACHE");
}
