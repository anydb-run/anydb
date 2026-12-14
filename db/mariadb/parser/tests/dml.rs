mod common;

use anydb_base::{LockStrength, LockWait};
use anydb_sql_ir::{
  ConflictAction, ConflictClause, ConflictTarget, FromItem, InsertSource, IrStmt, JoinCondition,
  JoinKind, QueryStmt,
};

fn select(sql: &str) -> QueryStmt {
  let mut stmt_li = common::parse(sql);
  let Some(IrStmt::Select(query)) = stmt_li.pop() else {
    panic!("expected a SELECT statement");
  };
  *query
}

#[test]
fn insert_on_duplicate_key_update_lowers_to_a_do_update_clause() {
  let sql = "INSERT INTO t (a, b) VALUES (1, 2), (3, 4) \
             ON DUPLICATE KEY UPDATE b = VALUES(b)";
  let stmt_li = common::parse(sql);
  let IrStmt::Insert(insert) = &stmt_li[0] else {
    panic!("expected INSERT");
  };
  assert_eq!(insert.column_li.len(), 2);
  let InsertSource::RowList(row_li) = &insert.source else {
    panic!("expected a row list");
  };
  assert_eq!(row_li.len(), 2);
  let Some(ConflictClause {
    target: ConflictTarget::Any,
    action: ConflictAction::DoUpdate { set_li, .. },
  }) = &insert.on_conflict
  else {
    panic!("expected ON DUPLICATE KEY UPDATE");
  };
  assert_eq!(set_li.len(), 1);
  assert_eq!(set_li[0].target.as_str(), "b");
}

#[test]
fn insert_ignore_lowers_to_do_nothing() {
  let stmt_li = common::parse("INSERT IGNORE INTO t (a) VALUES (1)");
  let IrStmt::Insert(insert) = &stmt_li[0] else {
    panic!("expected INSERT");
  };
  let Some(ConflictClause {
    action: ConflictAction::DoNothing,
    ..
  }) = &insert.on_conflict
  else {
    panic!("expected INSERT IGNORE conflict action");
  };
}

#[test]
fn replace_into_lowers_to_an_upsert_over_the_target_columns() {
  let stmt_li = common::parse("REPLACE INTO t (a, b) VALUES (1, 2)");
  let IrStmt::Insert(insert) = &stmt_li[0] else {
    panic!("expected INSERT lowering");
  };
  let Some(ConflictClause {
    action: ConflictAction::DoUpdate { set_li, .. },
    ..
  }) = &insert.on_conflict
  else {
    panic!("expected a replace conflict action");
  };
  assert_eq!(set_li.len(), 2);
  assert_eq!(set_li[0].target.as_str(), "a");
  assert_eq!(set_li[1].target.as_str(), "b");
}

#[test]
fn insert_select_keeps_the_query_source() {
  let stmt_li = common::parse("INSERT INTO t (a) SELECT x FROM s");
  let IrStmt::Insert(insert) = &stmt_li[0] else {
    panic!("expected INSERT");
  };
  assert!(matches!(&insert.source, InsertSource::Query(_)));
}

#[test]
fn multi_table_update_keeps_the_join_tree() {
  let sql = "UPDATE t1 JOIN t2 ON t1.id = t2.id \
             SET t1.x = t2.y WHERE t1.id > 0";
  let stmt_li = common::parse(sql);
  let IrStmt::Update(update) = &stmt_li[0] else {
    panic!("expected UPDATE");
  };
  assert_eq!(update.table.to_dotted(), "t1");
  assert_eq!(update.from_li.len(), 1);
  assert!(matches!(
    &update.from_li[0],
    FromItem::Join {
      kind: JoinKind::Inner,
      condition: JoinCondition::On(_),
      ..
    }
  ));
  assert_eq!(update.set_li.len(), 1);
  assert_eq!(update.set_li[0].target.as_str(), "x");
  assert!(update.where_clause.is_some());
}

#[test]
fn comma_update_splits_the_first_table_from_the_rest() {
  let stmt_li = common::parse("UPDATE t1, t2 SET t1.a = t2.b");
  let IrStmt::Update(update) = &stmt_li[0] else {
    panic!("expected UPDATE");
  };
  assert_eq!(update.table.to_dotted(), "t1");
  assert_eq!(update.from_li.len(), 1);
}

#[test]
fn multi_table_delete_uses_the_join_tree_as_its_using_list() {
  let sql = "DELETE t1, t2 FROM t1 JOIN t2 ON t1.id = t2.id WHERE t1.x = 1";
  let stmt_li = common::parse(sql);
  let IrStmt::Delete(delete) = &stmt_li[0] else {
    panic!("expected DELETE");
  };
  assert_eq!(delete.table.to_dotted(), "t1");
  assert_eq!(delete.using_li.len(), 1);
  assert!(matches!(&delete.using_li[0], FromItem::Join { .. }));
  assert!(delete.where_clause.is_some());
}

#[test]
fn single_table_delete_has_no_using_list() {
  let stmt_li = common::parse("DELETE FROM t WHERE id = 1");
  let IrStmt::Delete(delete) = &stmt_li[0] else {
    panic!("expected DELETE");
  };
  assert_eq!(delete.table.to_dotted(), "t");
  assert!(delete.using_li.is_empty());
}

#[test]
fn row_locking_clauses_carry_strength_and_wait_policy() {
  let query = select("SELECT * FROM t FOR UPDATE NOWAIT");
  assert_eq!(query.locking_li[0].strength, LockStrength::Update);
  assert_eq!(query.locking_li[0].wait, LockWait::NoWait);

  let query = select("SELECT * FROM t FOR UPDATE SKIP LOCKED");
  assert_eq!(query.locking_li[0].wait, LockWait::SkipLocked);

  let query = select("SELECT * FROM t LOCK IN SHARE MODE");
  assert_eq!(query.locking_li[0].strength, LockStrength::Share);
  assert_eq!(query.locking_li[0].wait, LockWait::Block);
}
