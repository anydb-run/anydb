//! Cross-partition `UPDATE` row movement and its 2PC/trigger contract.

#[path = "support/move_fixture.rs"]
mod fixture;
mod support;

use core::future::Future;
use std::error::Error as StdError;

use anydb_base::ColId;
use anydb_partition::{
  CommitShape, Error, MovePlan, PartValue, PartitionDirectory, Result as PartResult, TriggerKind,
  UniqueIndexSpec, move_row,
};
use fixture::{range_part, range_scheme, row_image};
use hio::MockRuntime;
use support::MemHost;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn block_on<T>(fut: impl Future<Output = PartResult<T>>) -> PartResult<T> {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(fut)
}

fn val(value: i64) -> PartValue {
  PartValue::Int(value)
}

fn directory(same_phys: bool) -> PartResult<PartitionDirectory> {
  let dst_phys = if same_phys { 101 } else { 102 };
  Ok(PartitionDirectory::new(range_scheme(vec![
    range_part("p1", 11, 101, 1, 10),
    range_part("p2", 12, dst_phys, 10, 20),
  ])?))
}

fn move_plan() -> MovePlan {
  MovePlan {
    src_path: vec![0],
    dst_path: vec![1],
    src_key_li: vec![vec![val(5)]],
    dst_key_li: vec![vec![val(15)]],
    src_row: row_image(b"src", b"old", &[(7, b"i_old")]),
    dst_row: row_image(b"dst", b"new", &[(7, b"i_new"), (8, b"u_new")]),
    unique_index_li: vec![UniqueIndexSpec {
      index_id: 8,
      key_col_li: vec![ColId::new(1)],
      nulls_not_distinct: false,
    }],
  }
}

#[test]
fn cross_partition_move_forbids_one_pc_and_orders_triggers() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  let outcome = block_on(move_row(&mut host, &dir, &move_plan()))?;
  assert_eq!(outcome.commit, CommitShape::TwoPc);
  assert!(outcome.one_pc_forbidden);
  let begun = host.move_log.begun.expect("begin");
  assert_eq!(begun.src_phys_table_id, 101);
  assert_eq!(begun.dst_phys_table_id, 102);
  assert!(begun.forbid_one_pc);
  assert!(host.move_log.committed.expect("commit").forbid_one_pc);
  assert_eq!(
    outcome.trigger_li,
    vec![
      TriggerKind::BeforeUpdate,
      TriggerKind::BeforeDelete,
      TriggerKind::AfterDelete,
      TriggerKind::BeforeInsert,
      TriggerKind::AfterInsert,
      TriggerKind::Returning,
    ]
  );
  assert_eq!(host.move_log.locked_li, vec![(101, b"src".to_vec())]);
  assert_eq!(host.move_log.deleted_row_li, vec![(101, b"src".to_vec())]);
  assert_eq!(
    host.move_log.deleted_index_li,
    vec![(101, 7, b"i_old".to_vec())]
  );
  assert_eq!(
    host.move_log.inserted_index_li,
    vec![(102, 7, b"i_new".to_vec()), (102, 8, b"u_new".to_vec()),]
  );
  assert_eq!(
    host.move_log.inserted_row_li,
    vec![(102, b"dst".to_vec(), b"new".to_vec())]
  );
  assert_eq!(host.move_log.event_li[0].new_value, Some(b"new".to_vec()));
  assert!(host.move_log.event_li[1].new_value.is_none());
  assert_eq!(host.move_log.probed_li.len(), 1);
  assert_eq!(host.move_log.probed_li[0].index.index_id, 8);
  assert!(host.move_log.probed_li[0].exclude_row_key.is_none());
  assert!(!host.move_log.rolled_back);
  Ok(())
}

#[test]
fn same_table_move_allows_one_phase_commit() -> TestResult {
  let dir = directory(true)?;
  let mut host = MemHost::new();
  let outcome = block_on(move_row(&mut host, &dir, &move_plan()))?;
  assert!(!outcome.one_pc_forbidden);
  assert_eq!(outcome.commit, CommitShape::AsyncCommit);
  assert!(!host.move_log.begun.expect("begin").forbid_one_pc);
  assert_eq!(
    host.move_log.probed_li[0].exclude_row_key,
    Some(b"src".to_vec())
  );
  Ok(())
}

#[test]
fn unique_conflict_rolls_back_after_delete() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  host.move_cfg.unique_conflict = true;
  let err = block_on(move_row(&mut host, &dir, &move_plan())).expect_err("unique conflict");
  assert!(matches!(err, Error::UniqueViolation(8)));
  assert!(host.move_log.rolled_back);
  assert!(host.move_log.committed.is_none());
  Ok(())
}

#[test]
fn missing_source_row_rolls_back_before_triggers() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  host.move_cfg.lock_present = false;
  let err = block_on(move_row(&mut host, &dir, &move_plan())).expect_err("missing source");
  assert!(matches!(err, Error::SourceRowMissing));
  assert!(host.move_log.rolled_back);
  assert!(host.move_log.trigger_li.is_empty());
  Ok(())
}

#[test]
fn concurrent_modification_of_the_locked_row_fails_the_move() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  host.move_cfg.lock_value = Some(b"rewritten".to_vec());
  let err = block_on(move_row(&mut host, &dir, &move_plan())).expect_err("stale row image");
  assert!(matches!(err, Error::SourceRowChanged));
  assert_eq!(err.sqlstate(), "40001");
  assert!(host.move_log.trigger_li.is_empty());
  assert!(host.move_log.rolled_back);
  assert!(host.move_log.committed.is_none());
  Ok(())
}

#[test]
fn forbidden_one_pc_backend_is_rejected() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  host.move_cfg.force_one_pc = true;
  let err = block_on(move_row(&mut host, &dir, &move_plan())).expect_err("backend used 1PC");
  assert_eq!(err.sqlstate(), "0A000");
  Ok(())
}

#[test]
fn unique_index_must_cover_partition_key() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  let mut plan = move_plan();
  plan.unique_index_li = vec![UniqueIndexSpec {
    index_id: 9,
    key_col_li: vec![ColId::new(2)],
    nulls_not_distinct: false,
  }];
  let err = block_on(move_row(&mut host, &dir, &plan)).expect_err("missing partition key");
  assert!(matches!(err, Error::PartitionKeyNotInUnique(9)));
  assert!(host.move_log.begun.is_none());
  Ok(())
}

#[test]
fn destination_key_must_route_to_destination() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  let mut plan = move_plan();
  plan.dst_key_li = vec![vec![val(5)]];
  let err = block_on(move_row(&mut host, &dir, &plan)).expect_err("wrong destination");
  assert_eq!(err.sqlstate(), "42P17");
  assert!(host.move_log.begun.is_none());

  let mut plan = move_plan();
  plan.src_key_li = vec![vec![val(15)]];
  let err = block_on(move_row(&mut host, &dir, &plan)).expect_err("wrong source");
  assert_eq!(err.sqlstate(), "42P17");
  Ok(())
}
