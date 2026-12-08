//! Cross-partition `UPDATE` row movement and its 2PC/trigger contract.

#[path = "support/move_fixture.rs"]
mod fixture;
mod support;

use core::future::Future;
use std::error::Error as StdError;

use anydb_base::{ColId, TimeoutBudget};
use anydb_partition::{
  Error, MovePlan, PartValue, PartitionDirectory, Result as PartResult, TriggerKind,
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
    catalog_epoch: 1,
    src_path: vec![0],
    dst_path: vec![1],
    src_key_li: vec![vec![val(5)]],
    dst_key_li: vec![vec![val(15)]],
    src_row: row_image(b"src", b"old", &[(7, b"i_old", b"old")]),
    dst_row: row_image(
      b"dst",
      b"new",
      &[(7, b"i_new", b"new"), (8, b"u_new", b"new")],
    ),
    unique_index_li: vec![UniqueIndexSpec {
      index_id: 8,
      key_col_li: vec![ColId::new(1)],
      nulls_not_distinct: false,
      partitioned: true,
    }],
  }
}

#[test]
fn cross_partition_move_forbids_one_pc_and_orders_triggers() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  let outcome = block_on(move_row(
    &mut host,
    &dir,
    &move_plan(),
    TimeoutBudget::empty(),
  ))?;
  assert!(outcome.cross_partition);
  assert_eq!(host.move_log.savepoint_cnt, 1);
  assert_eq!(
    outcome.trigger_li,
    vec![
      TriggerKind::BeforeUpdate,
      TriggerKind::BeforeDelete,
      TriggerKind::BeforeInsert,
      TriggerKind::AfterDelete,
      TriggerKind::AfterInsert,
      TriggerKind::Returning,
    ]
  );
  assert_eq!(host.move_log.locked_li, vec![(101, b"src".to_vec())]);
  assert_eq!(host.move_log.deleted_row_li, vec![(101, b"src".to_vec())]);
  assert_eq!(
    host.move_log.deleted_index_li,
    vec![(101, 7, b"i_old".to_vec(), Vec::new(), false)]
  );
  assert_eq!(
    host.move_log.inserted_index_li,
    vec![
      (102, 7, b"i_new".to_vec(), b"new".to_vec(), false),
      (102, 8, b"u_new".to_vec(), b"new".to_vec(), true),
    ]
  );
  assert_eq!(
    host.move_log.inserted_row_li,
    vec![(102, b"dst".to_vec(), b"new".to_vec())]
  );
  assert_eq!(host.move_log.event_li[0].new_value, Some(b"new".to_vec()));
  assert!(host.move_log.event_li[1].new_value.is_none());
  assert!(!host.move_log.rolled_back);
  assert!(
    host.move_log.released,
    "a successful move releases its savepoint"
  );
  Ok(())
}

#[test]
fn same_table_move_allows_one_phase_commit() -> TestResult {
  let dir = directory(true)?;
  let mut host = MemHost::new();
  let outcome = block_on(move_row(
    &mut host,
    &dir,
    &move_plan(),
    TimeoutBudget::empty(),
  ))?;
  assert!(!outcome.cross_partition);
  assert_eq!(
    outcome.trigger_li,
    vec![
      TriggerKind::BeforeUpdate,
      TriggerKind::AfterUpdate,
      TriggerKind::Returning,
    ]
  );
  let unique = host
    .move_log
    .inserted_index_li
    .iter()
    .find(|entry| entry.1 == 8)
    .ok_or("missing unique index insert")?;
  assert!(
    unique.4,
    "a same-table move still inserts its unique entry atomically"
  );
  Ok(())
}

#[test]
fn unique_conflict_rolls_back_after_delete() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  host.move_cfg.unique_conflict = true;
  let err = block_on(move_row(
    &mut host,
    &dir,
    &move_plan(),
    TimeoutBudget::empty(),
  ))
  .expect_err("unique conflict");
  assert!(matches!(err, Error::UniqueViolation(8)));
  assert!(host.move_log.rolled_back);
  assert!(!host.move_log.released, "a failed move keeps the savepoint");
  Ok(())
}

#[test]
fn missing_source_row_rolls_back_before_triggers() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  host.move_cfg.lock_present = false;
  let err = block_on(move_row(
    &mut host,
    &dir,
    &move_plan(),
    TimeoutBudget::empty(),
  ))
  .expect_err("missing source");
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
  let err = block_on(move_row(
    &mut host,
    &dir,
    &move_plan(),
    TimeoutBudget::empty(),
  ))
  .expect_err("stale row image");
  assert!(matches!(err, Error::SourceRowChanged));
  assert_eq!(err.sqlstate(), "40001");
  assert!(host.move_log.trigger_li.is_empty());
  assert!(host.move_log.rolled_back);
  Ok(())
}

#[test]
fn unique_index_insert_is_atomic_and_forbids_one_pc() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  block_on(move_row(
    &mut host,
    &dir,
    &move_plan(),
    TimeoutBudget::empty(),
  ))?;
  let unique = host
    .move_log
    .inserted_index_li
    .iter()
    .find(|entry| entry.1 == 8)
    .ok_or("missing unique index insert")?;
  assert!(
    unique.4,
    "a unique index insert must use Assertion::NotExist"
  );
  Ok(())
}

fn null_key_plan(nulls_not_distinct: bool) -> MovePlan {
  let mut plan = move_plan();
  plan.unique_index_li[0].nulls_not_distinct = nulls_not_distinct;
  let index = plan
    .dst_row
    .index_li
    .iter_mut()
    .find(|index| index.index_id == 8);
  if let Some(index) = index {
    index.has_null = true;
  }
  plan
}

#[test]
fn nulls_distinct_null_key_omits_the_not_exist_assertion() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  block_on(move_row(
    &mut host,
    &dir,
    &null_key_plan(false),
    TimeoutBudget::empty(),
  ))?;
  let unique = host
    .move_log
    .inserted_index_li
    .iter()
    .find(|entry| entry.1 == 8)
    .ok_or("missing unique index insert")?;
  assert!(
    !unique.4,
    "a NULL-bearing key of a NULLS DISTINCT index is never asserted"
  );
  Ok(())
}

#[test]
fn nulls_not_distinct_null_key_keeps_the_not_exist_assertion() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  block_on(move_row(
    &mut host,
    &dir,
    &null_key_plan(true),
    TimeoutBudget::empty(),
  ))?;
  let unique = host
    .move_log
    .inserted_index_li
    .iter()
    .find(|entry| entry.1 == 8)
    .ok_or("missing unique index insert")?;
  assert!(
    unique.4,
    "NULLS NOT DISTINCT still asserts uniqueness for a NULL key"
  );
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
    partitioned: true,
  }];
  let err = block_on(move_row(&mut host, &dir, &plan, TimeoutBudget::empty()))
    .expect_err("missing partition key");
  assert!(matches!(err, Error::PartitionKeyNotInUnique(9)));
  assert_eq!(host.move_log.savepoint_cnt, 0);
  Ok(())
}

#[test]
fn destination_key_must_route_to_destination() -> TestResult {
  let dir = directory(false)?;
  let mut host = MemHost::new();
  let mut plan = move_plan();
  plan.dst_key_li = vec![vec![val(5)]];
  let err = block_on(move_row(&mut host, &dir, &plan, TimeoutBudget::empty()))
    .expect_err("wrong destination");
  assert_eq!(err.sqlstate(), "42P17");
  assert_eq!(host.move_log.savepoint_cnt, 0);

  let mut plan = move_plan();
  plan.src_key_li = vec![vec![val(15)]];
  let err =
    block_on(move_row(&mut host, &dir, &plan, TimeoutBudget::empty())).expect_err("wrong source");
  assert_eq!(err.sqlstate(), "42P17");
  Ok(())
}
