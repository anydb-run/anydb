//! Full and concurrent materialized-view refresh.

mod support;

use core::future::Future;
use std::error::Error as StdError;

use anydb_base::{ColId, TimeoutBudget};
use anydb_partition::{
  Error, MatView, Result as PartResult, SnapshotRow, UniqueIndex, refresh_concurrently,
  refresh_full, validate_concurrent,
};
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

fn index() -> UniqueIndex {
  UniqueIndex {
    index_id: 9,
    key_col_li: vec![ColId::new(1)],
    partial: false,
    expression: false,
    nulls_not_distinct: false,
    valid: true,
    deferrable: false,
  }
}

fn build_view(phys: i64) -> MatView {
  let mut view = MatView::new(1, "mv", phys);
  view.unique_index_li.push(index());
  view
}

fn row(key: &[u8], value: &[u8]) -> SnapshotRow {
  SnapshotRow {
    key: key.to_vec(),
    value: value.to_vec(),
  }
}

#[test]
fn full_refresh_swaps_and_destroys_old_range() -> TestResult {
  let mut host = MemHost::new();
  host.view_phys.insert(1, 500);
  let mut view = build_view(500);
  let outcome = block_on(refresh_full(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  ))?;
  assert_eq!(outcome.old_phys_table_id, 500);
  assert_eq!(outcome.new_phys_table_id, 501);
  assert_eq!(view.phys_table_id, 501);
  assert!(view.populated);
  assert_eq!(
    view.refresh_epoch, 1,
    "a full swap advances the durable refresh epoch"
  );
  assert_eq!(host.swap_log.len(), 1);
  assert_eq!(host.swap_log[0].old_phys_table_id, 500);
  assert_eq!(host.swap_log[0].new_phys_table_id, 501);
  assert_eq!(host.view_phys.get(&1), Some(&501));
  assert_eq!(*host.destroyed_li.borrow(), vec![500]);
  assert!(
    block_on(refresh_full(
      &mut host,
      &mut view,
      501,
      TimeoutBudget::empty()
    ))
    .is_err()
  );
  Ok(())
}

#[test]
fn concurrent_refresh_applies_minimal_symmetric_difference() -> TestResult {
  let mut host = MemHost::new();
  host
    .snapshot_li
    .insert(500, vec![row(b"a", b"1"), row(b"b", b"2"), row(b"c", b"3")]);
  host.snapshot_li.insert(
    501,
    vec![row(b"a", b"1"), row(b"b", b"22"), row(b"d", b"4")],
  );
  let mut view = build_view(500);
  let outcome = block_on(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  ))?;
  assert_eq!(outcome.unchanged, 1);
  assert_eq!(outcome.deleted, 1);
  assert_eq!(outcome.updated, 1);
  assert_eq!(outcome.inserted, 1);
  assert_eq!(host.diff_log.len(), 1);
  let diff = &host.diff_log[0];
  assert_eq!(diff.expected_phys_table_id, 500);
  assert_eq!(diff.delete_key_li, vec![b"c".to_vec()]);
  assert_eq!(diff.update_li, vec![row(b"b", b"22")]);
  assert_eq!(diff.insert_li, vec![row(b"d", b"4")]);
  assert_eq!(*host.destroyed_li.borrow(), vec![501]);
  assert!(
    host.swap_log.is_empty(),
    "concurrent refresh never swaps tables"
  );
  Ok(())
}

#[test]
fn unpopulated_or_unsuitably_indexed_view_is_rejected() -> TestResult {
  let mut host = MemHost::new();
  let mut view = build_view(500);
  view.populated = false;
  let err = block_on(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  ))
  .expect_err("unpopulated");
  assert_eq!(err.sqlstate(), "55000");

  let mut view = build_view(500);
  view.unique_index_li = vec![UniqueIndex {
    index_id: 10,
    key_col_li: vec![ColId::new(1)],
    partial: true,
    expression: false,
    nulls_not_distinct: false,
    valid: true,
    deferrable: false,
  }];
  let err = validate_concurrent(&view).expect_err("partial index");
  assert_eq!(err.sqlstate(), "55000");
  assert!(matches!(err, Error::NoSuitableUniqueIndex(_)));

  let mut view = build_view(500);
  view.unique_index_li[0].expression = true;
  assert!(validate_concurrent(&view).is_err());
  Ok(())
}

#[test]
fn duplicate_snapshot_keys_are_rejected() -> TestResult {
  let mut host = MemHost::new();
  host
    .snapshot_li
    .insert(500, vec![row(b"a", b"1"), row(b"a", b"1")]);
  host.snapshot_li.insert(501, vec![row(b"a", b"1")]);
  let mut view = build_view(500);
  let err = block_on(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  ))
  .expect_err("duplicate old");
  assert_eq!(err.sqlstate(), "21000");

  host.snapshot_li.insert(500, vec![row(b"a", b"1")]);
  host
    .snapshot_li
    .insert(501, vec![row(b"a", b"1"), row(b"a", b"2")]);
  let err = block_on(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  ))
  .expect_err("duplicate new");
  assert_eq!(err.sqlstate(), "21000");
  Ok(())
}

#[test]
fn concurrent_refresh_rejects_the_visible_table_as_snapshot() -> TestResult {
  let mut host = MemHost::new();
  host.snapshot_li.insert(500, vec![row(b"a", b"1")]);
  let mut view = build_view(500);
  let err = block_on(refresh_concurrently(
    &mut host,
    &mut view,
    500,
    TimeoutBudget::empty(),
  ))
  .expect_err("same table");
  assert_eq!(err.sqlstate(), "42809");
  assert!(host.diff_log.is_empty());
  Ok(())
}

#[test]
fn concurrent_refresh_handles_interleaved_keys() -> TestResult {
  let mut host = MemHost::new();
  host
    .snapshot_li
    .insert(500, vec![row(b"a", b"1"), row(b"c", b"3"), row(b"e", b"5")]);
  host.snapshot_li.insert(
    501,
    vec![
      row(b"b", b"2"),
      row(b"c", b"33"),
      row(b"d", b"4"),
      row(b"e", b"5"),
    ],
  );
  let mut view = build_view(500);
  let outcome = block_on(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  ))?;
  assert_eq!(outcome.unchanged, 1);
  assert_eq!(outcome.deleted, 1);
  assert_eq!(outcome.updated, 1);
  assert_eq!(outcome.inserted, 2);
  let diff = &host.diff_log[0];
  assert_eq!(diff.delete_key_li, vec![b"a".to_vec()]);
  assert_eq!(diff.update_li, vec![row(b"c", b"33")]);
  assert_eq!(diff.insert_li, vec![row(b"b", b"2"), row(b"d", b"4")]);
  Ok(())
}

#[test]
fn full_refresh_populates_an_empty_view() -> TestResult {
  let mut host = MemHost::new();
  let mut view = build_view(500);
  view.populated = false;
  block_on(refresh_full(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  ))?;
  assert!(view.populated);
  assert_eq!(view.phys_table_id, 501);
  assert_eq!(view.refresh_epoch, 1);
  assert_eq!(*host.destroyed_li.borrow(), vec![500]);
  Ok(())
}
