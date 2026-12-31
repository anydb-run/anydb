//! Full and streaming concurrent materialized-view refresh.

mod mv_support;

use core::{future::Future, pin::Pin};
use std::error::Error as StdError;

use anydb_base::{ColId, TimeoutBudget};
use anydb_ddl::{
  Error, MATVIEW_COMMIT_BATCH, MatView, Result as DdlResult, SnapshotRow, UniqueIndex,
  refresh_concurrently, refresh_full, validate_concurrent,
};
use hio::MockRuntime;
use mv_support::MemHost;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

// Type-erase runtime futures so `block_on` coroutines stay shallow under default recursion limits.
fn box_fut<'a, F: Future + 'a>(fut: F) -> Pin<Box<dyn Future<Output = F::Output> + 'a>> {
  Box::pin(fut)
}

fn block_on<T>(fut: Pin<Box<dyn Future<Output = DdlResult<T>> + '_>>) -> DdlResult<T> {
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
  let mut view = build_view(500);
  let outcome = block_on(box_fut(refresh_full(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))?;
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
  assert_eq!(*host.destroyed_li.borrow(), vec![500]);
  let same_err = block_on(box_fut(refresh_full(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))
  .expect_err("refresh_full to same phys_table_id must fail");
  assert!(
    matches!(same_err, Error::InvalidMatView(_)),
    "expected InvalidMatView, got {same_err:?}"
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
  let outcome = block_on(box_fut(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))?;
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
fn concurrent_refresh_streams_the_diff_in_bounded_chunks() -> TestResult {
  let mut host = MemHost::new();
  let old_li: Vec<SnapshotRow> = (0..MATVIEW_COMMIT_BATCH + 88)
    .map(|idx| row(format!("k{idx:04}").as_bytes(), b"1"))
    .collect();
  host.snapshot_li.insert(500, old_li);
  host.snapshot_li.insert(501, Vec::new());
  let mut view = build_view(500);
  let outcome = block_on(box_fut(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))?;
  assert_eq!(outcome.deleted as usize, MATVIEW_COMMIT_BATCH + 88);
  assert_eq!(
    host.diff_log.len(),
    2,
    "a snapshot above the batch size commits in bounded chunks"
  );
  assert_eq!(host.diff_log[0].delete_key_li.len(), MATVIEW_COMMIT_BATCH);
  assert!(
    host.diff_log[0].destroy_phys_li.is_empty(),
    "the snapshot is retained until the final chunk"
  );
  assert_eq!(host.diff_log[1].destroy_phys_li, vec![501]);
  assert_eq!(view.refresh_epoch, 1);
  Ok(())
}

#[test]
fn concurrent_refresh_fails_fast_when_another_fence_is_held() -> TestResult {
  let mut host = MemHost::new();
  host.snapshot_li.insert(500, vec![row(b"a", b"1")]);
  host.claim_li.insert(1, 0);
  let mut view = build_view(500);
  let err = block_on(box_fut(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))
  .expect_err("a held refresh fence must reject the second writer");
  assert!(matches!(
    err,
    Error::RefreshEpochChanged {
      view_id: 1,
      expected: 0
    }
  ));
  assert!(
    host.diff_log.is_empty(),
    "a fenced refresh must not touch the visible table"
  );
  assert_eq!(host.claim_li.get(&1), Some(&0));
  Ok(())
}

#[test]
fn begin_refresh_failure_reclaims_the_snapshot() -> TestResult {
  let mut host = MemHost::new();
  host.fail_begin_refresh.set(true);
  let mut view = build_view(500);
  let err = block_on(box_fut(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))
  .expect_err("the injected fence claim is rejected");
  assert!(matches!(err, Error::Host(_)));
  assert_eq!(
    *host.destroyed_li.borrow(),
    vec![501],
    "the unused snapshot is collected before returning"
  );
  assert!(
    !host.claim_li.contains_key(&1),
    "a rejected claim leaves no fence"
  );
  assert!(host.diff_log.is_empty());
  Ok(())
}

#[test]
fn read_ts_failure_reclaims_the_snapshot_and_fence() -> TestResult {
  let mut host = MemHost::new();
  host.fail_read_ts.set(true);
  let mut view = build_view(500);
  let err = block_on(box_fut(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))
  .expect_err("the injected timestamp allocation is rejected");
  assert!(matches!(err, Error::Host(_)));
  assert_eq!(
    *host.destroyed_li.borrow(),
    vec![501],
    "a failed scan still collects the snapshot"
  );
  assert!(
    !host.claim_li.contains_key(&1),
    "a failed scan releases its fence"
  );
  assert!(
    host.needs_reload.borrow().is_empty(),
    "no chunk reached the visible table"
  );
  assert!(host.diff_log.is_empty());
  Ok(())
}

#[test]
fn midway_failure_marks_the_view_for_reload() -> TestResult {
  let mut host = MemHost::new();
  let old_li: Vec<SnapshotRow> = (0..MATVIEW_COMMIT_BATCH + 8)
    .map(|idx| row(format!("k{idx:04}").as_bytes(), b"1"))
    .collect();
  host.snapshot_li.insert(500, old_li);
  host.snapshot_li.insert(501, Vec::new());
  host.fail_apply_after.set(Some(1));
  let mut view = build_view(500);
  let err = block_on(box_fut(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))
  .expect_err("the second chunk is injected to fail");
  assert!(matches!(err, Error::Host(_)));
  assert_eq!(
    host.diff_log.len(),
    1,
    "only the first chunk reached the visible table"
  );
  assert_eq!(view.refresh_epoch, 0, "a failed refresh cannot publish");
  assert_eq!(*host.needs_reload.borrow(), vec![1]);
  assert!(
    !host.claim_li.contains_key(&1),
    "the failed refresh releases its fence"
  );
  assert_eq!(
    *host.destroyed_li.borrow(),
    vec![501],
    "the abandoned snapshot is still collected"
  );
  Ok(())
}

#[test]
fn unpopulated_or_unsuitably_indexed_view_is_rejected() -> TestResult {
  let mut host = MemHost::new();
  let mut view = build_view(500);
  view.populated = false;
  let err = block_on(box_fut(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))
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
  assert!(matches!(
    validate_concurrent(&view),
    Err(Error::NoSuitableUniqueIndex(_))
  ));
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
  let err = block_on(box_fut(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))
  .expect_err("duplicate old");
  assert_eq!(err.sqlstate(), "21000");

  host.snapshot_li.insert(500, vec![row(b"a", b"1")]);
  host
    .snapshot_li
    .insert(501, vec![row(b"a", b"1"), row(b"a", b"2")]);
  let err = block_on(box_fut(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))
  .expect_err("duplicate new");
  assert_eq!(err.sqlstate(), "21000");
  Ok(())
}

#[test]
fn concurrent_refresh_rejects_the_visible_table_as_snapshot() -> TestResult {
  let mut host = MemHost::new();
  host.snapshot_li.insert(500, vec![row(b"a", b"1")]);
  let mut view = build_view(500);
  let err = block_on(box_fut(refresh_concurrently(
    &mut host,
    &mut view,
    500,
    TimeoutBudget::empty(),
  )))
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
  let outcome = block_on(box_fut(refresh_concurrently(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))?;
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
  block_on(box_fut(refresh_full(
    &mut host,
    &mut view,
    501,
    TimeoutBudget::empty(),
  )))?;
  assert!(view.populated);
  assert_eq!(view.phys_table_id, 501);
  assert_eq!(view.refresh_epoch, 1);
  assert_eq!(*host.destroyed_li.borrow(), vec![500]);
  Ok(())
}
