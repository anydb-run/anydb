//! r11k4: every online index backfill chunk must use its own transaction start
//! timestamp, revalidate its main rows at that snapshot, and never replay a
//! rolled-back transaction identity.

#[path = "r11k4_index_backfill_txn_identity/harness.rs"]
mod harness;
#[path = "r11k4_index_backfill_txn_identity/revalidate.rs"]
mod revalidate;

use anydb_base::{ColId, IndexId, OwnedDatum, TimeoutBudget};
use anydb_catalog::{FIRST_USER_OID, IndexMeta};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor};
use anydb_index::{Handle, Row};
use anydb_spi_rel::IndexState;
use anydb_store::TableStore;
use harness::{
  RecordBackend, SafePointCluster, TestResult, abort_token, assert_distinct_ts, backend, begin,
  call, index_bounds, insert_row_li, safe_point_req, seed_parent, table_meta,
};
use hio::MockRuntime;

fn row_named(handle: i64, name: String) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

#[test]
fn r11k4_each_backfill_chunk_commits_with_its_own_start_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = SafePointCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 300, 200_000);
    let row_li: Vec<_> = (1..=4_100_i64)
      .map(|handle| (handle, row_named(handle, format!("v{handle:05}"))))
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let index_id = IndexId::new(300);
    let index = IndexMeta::new(
      index_id,
      "idx_r11k4",
      FIRST_USER_OID + 300,
      vec![ColId::new(2)],
    );
    let bounds = index_bounds(&meta, &index)?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let record = RecordBackend::new(
      backend(&cluster)?,
      cluster.clone(),
      store.row_prefix(),
      bounds,
    );
    let executor =
      DdlExecutor::new(record.clone(), DEFAULT_DDL_SHARD_CNT, 1)?.with_backfill_concurrency(1);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index.clone(),
        ColId::new(1),
        1_024,
        safe_point_req(&cluster, call(&abort)),
      )
      .await?;
    assert_eq!(report.backfilled_n, 4_100);
    assert_eq!(
      report.meta.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    {
      let state = record.state.borrow();
      assert!(state.hook_err.is_none(), "{:?}", state.hook_err);
      assert!(state.scan_ts_li.len() > 1, "expected multiple scan pages");
      let scan_ts = state.scan_ts_li[0];
      assert!(scan_ts > 0);
      assert!(
        state.scan_ts_li.iter().all(|ts| *ts == scan_ts),
        "every scan page must share the snapshot timestamp: {:?}",
        state.scan_ts_li
      );
      assert!(
        state.write_ts_li.len() >= 2,
        "expected at least two backfill chunks: {:?}",
        state.write_ts_li
      );
      assert_distinct_ts(&state.write_ts_li);
      assert!(
        state.write_ts_li.iter().all(|ts| *ts > scan_ts),
        "a chunk must not commit under the shared scan snapshot: {:?} vs {scan_ts}",
        state.write_ts_li
      );
      assert_eq!(state.commit_li.len(), state.write_ts_li.len());
      for (idx, (start_ts, commit_ts)) in state.commit_li.iter().enumerate() {
        assert_eq!(*start_ts, state.write_ts_li[idx]);
        assert!(*commit_ts > *start_ts);
      }
    }

    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let index_meta = report.meta.index(index_id).ok_or("missing index")?.clone();
    let spec = read_store.prepare_backfill(&index_meta)?;
    let mut expected = Vec::with_capacity(row_li.len());
    for (handle, row) in &row_li {
      let row = Row::from_field_li(row.clone());
      if let Some(entry) = spec.entry(&row, &Handle::Int(*handle))? {
        expected.push((entry.key, entry.value));
      }
    }
    expected.sort();
    let mut reader = begin(&cluster).await?;
    let mut actual = read_store
      .scan_index(&mut reader, &index_meta, (None, None), 8_192, false)
      .await?;
    reader.rollback().await?;
    actual.sort();
    assert_eq!(actual, expected);
    Ok(())
  }))
}

#[test]
fn r11k4_backfill_verifies_an_undetermined_commit_before_replaying() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = SafePointCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 301, 201_024);
    let row_li: Vec<_> = (1..=2_i64)
      .map(|handle| (handle, row_named(handle, format!("u{handle}"))))
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let index_id = IndexId::new(301);
    let index = IndexMeta::new(
      index_id,
      "idx_r11k4_undetermined",
      FIRST_USER_OID + 301,
      vec![ColId::new(2)],
    );
    let bounds = index_bounds(&meta, &index)?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let record = RecordBackend::new(
      backend(&cluster)?,
      cluster.clone(),
      store.row_prefix(),
      bounds,
    );
    let executor =
      DdlExecutor::new(record.clone(), DEFAULT_DDL_SHARD_CNT, 1)?.with_backfill_concurrency(1);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    record.inject_undetermined_once();
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        8,
        safe_point_req(&cluster, call(&abort)),
      )
      .await?;
    assert_eq!(report.backfilled_n, 2);
    {
      let state = record.state.borrow();
      assert_eq!(
        state.commit_index_cnt, 1,
        "a landed undetermined commit must be verified instead of replayed"
      );
      assert_eq!(state.commit_li.len(), 1);
    }
    let read_store = TableStore::new(report.meta, ColId::new(1))?;
    let index_meta = read_store
      .meta()
      .index(index_id)
      .ok_or("missing index")?
      .clone();
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      read_store
        .scan_index(&mut reader, &index_meta, (None, None), 100, false)
        .await?
        .len(),
      2
    );
    reader.rollback().await?;
    Ok(())
  }))
}
