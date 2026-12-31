//! Resume and revalidation tests for online index backfill transaction identity.

use std::rc::Rc;

use anydb_base::{ColId, IndexId, OwnedDatum, TimeoutBudget};
use anydb_catalog::{FIRST_USER_OID, IndexMeta};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, load_table};
use anydb_index::{Handle, Row};
use anydb_spi_rel::IndexState;
use anydb_store::TableStore;
use hio::Runtime;
use hio_sync::AbortSource;

use super::harness::{
  DB_ID, KeyPair, RecordBackend, SCHEMA_ID, SafePointCluster, TestResult, abort_token,
  assert_distinct_ts, backend, begin, index_bounds, insert_row_li, seed_parent, submit_index_job,
  table_meta,
};

#[test]
fn r11k4_backfill_revalidates_changes_and_resumes_with_fresh_txns() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = SafePointCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 302, 202_048);
    let index_id = IndexId::new(302);
    let mut index = IndexMeta::new(
      index_id,
      "idx_r11k4_resume",
      FIRST_USER_OID + 302,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 302, 202_048);
    let row_li: Vec<_> = (1..=1_100_i64)
      .map(|handle| (handle, row_named(handle, format!("v{handle:04}"))))
      .collect();
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(seed_meta, ColId::new(1))?;
    let bounds = index_bounds(&meta, &index)?;
    let record = RecordBackend::new(
      backend(&cluster)?,
      cluster.clone(),
      store.row_prefix(),
      bounds,
    );
    record.hook_once(meta.clone());
    let executor = DdlExecutor::new(record.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1_024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    submit_index_job(&executor, 302, &index).await?;

    let source = Rc::new(AbortSource::new());
    let token = source.token();
    record.abort_after_scan(2, Rc::clone(&source));
    let started = executor
      .recover_index_jobs(&cluster, TimeoutBudget::empty(), &token, 1)
      .await?;
    assert_eq!(started, 0, "the cancelled recovery must not be counted");
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      302,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::WriteReorg)
    );

    record.clear_abort();
    let resume_abort = abort_token();
    let started = executor
      .recover_index_jobs(&cluster, TimeoutBudget::empty(), &resume_abort, 1)
      .await?;
    assert_eq!(started, 1);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      302,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    {
      let state = record.state.borrow();
      assert!(state.hook_err.is_none(), "{:?}", state.hook_err);
      assert!(
        !state.write_ts_li.is_empty(),
        "expected backfill writes on resume: {:?}",
        state.write_ts_li
      );
      assert_distinct_ts(&state.write_ts_li);
      for ts in &state.write_ts_li {
        assert!(
          !state.scan_ts_li.contains(ts),
          "a transaction must not reuse a scan snapshot: {ts} in {:?}",
          state.scan_ts_li
        );
      }
    }

    let read_store = TableStore::new(loaded, ColId::new(1))?;
    let mut expected = Vec::with_capacity(1_099);
    expected.push((1_i64, String::from("a2")));
    for handle in 3..=1_100_i64 {
      expected.push((handle, format!("v{handle:04}")));
    }
    let mut expected_pairs = Vec::with_capacity(expected.len());
    for (handle, name) in expected {
      let row = Row::from_field_li(row_named(handle, name));
      if let Some(entry) = store_entry(&read_store, &index, &row, handle)? {
        expected_pairs.push(entry);
      }
    }
    expected_pairs.sort();
    let mut reader = begin(&cluster).await?;
    let mut actual = read_store
      .scan_index(&mut reader, &index, (None, None), 2_048, false)
      .await?;
    reader.rollback().await?;
    actual.sort();
    assert_eq!(actual, expected_pairs);
    Ok(())
  }))
}

fn row_named(handle: i64, name: String) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn store_entry(
  store: &TableStore,
  index: &IndexMeta,
  row: &Row,
  handle: i64,
) -> TestResult<Option<KeyPair>> {
  let spec = store.prepare_backfill(index)?;
  Ok(
    spec
      .entry(row, &Handle::Int(handle))?
      .map(|entry| (entry.key, entry.value)),
  )
}
