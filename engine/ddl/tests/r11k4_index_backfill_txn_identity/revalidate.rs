//! Resume and revalidation tests for online index backfill transaction identity.

use std::rc::Rc;

use anydb_base::{ColId, IndexId, TimeoutBudget};
use anydb_catalog::{FIRST_USER_OID, IndexMeta, IndexState};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, load_table};
use anydb_index::{Handle, Row};
use anydb_kv_mock::MockCluster;
use anydb_store::TableStore;
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::{
  DB_ID, KeyPair, RecordBackend, RecordingPd, SCHEMA_ID, TestResult, abort_token,
  assert_distinct_ts, backend, begin, index_bounds, insert_row_li, row_n, seed_parent,
  submit_index_job, table_meta,
};

#[test]
fn r11k4_backfill_revalidates_changes_and_resumes_with_fresh_txns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.set_one_pc(false);
    let pd = RecordingPd::new(&cluster);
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
    let row_li = vec![
      (1_i64, row_n(1, "a")),
      (2, row_n(2, "b")),
      (3, row_n(3, "c")),
      (4, row_n(4, "d")),
      (5, row_n(5, "e")),
      (6, row_n(6, "f")),
    ];
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(seed_meta, ColId::new(1))?;
    let codec = cluster.codec("anydb")?;
    for handle in [3_i64, 5] {
      let split_key = codec.pack_key(&store.row_key(&Handle::Int(handle)));
      assert!(cluster.split_region(&split_key).is_some());
    }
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
    record.abort_after_scan(3, Rc::clone(&source));
    let started = executor
      .recover_index_jobs(&pd, TimeoutBudget::empty(), &token, 1)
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
      .recover_index_jobs(&pd, TimeoutBudget::empty(), &resume_abort, 1)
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
        state.prewrite_ts_li.len() >= 2,
        "expected backfill writes across the first run and resume: {:?}",
        state.prewrite_ts_li
      );
      assert_distinct_ts(&state.prewrite_ts_li);
      for ts in &state.prewrite_ts_li {
        assert!(
          !state.scan_ts_li.contains(ts),
          "a transaction must not reuse a scan snapshot: {ts} in {:?}",
          state.scan_ts_li
        );
      }
    }

    let read_store = TableStore::new(loaded, ColId::new(1))?;
    let mut expected = Vec::new();
    for (handle, name) in [(1_i64, "a2"), (3, "c"), (4, "d"), (5, "e"), (6, "f")] {
      let row = Row::from_field_li(row_n(handle, name));
      if let Some(entry) = store_entry(&read_store, &index, &row, handle)? {
        expected.push(entry);
      }
    }
    expected.sort();
    let mut reader = begin(&cluster).await?;
    let mut actual = read_store
      .scan_index(&mut reader, &index, (None, None), 100, false)
      .await?;
    reader.rollback().await?;
    actual.sort();
    assert_eq!(actual, expected);
    Ok(())
  })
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
