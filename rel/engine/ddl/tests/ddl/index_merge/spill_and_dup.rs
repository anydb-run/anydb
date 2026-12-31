//! Local duplicate detection, concurrent DML tolerance, and multi-round spill tests.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{ColId, IndexId, TimeoutBudget};
use anydb_catalog::{FIRST_USER_OID, IndexMeta};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error as DdlError, load_table};
use anydb_index::{Handle, Maintainer, Row};
use anydb_spi_rel::IndexState;
use anydb_store::TableStore;
use hio::{Runtime, yield_now};

use super::{
  super::common::{
    DB_ID, RecordingSafePoint, SCHEMA_ID, TestCluster, TestResult, abort_token, backend, begin,
    call, safe_point_req, seed_parent, table_meta,
  },
  ObserveBackend, index_bounds, insert_row_li, named_row, text_row,
};

#[test]
fn unique_backfill_reports_a_local_duplicate_without_probe() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 92, 94_208);
    let mut row_li = Vec::new();
    for handle in 1..=10_i64 {
      let name = if handle == 1 || handle == 10 {
        String::from("dup")
      } else {
        format!("u{handle}")
      };
      row_li.push((handle, text_row(handle, name)));
    }
    insert_row_li(&cluster, &meta, &row_li).await?;
    let index_id = IndexId::new(93);
    let mut index = IndexMeta::new(
      index_id,
      "idx_dup",
      FIRST_USER_OID + 93,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let bounds = index_bounds(&meta, &index)?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(64);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let err = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        2,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await
      .err()
      .ok_or("duplicate unique build accepted")?;
    assert!(matches!(err, DdlError::UniqueViolation(_)));
    assert_eq!(observe.get_index_cnt(), 0);
    assert_eq!(observe.commit_index_cnt(), 0);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      92,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert!(loaded.index(index_id).is_none());
    assert_eq!(
      executor.gc_pending_li(TimeoutBudget::empty()).await?.len(),
      1
    );
    Ok(())
  }))
}

#[test]
fn unique_backfill_reports_duplicates_across_pages() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 93, 95_232);
    let mut row_li = Vec::new();
    for handle in 1..=6_i64 {
      let name = if handle == 1 || handle == 6 {
        String::from("dup")
      } else {
        format!("u{handle}")
      };
      row_li.push((handle, text_row(handle, name)));
    }
    insert_row_li(&cluster, &meta, &row_li).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let index_id = IndexId::new(94);
    let mut index = IndexMeta::new(
      index_id,
      "idx_cross_dup",
      FIRST_USER_OID + 94,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let err = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        2,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await
      .err()
      .ok_or("cross-page duplicate unique build accepted")?;
    assert!(matches!(err, DdlError::UniqueViolation(_)));
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      93,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert!(loaded.index(index_id).is_none());
    Ok(())
  }))
}

#[test]
fn backfill_tolerates_an_entry_written_by_concurrent_dml() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 94, 96_256);
    let index_id = IndexId::new(95);
    let mut index = IndexMeta::new(
      index_id,
      "idx_existing",
      FIRST_USER_OID + 95,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 94, 96_256);
    let row_li = vec![(1_i64, named_row(1, "a")), (2, named_row(2, "b"))];
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let spec = store.prepare_backfill(&index)?;
    let row = Row::from_field_li(named_row(1, "a"));
    let write = Maintainer::with_state(&spec, IndexState::WriteReorg)
      .backfill(&row, &Handle::Int(1))?
      .ok_or("missing backfill entry")?;
    let value = write.value.ok_or("missing backfill value")?;
    let mut seed_txn = begin(&cluster).await?;
    seed_txn.put(&write.key, &value)?;
    seed_txn.commit().await?;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index.clone(),
        ColId::new(1),
        8,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await?;
    assert_eq!(report.backfilled_n, 2);
    assert_eq!(observe.get_index_cnt(), 1);
    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      read_store
        .scan_index(&mut reader, &index, (None, None), 100, false)
        .await?
        .len(),
      2
    );
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn multi_round_spill_keeps_peer_tasks_responsive_and_verifies_order() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 95, 97_280);
    let row_li: Vec<_> = (1..=48_i64)
      .map(|handle| {
        let rev = 49 - handle;
        (handle, text_row(handle, format!("key-{rev:04}")))
      })
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let index_id = IndexId::new(96);
    let mut index = IndexMeta::new(
      index_id,
      "idx_multi_spill",
      FIRST_USER_OID + 96,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let bounds = index_bounds(&meta, &index)?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, true);
    let executor = DdlExecutor::new(observe, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(2)
      .with_backfill_sort_byte(32);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;

    let ticks = Rc::new(Cell::new(0_u32));
    let ticks_bg = Rc::clone(&ticks);
    let peer = rt.spawn(async move {
      for _ in 0..8 {
        ticks_bg.set(ticks_bg.get() + 1);
        yield_now().await;
      }
    });

    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index.clone(),
        ColId::new(1),
        4,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await?;
    peer.await.map_err(|err| format!("peer failed: {err}"))?;
    assert_eq!(ticks.get(), 8);
    assert_eq!(report.backfilled_n, 48);
    assert_eq!(
      report.meta.index(index_id).map(|idx| idx.state),
      Some(IndexState::Public)
    );

    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let index_meta = report
      .meta
      .index(index_id)
      .ok_or("index is missing")?
      .clone();
    let mut reader = begin(&cluster).await?;
    let entry_li = read_store
      .scan_index(&mut reader, &index_meta, (None, None), 100, false)
      .await?;
    assert_eq!(entry_li.len(), 48);
    assert!(entry_li.windows(2).all(|w| w[0].0 < w[1].0));
    reader.rollback().await?;
    Ok(())
  }))
}
