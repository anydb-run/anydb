//! r17p4: Fallible column backfill aborts the failing page before committing,
//! preserves diagnostics, keeps original row `xmin`, and distinguishes real NULLs
//! from missing columns.

use std::time::Instant;

use anydb_base::{ColId, OwnedDatum, SqlDiag, SqlType, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, SchemaState};
use anydb_ddl::{BackfillDiag, DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error as DdlError};
use anydb_index::Handle;
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_kv_mock::MockCluster;
use anydb_store::{RowKeyAad, TableStore};
use hio::MockRuntime;

use crate::common::{TestResult, abort_token, backend, begin, call, row_n, seed_parent, table_meta};

const SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE: &str = "22003";

fn overflow_err() -> DdlError {
  DdlError::Backfill(Box::new(BackfillDiag::from_diag(
    &SqlDiag::new(
      SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
      "smallint out of range".to_owned(),
    )
    .with_table("t")
    .with_column("v"),
  )))
}

async fn raw_has_col_li(
  cluster: &MockCluster,
  store: &TableStore,
  col_id: ColId,
) -> TestResult<Vec<(bool, u32)>> {
  let kv = backend(cluster)?;
  let keyspace_id = kv.keyspace().id();
  let ts = kv.tso().await?;
  let span = store.row_range().to_kv_bounds();
  let pair_li = kv
    .scan(ScanReq {
      begin: span.0,
      end: span.1,
      limit: 64,
      ts,
      mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: true,
      request_source: "test_raw".into(),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    })
    .await?;
  let mut out = Vec::with_capacity(pair_li.len());
  for (key, raw) in pair_li {
    let aad = RowKeyAad::new(keyspace_id, &key);
    let prepared = store.prepare_row(&raw, aad)?;
    out.push((prepared.has_col(col_id)?, prepared.xmin()));
  }
  Ok(out)
}

#[test]
fn backfill_aborts_failing_page_without_writing_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Test failure on first row, middle row, last row of page 1, and first row of page 2.
    for (table_id, phys, fail_idx, expected_present) in [
      (101_u64, 10_240_i64, 0_usize, vec![false, false, false, false]),
      (102_u64, 11_264_i64, 1_usize, vec![false, false, false, false]),
      (103_u64, 12_288_i64, 2_usize, vec![false, false, false, false]),
      (104_u64, 13_312_i64, 3_usize, vec![true, true, true, false]),
    ] {
      let cluster = MockCluster::new();
      seed_parent(&cluster, 1).await?;
      let meta = table_meta(1, table_id, phys, None);
      let store = TableStore::new(meta.clone(), ColId::new(1))?;
      let mut txn = begin(&cluster).await?;
      for handle in 1..=4 {
        store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "r"))?;
      }
      txn.commit().await?;

      let abort = abort_token();
      let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
      executor.create_table(&meta, TimeoutBudget::empty()).await?;
      let col = ColumnMeta::new(ColId::new(3), "v", SqlType::Int2);
      let report = executor
        .add_column(&meta, col, true, ColId::new(1), call(&abort))
        .await?;
      let job = report.backfill.ok_or("missing backfill job")?;
      let raw_store = TableStore::new(job.table.clone(), ColId::new(1))?;

      let err = executor
        .run_backfill(&job, 3, call(&abort), |idx| {
          if idx == fail_idx {
            Err(overflow_err())
          } else {
            Ok(OwnedDatum::Int2(10 + idx as i16))
          }
        })
        .await
        .err()
        .ok_or("expected backfill failure")?;
      let diag = err.to_diag();
      assert_eq!(diag.sqlstate, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE);
      assert_eq!(diag.message, "smallint out of range");
      assert_eq!(diag.table.as_deref(), Some("t"));
      assert_eq!(diag.column.as_deref(), Some("v"));

      let state_li = raw_has_col_li(&cluster, &raw_store, ColId::new(3)).await?;
      let present_li: Vec<bool> = state_li.iter().map(|(has, _)| *has).collect();
      assert_eq!(present_li, expected_present, "fail_idx={fail_idx}");
      for (_, xmin) in state_li {
        assert_eq!(xmin, FIRST_NORMAL_TXID);
      }
    }
    Ok(())
  })
}

#[test]
fn backfill_async_passes_row_and_keeps_real_null_distinct() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 105, 14_336, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for handle in 1..=3 {
      store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "g"))?;
    }
    txn.commit().await?;

    let abort = abort_token();
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let col = ColumnMeta::new(ColId::new(3), "v", SqlType::Int4);
    let report = executor
      .add_column(&meta, col, true, ColId::new(1), call(&abort))
      .await?;
    let job = report.backfill.ok_or("missing backfill job")?;

    // Explicitly store NULL in row 2 before backfill runs.
    let sparse_store = TableStore::new(job.table.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    sparse_store
      .update(
        &mut txn,
        &Handle::Int(2),
        &[
          (ColId::new(1), OwnedDatum::Int8(2)),
          (ColId::new(2), OwnedDatum::Text("g".into())),
          (ColId::new(3), OwnedDatum::Null),
        ],
      )
      .await?;
    txn.commit().await?;

    let mut seen_ids = Vec::new();
    cluster.inject_prewrite_conflict();
    let scanned = executor
      .run_backfill_async(&job, 2, call(&abort), |_idx, row| {
        let id = match row.iter().find(|(cid, _)| *cid == ColId::new(1)) {
          Some((_, OwnedDatum::Int8(v))) => *v,
          _ => 0,
        };
        seen_ids.push(id);
        async move { Ok(OwnedDatum::Int4(id as i32 * 10)) }
      })
      .await?;
    assert_eq!(scanned, 3);
    assert!(seen_ids.contains(&1));
    assert!(seen_ids.contains(&3));
    assert!(!seen_ids.contains(&2));

    let state_li = raw_has_col_li(&cluster, &sparse_store, ColId::new(3)).await?;
    assert!(state_li.iter().all(|(has, _)| *has));
    assert!(state_li.iter().all(|(_, xmin)| *xmin == FIRST_NORMAL_TXID));

    let finished = executor
      .finish_add_column(&report.meta, ColId::new(3), call(&abort))
      .await?;
    assert_eq!(
      finished.column(ColId::new(3)).map(|c| c.state),
      Some(SchemaState::Public)
    );
    let backfilled = TableStore::new(finished, ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    let mut vals = Vec::new();
    for handle in 1..=3 {
      let row = backfilled
        .get(&mut txn, &Handle::Int(handle), &[ColId::new(3)])
        .await?
        .ok_or("missing row")?;
      vals.push(row[0].1.clone());
    }
    assert_eq!(
      vals,
      vec![
        OwnedDatum::Int4(10),
        OwnedDatum::Null,
        OwnedDatum::Int4(30),
      ]
    );
    txn.rollback().await?;
    Ok(())
  })
}
