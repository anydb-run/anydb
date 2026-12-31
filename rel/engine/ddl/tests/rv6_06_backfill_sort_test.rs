//! Regression tests for `RV6_06`: non-blocking multi-round spill merge,
//! CRC32C tamper rejection across header/payload/trailer, `LocalWatermarkSource`
//! static dispatch, and concurrent `scan_group` fan-out (`try_join` / `try_poll_all`).

use core::{cell::Cell, future::poll_fn, pin::pin, task::Poll};
use std::{
  collections::BTreeSet,
  env, error, fs,
  io::ErrorKind,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  ColId, DatabaseId, Error as BaseError, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, TableId,
  TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, ReplicaIdentity,
  TableMeta, db_key, schema_key,
};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, Error as DdlError, LocalWatermarkSource,
  SafePointReq, SafePointSet,
};
use anydb_index::{Handle, index_prefix};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::SqlType;
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{Runtime, yield_now};
use hio_sync::AbortSource;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const ORG_ID: u64 = 1;
const DB_ID: u64 = 2;
const SCHEMA_ID: u64 = 3;

fn list_pid_spill_dirs() -> TestResult<BTreeSet<PathBuf>> {
  let prefix = format!("anydb-backfill-{}-", process::id());
  let mut out = BTreeSet::new();
  for entry in fs::read_dir(env::temp_dir())? {
    let entry = entry?;
    if entry.file_name().to_string_lossy().starts_with(&prefix) {
      out.insert(entry.path());
    }
  }
  Ok(out)
}

fn find_closed_run(before: &BTreeSet<PathBuf>) -> Option<PathBuf> {
  let current = list_pid_spill_dirs().ok()?;
  for dir in current.difference(before) {
    let mut bins: Vec<PathBuf> = fs::read_dir(dir)
      .ok()?
      .filter_map(|e| e.ok().map(|item| item.path()))
      .filter(|p| p.extension().is_some_and(|ext| ext == "bin"))
      .collect();
    bins.sort();
    if bins.len() >= 10 {
      // Pick the second-to-last run: strictly closed before `bins.last()` was created,
      // and beyond the lowest `MERGE_FAN_IN` (8) runs currently read by any active merge batch.
      return Some(bins[bins.len() - 2].clone());
    }
  }
  None
}

fn table_meta(table_id: u64, phys_table_id: i64) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(ORG_ID),
    db_id: DatabaseId::new(DB_ID),
    schema_id: SchemaId::new(SCHEMA_ID),
    table_id: TableId::new(table_id),
    name: format!("t_rv6_06_{table_id}").into(),
    pg_oid: FIRST_USER_OID + table_id as u32,
    phys_table_id,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "val", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn seed_rows(kv: &ScopedMemKvStore, meta: &TableMeta, row_cnt: i64) -> TestResult {
  let catalog = Catalog::new(kv.clone())?;
  let budget = TimeoutBudget::empty();
  let database = DatabaseMeta {
    db_id: DatabaseId::new(DB_ID),
    name: "db".into(),
    ..DatabaseMeta::default()
  };
  catalog
    .put_raw(&db_key(ORG_ID, DB_ID), &database.encode()?, budget)
    .await?;
  catalog
    .put_raw(&schema_key(ORG_ID, DB_ID, SCHEMA_ID), b"schema", budget)
    .await?;

  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  for id in 1..=row_cnt {
    // Reverse lexical ordering guarantees sorting work across all spilled runs.
    let val = format!("rv6-06-key-{:06}-payload-padding", row_cnt - id);
    store.insert(
      &mut txn,
      &Handle::Int(id),
      &[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text(val.into())),
      ],
    )?;
  }
  txn.commit().await?;
  Ok(())
}

fn verify_multi_round_spill_merge_keeps_event_loop_unblocked_and_completes_all_concurrencies()
-> Result<(usize, usize), Box<dyn error::Error>> {
  let before = list_pid_spill_dirs()?;
  let rt = Runtime::new()?;

  let summary = rt.block_on(Box::pin(async {
    // Test both `concurrency = 2` (hio_exec::try_join) and `concurrency = 4` (try_poll_all),
    // with `backfill_sort_byte = 64` so 240 rows produce > 24 runs (> 1 MERGE_FAN_IN=8 round).
    let mut completed_concurrencies = 0usize;
    let mut total_indexed = 0usize;
    for (idx_num, concurrency) in [(601_u64, 2_usize), (602_u64, 4_usize)] {
      let cluster = MockKvCluster::new();
      let kv = cluster.scoped_by_name("anydb")?;
      let safe_point = SafePointSet::new();
      safe_point.register(kv.codec().id().get());

      let meta = table_meta(idx_num, 130_000 + idx_num as i64);
      let row_cnt = 240_i64;
      seed_rows(&kv, &meta, row_cnt).await?;

      let index_id = IndexId::new(idx_num);
      let index_name = format!("idx_rv6_06_{idx_num}");
      let mut index = IndexMeta::new(
        index_id,
        &index_name,
        FIRST_USER_OID + idx_num as u32,
        vec![ColId::new(2)],
      );
      index.unique = true;

      let executor = DdlExecutor::new(kv.clone(), 4, 1)?
        .with_backfill_concurrency(concurrency)
        .with_backfill_sort_byte(64)
        .with_local_watermark(1, |ts| ts.or(Some(10)));
      executor.create_table(&meta, TimeoutBudget::empty()).await?;

      let done = Rc::new(Cell::new(false));
      let done_peer = Rc::clone(&done);
      let ticks = Rc::new(Cell::new(0_u64));
      let ticks_peer = Rc::clone(&ticks);
      let max_gap = Rc::new(Cell::new(Duration::ZERO));
      let max_gap_peer = Rc::clone(&max_gap);

      let peer = rt.spawn(async move {
        let mut last = Instant::now();
        while !done_peer.get() {
          yield_now().await;
          let now = Instant::now();
          let gap = now.saturating_duration_since(last);
          if gap > max_gap_peer.get() {
            max_gap_peer.set(gap);
          }
          last = now;
          ticks_peer.set(ticks_peer.get() + 1);
        }
      });

      let abort = AbortSource::new().token();
      executor
        .create_index(
          &meta,
          index,
          ColId::new(1),
          4,
          SafePointReq {
            safe_point: &safe_point,
            req: DdlCall {
              budget: TimeoutBudget::empty(),
              abort: &abort,
            },
          },
        )
        .await?;
      done.set(true);
      peer.await.map_err(|e| format!("peer task failed: {e}"))?;

      assert!(
        ticks.get() >= 4,
        "event loop did not yield concurrently during multi-round spill merge: ticks={}",
        ticks.get()
      );
      assert!(
        max_gap.get() < Duration::from_millis(50),
        "event loop stalled during multi-round spill merge: max_gap={:?}",
        max_gap.get()
      );

      // Verify all 240 index keys landed cleanly in the target index keyspace.
      let prefix = index_prefix(meta.phys_table_id, index_id)?;
      let mut end = prefix.clone();
      end.push(0xff);
      let indexed = kv
        .scan(&KeyRange::forward(prefix, end, 512), None, None)
        .await?;
      assert_eq!(indexed.len(), row_cnt as usize);
      completed_concurrencies += 1;
      total_indexed += indexed.len();
    }

    let after = list_pid_spill_dirs()?;
    assert_eq!(after.difference(&before).count(), 0);
    Ok::<_, Box<dyn error::Error>>((completed_concurrencies, total_indexed))
  }))?;
  Ok(summary)
}

#[derive(Clone, Copy)]
enum TamperSite {
  HeaderFirstByte,
  PayloadMidByte,
  CrcLastByte,
  TruncateTail,
}

fn verify_tamper_spill_header_payload_and_crc_bytes_all_rejected()
-> Result<(usize, usize), Box<dyn error::Error>> {
  let before = list_pid_spill_dirs()?;
  let rt = Runtime::new()?;

  let summary = rt.block_on(Box::pin(async {
    let mut rejected_cnt = 0usize;
    for (idx_offset, site) in [
      TamperSite::HeaderFirstByte,
      TamperSite::PayloadMidByte,
      TamperSite::CrcLastByte,
      TamperSite::TruncateTail,
    ]
    .into_iter()
    .enumerate()
    {
      let cluster = MockKvCluster::new();
      let kv = cluster.scoped_by_name("anydb")?;
      let safe_point = SafePointSet::new();
      safe_point.register(kv.codec().id().get());

      let id = 620 + idx_offset as u64;
      let meta = table_meta(id, 131_000 + id as i64);
      seed_rows(&kv, &meta, 64).await?;

      let index_name = format!("idx_tamper_{id}");
      let index = IndexMeta::new(
        IndexId::new(id),
        &index_name,
        FIRST_USER_OID + id as u32,
        vec![ColId::new(2)],
      );

      let executor = DdlExecutor::new(kv, DEFAULT_DDL_SHARD_CNT, 1)?
        .with_backfill_concurrency(1)
        .with_backfill_sort_byte(32);
      executor.create_table(&meta, TimeoutBudget::empty()).await?;

      let abort = AbortSource::new().token();
      let mut fut = pin!(executor.create_index(
        &meta,
        index,
        ColId::new(1),
        4,
        SafePointReq {
          safe_point: &safe_point,
          req: DdlCall {
            budget: TimeoutBudget::empty(),
            abort: &abort,
          },
        },
      ));

      let mut tampered = false;
      let mut outcome = None;
      poll_fn(|cx| match fut.as_mut().poll(cx) {
        Poll::Ready(res) => {
          outcome = Some(res);
          Poll::Ready(())
        }
        Poll::Pending => {
          if !tampered
            && let Some(run_path) = find_closed_run(&before)
            && let Ok(mut bytes) = fs::read(&run_path)
            && bytes.len() >= 8
          {
            match site {
              TamperSite::HeaderFirstByte => bytes[0] ^= 0x01,
              TamperSite::PayloadMidByte => {
                let mid = bytes.len() / 2;
                bytes[mid] ^= 0x01;
              }
              TamperSite::CrcLastByte => {
                let last = bytes.len() - 1;
                bytes[last] ^= 0x01;
              }
              TamperSite::TruncateTail => bytes.truncate(bytes.len() - 2),
            }
            let _ = fs::write(&run_path, &bytes);
            tampered = true;
          }
          Poll::Pending
        }
      })
      .await;
      assert!(tampered, "expected closed spill run to tamper");
      let err = outcome
        .ok_or("missing create_index result")?
        .err()
        .ok_or("tampered spill run must fail verification")?;
      assert!(
        matches!(&err, DdlError::Base(base) if matches!(&**base, BaseError::Io(io_err) if io_err.kind() == ErrorKind::InvalidData)),
        "expected InvalidData on tampered spill, got: {err}"
      );
      rejected_cnt += 1;
    }

    let after = list_pid_spill_dirs()?;
    let leaked_cnt = after.difference(&before).count();
    assert_eq!(leaked_cnt, 0);
    Ok::<_, Box<dyn error::Error>>((rejected_cnt, leaked_cnt))
  }))?;
  Ok(summary)
}

#[test]
fn multi_round_spill_merge_and_tamper_rejection() -> TestResult {
  let (completed_concurrencies, total_indexed) =
    verify_multi_round_spill_merge_keeps_event_loop_unblocked_and_completes_all_concurrencies()?;
  assert_eq!(completed_concurrencies, 2);
  assert_eq!(total_indexed, 480);
  let (rejected_cnt, leaked_cnt) = verify_tamper_spill_header_payload_and_crc_bytes_all_rejected()?;
  assert_eq!(rejected_cnt, 4);
  assert_eq!(leaked_cnt, 0);
  Ok(())
}

#[test]
fn local_watermark_source_supports_unit_and_closure_static_dispatch() {
  assert_eq!(().local_applied(Some(42)), None);
  let reader = |ts: Option<u64>| ts.map(|v| v + 1);
  assert_eq!(reader.local_applied(Some(42)), Some(43));
  assert_eq!(reader.local_applied(None), None);
}
