//! Regression tests for `RV16_02`: multi-engine isolation and colocated table-skip seeks.

use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{error, rc::Rc, result::Result as StdResult};

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, TimeoutBudget};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_rel_sys::{UsageMetaDeltaRow, UsageMetaDeltaRowKey};
use anydb_spi_kv::{
  KeyRange as SpiKeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, ScanStatus, ShardFence,
  WriteItem,
};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch};
use anydb_usage::{
  KvUsageStore, SUBJECT_DB, UsageTarget, delta_to_usage_row, encode_usage_delta_row,
  encode_usage_meta_delta_row, month_of_hour, usage_delta_key, usage_meta_delta_key,
  usage_rollup_key,
};
use hio_sync::{AbortSource, AbortToken};
use hlc_clock::HlcTs;

type TestResult = StdResult<(), Box<dyn error::Error>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}

#[derive(Clone)]
struct ScanTelemetryStore {
  inner: ScopedMemKvStore,
  scan_calls: Rc<Cell<usize>>,
  scanned_rows: Rc<Cell<usize>>,
}

impl ScanTelemetryStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      scan_calls: Rc::new(Cell::new(0)),
      scanned_rows: Rc::new(Cell::new(0)),
    }
  }

  fn reset_counters(&self) {
    self.scan_calls.set(0);
    self.scanned_rows.set(0);
  }

  fn scan_calls(&self) -> usize {
    self.scan_calls.get()
  }

  fn scanned_rows(&self) -> usize {
    self.scanned_rows.get()
  }
}

impl KvStore for ScanTelemetryStore {
  type Txn = ScopedMemKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
    self.inner.get_versioned(key, ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, ts, deadline).await
  }

  async fn scan(
    &self,
    range: &SpiKeyRange,
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    let pairs = self.inner.scan(range, ts, deadline).await?;
    self.scan_calls.set(self.scan_calls.get().saturating_add(1));
    self
      .scanned_rows
      .set(self.scanned_rows.get().saturating_add(pairs.len()));
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &SpiKeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

fn colocated_custom_key(tenant_id: u64, table_id: u64, tag: u8, seq: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(27);
  key.push(b's');
  key.push(8);
  key.extend_from_slice(&tenant_id.to_be_bytes());
  key.extend_from_slice(&table_id.to_be_bytes());
  key.push(tag);
  key.extend_from_slice(&seq.to_be_bytes());
  key
}

type RawEntry = (Vec<u8>, Vec<u8>);

async fn put_raw_batch(kv: &ScopedMemKvStore, entries: Vec<RawEntry>) -> KvResult<()> {
  for chunk in entries.chunks(512) {
    let mut txn = kv.begin(None).await?;
    let mut fences: Vec<ShardFence> = Vec::new();
    for (k, v) in chunk {
      let fence = kv.shard_fence(k)?;
      if !fences.iter().any(|f| f.shard == fence.shard) {
        fences.push(fence);
      }
      txn.put(k.clone(), v.clone())?;
    }
    txn.commit(&fences, None).await?;
  }
  Ok(())
}

fn unused_guard() -> (AbortSource, AbortToken) {
  let src = AbortSource::new();
  let token = src.token();
  (src, token)
}

#[test]
fn fold_isolates_engines_on_shared_backend_without_deleting_foreign_rows() -> TestResult {
  block_on(async {
    let cluster = MockKvCluster::new();
    let sys = cluster.scoped_by_name("anydb")?;
    let shared = cluster.scoped_by_name("shared_engine")?;
    let store = KvUsageStore::new(sys)
      .with_engine(EngineId::PG, shared.clone())
      .with_engine(EngineId::S3, shared.clone());
    let (_guard, abort) = unused_guard();
    let budget = TimeoutBudget::empty();
    let hour = 10_u64;

    let pg_key = usage_delta_key(1, SUBJECT_DB, 1, EngineId::PG.get(), hour);
    let pg_val = encode_usage_delta_row(&delta_to_usage_row(
      1,
      SUBJECT_DB,
      1,
      EngineId::PG,
      hour,
      RawUsageDelta::new(2, 3, 1_000),
    ))?;
    let s3_key = usage_delta_key(1, SUBJECT_DB, 2, EngineId::S3.get(), hour);
    let s3_val = encode_usage_delta_row(&delta_to_usage_row(
      1,
      SUBJECT_DB,
      2,
      EngineId::S3,
      hour,
      RawUsageDelta::new(5, 7, 5_000),
    ))?;
    let aux_reclaim_key = colocated_custom_key(1, 6, b'g', 99);
    let aux_quota_key = colocated_custom_key(1, 6, b'q', 99);

    put_raw_batch(
      &shared,
      vec![
        (pg_key.clone().into_vec(), pg_val.into_vec()),
        (s3_key.clone().into_vec(), s3_val.clone().into_vec()),
        (aux_reclaim_key.clone(), b"reclaim_marker".to_vec()),
        (aux_quota_key.clone(), b"quota_counter".to_vec()),
      ],
    )
    .await?;

    let removed_pg = store
      .fold_sealed_hours(
        [UsageTarget::Engine(EngineId::PG)],
        hour + 1,
        budget,
        &abort,
      )
      .await?;
    assert_eq!(removed_pg, 1);

    let pg_db = store
      .read_db_summary(
        UsageTarget::Engine(EngineId::PG),
        OrgId::new(1),
        DatabaseId::new(1),
        budget,
        &abort,
      )
      .await?
      .ok_or("missing pg db summary")?;
    assert_eq!(pg_db.data_byte, 1_000);
    let pg_month = store
      .read_org_month(
        anydb_usage::UsageCtx {
          target: UsageTarget::Engine(EngineId::PG),
          org_id: OrgId::new(1),
          budget,
          abort: &abort,
        },
        month_of_hour(hour),
        hour + 1,
      )
      .await?
      .ok_or("missing pg month summary")?;
    assert_eq!(pg_month.settled_byte_hour, 1_000);
    assert_eq!(pg_month.read_row_cnt, 2);

    // Foreign S3 delta row, reclaim tag, and quota tag must remain untouched.
    assert_eq!(
      shared.get(s3_key.as_slice(), None, None).await?,
      Some(s3_val.into_vec())
    );
    assert_eq!(
      shared.get(&aux_reclaim_key, None, None).await?,
      Some(b"reclaim_marker".to_vec())
    );
    assert_eq!(
      shared.get(&aux_quota_key, None, None).await?,
      Some(b"quota_counter".to_vec())
    );
    assert!(
      store
        .read_db_summary(
          UsageTarget::Engine(EngineId::S3),
          OrgId::new(1),
          DatabaseId::new(2),
          budget,
          &abort,
        )
        .await?
        .is_none()
    );

    let removed_s3 = store
      .fold_sealed_hours(
        [UsageTarget::Engine(EngineId::S3)],
        hour + 1,
        budget,
        &abort,
      )
      .await?;
    assert_eq!(removed_s3, 1);
    let s3_db = store
      .read_db_summary(
        UsageTarget::Engine(EngineId::S3),
        OrgId::new(1),
        DatabaseId::new(2),
        budget,
        &abort,
      )
      .await?
      .ok_or("missing s3 db summary")?;
    assert_eq!(s3_db.data_byte, 5_000);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn fold_skips_unrelated_colocated_tables_without_scanning_filler_rows() -> TestResult {
  block_on(async {
    let cluster = MockKvCluster::new();
    let sys_raw = cluster.scoped_by_name("anydb")?;
    let pg_raw = cluster.scoped_by_name("anydb_pg")?;
    let hour = 5_u64;

    let mut entries = Vec::with_capacity(20_005);
    let k_delta_1 = usage_delta_key(1, SUBJECT_DB, 1, EngineId::PG.get(), hour);
    let v_delta_1 = encode_usage_delta_row(&delta_to_usage_row(
      1,
      SUBJECT_DB,
      1,
      EngineId::PG,
      hour,
      RawUsageDelta::new(0, 0, 250),
    ))?;
    entries.push((k_delta_1.into_vec(), v_delta_1.into_vec()));

    let meta_pk = UsageMetaDeltaRowKey {
      tenant_id: 1,
      resource_id: 1,
      node_id: 1,
      boot_epoch: 1,
      hour_ts: hour,
    };
    let k_meta_1 = usage_meta_delta_key(
      meta_pk.tenant_id,
      meta_pk.resource_id,
      meta_pk.node_id,
      meta_pk.boot_epoch,
      meta_pk.hour_ts,
    );
    let v_meta_1 = encode_usage_meta_delta_row(&UsageMetaDeltaRow {
      tenant_id: 1,
      resource_id: 1,
      node_id: 1,
      boot_epoch: 1,
      hour_ts: hour,
      byte_cnt: 120,
      obj_cnt: 0,
      sealed: false,
    })?;
    entries.push((k_meta_1.into_vec(), v_meta_1.into_vec()));

    let k_delta_2 = usage_delta_key(2, SUBJECT_DB, 1, EngineId::PG.get(), hour);
    let v_delta_2 = encode_usage_delta_row(&delta_to_usage_row(
      2,
      SUBJECT_DB,
      1,
      EngineId::PG,
      hour,
      RawUsageDelta::new(0, 0, 300),
    ))?;
    entries.push((k_delta_2.into_vec(), v_delta_2.into_vec()));

    // Insert 10,000 filler rows in `usage_rollup` (table 12, between 6 and 23)
    // and 10,000 filler rows in colocated table 100 (after 23) inside tenant 1.
    for seq in 0..10_000_u64 {
      let filler_rollup = usage_rollup_key(1, SUBJECT_DB, 1_000 + seq, EngineId::PG.get(), 0, 0);
      entries.push((filler_rollup.into_vec(), vec![1_u8; 8]));
      entries.push((colocated_custom_key(1, 100, b'r', seq), vec![2_u8; 8]));
    }
    put_raw_batch(&pg_raw, entries).await?;

    let pg_tele = ScanTelemetryStore::new(pg_raw);
    let store = KvUsageStore::new(ScanTelemetryStore::new(sys_raw))
      .with_engine(EngineId::PG, pg_tele.clone());
    let (_guard, abort) = unused_guard();
    let budget = TimeoutBudget::empty();
    let target = UsageTarget::Engine(EngineId::PG);

    pg_tele.reset_counters();
    let removed = store
      .fold_sealed_hours([target], hour + 1, budget, &abort)
      .await?;
    assert_eq!(removed, 3);
    assert!(
      pg_tele.scan_calls() <= 4,
      "table-skip seek must finish in <= 4 scan calls across 20k filler rows, got {}",
      pg_tele.scan_calls()
    );
    assert!(
      pg_tele.scanned_rows() <= 2_500,
      "table-skip seek must bound scanned rows (got {} vs 20,000 fillers)",
      pg_tele.scanned_rows()
    );

    let db1 = store
      .read_db_summary(target, OrgId::new(1), DatabaseId::new(1), budget, &abort)
      .await?
      .ok_or("missing org 1 db 1 summary")?;
    assert_eq!(db1.data_byte, 250);
    assert_eq!(db1.meta_byte, 120);
    let db2 = store
      .read_db_summary(target, OrgId::new(2), DatabaseId::new(1), budget, &abort)
      .await?
      .ok_or("missing org 2 db 1 summary")?;
    assert_eq!(db2.data_byte, 300);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rv26_01_full_page_aux_tags_keep_buffered_deltas_and_bound_sparse_tenants() -> TestResult {
  block_on(async {
    let cluster = MockKvCluster::new();
    let sys_raw = cluster.scoped_by_name("anydb")?;
    let pg_raw = cluster.scoped_by_name("anydb_pg")?;
    let hour = 5_u64;
    let _ = month_of_hour(hour);

    // 1. Place `b'g'`/`b'q'` auxiliary tags on table 6 (same colocated table before `b'r'`)
    // BEFORE 1,020 real `usage_delta` rows in tenant 1 so the first full page (`1,024` rows)
    // contains both irrelevant prefix keys and valid deltas (`seek_key <= last_key`).
    let mut entries = Vec::new();
    for seq in 0..10_u64 {
      entries.push((colocated_custom_key(1, 6, b'g', seq), vec![0_u8; 8]));
      entries.push((colocated_custom_key(1, 6, b'q', seq), vec![0_u8; 8]));
    }
    for seq in 0..1_020_u64 {
      let row_hour = hour + seq;
      let k = usage_delta_key(1, SUBJECT_DB, 1, EngineId::PG.get(), row_hour);
      let v = encode_usage_delta_row(&delta_to_usage_row(
        1,
        SUBJECT_DB,
        1,
        EngineId::PG,
        row_hour,
        RawUsageDelta::new(0, 0, 10),
      ))?;
      entries.push((k.into_vec(), v.into_vec()));
    }
    // 2. Across tenants 2..=6 (and tenant 3_000), insert filler rows in table 3 (before delta 6),
    // table 12 (`usage_rollup`), and table 100 (`b'r'`), plus one real delta row in tenant 3_000.
    for tenant in 2..=6_u64 {
      for seq in 0..250_u64 {
        entries.push((colocated_custom_key(tenant, 3, b'r', seq), vec![1_u8; 8]));
        entries.push((colocated_custom_key(tenant, 100, b'r', seq), vec![2_u8; 8]));
      }
    }
    for seq in 0..250_u64 {
      entries.push((colocated_custom_key(3_000, 3, b'r', seq), vec![3_u8; 8]));
    }
    let k_tail = usage_delta_key(3_000, SUBJECT_DB, 1, EngineId::PG.get(), hour);
    let v_tail = encode_usage_delta_row(&delta_to_usage_row(
      3_000,
      SUBJECT_DB,
      1,
      EngineId::PG,
      hour,
      RawUsageDelta::new(0, 0, 777),
    ))?;
    entries.push((k_tail.into_vec(), v_tail.into_vec()));
    put_raw_batch(&pg_raw, entries).await?;

    let pg_tele = ScanTelemetryStore::new(pg_raw);
    let store = KvUsageStore::new(ScanTelemetryStore::new(sys_raw))
      .with_engine(EngineId::PG, pg_tele.clone());
    let (_guard, abort) = unused_guard();
    let budget = TimeoutBudget::empty();
    let target = UsageTarget::Engine(EngineId::PG);

    pg_tele.reset_counters();
    let removed = store
      .fold_sealed_hours([target], hour + 2_000, budget, &abort)
      .await?;
    assert_eq!(removed, 1_021);
    assert!(
      pg_tele.scan_calls() <= 20,
      "full-page jump must avoid scanning every filler row across tenants, got {} calls",
      pg_tele.scan_calls()
    );

    let db1 = store
      .read_db_summary(target, OrgId::new(1), DatabaseId::new(1), budget, &abort)
      .await?
      .ok_or("missing org 1 summary")?;
    assert_eq!(db1.data_byte, 10_200);
    let db3000 = store
      .read_db_summary(
        target,
        OrgId::new(3_000),
        DatabaseId::new(1),
        budget,
        &abort,
      )
      .await?
      .ok_or("missing org 3000 summary")?;
    assert_eq!(db3000.data_byte, 777);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
