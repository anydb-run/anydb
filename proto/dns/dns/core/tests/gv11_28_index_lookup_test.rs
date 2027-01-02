//! Regression tests for `GV11_28`: eliminate full-shard table scan fallbacks on secondary
//! index misses and paginate `delete_zone` within bounded per-transaction KV delete budgets.

use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_dns_core::{DnsPlane, Error, RecordRecord, RecordReq, ZONE_TENANT, ZoneRecord};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelRow, colocated_tenant_row_prefix};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, TenantId};

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

#[derive(Default)]
struct MeterStats {
  metering: Cell<bool>,
  zone_row_scans: Cell<usize>,
  record_row_scans: Cell<usize>,
  commit_cnt: Cell<usize>,
  max_deletes_per_txn: Cell<usize>,
}

#[derive(Clone)]
struct MeterKv {
  inner: MemKvStore,
  zone_row_prefix: Vec<u8>,
  record_row_prefix: Vec<u8>,
  stats: Rc<MeterStats>,
}

impl MeterKv {
  fn new(inner: MemKvStore, tenant_id: TenantId) -> Self {
    Self {
      inner,
      zone_row_prefix: colocated_tenant_row_prefix(tenant_id.get(), ZoneRecord::TABLE),
      record_row_prefix: colocated_tenant_row_prefix(tenant_id.get(), RecordRecord::TABLE),
      stats: Rc::new(MeterStats::default()),
    }
  }

  fn record_scan(&self, range: &KeyRange) {
    if !self.stats.metering.get() {
      return;
    }
    if range.start.starts_with(&self.zone_row_prefix) {
      self
        .stats
        .zone_row_scans
        .set(self.stats.zone_row_scans.get() + 1);
    } else if range.start.starts_with(&self.record_row_prefix) {
      self
        .stats
        .record_row_scans
        .set(self.stats.record_row_scans.get() + 1);
    }
  }
}

struct MeterTxn {
  inner: MemKvTxn,
  zone_row_prefix: Vec<u8>,
  record_row_prefix: Vec<u8>,
  stats: Rc<MeterStats>,
  deletes: usize,
}

impl MeterTxn {
  fn record_scan(&self, range: &KeyRange) {
    if !self.stats.metering.get() {
      return;
    }
    if range.start.starts_with(&self.zone_row_prefix) {
      self
        .stats
        .zone_row_scans
        .set(self.stats.zone_row_scans.get() + 1);
    } else if range.start.starts_with(&self.record_row_prefix) {
      self
        .stats
        .record_row_scans
        .set(self.stats.record_row_scans.get() + 1);
    }
  }
}

impl KvTxn for MeterTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.record_scan(range);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.record_scan(range);
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.deletes = self.deletes.saturating_add(1);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.deletes = self.deletes.saturating_add(1);
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.stats.metering.get() && self.deletes > 0 {
      self.stats.commit_cnt.set(self.stats.commit_cnt.get() + 1);
      if self.deletes > self.stats.max_deletes_per_txn.get() {
        self.stats.max_deletes_per_txn.set(self.deletes);
      }
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for MeterKv {
  type Txn = MeterTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.record_scan(range);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.record_scan(range);
    self.inner.scan_into(range, read_ts, out, deadline).await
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
    Ok(MeterTxn {
      inner: self.inner.begin(deadline).await?,
      zone_row_prefix: self.zone_row_prefix.clone(),
      record_row_prefix: self.record_row_prefix.clone(),
      stats: Rc::clone(&self.stats),
      deletes: 0,
    })
  }
}

impl CdcSource for MeterKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

#[test]
fn gv11_28_index_misses_and_control_ops_never_fall_back_to_full_shard_scan() {
  block_on(Box::pin(async {
    let tid = TenantId::new(91).expect("tenant");
    let kv = MeterKv::new(MemKvStore::new(), tid);
    let plane = DnsPlane::new(kv.clone()).expect("dns plane");

    let zone = plane
      .create_zone(tid, "alpha.example", false, 10)
      .await
      .expect("create zone");
    plane
      .put_record(&RecordReq {
        tenant_id: tid,
        zone_id: zone.zone_id,
        owner_name: "www.alpha.example",
        rtype: 1,
        ttl: 60,
        rdata_wire: &[192, 0, 2, 1],
        now_ms: 20,
      })
      .await
      .expect("put record");

    kv.stats.metering.set(true);

    // 1. Missing zone & missing record (NXDOMAIN) must not scan primary row tables.
    assert!(
      plane
        .zone_by_name(tid, "missing.example")
        .await
        .expect("zone_by_name miss")
        .is_none()
    );
    assert!(
      plane
        .lookup_explicit(tid, zone.zone_id, "nxdomain.alpha.example", None)
        .await
        .expect("lookup owner miss")
        .is_empty()
    );
    assert!(
      plane
        .lookup_explicit(tid, zone.zone_id, "www.alpha.example", Some(28))
        .await
        .expect("lookup rtype miss")
        .is_empty()
    );

    // 2. control.rs upsert_zone(zone_id=0) & delete_zone_checked(zone_id=0) use indexes.
    let updated = plane
      .upsert_zone(tid, 0, "alpha.example", ZONE_TENANT, 30)
      .await
      .expect("upsert existing zone by name");
    assert_eq!(updated.zone_id, zone.zone_id);
    let blocked = plane.delete_zone_checked(tid, 0, "alpha.example").await;
    assert!(matches!(blocked, Err(Error::InvalidRow(_))));
    assert!(
      plane
        .delete_zone_checked(tid, 0, "absent.example")
        .await
        .expect("delete absent zone")
        .is_none()
    );

    kv.stats.metering.set(false);
    assert_eq!(
      kv.stats.zone_row_scans.get(),
      0,
      "dns_zone primary row scan fallback must be completely eliminated"
    );
    assert_eq!(
      kv.stats.record_row_scans.get(),
      0,
      "dns_record primary row scan fallback must be completely eliminated"
    );
  }));
}

#[test]
fn gv11_28_delete_zone_paginates_large_record_sets_within_kv_budget() {
  block_on(Box::pin(async {
    let tid = TenantId::new(92).expect("tenant");
    let kv = MeterKv::new(MemKvStore::new(), tid);
    let plane = DnsPlane::new(kv.clone()).expect("dns plane");

    let zone = plane
      .create_zone(tid, "big-delete.example", false, 10)
      .await
      .expect("create zone");
    const RECORD_CNT: usize = 320;
    for idx in 0..RECORD_CNT {
      plane
        .put_record(&RecordReq {
          tenant_id: tid,
          zone_id: zone.zone_id,
          owner_name: &format!("h{idx:04}.big-delete.example"),
          rtype: 1,
          ttl: 60,
          rdata_wire: &[192, 0, 2, (idx & 0xff) as u8],
          now_ms: 20,
        })
        .await
        .expect("put record");
    }

    kv.stats.metering.set(true);
    let deleted = plane
      .delete_zone(tid, zone.zone_id)
      .await
      .expect("paginated delete_zone");
    kv.stats.metering.set(false);

    assert!(deleted);
    assert_eq!(kv.stats.record_row_scans.get(), 0);
    // 320 records > RECORD_PURGE_BATCH (128), plus final zone/global_name commit => >= 4 txns.
    assert!(
      kv.stats.commit_cnt.get() >= 4,
      "expected >= 4 bounded commits for {RECORD_CNT} records, got {}",
      kv.stats.commit_cnt.get()
    );
    assert!(
      kv.stats.max_deletes_per_txn.get() <= 512,
      "per-txn delete count exceeded 512 KV key budget: {}",
      kv.stats.max_deletes_per_txn.get()
    );
    assert!(
      plane
        .get_zone(tid, zone.zone_id)
        .await
        .expect("get zone")
        .is_none()
    );
    assert!(
      plane
        .find_zone_global("big-delete.example")
        .await
        .expect("global")
        .is_none()
    );
  }));
}
