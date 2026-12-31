//! Regression tests for GV2_22: `SafePointSet`/`KvSafePointPlane` reject
//! `i64::MAX` TTL without panicking, and `kv_advance_watermark` surfaces
//! `KvErr::Conflict` when CAS retries are exhausted instead of swallowing it.

use core::cell::Cell;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{Catalog, SYS_GC_LEASE, table_prefix_with};
use anydb_cdc::{Error as CdcError, hlc_to_tso};
use anydb_ddl::{
  Error, GcAdvance, GcLeaseStamp, GcQueue, GcRun, KvSafePointPlane, SafePointPlane, SafePointSet,
  kv_gc_bound,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const BASE_CLOCK_MS: u64 = 2_000_000;

#[derive(Clone)]
struct ConflictKvStore {
  inner: ScopedMemKvStore,
  clock_offset_ms: Rc<Cell<u64>>,
  wm_key: Vec<u8>,
  fail_wm_commits: Rc<Cell<bool>>,
  wm_conflict_cnt: Rc<Cell<usize>>,
}

struct ConflictKvTxn {
  inner: ScopedMemKvTxn,
  clock_offset_ms: u64,
  wm_key: Vec<u8>,
  fail_wm_commits: Rc<Cell<bool>>,
  wm_conflict_cnt: Rc<Cell<usize>>,
  wrote_wm: bool,
}

impl KvTxn for ConflictKvTxn {
  fn start_ts(&self) -> HlcTs {
    let base = self.inner.start_ts();
    HlcTs::new(
      base.physical_ms.saturating_add(self.clock_offset_ms),
      base.logical,
    )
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
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    if key == self.wm_key {
      self.wrote_wm = true;
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key == self.wm_key {
      self.wrote_wm = true;
    }
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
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
    if self.wrote_wm && self.fail_wm_commits.get() {
      self.wm_conflict_cnt.set(self.wm_conflict_cnt.get() + 1);
      let _ = self.inner.rollback().await;
      return Err(KvErr::Conflict);
    }
    let mut res = self.inner.commit(fence_li, deadline).await?;
    res.commit_ts.physical_ms = res
      .commit_ts
      .physical_ms
      .saturating_add(self.clock_offset_ms);
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

fn map_ts(ts: HlcTs) -> Option<HlcTs> {
  if ts.physical_ms < BASE_CLOCK_MS {
    None
  } else {
    Some(HlcTs::new(1, ts.logical))
  }
}

impl KvStore for ConflictKvStore {
  type Txn = ConflictKvTxn;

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
    self
      .inner
      .get(key, read_ts.and_then(map_ts), deadline)
      .await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self
      .inner
      .get_versioned(key, read_ts.and_then(map_ts), deadline)
      .await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .inner
      .batch_get(key_li, read_ts.and_then(map_ts), deadline)
      .await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self
      .inner
      .scan(range, read_ts.and_then(map_ts), deadline)
      .await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self
      .inner
      .scan_into(range, read_ts.and_then(map_ts), out, deadline)
      .await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let mut ts = self.inner.write_batch(fence_li, item_li, deadline).await?;
    ts.physical_ms = ts.physical_ms.saturating_add(self.clock_offset_ms.get());
    Ok(ts)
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
    let inner = self.inner.begin(deadline).await?;
    Ok(ConflictKvTxn {
      inner,
      clock_offset_ms: self.clock_offset_ms.get(),
      wm_key: self.wm_key.clone(),
      fail_wm_commits: Rc::clone(&self.fail_wm_commits),
      wm_conflict_cnt: Rc::clone(&self.wm_conflict_cnt),
      wrote_wm: false,
    })
  }
}

fn watermark_key(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
  out.push(b'w');
  out.extend_from_slice(&keyspace_id.to_be_bytes());
  out
}

async fn tso_one(kv: &ConflictKvStore) -> TestResult<u64> {
  let txn = kv.begin(None).await?;
  let ts = hlc_to_tso(txn.start_ts())?.get();
  let _ = txn.rollback().await;
  Ok(ts)
}

#[test]
fn safe_point_set_and_kv_plane_reject_i64_max_ttl_without_panic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let barrier_id = format!("anydb_ks{ks}_pg_node_1_slot_0");
    let sp = hlc_to_tso(HlcTs::new(BASE_CLOCK_MS, 0))?.get();
    let now = Instant::now();

    let safe_points = SafePointSet::new();
    safe_points.register(ks);
    let local_err = safe_points.set_barrier(ks, &barrier_id, sp, i64::MAX, now);
    assert!(matches!(
      local_err,
      Err(Error::Cdc(ref inner)) if matches!(**inner, CdcError::InvalidSafePointTtl)
    ));

    let plane = KvSafePointPlane::new(cluster.scoped(codec));
    plane.cache().register(ks);
    let plane_err = plane.set_barrier(ks, &barrier_id, sp, i64::MAX, now);
    assert!(matches!(
      plane_err,
      Err(Error::Cdc(ref inner)) if matches!(**inner, CdcError::InvalidSafePointTtl)
    ));
    Ok(())
  }))
}

#[test]
fn kv_advance_watermark_exhausted_cas_conflicts_returns_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let clock_offset_ms = Rc::new(Cell::new(BASE_CLOCK_MS));
    let fail_wm_commits = Rc::new(Cell::new(false));
    let wm_conflict_cnt = Rc::new(Cell::new(0));

    let kv = ConflictKvStore {
      inner: cluster.scoped(codec.clone()),
      clock_offset_ms: Rc::clone(&clock_offset_ms),
      wm_key: watermark_key(ks),
      fail_wm_commits: Rc::clone(&fail_wm_commits),
      wm_conflict_cnt: Rc::clone(&wm_conflict_cnt),
    };

    let safe_points = SafePointSet::new();
    safe_points.register(ks);
    let catalog = Catalog::new(kv.clone())?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let abort_tok = abort.token();

    let owner = LeaseOwnerId::new([0xC2_u8; 16]);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner.get(),
      lease_epoch: lease.lease_epoch,
    };

    // Establish an initial persisted watermark so silent fallback to `kv_load_watermark`
    // would otherwise mask CAS exhaustion on subsequent advances.
    let tick1_tso = tso_one(&kv).await?;
    let mut queue = GcQueue::new();
    let _ = queue
      .advance_and_drain(
        &codec,
        &safe_points,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: tick1_tso,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await?;
    let persisted_before = kv_gc_bound(&kv, ks, budget).await?;
    assert!(persisted_before.txn_safe_point > 0);

    // Advance the clock and reject every watermark CAS commit with `KvErr::Conflict`.
    clock_offset_ms.set(BASE_CLOCK_MS + 100_000);
    let tick2_tso = tso_one(&kv).await?;
    fail_wm_commits.set(true);

    let err = queue
      .advance_and_drain(
        &codec,
        &safe_points,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: tick2_tso,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await;
    assert!(
      matches!(err, Err(Error::Kv(KvErr::Conflict))),
      "exhausted watermark CAS retries must return Err(Error::Kv(KvErr::Conflict)), got {err:?}"
    );
    assert_eq!(wm_conflict_cnt.get(), 4);

    let persisted_after = kv_gc_bound(&kv, ks, budget).await?;
    assert_eq!(persisted_after, persisted_before);
    Ok(())
  }))
}
