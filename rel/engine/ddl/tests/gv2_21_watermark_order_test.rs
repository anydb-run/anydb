//! Regression tests for GV2_21: KV-first watermark updates, clamped `last_safe_point`
//! in `drain_routed`, single-transaction `kv_gc_bound` barrier checks, and orphan-free
//! `set_kv_barrier` local sync.

use core::cell::Cell;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{LeaseOwnerId, TimeoutBudget, tso_to_hlc_u64};
use anydb_catalog::{Catalog, SYS_GC_LEASE, table_prefix_with};
use anydb_cdc::{GcSafePoint, hlc_to_tso};
use anydb_ddl::{
  GcAdvance, GcBound, GcDrain, GcLeaseStamp, GcQueue, GcRun, SafePointPlane, SafePointSet,
  kv_gc_bound, kv_set_barrier,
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
const KV_GC_WATERMARK_ROW_TAG: u8 = b'w';

thread_local! {
  static HOOK_FLOOR: Cell<Option<u64>> = const { Cell::new(None) };
}

fn record_floor_hook(floor: Option<u64>) {
  HOOK_FLOOR.with(|slot| slot.set(floor));
}

#[derive(Clone)]
struct HookControl {
  wm_key: Vec<u8>,
  fail_wm_commit_once: Cell<bool>,
  begin_cnt: Cell<u32>,
}

#[derive(Clone)]
struct OrderKvStore {
  inner: ScopedMemKvStore,
  clock_offset_ms: Rc<Cell<u64>>,
  hook: Rc<HookControl>,
}

impl OrderKvStore {
  fn new(inner: ScopedMemKvStore, ks: u32) -> Self {
    let mut wm_key = table_prefix_with(SYS_GC_LEASE, 1 + 4);
    wm_key.push(KV_GC_WATERMARK_ROW_TAG);
    wm_key.extend_from_slice(&ks.to_be_bytes());
    Self {
      inner,
      clock_offset_ms: Rc::new(Cell::new(BASE_CLOCK_MS)),
      hook: Rc::new(HookControl {
        wm_key,
        fail_wm_commit_once: Cell::new(false),
        begin_cnt: Cell::new(0),
      }),
    }
  }
}

struct OrderKvTxn {
  inner: ScopedMemKvTxn,
  clock_offset_ms: u64,
  hook: Rc<HookControl>,
  writes_wm: bool,
}

impl KvTxn for OrderKvTxn {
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
    if key == self.hook.wm_key {
      self.writes_wm = true;
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key == self.hook.wm_key {
      self.writes_wm = true;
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
    if self.writes_wm && self.hook.fail_wm_commit_once.replace(false) {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Unavailable(
        "injected watermark commit failure".into(),
      ));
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

impl KvStore for OrderKvStore {
  type Txn = OrderKvTxn;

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
    self.hook.begin_cnt.set(self.hook.begin_cnt.get() + 1);
    let inner = self.inner.begin(deadline).await?;
    Ok(OrderKvTxn {
      inner,
      clock_offset_ms: self.clock_offset_ms.get(),
      hook: Rc::clone(&self.hook),
      writes_wm: false,
    })
  }
}

async fn tso_one(kv: &OrderKvStore) -> TestResult<u64> {
  let txn = kv.begin(None).await?;
  let ts = hlc_to_tso(txn.start_ts())?.get();
  let _ = txn.rollback().await;
  Ok(ts)
}

#[test]
fn gv2_21_failed_kv_advance_keeps_local_safe_point_and_allows_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = OrderKvStore::new(cluster.scoped(codec.clone()), ks);
    let safe_points = SafePointSet::new();
    safe_points.register(ks);
    let catalog = Catalog::new(kv.clone())?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let abort_tok = abort.token();

    let owner = LeaseOwnerId::new([0xA1_u8; 16]);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner.get(),
      lease_epoch: lease.lease_epoch,
    };

    let now_ts = tso_one(&kv).await?;
    let candidate = GcAdvance {
      stamp,
      candidate: now_ts,
      ttl: 60,
    }
    .safe_point(now_ts, None);
    assert!(candidate > 1);
    let barrier_ts = candidate / 2;
    assert!(barrier_ts > 0 && barrier_ts < candidate);

    // Inject failure into `kv_advance_watermark`; local cache must remain at 0.
    kv.hook.fail_wm_commit_once.set(true);
    let mut queue = GcQueue::new();
    let err = queue
      .advance_and_drain(
        &codec,
        &safe_points,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: now_ts,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await
      .expect_err("injected kv_advance_watermark failure must propagate");
    assert!(
      err
        .to_string()
        .contains("injected watermark commit failure")
    );

    let durable = kv_gc_bound(&kv, ks, budget).await?;
    assert_eq!(durable, GcBound::default());
    assert_eq!(safe_points.gc_bound(ks)?, durable);
    assert_eq!(queue.last_safe_point(), 0);
    assert_eq!(queue.last_txn_safe_point(), 0);

    // Registering a barrier below the failed candidate must succeed 100%.
    let barrier_id = format!("anydb_ks{ks}_pg_node_1_slot_0");
    let installed = safe_points
      .set_kv_barrier(&kv, (ks, &barrier_id), barrier_ts, 60, budget)
      .await?;
    assert_eq!(installed, barrier_ts);

    // Now advance_and_drain succeeds and clamps `last_safe_point <= barrier_ts`.
    let _ = queue
      .advance_and_drain(
        &codec,
        &safe_points,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: now_ts,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await?;
    assert!(queue.last_safe_point() <= barrier_ts);
    assert!(queue.last_txn_safe_point() <= barrier_ts);

    Ok(())
  }))
}

#[test]
fn gv2_21_drain_clamps_last_safe_point_and_kv_gc_bound_uses_single_scan_txn() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = OrderKvStore::new(cluster.scoped(codec.clone()), ks);
    let catalog = Catalog::new(kv.clone())?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let abort_tok = abort.token();

    let owner = LeaseOwnerId::new([0xB2_u8; 16]);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner.get(),
      lease_epoch: lease.lease_epoch,
    };

    let barrier_id = format!("anydb_ks{ks}_pg_node_2_slot_0");
    let barrier_ts = 500_u64;
    let _ = kv_set_barrier(&kv, (ks, &barrier_id), barrier_ts, 60, budget).await?;

    // Calling `drain` directly with target > barrier_ts must clamp `last_safe_point <= barrier_ts`.
    let mut queue = GcQueue::new();
    let _ = queue
      .drain(
        &codec,
        &kv,
        GcBound {
          txn_safe_point: 9_000,
          gc_safe_point: 9_000,
        },
        GcDrain {
          stamp,
          budget,
          abort: &abort_tok,
        },
      )
      .await?;
    assert!(
      queue.last_safe_point() <= barrier_ts,
      "drain_routed must update last_safe_point from clamped_scan_bound"
    );

    // Measure `kv_gc_bound` transactions when local bound differs from KV watermark:
    // 1 txn for `kv_load_watermark` + 1 merged txn for `start_ts` and `scan_kv_barriers_in_txn`.
    let safe_points = SafePointSet::new();
    let _ = safe_points.advance_txn_safe_point(ks, 900, Instant::now())?;
    let _ = safe_points.advance_gc_safe_point(ks, 900, Instant::now())?;
    kv.hook.begin_cnt.set(0);
    let bound = safe_points.kv_gc_bound(&kv, ks, budget).await?;
    assert_eq!(
      kv.hook.begin_cnt.get(),
      2,
      "barrier check branch in kv_gc_bound must use 1 transaction instead of 2"
    );
    assert!(bound.txn_safe_point <= barrier_ts);
    assert!(bound.gc_safe_point <= barrier_ts);

    Ok(())
  }))
}

#[test]
fn gv2_21_set_kv_barrier_avoids_orphan_on_local_sync_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = OrderKvStore::new(cluster.scoped(codec.clone()), ks);
    let budget = TimeoutBudget::empty();

    HOOK_FLOOR.with(|slot| slot.set(None));
    let safe_points = SafePointSet::with_floor_hook(Rc::new(record_floor_hook));
    safe_points.register(ks);

    // Seed local `GcSafePoint` at its 1-barrier cap so local `set_barrier`
    // rejects a second barrier with `LimitExceeded` after KV commits it.
    let now = Instant::now();
    let mut sp = GcSafePoint::with_max_barriers(ks, 1);
    let existing_id = format!("anydb_ks{ks}_pg_node_0_slot_0");
    let _ = sp.set_barrier(&existing_id, tso_to_hlc_u64(5_000), 60, now)?;
    safe_points.insert(sp);

    let overflow_id = format!("anydb_ks{ks}_pg_node_99_slot_0");
    let installed = safe_points
      .set_kv_barrier(&kv, (ks, &overflow_id), 2_000, 60, budget)
      .await?;
    assert_eq!(installed, 2_000);
    assert_eq!(HOOK_FLOOR.with(Cell::get), Some(2_000));

    // Caller sees success and can cleanly delete the durable barrier with zero orphan left.
    let remaining = safe_points
      .delete_kv_barrier(&kv, ks, &overflow_id, budget)
      .await?;
    assert_eq!(remaining, Some(5_000));

    Ok(())
  }))
}
