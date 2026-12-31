//! Regression tests for GV2_08: verify-then-CAS barrier pruning prevents
//! TOCTOU deletion of concurrently renewed GC barriers.

use core::cell::Cell;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{Catalog, SYS_GC_LEASE, table_prefix_with};
use anydb_cdc::hlc_to_tso;
use anydb_ddl::{
  GcAdvance, GcLeaseStamp, GcQueue, GcRun, SafePointPlane, SafePointSet, kv_gc_bound,
  kv_set_barrier,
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum InterleaveMode {
  None,
  RenewBetweenScanAndPrune,
  RenewBeforePruneCommit,
}

#[derive(Clone)]
struct HookControl {
  ks: u32,
  barrier_prefix: Vec<u8>,
  renew_id: String,
  renew_ts: u64,
  renew_ttl_s: i64,
  mode: Cell<InterleaveMode>,
  armed_before_t2: Cell<bool>,
  armed_before_commit: Cell<bool>,
  fired_cnt: Cell<u32>,
}

#[derive(Clone)]
struct ToctouKvStore {
  inner: ScopedMemKvStore,
  clock_offset_ms: Rc<Cell<u64>>,
  hooks_enabled: bool,
  hook: Rc<HookControl>,
}

impl ToctouKvStore {
  fn without_hooks(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      clock_offset_ms: Rc::clone(&self.clock_offset_ms),
      hooks_enabled: false,
      hook: Rc::clone(&self.hook),
    }
  }

  fn note_scan(&self, range: &KeyRange, read_ts: Option<HlcTs>) {
    if self.hooks_enabled
      && read_ts.is_none()
      && self.hook.mode.get() == InterleaveMode::RenewBetweenScanAndPrune
      && range.start.starts_with(&self.hook.barrier_prefix)
    {
      self.hook.armed_before_t2.set(true);
    }
  }
}

struct ToctouKvTxn {
  inner: ScopedMemKvTxn,
  clock_offset_ms: u64,
  hooks_enabled: bool,
  hook: Rc<HookControl>,
  renew_store: ScopedMemKvStore,
  clock_ref: Rc<Cell<u64>>,
  has_barrier_delete: bool,
}

impl KvTxn for ToctouKvTxn {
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
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    if key.starts_with(&self.hook.barrier_prefix) {
      self.has_barrier_delete = true;
    }
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.starts_with(&self.hook.barrier_prefix) {
      self.has_barrier_delete = true;
    }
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
    if self.hooks_enabled
      && self.has_barrier_delete
      && self.hook.mode.get() == InterleaveMode::RenewBeforePruneCommit
      && self.hook.armed_before_commit.replace(false)
    {
      self.hook.mode.set(InterleaveMode::None);
      let node_b = ToctouKvStore {
        inner: self.renew_store.clone(),
        clock_offset_ms: Rc::clone(&self.clock_ref),
        hooks_enabled: false,
        hook: Rc::clone(&self.hook),
      };
      Box::pin(kv_set_barrier(
        &node_b,
        (self.hook.ks, &self.hook.renew_id),
        self.hook.renew_ts,
        self.hook.renew_ttl_s,
        TimeoutBudget::empty(),
      ))
      .await
      .map_err(|err| KvErr::Unavailable(format!("node B renewal failed: {err}").into()))?;
      self.hook.fired_cnt.set(self.hook.fired_cnt.get() + 1);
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

impl KvStore for ToctouKvStore {
  type Txn = ToctouKvTxn;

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
    self.note_scan(range, read_ts);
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
    self.note_scan(range, read_ts);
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
    if self.hooks_enabled
      && self.hook.mode.get() == InterleaveMode::RenewBetweenScanAndPrune
      && self.hook.armed_before_t2.replace(false)
    {
      self.hook.mode.set(InterleaveMode::None);
      let node_b = self.without_hooks();
      Box::pin(kv_set_barrier(
        &node_b,
        (self.hook.ks, &self.hook.renew_id),
        self.hook.renew_ts,
        self.hook.renew_ttl_s,
        TimeoutBudget::empty(),
      ))
      .await
      .map_err(|err| KvErr::Unavailable(format!("node B renewal failed: {err}").into()))?;
      self.hook.fired_cnt.set(self.hook.fired_cnt.get() + 1);
    }
    let inner = self.inner.begin(deadline).await?;
    Ok(ToctouKvTxn {
      inner,
      clock_offset_ms: self.clock_offset_ms.get(),
      hooks_enabled: self.hooks_enabled,
      hook: Rc::clone(&self.hook),
      renew_store: self.inner.clone(),
      clock_ref: Rc::clone(&self.clock_offset_ms),
      has_barrier_delete: false,
    })
  }
}

fn barrier_prefix(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
  out.push(b'b');
  out.extend_from_slice(&keyspace_id.to_be_bytes());
  out
}

fn barrier_key(keyspace_id: u32, barrier_id: &str) -> Vec<u8> {
  let mut out = barrier_prefix(keyspace_id);
  out.extend_from_slice(barrier_id.as_bytes());
  out
}

fn decode_barrier_sp(raw: &[u8]) -> TestResult<(u64, u64)> {
  if raw.len() != 16 {
    return Err(format!("unexpected barrier payload len: {}", raw.len()).into());
  }
  let mut sp = [0_u8; 8];
  sp.copy_from_slice(&raw[..8]);
  let mut exp = [0_u8; 8];
  exp.copy_from_slice(&raw[8..]);
  Ok((u64::from_be_bytes(sp), u64::from_be_bytes(exp)))
}

async fn tso_one(kv: &ToctouKvStore) -> TestResult<u64> {
  let txn = kv.begin(None).await?;
  let ts = hlc_to_tso(txn.start_ts())?.get();
  let _ = txn.rollback().await;
  Ok(ts)
}

#[test]
fn t1_scan_then_node_b_renew_before_t2_preserves_barrier_and_clamps_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let clock_offset_ms = Rc::new(Cell::new(BASE_CLOCK_MS));
    let barrier_b = format!("anydb_ks{ks}_node_b_keep");
    let barrier_c = format!("anydb_ks{ks}_node_c_expired");
    let barrier_b_sp = hlc_to_tso(HlcTs::new(BASE_CLOCK_MS - 700_000, 0))?.get();
    let barrier_c_sp = hlc_to_tso(HlcTs::new(BASE_CLOCK_MS - 710_000, 0))?.get();

    let hook = Rc::new(HookControl {
      ks,
      barrier_prefix: barrier_prefix(ks),
      renew_id: barrier_b.clone(),
      renew_ts: barrier_b_sp,
      renew_ttl_s: 60,
      mode: Cell::new(InterleaveMode::None),
      armed_before_t2: Cell::new(false),
      armed_before_commit: Cell::new(false),
      fired_cnt: Cell::new(0),
    });
    let kv = ToctouKvStore {
      inner: cluster.scoped(codec.clone()),
      clock_offset_ms: Rc::clone(&clock_offset_ms),
      hooks_enabled: true,
      hook: Rc::clone(&hook),
    };
    let node_b_kv = kv.without_hooks();

    let safe_points = SafePointSet::new();
    safe_points.register(ks);
    let catalog = Catalog::new(node_b_kv.clone())?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let abort_tok = abort.token();

    let owner = LeaseOwnerId::new([0xC1_u8; 16]);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner.get(),
      lease_epoch: lease.lease_epoch,
    };

    // Both barriers initially expire at `t + 10s`.
    kv_set_barrier(&node_b_kv, (ks, &barrier_b), barrier_b_sp, 10, budget).await?;
    kv_set_barrier(&node_b_kv, (ks, &barrier_c), barrier_c_sp, 10, budget).await?;
    safe_points.set_barrier(ks, &barrier_c, barrier_c_sp, 60, Instant::now())?;

    // Advance clock +20s so T1 observes both `node_b_keep` and `node_c_expired` as expired.
    clock_offset_ms.set(BASE_CLOCK_MS + 20_000);
    let tick1_tso = tso_one(&node_b_kv).await?;
    let horizon1 = GcAdvance {
      stamp,
      candidate: tick1_tso,
      ttl: 60,
    }
    .safe_point(tick1_tso, None);
    assert!(horizon1 > barrier_b_sp);

    // Arm interleaving: right after T1 scans expired barriers and before T2 starts pruning,
    // Node B renews `barrier_b` (`safe_point = barrier_b_sp`, ttl = 60s) and commits.
    hook.mode.set(InterleaveMode::RenewBetweenScanAndPrune);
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

    assert_eq!(hook.fired_cnt.get(), 1);
    assert!(safe_points.gc_bound(ks)?.gc_safe_point <= barrier_b_sp);
    assert!(safe_points.gc_bound(ks)?.txn_safe_point <= barrier_b_sp);
    let durable = kv_gc_bound(&node_b_kv, ks, budget).await?;
    assert!(durable.gc_safe_point <= barrier_b_sp);
    assert!(durable.txn_safe_point <= barrier_b_sp);

    // Renewed `barrier_b` must survive intact in KV; un-renewed `barrier_c` must be pruned.
    let b_raw = node_b_kv
      .get(&barrier_key(ks, &barrier_b), None, None)
      .await?
      .ok_or("renewed Node B barrier must not be deleted by T2")?;
    let (stored_sp, stored_exp) = decode_barrier_sp(&b_raw)?;
    assert_eq!(stored_sp, barrier_b_sp);
    assert!(stored_exp > BASE_CLOCK_MS + 20_000);
    assert!(
      node_b_kv
        .get(&barrier_key(ks, &barrier_c), None, None)
        .await?
        .is_none(),
      "un-renewed expired barrier_c must still be pruned from KV"
    );

    // Confirm `barrier_c` was also evicted from local `safe_points` cache (otherwise it would pin below `barrier_b_sp`).
    assert_eq!(
      safe_points.advance_txn_safe_point(ks, barrier_b_sp, Instant::now())?,
      barrier_b_sp
    );

    // Advance clock +70s so the renewed `barrier_b` genuinely expires; next GC tick prunes it
    // and advances `gc_safe_point` strictly past `barrier_b_sp`.
    clock_offset_ms.set(BASE_CLOCK_MS + 90_000);
    let tick2_tso = tso_one(&node_b_kv).await?;
    let _ = queue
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
      .await?;

    assert!(
      node_b_kv
        .get(&barrier_key(ks, &barrier_b), None, None)
        .await?
        .is_none(),
      "expired renewed barrier must be pruned once its new TTL elapses"
    );
    assert!(kv_gc_bound(&node_b_kv, ks, budget).await?.gc_safe_point > barrier_b_sp);
    assert!(safe_points.gc_bound(ks)?.gc_safe_point > barrier_b_sp);
    Ok(())
  }))
}

#[test]
fn t2_concurrent_renewal_before_commit_hits_cas_and_preserves_local_and_kv_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let clock_offset_ms = Rc::new(Cell::new(BASE_CLOCK_MS));
    let barrier_b = format!("anydb_ks{ks}_node_b_cas_keep");
    let barrier_c = format!("anydb_ks{ks}_node_c_cas_expired");
    let barrier_b_sp = hlc_to_tso(HlcTs::new(BASE_CLOCK_MS - 700_000, 0))?.get();
    let barrier_c_sp = hlc_to_tso(HlcTs::new(BASE_CLOCK_MS - 710_000, 0))?.get();

    let hook = Rc::new(HookControl {
      ks,
      barrier_prefix: barrier_prefix(ks),
      renew_id: barrier_b.clone(),
      renew_ts: barrier_b_sp,
      renew_ttl_s: 60,
      mode: Cell::new(InterleaveMode::None),
      armed_before_t2: Cell::new(false),
      armed_before_commit: Cell::new(true),
      fired_cnt: Cell::new(0),
    });
    let kv = ToctouKvStore {
      inner: cluster.scoped(codec.clone()),
      clock_offset_ms: Rc::clone(&clock_offset_ms),
      hooks_enabled: true,
      hook: Rc::clone(&hook),
    };
    let node_b_kv = kv.without_hooks();

    let safe_points = SafePointSet::new();
    safe_points.register(ks);
    let catalog = Catalog::new(node_b_kv.clone())?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let abort_tok = abort.token();

    let owner = LeaseOwnerId::new([0xD2_u8; 16]);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner.get(),
      lease_epoch: lease.lease_epoch,
    };

    kv_set_barrier(&node_b_kv, (ks, &barrier_b), barrier_b_sp, 10, budget).await?;
    kv_set_barrier(&node_b_kv, (ks, &barrier_c), barrier_c_sp, 10, budget).await?;
    // Keep both registered locally too, simulating an active local barrier alongside expired KV view.
    safe_points.set_barrier(ks, &barrier_b, barrier_b_sp, 60, Instant::now())?;
    safe_points.set_barrier(ks, &barrier_c, barrier_c_sp, 60, Instant::now())?;

    clock_offset_ms.set(BASE_CLOCK_MS + 20_000);
    let tick1_tso = tso_one(&node_b_kv).await?;

    // Inject Node B renewal right after T2 reads expired rows and stages `IfVersion` deletes,
    // immediately before T2 commits.
    hook.mode.set(InterleaveMode::RenewBeforePruneCommit);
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

    assert_eq!(hook.fired_cnt.get(), 1);
    assert!(safe_points.gc_bound(ks)?.gc_safe_point <= barrier_b_sp);
    assert!(kv_gc_bound(&node_b_kv, ks, budget).await?.gc_safe_point <= barrier_b_sp);
    assert!(
      node_b_kv
        .get(&barrier_key(ks, &barrier_b), None, None)
        .await?
        .is_some(),
      "concurrently renewed barrier_b must survive WriteCond::IfVersion CAS race"
    );
    assert!(
      node_b_kv
        .get(&barrier_key(ks, &barrier_c), None, None)
        .await?
        .is_none(),
      "un-renewed barrier_c must still be pruned via per-key fallback"
    );

    // Local `safe_points` must still retain `barrier_b` (blocking advance past `barrier_b_sp`),
    // while `barrier_c` has already been removed.
    let probe_higher = tso_one(&node_b_kv).await?;
    let clamped = safe_points.advance_txn_safe_point(ks, probe_higher, Instant::now())?;
    assert!(clamped <= barrier_b_sp);
    assert_eq!(
      safe_points.delete_barrier(ks, &barrier_b, Instant::now())?,
      None
    );
    let after_del = safe_points.advance_txn_safe_point(ks, probe_higher, Instant::now())?;
    assert_eq!(after_del, probe_higher);
    Ok(())
  }))
}
