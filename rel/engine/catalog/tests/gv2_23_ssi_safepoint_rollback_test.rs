//! Regression tests for GV2_23: single-snapshot verification, explicit `KvTxn`
//! rollback on every early exit, and zero leftover lock conflicts across concurrent
//! GC lease takeovers.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{Catalog, GcLease, gc_lease_key};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

const BASE_CLOCK_MS: u64 = 1_000_000;

#[derive(Clone, Default)]
struct TxnCounters {
  begin_cnt: Rc<Cell<u32>>,
  commit_cnt: Rc<Cell<u32>>,
  rollback_cnt: Rc<Cell<u32>>,
  leaked_drop_cnt: Rc<Cell<u32>>,
  clock_offset_ms: Rc<Cell<u64>>,
  takeover_before_shared_lock: Rc<Cell<Option<(u32, LeaseOwnerId, u64)>>>,
  takeover_fired_cnt: Rc<Cell<u32>>,
}

impl TxnCounters {
  fn assert_no_leaks(&self) {
    assert_eq!(
      self.leaked_drop_cnt.get(),
      0,
      "KvTxn was dropped without explicit commit or rollback"
    );
    assert_eq!(
      self.commit_cnt.get() + self.rollback_cnt.get(),
      self.begin_cnt.get(),
      "every begun KvTxn must finish via commit or explicit rollback"
    );
  }
}

#[derive(Clone)]
struct TrackedKvStore {
  inner: ScopedMemKvStore,
  counters: TxnCounters,
  hooks_enabled: bool,
}

impl TrackedKvStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      counters: TxnCounters {
        clock_offset_ms: Rc::new(Cell::new(BASE_CLOCK_MS)),
        ..TxnCounters::default()
      },
      hooks_enabled: true,
    }
  }

  fn without_hooks(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      counters: self.counters.clone(),
      hooks_enabled: false,
    }
  }
}

struct TrackedKvTxn {
  inner: Option<ScopedMemKvTxn>,
  counters: TxnCounters,
  clock_offset_ms: u64,
  plain_store: ScopedMemKvStore,
  hooks_enabled: bool,
  finished: bool,
}

impl Drop for TrackedKvTxn {
  fn drop(&mut self) {
    if !self.finished {
      self
        .counters
        .leaked_drop_cnt
        .set(self.counters.leaked_drop_cnt.get() + 1);
    }
  }
}

impl KvTxn for TrackedKvTxn {
  fn start_ts(&self) -> HlcTs {
    let base = self
      .inner
      .as_ref()
      .map_or(HlcTs::new(0, 0), KvTxn::start_ts);
    HlcTs::new(
      base.physical_ms.saturating_add(self.clock_offset_ms),
      base.logical,
    )
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    match &self.inner {
      Some(txn) => txn.get(key, deadline).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    match &self.inner {
      Some(txn) => txn.batch_get(key_li, deadline).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    match &self.inner {
      Some(txn) => txn.scan(range, deadline).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    match &self.inner {
      Some(txn) => txn.scan_into(range, out, deadline).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    match &mut self.inner {
      Some(txn) => txn.put(key, val),
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    match &mut self.inner {
      Some(txn) => txn.put_cond(key, val, cond),
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    match &mut self.inner {
      Some(txn) => txn.delete(key),
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    match &mut self.inner {
      Some(txn) => txn.delete_cond(key, cond),
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    if let Some(txn) = &mut self.inner {
      txn.set_txn_source(txn_source);
    }
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    if self.hooks_enabled
      && mode == LockMode::Shared
      && let Some((ks, new_owner, new_epoch)) = self.counters.takeover_before_shared_lock.get()
    {
      let lease_key = gc_lease_key(ks);
      if key_li.contains(&lease_key.as_slice()) {
        self.counters.takeover_before_shared_lock.set(None);
        let takeover = GcLease {
          owner_id: new_owner,
          lease_epoch: new_epoch,
          expire_ts_ms: u64::MAX,
        };
        let plain_catalog = Catalog::new(TrackedKvStore {
          inner: self.plain_store.clone(),
          counters: self.counters.clone(),
          hooks_enabled: false,
        })
        .map_err(|err| KvErr::Unavailable(format!("catalog init failed: {err}").into()))?;
        plain_catalog
          .put_raw(&lease_key, &takeover.encode(), TimeoutBudget::empty())
          .await
          .map_err(|err| KvErr::Unavailable(format!("takeover put failed: {err}").into()))?;
        self
          .counters
          .takeover_fired_cnt
          .set(self.counters.takeover_fired_cnt.get() + 1);
      }
    }
    match &mut self.inner {
      Some(txn) => txn.lock_keys(key_li, mode, wait, deadline).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    match &mut self.inner {
      Some(txn) => txn.unlock_keys(key_li).await,
      None => Err(KvErr::Unavailable("txn already finished".into())),
    }
  }

  async fn commit(
    mut self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.finished = true;
    self
      .counters
      .commit_cnt
      .set(self.counters.commit_cnt.get() + 1);
    let Some(txn) = self.inner.take() else {
      return Err(KvErr::Unavailable("txn already finished".into()));
    };
    let mut res = txn.commit(fence_li, deadline).await?;
    res.commit_ts.physical_ms = res
      .commit_ts
      .physical_ms
      .saturating_add(self.clock_offset_ms);
    Ok(res)
  }

  async fn rollback(mut self) -> KvResult<()> {
    self.finished = true;
    self
      .counters
      .rollback_cnt
      .set(self.counters.rollback_cnt.get() + 1);
    let Some(txn) = self.inner.take() else {
      return Ok(());
    };
    txn.rollback().await
  }
}

fn map_ts(ts: HlcTs) -> Option<HlcTs> {
  if ts.physical_ms < BASE_CLOCK_MS {
    None
  } else {
    Some(HlcTs::new(1, ts.logical))
  }
}

impl KvStore for TrackedKvStore {
  type Txn = TrackedKvTxn;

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
    ts.physical_ms = ts
      .physical_ms
      .saturating_add(self.counters.clock_offset_ms.get());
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
    self
      .counters
      .begin_cnt
      .set(self.counters.begin_cnt.get() + 1);
    Ok(TrackedKvTxn {
      inner: Some(inner),
      counters: self.counters.clone(),
      clock_offset_ms: self.counters.clock_offset_ms.get(),
      plain_store: self.inner.clone(),
      hooks_enabled: self.hooks_enabled,
      finished: false,
    })
  }
}

#[test]
fn publish_ssi_safe_point_and_store_clock_explicitly_rollback_every_early_exit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TrackedKvStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::new(store.clone())?;
    let budget = TimeoutBudget::empty();
    let owner_a = LeaseOwnerId::new([0x11_u8; 16]);
    let owner_b = LeaseOwnerId::new([0x22_u8; 16]);

    // 1. Absent GC lease early exit.
    assert!(
      catalog
        .publish_ssi_safe_point(7, owner_a, 1, 50, budget)
        .await?
        .is_none()
    );

    // 2. Acquire GC lease, publish initial safe point, and test monotonic no-op / mismatch exits.
    let lease_a = catalog
      .acquire_gc_lease(7, owner_a, 0, 10_000, budget)
      .await?
      .ok_or("initial acquire_gc_lease failed")?;
    assert_eq!(
      catalog
        .publish_ssi_safe_point(7, owner_a, lease_a.lease_epoch, 100, budget)
        .await?,
      Some(100)
    );
    assert_eq!(
      catalog
        .publish_ssi_safe_point(7, owner_a, lease_a.lease_epoch, 80, budget)
        .await?,
      Some(100)
    );
    assert!(
      catalog
        .publish_ssi_safe_point(7, owner_b, lease_a.lease_epoch, 120, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .publish_ssi_safe_point(7, owner_a, lease_a.lease_epoch + 9, 120, budget)
        .await?
        .is_none()
    );

    // 3. Exclusive lock held by another txn forces `lock_keys(Shared)` `KeyLocked` early exit.
    let mut blocker = store.begin(None).await?;
    let lease_key = gc_lease_key(7);
    blocker
      .lock_keys(
        &[lease_key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await?;
    assert!(
      catalog
        .publish_ssi_safe_point(7, owner_a, lease_a.lease_epoch, 120, budget)
        .await?
        .is_none()
    );
    blocker.rollback().await?;

    // 4. Advance clock past TTL so `!lease.is_live(now_ms)` early exit triggers.
    store.counters.clock_offset_ms.set(BASE_CLOCK_MS + 20_000);
    assert!(
      catalog
        .publish_ssi_safe_point(7, owner_a, lease_a.lease_epoch, 120, budget)
        .await?
        .is_none()
    );

    // 5. Also exercise `store_ts_u64` / `store_now_ms` callers and `update_raw_with_retry`.
    let _ = catalog.list_node_lease_li(budget).await?;
    let _ = catalog.list_schema_diff_li(budget).await?;
    let custom_key = b"gv2_23_noop_key";
    catalog
      .update_raw_with_retry::<anydb_catalog::Error, _>(custom_key, budget, |cur| {
        Ok(cur.map(<[u8]>::to_vec))
      })
      .await?;

    assert!(store.counters.rollback_cnt.get() >= 7);
    store.counters.assert_no_leaks();
    Ok(())
  }))
}

#[test]
fn publish_ssi_safe_point_detects_mid_window_takeover_and_leaves_zero_lock_conflict() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TrackedKvStore::new(cluster.scoped_by_name("anydb")?);
    let plain_catalog = Catalog::new(store.without_hooks())?;
    let catalog = Catalog::new(store.clone())?;
    let budget = TimeoutBudget::empty();
    let owner_a = LeaseOwnerId::new([0xAA_u8; 16]);
    let owner_b = LeaseOwnerId::new([0xBB_u8; 16]);

    let lease_a = catalog
      .acquire_gc_lease(11, owner_a, 1, 60_000, budget)
      .await?
      .ok_or("lease_a acquire failed")?;

    // Inject Owner B takeover strictly between `begin_txn` (T1 snapshot) and `lock_keys(Shared)`.
    let new_epoch = lease_a.lease_epoch.saturating_add(1);
    store
      .counters
      .takeover_before_shared_lock
      .set(Some((11, owner_b, new_epoch)));

    assert!(
      catalog
        .publish_ssi_safe_point(11, owner_a, lease_a.lease_epoch, 250, budget)
        .await?
        .is_none(),
      "stale Owner A must not publish SSI safe point across concurrent takeover"
    );
    assert_eq!(store.counters.takeover_fired_cnt.get(), 1);
    assert_eq!(plain_catalog.get_ssi_safe_point(11, budget).await?, 0);
    store.counters.assert_no_leaks();

    // Immediately after Owner A's rejected/rolled-back attempt, Owner B can renew the
    // lease and publish without hitting any leftover `KeyLocked` lock conflict.
    let renewed_b = plain_catalog
      .renew_gc_lease(11, owner_b, new_epoch, 60_000, budget)
      .await?
      .ok_or("Owner B renew must not be blocked by stale shared lock")?;
    assert_eq!(
      plain_catalog
        .publish_ssi_safe_point(11, owner_b, renewed_b.lease_epoch, 300, budget)
        .await?,
      Some(300)
    );
    assert_eq!(plain_catalog.get_ssi_safe_point(11, budget).await?, 300);
    store.counters.assert_no_leaks();
    Ok(())
  }))
}

#[test]
fn publish_ssi_safe_point_early_exit_allows_immediate_lease_takeover() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TrackedKvStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::new(store.clone())?;
    let budget = TimeoutBudget::empty();
    let owner_a = LeaseOwnerId::new([0x33_u8; 16]);
    let owner_b = LeaseOwnerId::new([0x44_u8; 16]);

    let lease_a = catalog
      .acquire_gc_lease(19, owner_a, 1, 10_000, budget)
      .await?
      .ok_or("lease_a acquire failed")?;
    assert_eq!(
      catalog
        .publish_ssi_safe_point(19, owner_a, lease_a.lease_epoch, 150, budget)
        .await?,
      Some(150)
    );

    // Hit early exits while holding shared lock (`safe_ts <= current` and `lease_epoch` mismatch).
    assert_eq!(
      catalog
        .publish_ssi_safe_point(19, owner_a, lease_a.lease_epoch, 150, budget)
        .await?,
      Some(150)
    );
    assert!(
      catalog
        .publish_ssi_safe_point(19, owner_a, lease_a.lease_epoch + 1, 200, budget)
        .await?
        .is_none()
    );

    // Advance past Owner A's TTL; Owner B immediately takes over without lock conflict.
    store.counters.clock_offset_ms.set(BASE_CLOCK_MS + 20_000);
    let lease_b = catalog
      .acquire_gc_lease(19, owner_b, 0, 60_000, budget)
      .await?
      .ok_or("Owner B concurrent takeover must succeed")?;
    assert!(lease_b.lease_epoch > lease_a.lease_epoch);
    assert_eq!(
      catalog
        .publish_ssi_safe_point(19, owner_b, lease_b.lease_epoch, 400, budget)
        .await?,
      Some(400)
    );
    assert_eq!(catalog.get_ssi_safe_point(19, budget).await?, 400);
    store.counters.assert_no_leaks();
    Ok(())
  }))
}
