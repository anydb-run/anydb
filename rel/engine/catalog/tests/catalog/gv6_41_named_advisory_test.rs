//! Bijective exact-name advisory lock isolation, lifecycle, quota, and expiry sweep under
//! `AdvisoryKind::Named`.

use std::{cell::Cell, rc::Rc};

use anydb_base::{Error as BaseError, NodeId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, AdvisoryLockManager, Catalog, Error, LockMode, LockReq, NodeLease,
  Result, advisory_named_lock_key, advisory_owner_raw, node_lease_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode as KvLockMode,
  LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hlc_clock::HlcTs;

#[derive(Clone)]
struct ClockStore {
  inner: ScopedMemKvStore,
  offset_ms: Rc<Cell<u64>>,
}

impl ClockStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      offset_ms: Rc::new(Cell::new(0)),
    }
  }

  fn advance_physical_ms(&self, delta_ms: u64) {
    self
      .offset_ms
      .set(self.offset_ms.get().saturating_add(delta_ms));
  }

  fn shift_ts(&self, ts: HlcTs) -> HlcTs {
    HlcTs::new(
      ts.physical_ms.saturating_add(self.offset_ms.get()),
      ts.logical,
    )
  }
}

struct ClockTxn<T: KvTxn> {
  inner: T,
  offset_ms: u64,
}

impl<T: KvTxn> KvTxn for ClockTxn<T> {
  fn start_ts(&self) -> HlcTs {
    HlcTs::new(
      self
        .inner
        .start_ts()
        .physical_ms
        .saturating_add(self.offset_ms),
      self.inner.start_ts().logical,
    )
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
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
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: KvLockMode,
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
    let mut res = self.inner.commit(fence_li, deadline).await?;
    res.commit_ts = HlcTs::new(
      res.commit_ts.physical_ms.saturating_add(self.offset_ms),
      res.commit_ts.logical,
    );
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for ClockStore {
  type Txn = ClockTxn<<ScopedMemKvStore as KvStore>::Txn>;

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
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let ts = self.inner.write_batch(fence_li, item_li, deadline).await?;
    Ok(self.shift_ts(ts))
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
    Ok(ClockTxn {
      inner,
      offset_ms: self.offset_ms.get(),
    })
  }
}

#[test]
fn named_advisory_locks_never_collide_with_big_hash64_or_distinct_names() -> Result<()> {
  let runtime = MockRuntime::new().map_err(|_| Error::CorruptValue)?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cat = Catalog::new(cluster.scoped_by_name("anydb")?)?;
    let node_id = NodeId::new(7).ok_or(Error::CorruptValue)?;
    let owner = advisory_owner_raw(node_id, 1);
    let manager = AdvisoryLockManager::new(cat, node_id, owner, 60_000);
    let budget = TimeoutBudget::empty();

    assert!(
      manager
        .try_acquire_named((1, 2), "queue:report", 11, false, budget)
        .await?
    );
    let big_collision_probe =
      AdvisoryLockId::new(AdvisoryKind::Big, ihash::hash64(b"queue:report"));
    assert!(
      manager
        .try_acquire(
          LockReq::new(1, 2, big_collision_probe, LockMode::User, 12),
          budget
        )
        .await?
    );
    assert!(
      manager
        .try_acquire_named((1, 2), "queue:report2", 13, false, budget)
        .await?
    );
    assert_eq!(manager.held_cnt(), 3);
    assert!(
      manager
        .release_named((1, 2), "queue:report", 11, false, budget)
        .await?
    );
    assert!(
      manager
        .release_named((1, 2), "queue:report2", 13, false, budget)
        .await?
    );
    manager.release_transaction(1, 2, 12, budget).await?;
    assert_eq!(manager.held_cnt(), 0);
    Ok::<(), Error>(())
  }))
}

#[test]
fn named_advisory_sweep_reclaims_six_byte_and_variable_names_with_guard_cleanup() -> Result<()> {
  let runtime = MockRuntime::new().map_err(|_| Error::CorruptValue)?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb")?;
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let dead_node = NodeId::new(10).ok_or(Error::CorruptValue)?;
    let live_node = NodeId::new(20).ok_or(Error::CorruptValue)?;
    let live_owner = advisory_owner_raw(live_node, 1);

    let now_ms = client
      .begin(None)
      .await
      .map_err(|_| Error::CorruptValue)?
      .start_ts()
      .physical_ms;
    catalog
      .put_raw(
        &node_lease_key(live_node.get()),
        &NodeLease {
          node_id: live_node,
          owner_id: live_owner,
          expire_ts_ms: now_ms.saturating_add(60_000),
          applied_control_ts: 0,
          oldest_active_start_ts: 0,
        }
        .encode(),
        budget,
      )
      .await?;

    let dead_mgr = AdvisoryLockManager::new(
      Catalog::new(client.clone())?,
      dead_node,
      advisory_owner_raw(dead_node, 1),
      30_000,
    );
    let live_mgr = AdvisoryLockManager::new(Catalog::new(client)?, live_node, live_owner, 30_000);

    // Dead node acquires 6-byte name (same key width as numeric holder), 1-byte, and >6-byte names.
    assert!(
      dead_mgr
        .try_acquire_named((1, 2), "sixbyt", 1, false, budget)
        .await?
    );
    assert!(
      dead_mgr
        .try_acquire_named((1, 2), "a", 1, true, budget)
        .await?
    );
    assert!(
      dead_mgr
        .try_acquire_named((1, 2), "long_named_lock", 1, false, budget)
        .await?
    );

    // Live node holds a 6-byte named lock and a numeric Big lock that must survive sweep.
    assert!(
      live_mgr
        .try_acquire_named((1, 2), "alive6", 2, false, budget)
        .await?
    );
    let numeric_id = AdvisoryLockId::new(AdvisoryKind::Big, 42);
    assert!(
      live_mgr
        .try_acquire(LockReq::new(1, 2, numeric_id, LockMode::Session, 2), budget)
        .await?
    );

    let reclaimed = live_mgr.sweep_expired_holder(budget).await?;
    assert_eq!(reclaimed, 3);

    for expired_name in ["sixbyt", "a", "long_named_lock"] {
      assert!(
        catalog
          .list_advisory_named_holder_li(1, 2, expired_name, budget)
          .await?
          .is_empty(),
        "expired named holder {expired_name} must be swept"
      );
      assert!(
        catalog
          .get_raw(&advisory_named_lock_key(1, 2, expired_name), budget)
          .await?
          .is_none(),
        "expired named guard row {expired_name} must not orphan"
      );
    }

    let alive_holders = catalog
      .list_advisory_named_holder_li(1, 2, "alive6", budget)
      .await?;
    assert_eq!(alive_holders.len(), 1);
    assert_eq!(alive_holders[0].0, live_owner);
    assert!(
      catalog
        .get_raw(&advisory_named_lock_key(1, 2, "alive6"), budget)
        .await?
        .is_some()
    );
    assert!(
      catalog
        .get_advisory_lock(1, 2, numeric_id, budget)
        .await?
        .is_some()
    );
    Ok(())
  }))
}

#[test]
fn named_advisory_lifecycle_renew_release_stage_and_session_cap() -> Result<()> {
  let runtime = MockRuntime::new().map_err(|_| Error::CorruptValue)?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let client = ClockStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::new(client.clone())?;
    let node_id = NodeId::new(9).ok_or(Error::CorruptValue)?;
    let owner = advisory_owner_raw(node_id, 1);
    let mgr = AdvisoryLockManager::new(Catalog::new(client.clone())?, node_id, owner, 30_000);
    let budget = TimeoutBudget::empty();

    // 1. session_holds + renew_all + release_transaction leaves named locks intact, while
    //    release_session and release_all drop named locks from memory and durable KV.
    assert!(
      mgr
        .try_acquire_named((1, 2), "sess:lock1", 50, false, budget)
        .await?
    );
    assert!(
      mgr
        .try_acquire_named((1, 2), "sess:lock2", 50, true, budget)
        .await?
    );
    assert!(mgr.session_holds(1, 2, 50));
    assert_eq!(mgr.held_cnt(), 2);

    let before = catalog
      .list_advisory_named_holder_li(1, 2, "sess:lock1", budget)
      .await?[0]
      .2
      .expire_ts_ms;
    client.advance_physical_ms(5_000);
    mgr.renew_all(budget).await?;
    let after = catalog
      .list_advisory_named_holder_li(1, 2, "sess:lock1", budget)
      .await?[0]
      .2
      .expire_ts_ms;
    assert_eq!(after, before.saturating_add(5_000));

    mgr.release_transaction(1, 2, 50, budget).await?;
    assert!(mgr.session_holds(1, 2, 50));
    assert_eq!(mgr.held_cnt(), 2);

    mgr.release_session(1, 2, 50, budget).await?;
    assert!(!mgr.session_holds(1, 2, 50));
    assert_eq!(mgr.held_cnt(), 0);
    assert!(
      catalog
        .list_advisory_named_holder_li(1, 2, "sess:lock1", budget)
        .await?
        .is_empty()
    );
    assert!(
      catalog
        .get_raw(&advisory_named_lock_key(1, 2, "sess:lock1"), budget)
        .await?
        .is_none()
    );

    // 2. stage_release_all + flush_pending clears named locks synchronously and deletes durable rows.
    assert!(
      mgr
        .try_acquire_named((1, 2), "stage:lock", 51, false, budget)
        .await?
    );
    assert!(mgr.session_holds(1, 2, 51));
    mgr.stage_release_all(1, 2, 51);
    assert!(!mgr.session_holds(1, 2, 51));
    assert_eq!(mgr.held_cnt(), 0);
    mgr.flush_pending(budget).await?;
    assert!(
      catalog
        .list_advisory_named_holder_li(1, 2, "stage:lock", budget)
        .await?
        .is_empty()
    );
    assert!(
      catalog
        .get_raw(&advisory_named_lock_key(1, 2, "stage:lock"), budget)
        .await?
        .is_none()
    );

    // 3. release_all clears mixed numeric + named locks for a session.
    assert!(
      mgr
        .try_acquire_named((1, 2), "all:named", 52, false, budget)
        .await?
    );
    assert!(
      mgr
        .try_acquire(
          LockReq::new(
            1,
            2,
            AdvisoryLockId::new(AdvisoryKind::Big, 777),
            LockMode::Transaction,
            52
          ),
          budget
        )
        .await?
    );
    assert_eq!(mgr.held_cnt(), 2);
    mgr.release_all(1, 2, 52, budget).await?;
    assert!(!mgr.session_holds(1, 2, 52));
    assert_eq!(mgr.held_cnt(), 0);

    // 4. Per-session quota (ADVISORY_SESSION_LOCK_CAP = 4096) enforces LimitExceeded on named locks.
    for idx in 0..4_096_u32 {
      let name = format!("cap:{idx}");
      assert!(
        mgr
          .try_acquire_named((1, 2), &name, 60, false, budget)
          .await?
      );
    }
    let err = mgr
      .try_acquire_named((1, 2), "cap:overflow", 60, false, budget)
      .await
      .expect_err("4097th named lock in same session must exceed quota");
    assert!(matches!(err, Error::Wire(BaseError::LimitExceeded(_))));
    mgr.release_all(1, 2, 60, budget).await?;
    assert_eq!(mgr.held_cnt(), 0);
    Ok(())
  }))
}
