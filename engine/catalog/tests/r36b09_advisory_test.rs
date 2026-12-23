//! Regression tests for `r36b09`: self-expired advisory lease recovery,
//! `guard_key` cleanup after last holder leaves, and non-short-circuiting
//! dual-mode renewal.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLock, AdvisoryLockId, AdvisoryLockManager, Catalog, LeaseOwnerKind,
  LockMode, LockReq, advisory_lock_prefix, advisory_owner_raw,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockWaitPolicy, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hlc_clock::HlcTs;
use ordkey::prefix_end;

type TestResult = Result<(), Box<dyn error::Error>>;

const TTL_MS: u64 = 30_000;
const ORG_ID: u64 = 1;
const DB_ID: u64 = 2;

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
    self.offset_ms.set(self.offset_ms.get().saturating_add(delta_ms));
  }

  fn shift_ts(&self, ts: HlcTs) -> HlcTs {
    HlcTs::new(ts.physical_ms.saturating_add(self.offset_ms.get()), ts.logical)
  }
}

struct ClockTxn<T: KvTxn> {
  inner: T,
  offset_ms: u64,
}

impl<T: KvTxn> KvTxn for ClockTxn<T> {
  fn start_ts(&self) -> HlcTs {
    HlcTs::new(
      self.inner.start_ts().physical_ms.saturating_add(self.offset_ms),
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
    mode: anydb_spi_kv::LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    let mut res = self.inner.commit(deadline).await?;
    res.commit_ts = HlcTs::new(
      res.commit_ts.physical_ms.saturating_add(self.offset_ms),
      res.commit_ts.logical,
    );
    Ok(res)
  }

  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let mut res = self.inner.commit_fenced(fence_li, deadline).await?;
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

  fn epoch(&self) -> anydb_spi_type::Epoch {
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
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let ts = self.inner.write_batch(item_li, deadline).await?;
    Ok(self.shift_ts(ts))
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let ts = self
      .inner
      .write_batch_fenced(fence_li, item_li, deadline)
      .await?;
    Ok(self.shift_ts(ts))
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range_fenced(fence_li, start, end, deadline)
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

async fn scan_advisory_all(
  client: &ClockStore,
  _budget: TimeoutBudget,
) -> Result<Vec<KvPair>, Box<dyn error::Error>> {
  let prefix = advisory_lock_prefix(ORG_ID, DB_ID);
  let end = prefix_end(&prefix).ok_or("advisory prefix has no successor")?;
  let pair_li = client
    .scan(&KeyRange::forward(prefix, end, 100_000), None, None)
    .await?;
  Ok(pair_li)
}

#[test]
fn acquire_recovers_self_expired_same_and_opposite_modes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let client = ClockStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let node_id = NodeId::new(1).ok_or("invalid node id")?;
    let owner_id: LeaseOwnerId = advisory_owner_raw(node_id, 0);
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 42);
    let template = AdvisoryLock {
      owner_id,
      owner_kind: LeaseOwnerKind::Node,
      expire_ts_ms: 0,
      kind: id.kind,
      lock_id: id.value,
    };

    // Acquire exclusive row, let it expire, then re-acquire the same mode.
    assert!(
      catalog
        .acquire_advisory_holder((ORG_ID, DB_ID), template, false, TTL_MS, budget)
        .await?
        .is_some()
    );
    client.advance_physical_ms(TTL_MS + 1_000);
    let recovered = catalog
      .acquire_advisory_holder((ORG_ID, DB_ID), template, false, TTL_MS, budget)
      .await?;
    assert!(
      recovered.is_some(),
      "self-expired same-mode holder must be overwritten via IfPresent"
    );

    // Let the exclusive row expire again, then acquire shared mode: the stale
    // opposite-mode row of the same owner must be removed atomically.
    client.advance_physical_ms(TTL_MS + 1_000);
    let shared = catalog
      .acquire_advisory_holder((ORG_ID, DB_ID), template, true, TTL_MS, budget)
      .await?;
    assert!(
      shared.is_some(),
      "acquiring shared must succeed after self exclusive row expired"
    );
    let pair_li = scan_advisory_all(&client, budget).await?;
    assert_eq!(
      pair_li.len(),
      2,
      "only one guard row and the new shared holder row should remain"
    );
    Ok(())
  })
}

#[test]
fn guard_keys_removed_after_last_holder_releases() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let client = ClockStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let node_id = NodeId::new(2).ok_or("invalid node id")?;
    let owner_id = advisory_owner_raw(node_id, 0);
    let mgr = AdvisoryLockManager::new(catalog, node_id, owner_id, TTL_MS);

    for idx in 1..=1_000_u64 {
      let id = AdvisoryLockId::new(AdvisoryKind::Big, idx);
      let req = LockReq::new(ORG_ID, DB_ID, id, LockMode::Session, 1);
      assert!(mgr.try_acquire(req, budget).await?);
      assert!(mgr.release(req, budget).await?);
    }
    let leftover = scan_advisory_all(&client, budget).await?;
    assert!(
      leftover.is_empty(),
      "expected zero leftover advisory/guard rows, found {}",
      leftover.len()
    );

    // Dual-owner case: releasing the first owner keeps the guard key until the
    // second owner releases.
    let node_b = NodeId::new(3).ok_or("invalid node id")?;
    let mgr_b = AdvisoryLockManager::new(
      Catalog::new(client.clone())?,
      node_b,
      advisory_owner_raw(node_b, 0),
      TTL_MS,
    );
    let shared_id = AdvisoryLockId::new(AdvisoryKind::Big, 9_999);
    let req_a = LockReq::shared(ORG_ID, DB_ID, shared_id, LockMode::Session, 10);
    let req_b = LockReq::shared(ORG_ID, DB_ID, shared_id, LockMode::Session, 20);
    assert!(mgr.try_acquire(req_a, budget).await?);
    assert!(mgr_b.try_acquire(req_b, budget).await?);
    assert!(mgr.release(req_a, budget).await?);
    assert_eq!(scan_advisory_all(&client, budget).await?.len(), 2);
    assert!(mgr_b.release(req_b, budget).await?);
    assert!(scan_advisory_all(&client, budget).await?.is_empty());
    Ok(())
  })
}

#[test]
fn renew_all_keeps_live_exclusive_when_shared_row_lost() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let client = ClockStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let node_id = NodeId::new(4).ok_or("invalid node id")?;
    let owner_id = advisory_owner_raw(node_id, 0);
    let mgr = AdvisoryLockManager::new(Catalog::new(client.clone())?, node_id, owner_id, TTL_MS);
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 77);

    // Same session acquires both shared and exclusive rows on one key.
    assert!(
      mgr
        .try_acquire(
          LockReq::shared(ORG_ID, DB_ID, id, LockMode::Session, 1),
          budget
        )
        .await?
    );
    assert!(
      mgr
        .try_acquire(
          LockReq::new(ORG_ID, DB_ID, id, LockMode::Session, 1),
          budget
        )
        .await?
    );

    // Drop only the shared holder row directly.
    assert!(
      catalog
        .release_advisory_holder((ORG_ID, DB_ID, id), owner_id, true, budget)
        .await?
    );
    let before_ms = client.begin(None).await?.start_ts().physical_ms;
    client.advance_physical_ms(5_000);

    // renew_all must still renew the exclusive holder and keep tracking the key.
    mgr.renew_all(budget).await?;
    assert_eq!(mgr.held_cnt(), 1);
    let live = catalog
      .get_advisory_lock(ORG_ID, DB_ID, id, budget)
      .await?
      .ok_or("exclusive lock must stay live after shared row loss")?;
    assert!(live.expire_ts_ms >= before_ms.saturating_add(5_000 + TTL_MS));

    // Releasing the session cleans the remaining exclusive holder and guard row.
    mgr.release_session(ORG_ID, DB_ID, 1, budget).await?;
    assert_eq!(mgr.held_cnt(), 0);
    assert!(scan_advisory_all(&client, budget).await?.is_empty());
    Ok(())
  })
}
