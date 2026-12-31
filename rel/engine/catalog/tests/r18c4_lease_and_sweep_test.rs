//! Tests for `upsert_node_lease` atomic recovery/RPC budget and paginated
//! `sweep_expired_holder_page` (r18c4).

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, AdvisoryLockManager, Catalog, LockMode, LockReq, NodeLease,
  advisory_owner_raw, node_lease_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode as SpiLockMode,
  LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

const TTL_MS: u64 = 30_000;

#[derive(Clone)]
struct CountingStore {
  inner: ScopedMemKvStore,
  offset_ms: Rc<Cell<u64>>,
  begin_cnt: Rc<Cell<usize>>,
  get_cnt: Rc<Cell<usize>>,
  commit_cnt: Rc<Cell<usize>>,
}

impl CountingStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      offset_ms: Rc::new(Cell::new(0)),
      begin_cnt: Rc::new(Cell::new(0)),
      get_cnt: Rc::new(Cell::new(0)),
      commit_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.begin_cnt.set(0);
    self.get_cnt.set(0);
    self.commit_cnt.set(0);
  }

  fn advance_physical_ms(&self, delta_ms: u64) {
    self
      .offset_ms
      .set(self.offset_ms.get().saturating_add(delta_ms));
  }
}

struct CountingTxn<T: KvTxn> {
  inner: T,
  offset_ms: u64,
  get_cnt: Rc<Cell<usize>>,
  commit_cnt: Rc<Cell<usize>>,
}

impl<T: KvTxn> KvTxn for CountingTxn<T> {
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
    self.get_cnt.set(self.get_cnt.get() + 1);
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.get_cnt.set(self.get_cnt.get() + 1);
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
    mode: SpiLockMode,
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
    self.commit_cnt.set(self.commit_cnt.get() + 1);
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

impl KvStore for CountingStore {
  type Txn = CountingTxn<<ScopedMemKvStore as KvStore>::Txn>;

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
    self.get_cnt.set(self.get_cnt.get() + 1);
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.get_cnt.set(self.get_cnt.get() + 1);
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
    Ok(HlcTs::new(
      ts.physical_ms.saturating_add(self.offset_ms.get()),
      ts.logical,
    ))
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
    self.begin_cnt.set(self.begin_cnt.get() + 1);
    let inner = self.inner.begin(deadline).await?;
    Ok(CountingTxn {
      inner,
      offset_ms: self.offset_ms.get(),
      get_cnt: Rc::clone(&self.get_cnt),
      commit_cnt: Rc::clone(&self.commit_cnt),
    })
  }
}

#[test]
fn upsert_node_lease_recovers_after_expiry_with_single_cas_round_trip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let client = CountingStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::new(client.clone())?;
    let node_id = NodeId::new(17).ok_or("invalid node id")?;
    let owner_a = LeaseOwnerId::new([0x11_u8; 16]);
    let owner_b = LeaseOwnerId::new([0x22_u8; 16]);
    let budget = TimeoutBudget::empty();

    // Initial insert via upsert: 1 begin + 1 Get + 1 CAS commit.
    client.reset();
    let first = catalog
      .upsert_node_lease(
        NodeLease {
          node_id,
          owner_id: owner_a,
          expire_ts_ms: 0,
          applied_control_ts: 400,
          oldest_active_start_ts: 100,
        },
        TTL_MS,
        budget,
      )
      .await?
      .ok_or("initial upsert must succeed")?;
    assert_eq!(first.applied_control_ts, 400);
    assert_eq!(client.get_cnt.get(), 1);
    assert_eq!(client.commit_cnt.get(), 1);
    assert_eq!(client.begin_cnt.get(), 1, "single-key CAS must use 1 txn");

    // Live lease held by owner_a must reject owner_b with zero commits.
    client.reset();
    let rejected = catalog
      .upsert_node_lease(
        NodeLease {
          node_id,
          owner_id: owner_b,
          expire_ts_ms: 0,
          applied_control_ts: 900,
          oldest_active_start_ts: 0,
        },
        TTL_MS,
        budget,
      )
      .await?;
    assert!(rejected.is_none());
    assert_eq!(client.begin_cnt.get(), 1);
    assert_eq!(client.get_cnt.get(), 1);
    assert_eq!(client.commit_cnt.get(), 0);

    // Advance past the 30s TTL: same owner must atomically recover and keep
    // `applied_control_ts` monotonic.
    client.advance_physical_ms(TTL_MS + 5_000);
    client.reset();
    let recovered = catalog
      .upsert_node_lease(
        NodeLease {
          node_id,
          owner_id: owner_a,
          expire_ts_ms: 0,
          applied_control_ts: 200,
          oldest_active_start_ts: 50,
        },
        TTL_MS,
        budget,
      )
      .await?
      .ok_or("same owner must recover expired lease")?;
    assert_eq!(recovered.owner_id, owner_a);
    assert_eq!(recovered.applied_control_ts, 400);
    assert_eq!(recovered.oldest_active_start_ts, 50);
    assert_eq!(client.get_cnt.get(), 1);
    assert_eq!(client.commit_cnt.get(), 1);
    assert_eq!(client.begin_cnt.get(), 1, "single-key CAS must use 1 txn");

    // Advance past TTL again: a different owner takes over with its own watermark.
    client.advance_physical_ms(TTL_MS + 5_000);
    let takeover = catalog
      .upsert_node_lease(
        NodeLease {
          node_id,
          owner_id: owner_b,
          expire_ts_ms: 0,
          applied_control_ts: 50,
          oldest_active_start_ts: 0,
        },
        TTL_MS,
        budget,
      )
      .await?
      .ok_or("expired lease must be taken over by peer")?;
    assert_eq!(takeover.owner_id, owner_b);
    assert_eq!(takeover.applied_control_ts, 50);
    Ok(())
  }))
}

#[test]
fn sweep_expired_holder_page_paginates_and_keeps_live_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let client = CountingStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let org_id = 1_u64;
    let db_id = 2_u64;

    let dead_node = NodeId::new(10).ok_or("invalid dead node")?;
    let dead_mgr = AdvisoryLockManager::new(
      Catalog::new(client.clone())?,
      dead_node,
      advisory_owner_raw(dead_node, 0),
      TTL_MS,
    );
    let live_node = NodeId::new(20).ok_or("invalid live node")?;
    let live_owner = advisory_owner_raw(live_node, 0);
    let live_mgr =
      AdvisoryLockManager::new(Catalog::new(client.clone())?, live_node, live_owner, TTL_MS);

    let now_ms = client.begin(None).await?.start_ts().physical_ms;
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

    for idx in 1..=5_u64 {
      let id = AdvisoryLockId::new(AdvisoryKind::Big, idx);
      assert!(
        dead_mgr
          .try_acquire(
            LockReq::new(org_id, db_id, id, LockMode::Session, 1),
            budget
          )
          .await?
      );
    }
    let live_id = AdvisoryLockId::new(AdvisoryKind::Big, 99);
    assert!(
      live_mgr
        .try_acquire(
          LockReq::new(org_id, db_id, live_id, LockMode::Session, 2),
          budget
        )
        .await?
    );

    let mut cursor: Option<Vec<u8>> = None;
    let mut page_cnt = 0_usize;
    let mut reclaimed_total = 0_u32;
    loop {
      let (reclaimed, next) = live_mgr
        .sweep_expired_holder_page(cursor.as_deref(), 2, budget)
        .await?;
      page_cnt = page_cnt.saturating_add(1);
      reclaimed_total = reclaimed_total.saturating_add(reclaimed);
      cursor = next;
      if cursor.is_none() {
        break;
      }
    }
    assert!(page_cnt >= 3, "expected multiple pages, got {page_cnt}");
    assert_eq!(reclaimed_total, 5);
    let live_lock = catalog
      .get_advisory_lock(org_id, db_id, live_id, budget)
      .await?
      .expect("live holder lock must survive sweep");
    assert_eq!(live_lock.owner_id, live_owner);
    assert_eq!(live_lock.lock_id, live_id.value);
    Ok(())
  }))
}

#[test]
fn empty_advisory_table_skips_transaction_for_page_sweep() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let client = CountingStore::new(cluster.scoped_by_name("anydb")?);
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let node_id = NodeId::new(10).ok_or("invalid node")?;
    let mgr = AdvisoryLockManager::new(
      Catalog::new(client.clone())?,
      node_id,
      advisory_owner_raw(node_id, 0),
      TTL_MS,
    );

    client.reset();
    let (lock_li, next) = catalog.list_advisory_lock_page_li(None, 16, budget).await?;
    assert!(lock_li.is_empty());
    assert!(next.is_none());
    assert_eq!(
      client.begin_cnt.get(),
      0,
      "empty advisory page must not open a transaction"
    );

    client.reset();
    let (reclaimed, next) = mgr.sweep_expired_holder_page(None, 16, budget).await?;
    assert_eq!(reclaimed, 0);
    assert!(next.is_none());
    assert_eq!(
      client.begin_cnt.get(),
      0,
      "empty sweep page must not open a transaction"
    );
    Ok(())
  }))
}
