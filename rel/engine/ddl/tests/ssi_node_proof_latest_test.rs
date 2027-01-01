//! Verifies `collect_ssi_node_proof` in `ssi_gc_bound` scans `SYS_NODE_LEASE` and
//! reads node incarnation generations at `LATEST` without opening snapshot scans.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget};
use anydb_catalog::{Catalog, GcLease, NodeLease, node_lease_key, node_lease_prefix};
use anydb_ddl::{GcLeaseStamp, GcQueue};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, compose_tso_u64};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const BASE_CLOCK_MS: u64 = 2_000_000;
const OWNER_ID: [u8; 16] = [0x44_u8; 16];

#[derive(Default)]
struct SpyMetrics {
  txn_scan_calls: Cell<usize>,
  txn_batch_get_calls: Cell<usize>,
  latest_node_lease_scans: Cell<usize>,
  latest_gen_gets: Cell<usize>,
  non_latest_store_scans: Cell<usize>,
  non_latest_gen_gets: Cell<usize>,
  bump_gen_on_scan_num: Cell<Option<(usize, u64, u64)>>,
}

impl SpyMetrics {
  fn reset(&self) {
    self.txn_scan_calls.set(0);
    self.txn_batch_get_calls.set(0);
    self.latest_node_lease_scans.set(0);
    self.latest_gen_gets.set(0);
    self.non_latest_store_scans.set(0);
    self.non_latest_gen_gets.set(0);
  }
}

#[derive(Clone)]
struct SpySsiStore {
  inner: ScopedMemKvStore,
  m: Rc<SpyMetrics>,
  gen_prefix: Rc<Vec<u8>>,
  lease_prefix: Rc<Vec<u8>>,
}

impl SpySsiStore {
  fn new(inner: ScopedMemKvStore) -> (Self, Rc<SpyMetrics>) {
    let m = Rc::new(SpyMetrics::default());
    let mut gen_prefix = anydb_spi_kv::SYS_GC_LEASE_PREFIX.to_vec();
    gen_prefix.push(anydb_spi_kv::GC_LEASE_TAG_NODE_GENERATION);
    let store = Self {
      inner,
      m: Rc::clone(&m),
      gen_prefix: Rc::new(gen_prefix),
      lease_prefix: Rc::new(node_lease_prefix()),
    };
    (store, m)
  }

  async fn record_scan(&self, range: &KeyRange, read_ts: Option<HlcTs>) -> KvResult<()> {
    if range.start.starts_with(&self.lease_prefix) {
      if read_ts.is_none() {
        let next = self.m.latest_node_lease_scans.get() + 1;
        self.m.latest_node_lease_scans.set(next);
        if let Some((target_scan, node_id, new_gen)) = self.m.bump_gen_on_scan_num.get()
          && next == target_scan
        {
          self.m.bump_gen_on_scan_num.set(None);
          let key = GcLease::node_generation_key(node_id);
          let fence = self.inner.shard_fence(&key)?;
          let _ = self
            .inner
            .write_batch(
              &[fence],
              &[WriteItem {
                key,
                op: WriteOp::Put(GcLease::encode_counter(new_gen).to_vec()),
                cond: WriteCond::None,
              }],
              None,
            )
            .await?;
        }
      } else {
        self
          .m
          .non_latest_store_scans
          .set(self.m.non_latest_store_scans.get() + 1);
      }
    }
    Ok(())
  }
}

struct SpySsiTxn {
  inner: ScopedMemKvTxn,
  m: Rc<SpyMetrics>,
}

impl KvTxn for SpySsiTxn {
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
    self
      .m
      .txn_batch_get_calls
      .set(self.m.txn_batch_get_calls.get() + 1);
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.m.txn_scan_calls.set(self.m.txn_scan_calls.get() + 1);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.m.txn_scan_calls.set(self.m.txn_scan_calls.get() + 1);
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
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for SpySsiStore {
  type Txn = SpySsiTxn;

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
    if key.starts_with(&self.gen_prefix) {
      if read_ts.is_none() {
        self.m.latest_gen_gets.set(self.m.latest_gen_gets.get() + 1);
      } else {
        self
          .m
          .non_latest_gen_gets
          .set(self.m.non_latest_gen_gets.get() + 1);
      }
    }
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
    self.record_scan(range, read_ts).await?;
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.record_scan(range, read_ts).await?;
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
    Ok(SpySsiTxn {
      inner: self.inner.begin(deadline).await?,
      m: Rc::clone(&self.m),
    })
  }
}

#[test]
fn ssi_gc_bound_scans_node_proof_at_latest_without_txn_scans() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    cluster.store().set_clock(HlcTs::new(BASE_CLOCK_MS, 0));
    let codec = cluster.register_keyspace("ssi_latest")?;
    let ks = codec.id().get();
    let raw = cluster.scoped(codec);
    let (spy, m) = SpySsiStore::new(raw);
    let budget = TimeoutBudget::empty();

    let catalog = Catalog::new(spy.clone())?;
    let owner = LeaseOwnerId::new(OWNER_ID);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("acquire_gc_lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: OWNER_ID,
      lease_epoch: lease.lease_epoch,
    };

    // Seed two live nodes with generations and one active snapshot on node 2.
    let active_ts = compose_tso_u64(BASE_CLOCK_MS - 1_000, 0)?;
    for (nid, oldest) in [(1_u64, 0_u64), (2_u64, active_ts)] {
      let node_lease = NodeLease {
        node_id: NodeId::new(nid).ok_or("valid node id")?,
        owner_id: LeaseOwnerId::new([nid as u8; 16]),
        expire_ts_ms: u64::MAX,
        applied_control_ts: 0,
        oldest_active_start_ts: oldest,
      };
      catalog
        .put_raw(&node_lease_key(nid), &node_lease.encode(), budget)
        .await?;
      catalog
        .put_raw(
          &GcLease::node_generation_key(nid),
          &GcLease::encode_counter(10 + nid),
          budget,
        )
        .await?;
    }

    m.reset();
    let bound = GcQueue::new()
      .ssi_gc_bound(&catalog, &spy, stamp, budget)
      .await?;
    assert_eq!(bound, Some(active_ts));
    assert_eq!(m.txn_scan_calls.get(), 0, "must not call txn.scan");
    assert_eq!(
      m.txn_batch_get_calls.get(),
      0,
      "must not call txn.batch_get"
    );
    assert_eq!(
      m.non_latest_store_scans.get(),
      0,
      "all SYS_NODE_LEASE scans must use LATEST"
    );
    assert_eq!(
      m.non_latest_gen_gets.get(),
      0,
      "all node_generation gets must use LATEST"
    );
    assert_eq!(
      m.latest_node_lease_scans.get(),
      2,
      "before and after proof scans each read SYS_NODE_LEASE once at LATEST"
    );
    assert_eq!(
      m.latest_gen_gets.get(),
      4,
      "two live nodes across two proof rounds read 4 node_generation keys at LATEST"
    );

    // If a node incarnation generation bumps before the verification scan, the round aborts.
    m.reset();
    m.bump_gen_on_scan_num.set(Some((2, 1, 99)));
    let aborted = GcQueue::new()
      .ssi_gc_bound(&catalog, &spy, stamp, budget)
      .await?;
    assert_eq!(aborted, None);
    assert_eq!(m.txn_scan_calls.get(), 0);
    assert_eq!(m.txn_batch_get_calls.get(), 0);
    Ok(())
  }))
}
