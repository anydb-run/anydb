//! Monotonic cross-tick GC advancement, transient failure recovery, and
//! oldest-active-snapshot retention tests (r18c4).

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget};
use anydb_catalog::{Catalog, NodeLease, advisory_owner_raw, node_lease_key};
use anydb_cdc::{hlc_to_tso, tso_to_hlc};
use anydb_ddl::{
  Error as DdlError, GcAdvance, GcLeaseStamp, GcQueue, GcRun, GcTask, SafePointPlane, SafePointSet,
  table_range,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, ScanStatus, WriteCond, WriteItem,
  WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const BASE_CLOCK_MS: u64 = 1_000_000;

/// Scoped store wrapper with simulated clock offset and one-shot `delete_range` fault.
#[derive(Clone)]
struct GcTestStore {
  inner: ScopedMemKvStore,
  clock_offset_ms: Rc<Cell<u64>>,
  fail_delete_once: Rc<Cell<bool>>,
}

struct GcTestTxn {
  inner: ScopedMemKvTxn,
  clock_offset_ms: u64,
}

impl KvTxn for GcTestTxn {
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

  fn put_cond(
    &mut self,
    key: Vec<u8>,
    val: Vec<u8>,
    cond: anydb_spi_kv::WriteCond,
  ) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: anydb_spi_kv::WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: anydb_spi_kv::LockMode,
    wait: anydb_spi_kv::LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[anydb_spi_kv::ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<anydb_spi_kv::CommitRes> {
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

impl KvStore for GcTestStore {
  type Txn = GcTestTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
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
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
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
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let mut ts = self.inner.write_batch(fence_li, item_li, deadline).await?;
    ts.physical_ms = ts.physical_ms.saturating_add(self.clock_offset_ms.get());
    Ok(ts)
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    if self.fail_delete_once.replace(false) {
      return Err(KvErr::Unavailable("transient delete_range fault".into()));
    }
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(GcTestTxn {
      inner,
      clock_offset_ms: self.clock_offset_ms.get(),
    })
  }
}

async fn seed_table_rows(kv: &GcTestStore, phys: i64, cnt: u32) -> TestResult {
  let (start, _) = table_range(phys);
  let mut items = Vec::with_capacity(cnt as usize);
  for i in 0..cnt {
    let mut key = start.clone();
    key.extend_from_slice(&i.to_be_bytes());
    items.push(WriteItem {
      key,
      op: WriteOp::Put(vec![1_u8]),
      cond: WriteCond::None,
    });
  }
  let mut fence_li = Vec::with_capacity(items.len());
  for item in &items {
    fence_li.push(kv.shard_fence(&item.key)?);
  }
  kv.write_batch(&fence_li, &items, None).await?;
  Ok(())
}

async fn tso_one(kv: &GcTestStore) -> TestResult<u64> {
  let txn = kv.begin(None).await?;
  let ts = hlc_to_tso(txn.start_ts())?.get();
  let _ = txn.rollback().await;
  Ok(ts)
}

#[test]
fn gc_advance_and_drain_recovers_after_transient_delete_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let clock_offset_ms = Rc::new(Cell::new(BASE_CLOCK_MS));
    let fail_delete_once = Rc::new(Cell::new(false));
    let kv = GcTestStore {
      inner: cluster.scoped(codec.clone()),
      clock_offset_ms: Rc::clone(&clock_offset_ms),
      fail_delete_once: Rc::clone(&fail_delete_once),
    };
    let safe_points = SafePointSet::new();
    safe_points.register(ks);
    let catalog = Catalog::new(kv.clone())?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let abort_tok = abort.token();

    // Seed > 1024 keys so GC drains via `delete_range`.
    seed_table_rows(&kv, 5120, 1_025).await?;

    let owner = LeaseOwnerId::new([0xAA_u8; 16]);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner.get(),
      lease_epoch: lease.lease_epoch,
    };

    let mut queue = GcQueue::new();
    let seed_tso = tso_one(&kv).await?;
    let seed_sp = GcAdvance {
      stamp,
      candidate: seed_tso,
      ttl: 60,
    }
    .safe_point(seed_tso, None);
    assert!(seed_sp > 0);
    let mut task = GcTask::new(
      1,
      1,
      seed_sp.saturating_sub(1),
      5120,
      vec![table_range(5120)],
    );
    task.drop_ts = seed_sp;
    queue.persist(&codec, &kv, &task, budget).await?;

    let first_tso = tso_one(&kv).await?;
    let first_sp = GcAdvance {
      stamp,
      candidate: first_tso,
      ttl: 60,
    }
    .safe_point(first_tso, None);
    assert!(first_sp >= seed_sp);

    // Tick 1 publishes `first_sp` and then encounters a transient `delete_range` failure.
    fail_delete_once.set(true);
    let first_err = queue
      .advance_and_drain(
        &codec,
        &safe_points,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: first_sp,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await;
    assert!(
      matches!(first_err, Err(DdlError::Kv(KvErr::Unavailable(_)))),
      "expected injected KvErr::Unavailable, got {first_err:?}"
    );
    assert_eq!(safe_points.gc_bound(ks)?.gc_safe_point, first_sp);
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);

    // Tick 2 moves wall clock forward, advances past `first_sp`, and retires the task.
    clock_offset_ms.set(clock_offset_ms.get().saturating_add(120_000));
    let second_tso = tso_one(&kv).await?;
    let retired = queue
      .advance_and_drain(
        &codec,
        &safe_points,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: second_tso,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await?;
    assert_eq!(retired, 1);
    assert!(
      safe_points.gc_bound(ks)?.gc_safe_point > first_sp,
      "expected gc_safe_point to advance strictly past {first_sp}"
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  }))
}

#[test]
fn gc_advance_respects_active_node_oldest_snapshot_across_ticks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let clock_offset_ms = Rc::new(Cell::new(BASE_CLOCK_MS));
    let kv = GcTestStore {
      inner: cluster.scoped(codec.clone()),
      clock_offset_ms: Rc::clone(&clock_offset_ms),
      fail_delete_once: Rc::new(Cell::new(false)),
    };
    let safe_points = SafePointSet::new();
    safe_points.register(ks);
    let catalog = Catalog::new(kv.clone())?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let abort_tok = abort.token();

    let owner = LeaseOwnerId::new([0xBB_u8; 16]);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner.get(),
      lease_epoch: lease.lease_epoch,
    };

    let pin_hlc = HlcTs::new(BASE_CLOCK_MS - 700_000, 0);
    let pin_ts = hlc_to_tso(pin_hlc)?.get();
    let node_id = NodeId::new(1).ok_or("invalid node id")?;
    let node_lease = NodeLease {
      node_id,
      owner_id: advisory_owner_raw(node_id, 0),
      expire_ts_ms: u64::MAX,
      applied_control_ts: 0,
      oldest_active_start_ts: pin_ts,
    };
    catalog
      .put_raw(&node_lease_key(1), &node_lease.encode(), budget)
      .await?;

    let future_hlc = HlcTs::new(BASE_CLOCK_MS - 650_000, 0);
    let task_ts = hlc_to_tso(future_hlc)?.get();
    let mut queue = GcQueue::new();
    let mut task = GcTask::new(
      7,
      1,
      task_ts.saturating_sub(1),
      4096,
      vec![table_range(4096)],
    );
    task.drop_ts = task_ts;
    queue.persist(&codec, &kv, &task, budget).await?;

    // Active snapshot pins `safe_point` below `task_ts`, so tick 1 cannot retire it.
    let retired = queue
      .advance_and_drain(
        &codec,
        &safe_points,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 0,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await?;
    assert_eq!(retired, 0);
    assert!(safe_points.gc_bound(ks)?.gc_safe_point <= pin_ts);
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);

    // Once the reader finishes (idle node reports `oldest_active_start_ts = 0`),
    // the next tick advances strictly past `task_ts` and retires the task.
    let idle = NodeLease {
      oldest_active_start_ts: 0,
      ..node_lease
    };
    catalog
      .put_raw(&node_lease_key(1), &idle.encode(), budget)
      .await?;
    let retired = queue
      .advance_and_drain(
        &codec,
        &safe_points,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 0,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await?;
    assert_eq!(retired, 1);
    assert!(
      tso_to_hlc(anydb_base::Tso::new(
        safe_points.gc_bound(ks)?.gc_safe_point
      )) >= future_hlc
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  }))
}
