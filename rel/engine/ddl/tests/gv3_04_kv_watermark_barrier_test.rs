//! Regression tests for GV3_04: `kv_advance_watermark` and `kv_set_barrier`
//! serialize on the per-keyspace watermark key so an interleaved barrier
//! install and watermark advance cannot write-skew past `drain_routed`.

use core::cell::{Cell, RefCell};
use std::{error, rc::Rc};

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::Catalog;
use anydb_cdc::Error as CdcError;
use anydb_ddl::{
  Error as DdlError, GcAdvance, GcBound, GcDrain, GcLeaseStamp, GcQueue, GcRun, GcTask,
  SafePointSet, kv_gc_bound, kv_set_barrier, table_range,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, KeyspaceCodec};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const BASE_CLOCK_MS: u64 = 2_000_000;
const OWNER_ID: [u8; 16] = [0xD4_u8; 16];

struct BarrierHook {
  codec: KeyspaceCodec,
  ks: u32,
  lease_epoch: Cell<u64>,
  armed: Cell<bool>,
  fired: Cell<u32>,
  nested_ok: Cell<bool>,
  nested_err: RefCell<Option<String>>,
}

#[derive(Clone)]
struct SkewKvStore {
  inner: ScopedMemKvStore,
  clock_offset_ms: Rc<Cell<u64>>,
  hook: Rc<BarrierHook>,
  hooks_enabled: bool,
}

impl SkewKvStore {
  fn without_hooks(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      clock_offset_ms: Rc::clone(&self.clock_offset_ms),
      hook: Rc::clone(&self.hook),
      hooks_enabled: false,
    }
  }
}

struct SkewKvTxn {
  inner: ScopedMemKvTxn,
  clock_offset_ms: u64,
  hook: Rc<BarrierHook>,
  hooks_enabled: bool,
  nested: ScopedMemKvStore,
  clock_ref: Rc<Cell<u64>>,
}

impl KvTxn for SkewKvTxn {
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
    if self.hooks_enabled && self.hook.armed.replace(false) {
      self.hook.fired.set(self.hook.fired.get().saturating_add(1));
      let nested_store = SkewKvStore {
        inner: self.nested.clone(),
        clock_offset_ms: Rc::clone(&self.clock_ref),
        hook: Rc::clone(&self.hook),
        hooks_enabled: false,
      };
      let safe_points = SafePointSet::new();
      safe_points.register(self.hook.ks);
      let abort_src = AbortSource::new();
      let abort_tok = abort_src.token();
      let stamp = GcLeaseStamp {
        keyspace_id: self.hook.ks,
        owner_id: OWNER_ID,
        lease_epoch: self.hook.lease_epoch.get(),
      };
      let mut queue = GcQueue::new();
      let res = Box::pin(queue.advance_and_drain(
        &self.hook.codec,
        &safe_points,
        &nested_store,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 200,
            ttl: 60,
          },
          budget: TimeoutBudget::empty(),
          abort: &abort_tok,
        },
      ))
      .await;
      match res {
        Ok(_) => self.hook.nested_ok.set(true),
        Err(err) => *self.hook.nested_err.borrow_mut() = Some(err.to_string()),
      }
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

impl KvStore for SkewKvStore {
  type Txn = SkewKvTxn;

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
    Ok(SkewKvTxn {
      inner,
      clock_offset_ms: self.clock_offset_ms.get(),
      hook: Rc::clone(&self.hook),
      hooks_enabled: self.hooks_enabled,
      nested: self.inner.clone(),
      clock_ref: Rc::clone(&self.clock_offset_ms),
    })
  }
}

fn matches_behind_floor(res: &Result<(u64, GcBound), DdlError>) -> bool {
  matches!(res, Err(DdlError::Cdc(inner)) if matches!(inner.as_ref(), CdcError::SafePointBehindFloor { .. }))
}

async fn advance_to(
  queue: &mut GcQueue,
  codec: &KeyspaceCodec,
  safe_points: &SafePointSet,
  kv: &SkewKvStore,
  stamp: GcLeaseStamp,
  candidate: u64,
) -> TestResult<usize> {
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let drained = queue
    .advance_and_drain(
      codec,
      safe_points,
      kv,
      GcRun {
        policy: GcAdvance {
          stamp,
          candidate,
          ttl: 60,
        },
        budget: TimeoutBudget::empty(),
        abort: &abort_tok,
      },
    )
    .await?;
  Ok(drained)
}

#[test]
fn gv3_04_interleaved_advance_and_barrier_hold_mutual_exclusion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let budget = TimeoutBudget::empty();
    let hook = Rc::new(BarrierHook {
      codec: codec.clone(),
      ks,
      lease_epoch: Cell::new(0),
      armed: Cell::new(false),
      fired: Cell::new(0),
      nested_ok: Cell::new(false),
      nested_err: RefCell::new(None),
    });
    let kv = SkewKvStore {
      inner: cluster.scoped(codec.clone()),
      clock_offset_ms: Rc::new(Cell::new(BASE_CLOCK_MS)),
      hook: Rc::clone(&hook),
      hooks_enabled: true,
    };
    let setup_kv = kv.without_hooks();
    let safe_points = SafePointSet::new();
    safe_points.register(ks);
    let catalog = Catalog::new(setup_kv.clone())?;
    let owner = LeaseOwnerId::new(OWNER_ID);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    hook.lease_epoch.set(lease.lease_epoch);
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: OWNER_ID,
      lease_epoch: lease.lease_epoch,
    };

    // Seed a finalised task at drop_ts = 180 and an initial watermark of 100.
    let mut task = GcTask::new(7, 1, 100, 4096, vec![table_range(4096)]);
    task.drop_ts = 180;
    let mut queue = GcQueue::new();
    queue.persist(&codec, &setup_kv, &task, budget).await?;
    advance_to(&mut queue, &codec, &safe_points, &setup_kv, stamp, 100).await?;
    let seeded = kv_gc_bound(&setup_kv, ks, budget).await?;
    assert_eq!(seeded.txn_safe_point, 100);
    assert_eq!(seeded.gc_safe_point, 100);

    // T2 installs a barrier at 150. Its commit hook runs T1's advance to 200
    // after T2 has read the watermark but before T2 writes the barrier row.
    hook.armed.set(true);
    let barrier_id = format!("anydb_ks{ks}_pg_node_1_slot_0");
    let t2_res = kv_set_barrier(&kv, (ks, &barrier_id), 150, 60, budget).await;
    assert_eq!(hook.fired.get(), 1, "interleaving hook must fire once");
    let t2_blocked = matches_behind_floor(&t2_res);
    if !t2_blocked && let Err(err) = &t2_res {
      return Err(format!("unexpected set_barrier failure: {err}").into());
    }

    // Retry T1 once the arbitration lock is released when the nested attempt lost.
    if !t2_blocked && !hook.nested_ok.get() {
      advance_to(&mut queue, &codec, &safe_points, &setup_kv, stamp, 200).await?;
    }
    let final_bound = kv_gc_bound(&setup_kv, ks, budget).await?;
    let nested_detail = match hook.nested_err.borrow().as_deref() {
      Some(detail) => detail.to_owned(),
      None => String::new(),
    };
    assert!(
      t2_blocked || final_bound.txn_safe_point <= 150,
      "write skew: barrier was accepted while watermark reached {} (nested T1: {nested_detail})",
      final_bound.txn_safe_point
    );

    // A task dropped at 180 stays protected under the installed barrier.
    let abort_src = AbortSource::new();
    let abort_tok = abort_src.token();
    let mut drain_queue = GcQueue::new();
    let deleted = drain_queue
      .drain(
        &codec,
        &setup_kv,
        final_bound,
        GcDrain {
          stamp,
          budget,
          abort: &abort_tok,
        },
      )
      .await?;
    assert_eq!(
      deleted, 0,
      "drain_routed must keep drop_ts=180 protected under the barrier"
    );
    assert_eq!(drain_queue.pending_li(&setup_kv, budget).await?.len(), 1);
    Ok(())
  }))
}

#[test]
fn gv3_04_barrier_below_persisted_watermark_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let budget = TimeoutBudget::empty();
    let hook = Rc::new(BarrierHook {
      codec: codec.clone(),
      ks,
      lease_epoch: Cell::new(0),
      armed: Cell::new(false),
      fired: Cell::new(0),
      nested_ok: Cell::new(false),
      nested_err: RefCell::new(None),
    });
    let kv = SkewKvStore {
      inner: cluster.scoped(codec.clone()),
      clock_offset_ms: Rc::new(Cell::new(BASE_CLOCK_MS)),
      hook,
      hooks_enabled: false,
    };
    let safe_points = SafePointSet::new();
    safe_points.register(ks);
    let catalog = Catalog::new(kv.clone())?;
    let owner = LeaseOwnerId::new(OWNER_ID);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: OWNER_ID,
      lease_epoch: lease.lease_epoch,
    };
    let mut queue = GcQueue::new();
    advance_to(&mut queue, &codec, &safe_points, &kv, stamp, 200).await?;
    assert_eq!(kv_gc_bound(&kv, ks, budget).await?.txn_safe_point, 200);

    let barrier_id = format!("anydb_ks{ks}_pg_node_2_slot_0");
    let res = kv_set_barrier(&kv, (ks, &barrier_id), 150, 60, budget).await;
    assert!(
      matches_behind_floor(&res),
      "barrier below the persisted watermark must return SafePointBehindFloor, got {res:?}"
    );
    Ok(())
  }))
}
