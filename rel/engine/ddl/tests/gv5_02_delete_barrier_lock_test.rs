//! Regression tests for GV5_02: `kv_delete_barrier` acquires the `wm_key`
//! arbitration lock and enforces `WriteCond::IfVersion` so a concurrent
//! `kv_set_barrier` renewal cannot be wiped out by a stale delete.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{Catalog, SYS_GC_LEASE, table_prefix_with};
use anydb_ddl::{
  Error as DdlError, GcAdvance, GcLeaseStamp, GcQueue, GcRun, GcTask, SafePointSet,
  kv_delete_barrier, kv_gc_bound, kv_set_barrier, table_range,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, KeyspaceCodec};
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const BASE_CLOCK_MS: u64 = 2_000_000;
const OWNER_ID: [u8; 16] = [0xE2_u8; 16];

#[derive(Clone, Copy, PartialEq, Eq)]
enum InjectPhase {
  None,
  OnBeginAfterInitialRead,
  OnDeleteCommitWhileLocked,
}

#[derive(Clone)]
struct DeleteHook {
  ks: u32,
  barrier_key: Vec<u8>,
  barrier_id: String,
  renew_ts: u64,
  renew_ttl_s: i64,
  phase: Cell<InjectPhase>,
  fired: Cell<u32>,
  nested_is_key_locked: Cell<bool>,
}

#[derive(Clone)]
struct RaceKvStore {
  inner: ScopedMemKvStore,
  clock_offset_ms: Rc<Cell<u64>>,
  hooks_enabled: bool,
  hook: Rc<DeleteHook>,
}

impl RaceKvStore {
  fn without_hooks(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      clock_offset_ms: Rc::clone(&self.clock_offset_ms),
      hooks_enabled: false,
      hook: Rc::clone(&self.hook),
    }
  }
}

struct RaceKvTxn {
  inner: ScopedMemKvTxn,
  clock_offset_ms: u64,
  hooks_enabled: bool,
  hook: Rc<DeleteHook>,
  nested: ScopedMemKvStore,
  clock_ref: Rc<Cell<u64>>,
  deletes_target_barrier: bool,
}

impl KvTxn for RaceKvTxn {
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
    if key == self.hook.barrier_key {
      self.deletes_target_barrier = true;
    }
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key == self.hook.barrier_key {
      self.deletes_target_barrier = true;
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
      && self.deletes_target_barrier
      && self.hook.phase.get() == InjectPhase::OnDeleteCommitWhileLocked
    {
      self.hook.phase.set(InjectPhase::None);
      self.hook.fired.set(self.hook.fired.get().saturating_add(1));
      let peer = RaceKvStore {
        inner: self.nested.clone(),
        clock_offset_ms: Rc::clone(&self.clock_ref),
        hooks_enabled: false,
        hook: Rc::clone(&self.hook),
      };
      let res = Box::pin(kv_set_barrier(
        &peer,
        (self.hook.ks, &self.hook.barrier_id),
        self.hook.renew_ts,
        self.hook.renew_ttl_s,
        TimeoutBudget::empty(),
      ))
      .await;
      self
        .hook
        .nested_is_key_locked
        .set(matches!(res, Err(DdlError::Kv(KvErr::KeyLocked))));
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

impl KvStore for RaceKvStore {
  type Txn = RaceKvTxn;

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
    if self.hooks_enabled && self.hook.phase.get() == InjectPhase::OnBeginAfterInitialRead {
      self.hook.phase.set(InjectPhase::None);
      self.hook.fired.set(self.hook.fired.get().saturating_add(1));
      let peer = self.without_hooks();
      Box::pin(kv_set_barrier(
        &peer,
        (self.hook.ks, &self.hook.barrier_id),
        self.hook.renew_ts,
        self.hook.renew_ttl_s,
        TimeoutBudget::empty(),
      ))
      .await
      .map_err(|err| KvErr::Unavailable(format!("peer renewal failed: {err}").into()))?;
    }
    let inner = self.inner.begin(deadline).await?;
    Ok(RaceKvTxn {
      inner,
      clock_offset_ms: self.clock_offset_ms.get(),
      hooks_enabled: self.hooks_enabled,
      hook: Rc::clone(&self.hook),
      nested: self.inner.clone(),
      clock_ref: Rc::clone(&self.clock_offset_ms),
      deletes_target_barrier: false,
    })
  }
}

fn barrier_key(keyspace_id: u32, barrier_id: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4 + barrier_id.len());
  out.push(b'b');
  out.extend_from_slice(&keyspace_id.to_be_bytes());
  out.extend_from_slice(barrier_id.as_bytes());
  out
}

fn decode_barrier_sp(raw: &[u8]) -> TestResult<(u64, u64)> {
  if raw.len() != 16 {
    return Err(format!("unexpected barrier len: {}", raw.len()).into());
  }
  let mut sp = [0_u8; 8];
  sp.copy_from_slice(&raw[..8]);
  let mut exp = [0_u8; 8];
  exp.copy_from_slice(&raw[8..]);
  Ok((u64::from_be_bytes(sp), u64::from_be_bytes(exp)))
}

async fn setup_cluster(
  barrier_suffix: &str,
  renew_ts: u64,
) -> TestResult<(KeyspaceCodec, RaceKvStore, GcLeaseStamp, Rc<DeleteHook>)> {
  let cluster = MockKvCluster::new();
  let codec = cluster.codec("anydb")?;
  let ks = codec.id().get();
  let barrier_id = format!("anydb_ks{ks}_{barrier_suffix}");
  let hook = Rc::new(DeleteHook {
    ks,
    barrier_key: barrier_key(ks, &barrier_id),
    barrier_id,
    renew_ts,
    renew_ttl_s: 60,
    phase: Cell::new(InjectPhase::None),
    fired: Cell::new(0),
    nested_is_key_locked: Cell::new(false),
  });
  let kv = RaceKvStore {
    inner: cluster.scoped(codec.clone()),
    clock_offset_ms: Rc::new(Cell::new(BASE_CLOCK_MS)),
    hooks_enabled: true,
    hook: Rc::clone(&hook),
  };
  let setup_kv = kv.without_hooks();
  let budget = TimeoutBudget::empty();
  let catalog = Catalog::new(setup_kv.clone())?;
  let lease = catalog
    .acquire_gc_lease(ks, LeaseOwnerId::new(OWNER_ID), 0, 600_000, budget)
    .await?
    .ok_or("initial GC lease must succeed")?;
  let stamp = GcLeaseStamp {
    keyspace_id: ks,
    owner_id: OWNER_ID,
    lease_epoch: lease.lease_epoch,
  };
  Ok((codec, kv, stamp, hook))
}

#[test]
fn gv5_02_delete_barrier_rejects_concurrently_renewed_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (codec, kv, stamp, hook) = setup_cluster("pg_node_1_slot_0", 160).await?;
    let ks = codec.id().get();
    let setup_kv = kv.without_hooks();
    let budget = TimeoutBudget::empty();
    let safe_points = SafePointSet::new();
    safe_points.register(ks);
    let abort_src = AbortSource::new();
    let abort_tok = abort_src.token();

    // Seed initial watermark 100 and barrier b1 at 150, plus a GC task at drop_ts = 180.
    let mut task = GcQueue::new();
    let mut drop_task = GcTask::new(11, 1, 100, 4096, vec![table_range(4096)]);
    drop_task.drop_ts = 180;
    task.persist(&codec, &setup_kv, &drop_task, budget).await?;
    kv_set_barrier(&setup_kv, (ks, &hook.barrier_id), 150, 10, budget).await?;
    task
      .advance_and_drain(
        &codec,
        &safe_points,
        &setup_kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 100,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await?;

    // T1 enters `kv_delete_barrier`, observes b1's initial version, and pauses before
    // acquiring `wm_key` while T2 renews b1 at 160 with a 60s TTL.
    hook.phase.set(InjectPhase::OnBeginAfterInitialRead);
    let del_res = kv_delete_barrier(&kv, ks, &hook.barrier_id, budget).await;
    assert_eq!(hook.fired.get(), 1);
    assert!(
      matches!(del_res, Err(DdlError::Kv(KvErr::VersionMismatch))),
      "stale delete after concurrent barrier renewal must fail with VersionMismatch, got {del_res:?}"
    );

    let stored = setup_kv
      .get(&hook.barrier_key, None, None)
      .await?
      .ok_or("renewed barrier must remain intact in KV")?;
    let (stored_sp, _) = decode_barrier_sp(&stored)?;
    assert_eq!(stored_sp, 160);

    // Subsequent watermark advancement must stay clamped at 160 and keep drop_ts=180 protected.
    let drained = task
      .advance_and_drain(
        &codec,
        &safe_points,
        &setup_kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 300,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await?;
    assert_eq!(drained, 0);
    let bound = kv_gc_bound(&setup_kv, ks, budget).await?;
    assert!(
      bound.txn_safe_point <= 160 && bound.gc_safe_point <= 160,
      "watermark advanced past renewed barrier: {bound:?}"
    );
    Ok(())
  }))
}

#[test]
fn gv5_02_delete_barrier_holds_wm_key_lock_against_set_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (codec, kv, _, hook) = setup_cluster("pg_node_2_slot_0", 180).await?;
    let ks = codec.id().get();
    let setup_kv = kv.without_hooks();
    let budget = TimeoutBudget::empty();

    kv_set_barrier(&setup_kv, (ks, &hook.barrier_id), 150, 10, budget).await?;

    // T1 holds the `wm_key` exclusive lock during commit; T2's concurrent `kv_set_barrier`
    // must hit `KeyLocked` instead of racing the delete.
    hook.phase.set(InjectPhase::OnDeleteCommitWhileLocked);
    let remaining = kv_delete_barrier(&kv, ks, &hook.barrier_id, budget).await?;
    assert_eq!(remaining, None);
    assert_eq!(hook.fired.get(), 1);
    assert!(
      hook.nested_is_key_locked.get(),
      "concurrent kv_set_barrier while delete holds wm_key lock must observe KeyLocked"
    );

    // Once T1 finishes and releases `wm_key`, T2 retries and installs the renewed barrier.
    let (installed, _) = kv_set_barrier(&setup_kv, (ks, &hook.barrier_id), 180, 60, budget).await?;
    assert_eq!(installed, 180);
    let stored = setup_kv
      .get(&hook.barrier_key, None, None)
      .await?
      .ok_or("retried barrier installation must persist")?;
    let (stored_sp, _) = decode_barrier_sp(&stored)?;
    assert_eq!(stored_sp, 180);
    Ok(())
  }))
}

#[test]
fn gv5_02_delete_barrier_is_idempotent_when_absent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (codec, kv, _, hook) = setup_cluster("pg_node_3_slot_0", 200).await?;
    let ks = codec.id().get();
    let setup_kv = kv.without_hooks();
    let budget = TimeoutBudget::empty();

    let remaining = kv_delete_barrier(&setup_kv, ks, &hook.barrier_id, budget).await?;
    assert_eq!(remaining, None);
    Ok(())
  }))
}
