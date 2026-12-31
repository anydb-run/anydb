//! Fault-injecting store wrapper for ST1_27 cancellation tests.

use core::{
  cell::{Cell, RefCell},
  future::Future,
};
use std::rc::Rc;

use anydb_mock_tenant::MockTenantPlane;
use anydb_spi_kv::{
  CommitRes, KvBatch, KvPair, KvResult, KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence,
  VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::yield_now;
use hio_sync::Notify;
use hlc_clock::HlcTs;

use super::*;

/// Gate state shared by the fault-injecting store wrapper.
pub(super) struct FlushGate {
  armed: Cell<bool>,
  pub(super) entered: Cell<bool>,
  release: Notify,
  prefix: RefCell<Vec<u8>>,
  pub(super) commit_armed: Cell<bool>,
  pub(super) commit_entered: Cell<bool>,
  pub(super) commit_prefix: RefCell<Vec<u8>>,
  commit_release: Notify,
}

impl FlushGate {
  /// Creates an unarmed gate.
  fn new() -> Self {
    Self {
      armed: Cell::new(false),
      entered: Cell::new(false),
      release: Notify::new(),
      prefix: RefCell::new(Vec::new()),
      commit_armed: Cell::new(false),
      commit_entered: Cell::new(false),
      commit_prefix: RefCell::new(Vec::new()),
      commit_release: Notify::new(),
    }
  }
}

/// Forwarding store that pauses one marker read or one commit without
/// blocking the core.
#[derive(Clone)]
pub(super) struct GateKv {
  inner: ScopedMemKvStore,
  gate: Rc<FlushGate>,
}

impl GateKv {
  async fn maybe_pause(&self, key_li: &[&[u8]]) {
    let prefix = self.gate.prefix.borrow().clone();
    if self.gate.armed.get()
      && !prefix.is_empty()
      && key_li.iter().any(|key| key.starts_with(&prefix))
    {
      self.gate.armed.set(false);
      self.gate.entered.set(true);
      self.gate.release.notified().await;
    }
  }
}

pub(super) struct GateTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  kv: GateKv,
  has_target_write: bool,
}

impl KvTxn for GateTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.kv.maybe_pause(&[key]).await;
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.kv.maybe_pause(key_li).await;
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    let start = range.start.as_slice();
    self.kv.maybe_pause(&[start]).await;
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let start = range.start.as_slice();
    self.kv.maybe_pause(&[start]).await;
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    let commit_prefix = self.kv.gate.commit_prefix.borrow();
    if !commit_prefix.is_empty() && key.starts_with(&commit_prefix) {
      self.has_target_write = true;
    }
    drop(commit_prefix);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    let commit_prefix = self.kv.gate.commit_prefix.borrow();
    if !commit_prefix.is_empty() && key.starts_with(&commit_prefix) {
      self.has_target_write = true;
    }
    drop(commit_prefix);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(key_li, mode, wait, deadline)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CommitRes>> {
    let pause = self.has_target_write && self.kv.gate.commit_armed.replace(false);
    async move {
      if pause {
        self.kv.gate.commit_entered.set(true);
        self.kv.gate.commit_release.notified().await;
      }
      self.inner.commit(fence_li, deadline).await
    }
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

impl KvStore for GateKv {
  type Txn = GateTxn;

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
    self.maybe_pause(&[key]).await;
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.maybe_pause(&[key]).await;
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.maybe_pause(key_li).await;
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    let start = range.start.as_slice();
    self.maybe_pause(&[start]).await;
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let start = range.start.as_slice();
    self.maybe_pause(&[start]).await;
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<HlcTs>> {
    self.inner.write_batch(fence_li, item_li, deadline)
  }

  fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>> {
    self.inner.delete_range(fence_li, start, end, deadline)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(GateTxn {
      inner: self.inner.begin(deadline).await?,
      kv: self.clone(),
      has_target_write: false,
    })
  }
}

pub(super) struct GateFx {
  pub(super) fx: Fx<GateKv, MockTenantPlane>,
  pub(super) gate: Rc<FlushGate>,
}

pub(super) async fn gate_fx(tag: &str) -> Result<GateFx, TestError> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let codec = support::resolve_keyspace(&cluster, &cfg).map_err(|err| err.to_string())?;
  let gate = Rc::new(FlushGate::new());
  let backend = GateKv {
    inner: cluster.scoped(codec.clone()),
    gate: Rc::clone(&gate),
  };
  let plane = MockTenantPlane::new();
  let engine =
    EngineCtx::from_backend_with_keyspace_and_plane(backend, codec.clone(), Rc::new(plane), &cfg)
      .map_err(|err| err.to_string())?;
  let fx = seed_fx(Rc::new(engine), cluster, codec, tag).await?;
  Ok(GateFx { fx, gate })
}

pub(super) async fn arm_flush_gate(fx: &GateFx) {
  let prefix = anydb_catalog::hnsw_intent_db_prefix(fx.fx.org_id.get(), fx.fx.db_id.get());
  fx.gate.prefix.replace(prefix);
  fx.gate.armed.set(true);
  fx.gate.entered.set(false);
}

pub(super) async fn wait_flush_gate(fx: &GateFx) {
  for _ in 0..2_000 {
    if fx.gate.entered.get() {
      return;
    }
    yield_now().await;
  }
  assert!(fx.gate.entered.get(), "flush did not reach its marker read");
}
