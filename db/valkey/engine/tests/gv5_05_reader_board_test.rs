//! Regression tests for `GV5_05`: single-flight `ReaderBoard` lease writes.

use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{error::Error, rc::Rc};

use anydb_base::{OrgId, now_ms};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use anydb_valkey_engine::replica::{READER_LEASE_TTL_MS, ReaderBoard, load_reader_lease};
use hio::{MockRuntime, spawn_local, yield_now};
use hio_sync::Notify;

type TestResult = Result<(), Box<dyn Error>>;

struct WriteGate {
  stall_next: Cell<bool>,
  open: Cell<bool>,
  entered: Cell<bool>,
  notify: Notify,
}

impl WriteGate {
  fn new() -> Rc<Self> {
    Rc::new(Self {
      stall_next: Cell::new(false),
      open: Cell::new(true),
      entered: Cell::new(false),
      notify: Notify::new(),
    })
  }

  fn arm(&self) {
    self.open.set(false);
    self.entered.set(false);
    self.stall_next.set(true);
  }

  fn release(&self) {
    self.open.set(true);
    self.notify.notify_waiter_li();
  }
}

#[derive(Clone)]
struct StallWriteKv {
  inner: MemKvStore,
  gate: Rc<WriteGate>,
}

impl StallWriteKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      gate: WriteGate::new(),
    }
  }
}

struct StallWriteTxn {
  inner: MemKvTxn,
}

impl KvTxn for StallWriteTxn {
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
    self.inner.batch_get(key_li, deadline).await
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
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for StallWriteKv {
  type Txn = StallWriteTxn;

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
    if self.gate.stall_next.replace(false) {
      self.gate.entered.set(true);
      while !self.gate.open.get() {
        let mut notified = pin!(self.gate.notify.notified());
        notified.as_mut().enable();
        if !self.gate.open.get() {
          notified.await;
        }
      }
    }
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
    Ok(StallWriteTxn {
      inner: self.inner.begin(deadline).await?,
    })
  }
}

#[test]
fn concurrent_pin_writes_serialize_without_dropping_newer_generation() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = StallWriteKv::new();
    let org = OrgId::new(42);
    let board = ReaderBoard::new(7, 1);
    let start = now_ms();

    store.gate.arm();
    let board_a = board.clone();
    let store_a = store.clone();
    let first = spawn_local(async move { board_a.pin(&store_a, org, 1, 4, start).await });
    for _ in 0..64 {
      if store.gate.entered.get() {
        break;
      }
      yield_now().await;
    }
    assert!(store.gate.entered.get());

    let board_b = board.clone();
    let store_b = store.clone();
    let second = spawn_local(async move { board_b.pin(&store_b, org, 1, 5, start).await });
    for _ in 0..32 {
      yield_now().await;
    }
    assert!(!second.is_finished());

    store.gate.release();
    let pin4 = first.await??;
    let pin5 = second.await??;
    assert!(board.pin_live(&pin4));
    assert!(board.pin_live(&pin5));
    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing durable lease")?;
    assert_eq!(lease.generation_li, vec![4, 5]);
    assert_eq!(lease.expire_ms, start + READER_LEASE_TTL_MS);
    TestResult::Ok(())
  })
}

#[test]
fn concurrent_refresh_does_not_overwrite_newer_epoch_with_stale_plan() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = StallWriteKv::new();
    let org = OrgId::new(43);
    let board = ReaderBoard::new(8, 2);
    let start = now_ms();

    let _pin_other = board.pin(&store, org, 0, 9, start).await?;
    let pin_old = board.pin(&store, org, 1, 4, start).await?;

    let renew_at = start + READER_LEASE_TTL_MS / 2 + 1;
    store.gate.arm();
    let board_r = board.clone();
    let store_r = store.clone();
    let refresh = spawn_local(async move { board_r.refresh(&store_r, renew_at).await });
    for _ in 0..64 {
      if store.gate.entered.get() {
        break;
      }
      yield_now().await;
    }
    assert!(store.gate.entered.get());

    drop(pin_old);
    let expire_at = start + READER_LEASE_TTL_MS + 1;
    let pin_new = board.pin(&store, org, 1, 5, expire_at).await?;
    assert!(board.pin_live(&pin_new));

    store.gate.release();
    refresh.await??;

    assert!(board.pin_live(&pin_new));
    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing durable lease")?;
    assert_eq!(lease.generation_li, vec![5]);
    assert_eq!(lease.expire_ms, expire_at + READER_LEASE_TTL_MS);
    TestResult::Ok(())
  })
}

#[test]
fn cancelled_inflight_pin_unblocks_waiter_and_releases_its_own_pin() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = StallWriteKv::new();
    let org = OrgId::new(44);
    let board = ReaderBoard::new(9, 0);
    let start = now_ms();

    store.gate.arm();
    {
      let mut first = Box::pin(board.pin(&store, org, 1, 4, start));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(first.as_mut().poll(&mut cx).is_pending());
      assert!(store.gate.entered.get());

      let board_b = board.clone();
      let store_b = store.clone();
      let second = spawn_local(async move { board_b.pin(&store_b, org, 1, 5, start).await });
      for _ in 0..16 {
        yield_now().await;
      }
      assert!(!second.is_finished());

      // Cancel the first in-flight pin future while the second pin is waiting.
      drop(first);
      store.gate.release();

      let pin5 = second.await??;
      assert!(board.pin_live(&pin5));
      assert!(!board.is_pinned(org, 1, 4));
    }

    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing durable lease")?;
    assert_eq!(lease.generation_li, vec![5]);
    TestResult::Ok(())
  })
}
