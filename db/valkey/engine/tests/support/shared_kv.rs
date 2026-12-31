//! Thread-safe handoff allowing independent cores to share one mock backend.
//!
//! [`MemKvStore`] is single-core `!Send` state built on `Rc<RefCell<_>>`, while
//! production runs one engine per pinned worker thread. This wrapper keeps the
//! store and its open transactions in a capacity-1 handoff channel so separate
//! OS threads can take exclusive ownership of the same durable storage.

use core::ops::{Deref, DerefMut};
use std::time::Duration;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use hio::{
  chan::{MRx, MTx, mpmc},
  yield_now,
};
use ihash::{HashMap, HashMapExt};

/// Capacity-1 blocking sender holding the shared store token.
type TokenTx = MTx<mpmc::Ring<State>>;
/// Capacity-1 blocking receiver holding the shared store token.
type TokenRx = MRx<mpmc::Ring<State>>;

/// Shared mock store and open transactions moved across threads as one token.
struct State {
  store: MemKvStore,
  txns: HashMap<u64, MemKvTxn>,
  next_id: u64,
}

// SAFETY: the state bundle is created with one token and only ever crosses
// threads as the sole element of the capacity-1 channel; a blocking receive
// grants one thread exclusive ownership until the guard sends it back.
unsafe impl Send for State {}

/// Exclusive ownership guard of the shared mock store state.
struct StateGuard<'a> {
  tx: &'a TokenTx,
  state: Option<State>,
}

impl Deref for StateGuard<'_> {
  type Target = State;

  fn deref(&self) -> &State {
    self.state.as_ref().expect("shared state token held")
  }
}

impl DerefMut for StateGuard<'_> {
  fn deref_mut(&mut self) -> &mut State {
    self.state.as_mut().expect("shared state token held")
  }
}

impl Drop for StateGuard<'_> {
  fn drop(&mut self) {
    if let Some(state) = self.state.take() {
      let _ = self.tx.send(state);
    }
  }
}

/// Cloneable thread-safe [`KvStore`] over one shared [`MemKvStore`].
#[derive(Clone)]
pub struct SharedMemKv {
  state_tx: TokenTx,
  state_rx: TokenRx,
}

impl Default for SharedMemKv {
  fn default() -> Self {
    Self::new()
  }
}

impl SharedMemKv {
  /// Creates a wrapper over an empty shared mock store.
  pub fn new() -> Self {
    Self::with_store(MemKvStore::new())
  }

  /// Creates a wrapper over an existing mock store.
  pub fn with_store(store: MemKvStore) -> Self {
    let (state_tx, state_rx) = mpmc::bounded_block::<State>(1);
    let init = State {
      store,
      txns: HashMap::new(),
      next_id: 1,
    };
    if state_tx.send(init).is_err() {
      panic!("shared store token channel must accept the initial state");
    }
    Self { state_tx, state_rx }
  }

  /// Acquires exclusive ownership of the shared mock store state.
  fn lock_state(&self) -> StateGuard<'_> {
    let state = self
      .state_rx
      .recv_timeout(Duration::from_secs(30))
      .expect("shared store state token timed out");
    StateGuard {
      tx: &self.state_tx,
      state: Some(state),
    }
  }
}

/// Active transaction handle managed inside [`SharedMemKv`].
pub struct SharedTxn {
  client: SharedMemKv,
  id: u64,
  start_ts: HlcTs,
  done: bool,
}

impl Drop for SharedTxn {
  fn drop(&mut self) {
    if !self.done {
      let mut guard = self.client.lock_state();
      guard.txns.remove(&self.id);
    }
  }
}

impl KvTxn for SharedTxn {
  fn start_ts(&self) -> HlcTs {
    self.start_ts
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    let guard = self.client.lock_state();
    let txn = guard
      .txns
      .get(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared txn".into()))?;
    txn.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let guard = self.client.lock_state();
    let txn = guard
      .txns
      .get(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared txn".into()))?;
    txn.batch_get(key_li, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let guard = self.client.lock_state();
    let txn = guard
      .txns
      .get(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared txn".into()))?;
    txn.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .get_mut(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared txn".into()))?;
    txn.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .get_mut(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared txn".into()))?;
    txn.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .get_mut(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared txn".into()))?;
    txn.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .get_mut(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared txn".into()))?;
    txn.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    let mut guard = self.client.lock_state();
    if let Some(txn) = guard.txns.get_mut(&self.id) {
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
    loop {
      let attempt = {
        let mut guard = self.client.lock_state();
        let txn = guard
          .txns
          .get_mut(&self.id)
          .ok_or_else(|| KvErr::Internal("missing shared txn".into()))?;
        txn
          .lock_keys(key_li, mode, LockWaitPolicy::NoWait, deadline)
          .await
      };
      match attempt {
        Err(KvErr::KeyLocked) if wait == LockWaitPolicy::Block => yield_now().await,
        other => return other,
      }
    }
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .get_mut(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared txn".into()))?;
    txn.unlock_keys(key_li).await
  }

  async fn commit(
    mut self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.done = true;
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .remove(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared txn".into()))?;
    txn.commit(fence_li, deadline).await
  }

  async fn rollback(mut self) -> KvResult<()> {
    self.done = true;
    let mut guard = self.client.lock_state();
    let txn = guard
      .txns
      .remove(&self.id)
      .ok_or_else(|| KvErr::Internal("missing shared txn".into()))?;
    txn.rollback().await
  }
}

impl KvStore for SharedMemKv {
  type Txn = SharedTxn;

  fn epoch(&self) -> Epoch {
    self.lock_state().store.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.lock_state().store.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    let guard = self.lock_state();
    guard.store.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    let guard = self.lock_state();
    guard.store.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let guard = self.lock_state();
    guard.store.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let guard = self.lock_state();
    guard.store.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let guard = self.lock_state();
    guard.store.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    let guard = self.lock_state();
    guard
      .store
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<SharedTxn> {
    let mut guard = self.lock_state();
    let id = guard.next_id;
    guard.next_id = guard.next_id.saturating_add(1);
    let txn = guard.store.begin(deadline).await?;
    let start_ts = txn.start_ts();
    guard.txns.insert(id, txn);
    Ok(SharedTxn {
      client: self.clone(),
      id,
      start_ts,
      done: false,
    })
  }
}
