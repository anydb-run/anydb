//! Single-threaded `!Send` in-memory `KvStore` backing `KvCronStore` and `KvTriggerOutbox`.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque},
  ops::Bound,
  rc::Rc,
};

use anydb_spi_kv::{
  CommitRes, KeyRange, KeyVersion, KvBatch, KvBatchPushErr, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ScanStop, ShardFence, VersionedVal, WriteCond,
  WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio_exec::{Deadline, timeout_at, try_now_ms};
use hlc_clock::HlcTs;
use ihash::{HashSet, HashSetExt};

type KvMap = Rc<RefCell<BTreeMap<Vec<u8>, (HlcTs, Vec<u8>, u8)>>>;
type LockMap = Rc<RefCell<BTreeMap<Vec<u8>, Vec<(u64, LockMode)>>>>;
type WaitMap = Rc<RefCell<BTreeMap<Vec<u8>, VecDeque<WaitSlot>>>>;

const DEMO_SHARD: ShardId = ShardId::new(1);
const DEMO_OWNER: NodeId = NodeId::new(1);

struct WaitSlot {
  id: u64,
  waker: Option<Waker>,
}

struct WaitKeyUnlock {
  waiters: WaitMap,
  key: Vec<u8>,
  waiter_id: u64,
}

impl Future for WaitKeyUnlock {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let mut waiters = this.waiters.borrow_mut();
    if let Some(queue) = waiters.get_mut(this.key.as_slice())
      && let Some(slot) = queue.iter_mut().find(|slot| slot.id == this.waiter_id)
    {
      if slot.waker.is_none() {
        slot.waker = Some(cx.waker().clone());
        return Poll::Pending;
      }
      if let Some(prev) = &mut slot.waker
        && !prev.will_wake(cx.waker())
      {
        *prev = cx.waker().clone();
      }
      return Poll::Pending;
    }
    Poll::Ready(())
  }
}

impl Drop for WaitKeyUnlock {
  fn drop(&mut self) {
    let mut waiters = self.waiters.borrow_mut();
    if let Some(queue) = waiters.get_mut(self.key.as_slice()) {
      queue.retain(|slot| slot.id != self.waiter_id);
      if queue.is_empty() {
        waiters.remove(self.key.as_slice());
      }
    }
  }
}

/// Ordered in-memory `!Send` KV store with epoch fencing and row locks.
#[derive(Clone, Default)]
pub struct MemKvStore {
  data: KvMap,
  locks: LockMap,
  waiters: WaitMap,
  epoch: Rc<Cell<u64>>,
  clock_ms: Rc<Cell<u64>>,
  next_txn_id: Rc<Cell<u64>>,
  next_waiter_id: Rc<Cell<u64>>,
}

impl MemKvStore {
  /// Constructs a new empty store starting at `epoch`.
  pub fn new(epoch: u64) -> Self {
    Self {
      data: Rc::new(RefCell::new(BTreeMap::new())),
      locks: Rc::new(RefCell::new(BTreeMap::new())),
      waiters: Rc::new(RefCell::new(BTreeMap::new())),
      epoch: Rc::new(Cell::new(epoch)),
      clock_ms: Rc::new(Cell::new(1)),
      next_txn_id: Rc::new(Cell::new(1)),
      next_waiter_id: Rc::new(Cell::new(1)),
    }
  }

  /// Updates the authoritative epoch for fencing checks.
  pub fn set_epoch(&self, epoch: u64) {
    self.epoch.set(epoch);
  }

  fn check_fences(&self, fence_li: &[ShardFence]) -> KvResult<()> {
    let cur = Epoch::new(self.epoch.get());
    let mut saw_demo = false;
    for fence in fence_li {
      if fence.shard == DEMO_SHARD {
        if fence.owner != DEMO_OWNER {
          return Err(KvErr::NotOwner {
            expected: DEMO_OWNER,
            actual: fence.owner,
          });
        }
        if fence.epoch != cur {
          return Err(KvErr::StaleEpoch {
            expected: cur,
            actual: fence.epoch,
          });
        }
        saw_demo = true;
      }
    }
    if !saw_demo {
      return Err(KvErr::StaleEpoch {
        expected: cur,
        actual: Epoch::new(0),
      });
    }
    Ok(())
  }

  fn wake_waiters(&self, key: &[u8]) {
    let mut waiters = self.waiters.borrow_mut();
    if let Some(queue) = waiters.remove(key) {
      for mut slot in queue {
        if let Some(waker) = slot.waker.take() {
          waker.wake();
        }
      }
    }
  }

  /// Opens a synchronous transaction handle matching `KvStore::begin`.
  pub fn begin_sync(&self) -> MemKvTxn {
    let ts = self.next_ts();
    let txn_id = self.next_txn_id.get();
    self.next_txn_id.set(txn_id.saturating_add(1));
    MemKvTxn {
      store: self.clone(),
      txn_id,
      start_ts: ts,
      txn_source: 0,
      pending: Vec::new(),
      held_lock_set: HashSet::new(),
    }
  }

  fn next_ts(&self) -> HlcTs {
    let ms = self.clock_ms.get().saturating_add(1);
    self.clock_ms.set(ms);
    HlcTs::new(ms, 0)
  }

  fn apply_item_li(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    writer_txn_id: Option<u64>,
    txn_source: u8,
  ) -> KvResult<HlcTs> {
    if item_li.is_empty() {
      return Ok(self.next_ts());
    }
    self.check_fences(fence_li)?;
    {
      let locks = self.locks.borrow();
      let map = self.data.borrow();
      for item in item_li {
        if let Some(holder_li) = locks.get(&item.key)
          && holder_li.iter().any(|(id, _)| Some(*id) != writer_txn_id)
        {
          return Err(KvErr::KeyLocked);
        }
        match item.cond {
          WriteCond::None => {}
          WriteCond::IfAbsent => {
            if map.contains_key(&item.key) {
              return Err(KvErr::AlreadyExists);
            }
          }
          WriteCond::IfPresent => {
            if !map.contains_key(&item.key) {
              return Err(KvErr::KeyNotFound);
            }
          }
          WriteCond::IfVersion(expected) => {
            let Some((actual_ts, _, _)) = map.get(&item.key) else {
              return Err(KvErr::VersionMismatch);
            };
            let actual = KeyVersion::from_hlc(*actual_ts);
            if actual != expected {
              return Err(KvErr::VersionMismatch);
            }
          }
        }
      }
    }

    let commit_ts = self.next_ts();
    let mut map = self.data.borrow_mut();
    for item in item_li {
      match &item.op {
        WriteOp::Put(val) => {
          map.insert(item.key.clone(), (commit_ts, val.clone(), txn_source));
        }
        WriteOp::Delete => {
          map.remove(&item.key);
        }
      }
    }
    Ok(commit_ts)
  }

  fn scan_sync(&self, range: &KeyRange) -> KvResult<Vec<KvPair>> {
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(Vec::new());
    }
    let map = self.data.borrow();
    let lower = Bound::Included(range.start.as_slice());
    let upper = if range.end.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(range.end.as_slice())
    };
    let iter = map.range::<[u8], _>((lower, upper));
    if range.reverse {
      Ok(
        iter
          .rev()
          .take(range.limit)
          .map(|(k, (_, v, _))| KvPair {
            key: k.clone(),
            val: v.clone(),
          })
          .collect(),
      )
    } else {
      Ok(
        iter
          .take(range.limit)
          .map(|(k, (_, v, _))| KvPair {
            key: k.clone(),
            val: v.clone(),
          })
          .collect(),
      )
    }
  }

  fn scan_into_sync(&self, range: &KeyRange, out: &mut KvBatch) -> KvResult<ScanStatus> {
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(ScanStatus::Exhausted);
    }
    let map = self.data.borrow();
    let lower = Bound::Included(range.start.as_slice());
    let upper = if range.end.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(range.end.as_slice())
    };
    let iter = map.range::<[u8], _>((lower, upper));
    if range.reverse {
      push_scan_into(iter.rev(), range.limit, out)
    } else {
      push_scan_into(iter, range.limit, out)
    }
  }
}

fn push_scan_into<'a>(
  iter: impl Iterator<Item = (&'a Vec<u8>, &'a (HlcTs, Vec<u8>, u8))>,
  limit: usize,
  out: &mut KvBatch,
) -> KvResult<ScanStatus> {
  let mut pushed = 0usize;
  for (k, (_, v, _)) in iter {
    if pushed >= limit {
      return Ok(ScanStatus::More(ScanStop::Limit));
    }
    match out.try_push_pair(k, v) {
      Ok(()) => pushed += 1,
      Err(KvBatchPushErr::BatchFull) => return Ok(ScanStatus::More(ScanStop::BatchFull)),
      Err(KvBatchPushErr::RowTooLarge) => {
        if pushed == 0 {
          return Err(KvErr::RowTooLarge);
        }
        return Ok(ScanStatus::More(ScanStop::BatchFull));
      }
    }
  }
  Ok(ScanStatus::Exhausted)
}

/// Write-buffered transaction handle for [`MemKvStore`].
pub struct MemKvTxn {
  store: MemKvStore,
  txn_id: u64,
  start_ts: HlcTs,
  txn_source: u8,
  pending: Vec<WriteItem>,
  held_lock_set: HashSet<Vec<u8>>,
}

impl Drop for MemKvTxn {
  fn drop(&mut self) {
    self.release_all();
  }
}

impl MemKvTxn {
  /// Synchronously commits buffered writes into the backing map using `fence_li`.
  pub fn commit_sync(mut self, fence_li: &[ShardFence]) -> KvResult<CommitRes> {
    let res = self
      .store
      .apply_item_li(fence_li, &self.pending, Some(self.txn_id), self.txn_source)
      .map(|commit_ts| CommitRes { commit_ts });
    self.release_all();
    res
  }

  fn try_lock_batch(&mut self, key_li: &[&[u8]], mode: LockMode) -> Result<(), Vec<u8>> {
    let mut locks = self.store.locks.borrow_mut();
    for key in key_li {
      if let Some(holder_li) = locks.get(*key)
        && holder_li.iter().any(|(id, holder_mode)| {
          *id != self.txn_id && !(mode == LockMode::Shared && *holder_mode == LockMode::Shared)
        })
      {
        return Err((*key).to_vec());
      }
    }
    for key in key_li {
      let holder_li = locks.entry((*key).to_vec()).or_default();
      if let Some((_, existing_mode)) = holder_li.iter_mut().find(|(id, _)| *id == self.txn_id) {
        if mode == LockMode::Exclusive {
          *existing_mode = LockMode::Exclusive;
        }
      } else {
        holder_li.push((self.txn_id, mode));
        self.held_lock_set.insert((*key).to_vec());
      }
    }
    Ok(())
  }

  fn register_wait(&self, key: Vec<u8>) -> WaitKeyUnlock {
    let waiter_id = self.store.next_waiter_id.get();
    self
      .store
      .next_waiter_id
      .set(waiter_id.saturating_add(1));
    self
      .store
      .waiters
      .borrow_mut()
      .entry(key.clone())
      .or_default()
      .push_back(WaitSlot {
        id: waiter_id,
        waker: None,
      });
    WaitKeyUnlock {
      waiters: self.store.waiters.clone(),
      key,
      waiter_id,
    }
  }

  fn release_all(&mut self) {
    if self.held_lock_set.is_empty() {
      return;
    }
    let released: Vec<Vec<u8>> = {
      let mut locks = self.store.locks.borrow_mut();
      let mut out = Vec::new();
      for key in &self.held_lock_set {
        if let Some(holder_li) = locks.get_mut(key.as_slice()) {
          holder_li.retain(|(id, _)| *id != self.txn_id);
          if holder_li.is_empty() {
            locks.remove(key.as_slice());
          }
          out.push(key.clone());
        }
      }
      out
    };
    for key in released {
      self.store.wake_waiters(&key);
    }
    self.held_lock_set.clear();
  }
}

impl KvTxn for MemKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.start_ts
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.txn_source = (txn_source & 0xFF) as u8;
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    check_deadline(deadline)?;
    Ok(self.store.data.borrow().get(key).map(|(_, v, _)| v.clone()))
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_deadline(deadline)?;
    let map = self.store.data.borrow();
    Ok(
      key_li
        .iter()
        .map(|k| map.get(*k).map(|(_, v, _)| v.clone()))
        .collect(),
    )
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    check_deadline(deadline)?;
    self.store.scan_sync(range)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    check_deadline(deadline)?;
    self.store.scan_into_sync(range, out)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.pending.push(WriteItem {
      key,
      op: WriteOp::Put(val),
      cond: WriteCond::None,
    });
    Ok(())
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.pending.push(WriteItem {
      key,
      op: WriteOp::Put(val),
      cond,
    });
    Ok(())
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.pending.push(WriteItem {
      key,
      op: WriteOp::Delete,
      cond: WriteCond::None,
    });
    Ok(())
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.pending.push(WriteItem {
      key,
      op: WriteOp::Delete,
      cond,
    });
    Ok(())
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    loop {
      check_deadline(deadline)?;
      let conflict_key = match self.try_lock_batch(key_li, mode) {
        Ok(()) => return Ok(()),
        Err(_) if wait == LockWaitPolicy::NoWait => return Err(KvErr::KeyLocked),
        Err(key) => key,
      };
      let wait_fut = self.register_wait(conflict_key);
      if let Some(limit_ns) = deadline_to_ns(deadline)? {
        if timeout_at(Deadline::Ns(limit_ns), wait_fut).await.is_err() {
          return Err(KvErr::LockTimeout);
        }
      } else {
        wait_fut.await;
      }
    }
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    let released = {
      let mut locks = self.store.locks.borrow_mut();
      let mut out = Vec::new();
      for key in key_li {
        if let Some(holder_li) = locks.get_mut(*key) {
          holder_li.retain(|(id, _)| *id != self.txn_id);
          if holder_li.is_empty() {
            locks.remove(*key);
          }
          out.push((*key).to_vec());
        }
        self.held_lock_set.remove(*key);
      }
      out
    };
    for key in released {
      self.store.wake_waiters(&key);
    }
    Ok(())
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    check_deadline(deadline)?;
    self.commit_sync(fence_li)
  }

  async fn rollback(mut self) -> KvResult<()> {
    self.release_all();
    Ok(())
  }
}

impl KvStore for MemKvStore {
  type Txn = MemKvTxn;

  fn epoch(&self) -> Epoch {
    Epoch::new(self.epoch.get())
  }

  fn shard_fence(&self, _key: &[u8]) -> KvResult<ShardFence> {
    Ok(ShardFence {
      shard: DEMO_SHARD,
      owner: DEMO_OWNER,
      epoch: self.epoch(),
    })
  }

  async fn get(
    &self,
    key: &[u8],
    _read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    check_deadline(deadline)?;
    Ok(self.data.borrow().get(key).map(|(_, v, _)| v.clone()))
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    _read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    check_deadline(deadline)?;
    Ok(
      self
        .data
        .borrow()
        .get(key)
        .map(|(ver, val, _)| VersionedVal {
          version: KeyVersion::from_hlc(*ver),
          val: val.clone(),
        }),
    )
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    _read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_deadline(deadline)?;
    let map = self.data.borrow();
    Ok(
      key_li
        .iter()
        .map(|k| map.get(*k).map(|(_, v, _)| v.clone()))
        .collect(),
    )
  }

  async fn scan(
    &self,
    range: &KeyRange,
    _read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    check_deadline(deadline)?;
    self.scan_sync(range)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    _read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    check_deadline(deadline)?;
    self.scan_into_sync(range, out)
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    check_deadline(deadline)?;
    self.apply_item_li(fence_li, item_li, None, 0)
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.delete_range_inner(fence_li, start, end, deadline)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    check_deadline(deadline)?;
    Ok(self.begin_sync())
  }
}

impl MemKvStore {
  fn delete_range_inner(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    check_deadline(deadline)?;
    self.check_fences(fence_li)?;
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange);
    }
    if !end.is_empty() && start == end {
      return Ok(0);
    }
    let upper = if end.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(end)
    };
    if self
      .locks
      .borrow()
      .range::<[u8], _>((Bound::Included(start), upper))
      .next()
      .is_some()
    {
      return Err(KvErr::KeyLocked);
    }
    let mut map = self.data.borrow_mut();
    let key_li: Vec<Vec<u8>> = map
      .range::<[u8], _>((Bound::Included(start), upper))
      .map(|(k, _)| k.clone())
      .collect();
    let count = u64::try_from(key_li.len()).unwrap_or(u64::MAX);
    for k in key_li {
      map.remove(&k);
    }
    Ok(count)
  }
}

fn check_deadline(deadline: Option<DeadlineMs>) -> KvResult<()> {
  let Some(limit) = deadline else {
    return Ok(());
  };
  if limit.get() == 0 {
    return Err(KvErr::LockTimeout);
  }
  let now = try_now_ms().map_err(|_| KvErr::Internal("hio runtime monotonic clock unavailable".into()))?;
  if now >= limit.get() {
    return Err(KvErr::LockTimeout);
  }
  Ok(())
}

fn deadline_to_ns(deadline: Option<DeadlineMs>) -> KvResult<Option<u64>> {
  let Some(limit) = deadline else {
    return Ok(None);
  };
  if limit.get() == 0 {
    return Err(KvErr::LockTimeout);
  }
  try_now_ms().map_err(|_| KvErr::Internal("hio runtime monotonic clock unavailable".into()))?;
  Ok(Some(limit.get().saturating_mul(1_000_000)))
}
