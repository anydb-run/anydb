//! Single-threaded `!Send` in-memory `KvStore` backing `KvCronStore` and `KvTriggerOutbox`.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  ops::Bound,
  rc::Rc,
  time::Duration,
};

use anydb_spi_kv::{
  CommitMode, CommitRes, DeadlineMs, KeyRange, KeyVersion, KvBatch, KvBatchPushErr, KvErr, KvPair,
  KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus, ScanStop, ShardFence,
  VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_exec::{sleep, try_now_ms};
use hlc_clock::HlcTs;
use ihash::{HashSet, HashSetExt};

type KvMap = Rc<RefCell<BTreeMap<Vec<u8>, (u64, Vec<u8>)>>>;
type LockMap = Rc<RefCell<BTreeMap<Vec<u8>, Vec<(u64, LockMode)>>>>;
type KvEntryIter<'a> = Box<dyn Iterator<Item = (&'a Vec<u8>, &'a (u64, Vec<u8>))> + 'a>;

const LOCK_POLL_STEP: Duration = Duration::from_millis(1);
const DEMO_SHARD: ShardId = ShardId::new(1);
const DEMO_OWNER: NodeId = NodeId::new(1);

/// Ordered in-memory `!Send` KV store with epoch fencing and row locks.
#[derive(Clone, Default)]
pub struct MemKvStore {
  data: KvMap,
  locks: LockMap,
  epoch: Rc<Cell<u64>>,
  clock_ms: Rc<Cell<u64>>,
  next_txn_id: Rc<Cell<u64>>,
  next_ver: Rc<Cell<u64>>,
}

impl MemKvStore {
  /// Constructs a new empty store starting at `epoch`.
  pub fn new(epoch: u64) -> Self {
    Self {
      data: Rc::new(RefCell::new(BTreeMap::new())),
      locks: Rc::new(RefCell::new(BTreeMap::new())),
      epoch: Rc::new(Cell::new(epoch)),
      clock_ms: Rc::new(Cell::new(1)),
      next_txn_id: Rc::new(Cell::new(1)),
      next_ver: Rc::new(Cell::new(1)),
    }
  }

  /// Updates the authoritative epoch for fencing checks.
  pub fn set_epoch(&self, epoch: u64) {
    self.epoch.set(epoch);
  }

  fn check_fences(&self, fence_li: &[ShardFence]) -> KvResult<()> {
    let cur = Epoch::new(self.epoch.get());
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
      }
    }
    Ok(())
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
      pending: Vec::new(),
      held_lock_set: HashSet::new(),
    }
  }

  fn next_ts(&self) -> HlcTs {
    let ms = self.clock_ms.get().saturating_add(1);
    self.clock_ms.set(ms);
    HlcTs::new(ms, 0)
  }

  fn alloc_ver(&self) -> u64 {
    let v = self.next_ver.get().max(1);
    self.next_ver.set(v.saturating_add(1));
    v
  }

  fn apply_item_li(
    &self,
    fence_li: Option<&[ShardFence]>,
    item_li: &[WriteItem],
    writer_txn_id: Option<u64>,
  ) -> KvResult<HlcTs> {
    if let Some(fences) = fence_li {
      self.check_fences(fences)?;
    }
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
            let Some((actual_ver, _)) = map.get(&item.key) else {
              return Err(KvErr::KeyNotFound);
            };
            let actual = KeyVersion::new(*actual_ver);
            if actual != expected {
              return Err(KvErr::VersionMismatch);
            }
          }
        }
      }
    }

    let mut map = self.data.borrow_mut();
    for item in item_li {
      match &item.op {
        WriteOp::Put(val) => {
          let ver = self.alloc_ver();
          map.insert(item.key.clone(), (ver, val.clone()));
        }
        WriteOp::Delete => {
          map.remove(&item.key);
        }
      }
    }
    Ok(self.next_ts())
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
          .map(|(k, (_, v))| KvPair {
            key: k.clone(),
            val: v.clone(),
          })
          .collect(),
      )
    } else {
      Ok(
        iter
          .take(range.limit)
          .map(|(k, (_, v))| KvPair {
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
    let boxed: KvEntryIter<'_> = if range.reverse {
      Box::new(iter.rev())
    } else {
      Box::new(iter)
    };
    let mut pushed = 0usize;
    for (k, (_, v)) in boxed {
      if pushed >= range.limit {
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
}

/// Write-buffered transaction handle for [`MemKvStore`].
pub struct MemKvTxn {
  store: MemKvStore,
  txn_id: u64,
  start_ts: HlcTs,
  pending: Vec<WriteItem>,
  held_lock_set: HashSet<Vec<u8>>,
}

impl Drop for MemKvTxn {
  fn drop(&mut self) {
    self.release_all();
  }
}

impl MemKvTxn {
  /// Synchronously commits buffered writes into the backing map.
  pub fn commit_sync(mut self) -> KvResult<CommitRes> {
    let res = self
      .store
      .apply_item_li(None, &self.pending, Some(self.txn_id))
      .map(|commit_ts| CommitRes {
        commit_ts,
        mode: CommitMode::SingleShard,
      });
    self.release_all();
    res
  }

  fn try_lock_batch(&mut self, key_li: &[&[u8]], mode: LockMode) -> KvResult<()> {
    let mut locks = self.store.locks.borrow_mut();
    for key in key_li {
      if let Some(holder_li) = locks.get(*key)
        && holder_li.iter().any(|(id, holder_mode)| {
          *id != self.txn_id && !(mode == LockMode::Shared && *holder_mode == LockMode::Shared)
        })
      {
        return Err(KvErr::KeyLocked);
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

  fn release_all(&mut self) {
    if self.held_lock_set.is_empty() {
      return;
    }
    let mut locks = self.store.locks.borrow_mut();
    for key in &self.held_lock_set {
      if let Some(holder_li) = locks.get_mut(key.as_slice()) {
        holder_li.retain(|(id, _)| *id != self.txn_id);
        if holder_li.is_empty() {
          locks.remove(key.as_slice());
        }
      }
    }
    self.held_lock_set.clear();
  }
}

impl KvTxn for MemKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.start_ts
  }

  fn set_txn_source(&mut self, _txn_source: u64) {}

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    check_deadline(deadline)?;
    Ok(self.store.data.borrow().get(key).map(|(_, v)| v.clone()))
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
        .map(|k| map.get(*k).map(|(_, v)| v.clone()))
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
      match self.try_lock_batch(key_li, mode) {
        Ok(()) => return Ok(()),
        Err(KvErr::KeyLocked) if wait == LockWaitPolicy::NoWait => return Err(KvErr::KeyLocked),
        Err(KvErr::KeyLocked) => {
          let step = match deadline {
            Some(limit) => {
              let now = try_now_ms().unwrap_or(0);
              if now >= limit.get() {
                return Err(KvErr::LockTimeout);
              }
              Duration::from_millis(limit.get().saturating_sub(now)).min(LOCK_POLL_STEP)
            }
            None => LOCK_POLL_STEP,
          };
          sleep(step).await;
        }
        Err(err) => return Err(err),
      }
    }
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    let mut locks = self.store.locks.borrow_mut();
    for key in key_li {
      if let Some(holder_li) = locks.get_mut(*key) {
        holder_li.retain(|(id, _)| *id != self.txn_id);
        if holder_li.is_empty() {
          locks.remove(*key);
        }
      }
      self.held_lock_set.remove(*key);
    }
    Ok(())
  }

  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    check_deadline(deadline)?;
    self.commit_sync()
  }

  async fn commit_fenced(
    mut self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    check_deadline(deadline)?;
    let res = self
      .store
      .apply_item_li(Some(fence_li), &self.pending, Some(self.txn_id))
      .map(|commit_ts| CommitRes {
        commit_ts,
        mode: CommitMode::SingleShard,
      });
    self.release_all();
    res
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
    Ok(self.data.borrow().get(key).map(|(_, v)| v.clone()))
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
        .map(|(ver, val)| VersionedVal {
          version: KeyVersion::new(*ver),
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
        .map(|k| map.get(*k).map(|(_, v)| v.clone()))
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
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    check_deadline(deadline)?;
    self.apply_item_li(None, item_li, None)
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    check_deadline(deadline)?;
    self.apply_item_li(Some(fence_li), item_li, None)
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.delete_range_inner(None, start, end, deadline)
  }

  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.delete_range_inner(Some(fence_li), start, end, deadline)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    check_deadline(deadline)?;
    Ok(self.begin_sync())
  }
}

impl MemKvStore {
  fn delete_range_inner(
    &self,
    fence_li: Option<&[ShardFence]>,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    check_deadline(deadline)?;
    if let Some(fences) = fence_li {
      self.check_fences(fences)?;
    }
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
  if let Some(limit) = deadline
    && let Ok(now) = try_now_ms()
    && now >= limit.get()
  {
    return Err(KvErr::LockTimeout);
  }
  Ok(())
}
