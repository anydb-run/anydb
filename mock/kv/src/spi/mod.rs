//! Deterministic in-memory `!Send` implementation of `anydb_spi_kv`.

mod cluster;
mod state;
mod store;

use core::{
  cmp::Ordering,
  future::Future,
  iter::Rev,
  pin::Pin,
  task::{Context, Poll},
};
use std::{
  cell::RefCell,
  collections::{BTreeMap, VecDeque, btree_map::Range},
  ops::Bound,
  rc::Rc,
};

use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvBatchPushErr, KvErr, KvPair, KvResult, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ScanStop, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, NodeId, ShardId};
pub use cluster::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use hlc_clock::HlcTs;
use ihash::HashSet;
use state::{
  State, check_deadline, deadline_to_ns, maybe_yield_after_scan, maybe_yield_before_scan,
  merge_write_cond, wake_all,
};

/// Default maximum encoded key length enforced by [`MemKvStore`].
pub const MAX_KEY_LEN: usize = 4096;

/// Single-threaded deterministic MVCC store implementing `anydb_spi_kv`.
#[derive(Clone)]
pub struct MemKvStore {
  state: Rc<RefCell<State>>,
}

impl Default for MemKvStore {
  fn default() -> Self {
    Self::new()
  }
}

impl MemKvStore {
  /// Constructs an empty store starting at epoch `1` owned by node `1` on shard `1`.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(State {
        shard: ShardId::new(1),
        owner: NodeId::new(1),
        epoch: 1,
        clock: HlcTs::new(1, 0),
        next_txn_id: 1,
        next_waiter_id: 1,
        data: BTreeMap::new(),
        locks: BTreeMap::new(),
        lock_waiters: BTreeMap::new(),
        cdc_log: Vec::new(),
        max_key_len: MAX_KEY_LEN,
        scan_call_cnt: 0,
        lock_call_cnt: 0,
        scan_limit_li: Vec::new(),
        yield_each_call: false,
        yield_grant_cnt: 0,
      })),
    }
  }

  /// Overrides the maximum allowed key length in bytes.
  pub fn with_max_key_len(self, max_key_len: usize) -> Self {
    self.state.borrow_mut().max_key_len = max_key_len;
    self
  }

  /// Overrides the local shard identifier used for [`ShardFence`] checks.
  pub fn with_shard(self, shard: ShardId) -> Self {
    self.state.borrow_mut().shard = shard;
    self
  }

  /// Overrides the authoritative lease owner node identifier.
  pub fn with_owner(self, owner: NodeId) -> Self {
    self.state.borrow_mut().owner = owner;
    self
  }

  /// Advances the authoritative routing epoch.
  pub fn set_epoch(&self, epoch: u64) {
    self.state.borrow_mut().epoch = epoch;
  }

  /// Updates the authoritative lease owner node identifier.
  pub fn set_owner(&self, owner: NodeId) {
    self.state.borrow_mut().owner = owner;
  }

  /// Overrides the HLC clock for deterministic high-counter or high-timestamp tests.
  pub fn set_clock(&self, clock: HlcTs) {
    self.state.borrow_mut().clock = clock;
  }

  /// Returns the number of currently locked keys across all active transactions.
  pub fn active_lock_cnt(&self) -> usize {
    self.state.borrow().locks.len()
  }

  /// Returns the number of queued lock waiters across all keys.
  pub fn active_waiter_cnt(&self) -> usize {
    self
      .state
      .borrow()
      .lock_waiters
      .values()
      .map(VecDeque::len)
      .sum()
  }

  /// Returns the number of queued lock waiters blocked specifically on `key`.
  pub fn waiter_cnt_on(&self, key: &[u8]) -> usize {
    self
      .state
      .borrow()
      .lock_waiters
      .get(key)
      .map_or(0, VecDeque::len)
  }

  /// Returns the total number of non-empty KV `scan` calls observed by this store.
  pub fn scan_call_cnt(&self) -> u64 {
    self.state.borrow().scan_call_cnt
  }

  /// Returns all `range.limit` values observed across non-empty KV `scan` calls.
  pub fn scan_limit_li(&self) -> Vec<u32> {
    self.state.borrow().scan_limit_li.clone()
  }

  /// Enables or disables deterministic task yields around each KV `scan` call.
  pub fn set_yield_each_call(&self, enabled: bool) {
    let mut state = self.state.borrow_mut();
    state.yield_each_call = enabled;
    if !enabled {
      state.yield_grant_cnt = 0;
    }
  }

  /// Grants one un-yielded entry into the next KV `scan` call while yield gating is enabled.
  pub fn grant_yield_call(&self) {
    let mut state = self.state.borrow_mut();
    state.yield_grant_cnt = state.yield_grant_cnt.saturating_add(1);
  }
}

/// Active snapshot-isolated transaction on [`MemKvStore`].
pub struct MemKvTxn {
  state: Rc<RefCell<State>>,
  txn_id: u64,
  start_ts: HlcTs,
  txn_source: u8,
  write_map: BTreeMap<Vec<u8>, WriteItem>,
  held_lock_set: HashSet<Vec<u8>>,
  lock_ts_map: BTreeMap<Vec<u8>, HlcTs>,
}

impl Drop for MemKvTxn {
  fn drop(&mut self) {
    self.release_all();
  }
}

impl MemKvTxn {
  fn stage(&mut self, key: Vec<u8>, op: WriteOp, cond: WriteCond) -> KvResult<()> {
    self.state.borrow().validate_key(&key)?;
    let merged_cond = match self.write_map.get(&key) {
      Some(prev) => merge_write_cond(prev.cond, cond)?,
      None => cond,
    };
    self.write_map.insert(
      key.clone(),
      WriteItem {
        key,
        op,
        cond: merged_cond,
      },
    );
    Ok(())
  }

  fn release_all(&mut self) {
    if !self.held_lock_set.is_empty() {
      let wakers = self
        .state
        .borrow_mut()
        .release_owned_locks(self.txn_id, &self.held_lock_set);
      self.held_lock_set.clear();
      wake_all(wakers);
    }
    self.lock_ts_map.clear();
  }

  pub(super) async fn scan_mapped_into<F>(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
    mut map_key: F,
  ) -> KvResult<ScanStatus>
  where
    F: FnMut(&[u8]) -> KvResult<&[u8]>,
  {
    out.clear();
    check_deadline(deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(ScanStatus::Exhausted);
    }
    maybe_yield_before_scan(&self.state).await;
    let status = {
      let state = self.state.borrow();
      let iter = TxnScanIter::new(&state.data, &self.write_map, self.start_ts, range);
      push_scan_ref_into(iter, range.limit, out, &mut map_key)?
    };
    self.state.borrow_mut().record_scan(range.limit);
    maybe_yield_after_scan(&self.state).await;
    Ok(status)
  }

  async fn commit_inner(
    mut self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    check_deadline(deadline)?;
    let item_li: Vec<WriteItem> = self.write_map.values().cloned().collect();
    let res = {
      let mut state = self.state.borrow_mut();
      if let Err(err) = state.verify_fence_li(fence_li) {
        Err(err)
      } else if item_li.is_empty() {
        state.next_ts().map(|commit_ts| CommitRes { commit_ts })
      } else {
        let head_ts = state.clock;
        let mut check_res = Ok(());
        for item in &item_li {
          if let Err(err) = state.validate_key(&item.key) {
            check_res = Err(err);
            break;
          }
          if let Err(err) = state.check_write_lock(&item.key, Some(self.txn_id)) {
            check_res = Err(err);
            break;
          }
          let effective_ts = self
            .lock_ts_map
            .get(&item.key)
            .copied()
            .unwrap_or(self.start_ts);
          if let Some(latest_ts) = state.latest_ts(&item.key)
            && latest_ts > effective_ts
          {
            check_res = Err(KvErr::Conflict);
            break;
          }
          if let Err(err) = state.validate_cond(&item.key, item.cond, head_ts) {
            check_res = Err(err);
            break;
          }
        }
        match check_res {
          Ok(()) => {
            let txn_source = self.txn_source;
            state.next_ts().map(|commit_ts| {
              state.apply_all(&item_li, txn_source, commit_ts);
              CommitRes { commit_ts }
            })
          }
          Err(err) => Err(err),
        }
      }
    };
    self.release_all();
    res
  }
}

struct WaitKeyUnlock {
  state: Rc<RefCell<State>>,
  txn_id: u64,
  key: Vec<u8>,
  mode: LockMode,
  waiter_id: Option<u64>,
}

impl Drop for WaitKeyUnlock {
  fn drop(&mut self) {
    if let Some(id) = self.waiter_id.take() {
      self.state.borrow_mut().remove_waiter(&self.key, id);
    }
  }
}

impl Future for WaitKeyUnlock {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut state = self.state.borrow_mut();
    if state.can_lock(&self.key, self.txn_id, self.mode) {
      drop(state);
      if let Some(id) = self.waiter_id.take() {
        self.state.borrow_mut().remove_waiter(&self.key, id);
      }
      Poll::Ready(())
    } else {
      let id = state.register_or_update_waiter(&self.key, self.waiter_id, cx.waker());
      drop(state);
      self.waiter_id = Some(id);
      Poll::Pending
    }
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
    if let Some(item) = self.write_map.get(key) {
      return Ok(match &item.op {
        WriteOp::Put(v) => Some(v.clone()),
        WriteOp::Delete => None,
      });
    }
    Ok(self.state.borrow().latest_at(key, self.start_ts))
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_deadline(deadline)?;
    let state = self.state.borrow();
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      if let Some(item) = self.write_map.get(*key) {
        out.push(match &item.op {
          WriteOp::Put(v) => Some(v.clone()),
          WriteOp::Delete => None,
        });
      } else {
        out.push(state.latest_at(key, self.start_ts));
      }
    }
    Ok(out)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    check_deadline(deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(Vec::new());
    }
    maybe_yield_before_scan(&self.state).await;
    let out: Vec<KvPair> = {
      self.state.borrow_mut().record_scan(range.limit);
      let state = self.state.borrow();
      TxnScanIter::new(&state.data, &self.write_map, self.start_ts, range)
        .take(range.limit)
        .map(|(k, v)| KvPair {
          key: k.to_vec(),
          val: v.to_vec(),
        })
        .collect()
    };
    maybe_yield_after_scan(&self.state).await;
    Ok(out)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_mapped_into(range, out, deadline, |k| Ok(k)).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.stage(key, WriteOp::Put(val), WriteCond::None)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.stage(key, WriteOp::Put(val), cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.stage(key, WriteOp::Delete, WriteCond::None)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.stage(key, WriteOp::Delete, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    if !key_li.is_empty() {
      let mut state = self.state.borrow_mut();
      state.lock_call_cnt = state.lock_call_cnt.saturating_add(1);
    }
    loop {
      check_deadline(deadline)?;
      let (res, blocking_key) = {
        let mut state = self.state.borrow_mut();
        match state.try_lock_keys(self.txn_id, key_li, mode) {
          Ok(acquired) => (Ok(acquired), None),
          Err((err, key)) => (Err(err), key),
        }
      };
      match res {
        Ok(acquired) => {
          let lock_ts = self.state.borrow().clock;
          for k in acquired {
            self.held_lock_set.insert(k);
          }
          for key in key_li {
            self.lock_ts_map.insert((*key).to_vec(), lock_ts);
          }
          return Ok(());
        }
        Err(KvErr::KeyLocked) if wait == LockWaitPolicy::NoWait => {
          return Err(KvErr::KeyLocked);
        }
        Err(KvErr::KeyLocked) => {
          let Some(block_key) = blocking_key else {
            return Err(KvErr::KeyLocked);
          };
          let wait_fut = WaitKeyUnlock {
            state: Rc::clone(&self.state),
            txn_id: self.txn_id,
            key: block_key,
            mode,
            waiter_id: None,
          };
          if let Some(limit_ns) = deadline_to_ns(deadline)? {
            if hio_exec::timeout_at(hio_exec::Deadline::Ns(limit_ns), wait_fut)
              .await
              .is_err()
            {
              return Err(KvErr::LockTimeout);
            }
          } else {
            wait_fut.await;
          }
        }
        Err(err) => return Err(err),
      }
    }
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    let wakers = self.state.borrow_mut().unlock_keys(self.txn_id, key_li);
    for key in key_li {
      self.held_lock_set.remove(*key);
      self.lock_ts_map.remove(*key);
    }
    wake_all(wakers);
    Ok(())
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.commit_inner(fence_li, deadline).await
  }

  async fn rollback(mut self) -> KvResult<()> {
    self.release_all();
    Ok(())
  }
}

impl MemKvStore {
  pub(super) async fn scan_mapped_into<F>(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
    mut map_key: F,
  ) -> KvResult<ScanStatus>
  where
    F: FnMut(&[u8]) -> KvResult<&[u8]>,
  {
    out.clear();
    check_deadline(deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(ScanStatus::Exhausted);
    }
    maybe_yield_before_scan(&self.state).await;
    let status = {
      let mut state = self.state.borrow_mut();
      state.record_scan(range.limit);
      let ts = read_ts.unwrap_or(state.clock);
      let bounds = if range.end.is_empty() {
        state
          .data
          .range::<[u8], _>((Bound::Included(range.start.as_slice()), Bound::Unbounded))
      } else {
        state.data.range::<[u8], _>((
          Bound::Included(range.start.as_slice()),
          Bound::Excluded(range.end.as_slice()),
        ))
      };
      if range.reverse {
        push_ver_into(bounds.rev(), ts, range.limit, out, &mut map_key)?
      } else {
        push_ver_into(bounds, ts, range.limit, out, &mut map_key)?
      }
    };
    maybe_yield_after_scan(&self.state).await;
    Ok(status)
  }
}

fn push_scan_ref_into<'a, I, F>(
  iter: I,
  limit: usize,
  out: &mut KvBatch,
  map_key: &mut F,
) -> KvResult<ScanStatus>
where
  I: Iterator<Item = (&'a [u8], &'a [u8])>,
  F: FnMut(&[u8]) -> KvResult<&[u8]>,
{
  let mut count = 0_usize;
  for (key, val) in iter {
    if count >= limit {
      return Ok(ScanStatus::More(ScanStop::Limit));
    }
    let logical_key = map_key(key)?;
    match out.try_push_pair(logical_key, val) {
      Ok(()) => {
        count += 1;
      }
      Err(KvBatchPushErr::BatchFull) => return Ok(ScanStatus::More(ScanStop::BatchFull)),
      Err(KvBatchPushErr::RowTooLarge) => {
        if count == 0 {
          return Err(KvErr::RowTooLarge);
        }
        return Ok(ScanStatus::More(ScanStop::BatchFull));
      }
    }
  }
  Ok(ScanStatus::Exhausted)
}

enum DirIter<'a, V> {
  Fwd(Range<'a, Vec<u8>, V>),
  Rev(Rev<Range<'a, Vec<u8>, V>>),
}

impl<'a, V> Iterator for DirIter<'a, V> {
  type Item = (&'a Vec<u8>, &'a V);

  fn next(&mut self) -> Option<Self::Item> {
    match self {
      Self::Fwd(iter) => iter.next(),
      Self::Rev(iter) => iter.next(),
    }
  }
}

fn dir_range<'a, V>(map: &'a BTreeMap<Vec<u8>, V>, range: &KeyRange) -> DirIter<'a, V> {
  let bounds = if range.end.is_empty() {
    map.range::<[u8], _>((Bound::Included(range.start.as_slice()), Bound::Unbounded))
  } else {
    map.range::<[u8], _>((
      Bound::Included(range.start.as_slice()),
      Bound::Excluded(range.end.as_slice()),
    ))
  };
  if range.reverse {
    DirIter::Rev(bounds.rev())
  } else {
    DirIter::Fwd(bounds)
  }
}

type KvSlice<'a> = (&'a [u8], &'a [u8]);

fn next_live_data<'a>(
  iter: &mut DirIter<'a, state::VerLi>,
  start_ts: HlcTs,
) -> Option<KvSlice<'a>> {
  for (k, ver_li) in iter {
    if let Some(val) = ver_li
      .iter()
      .rev()
      .find(|(ts, _)| *ts <= start_ts)
      .and_then(|(_, v)| v.as_deref())
    {
      return Some((k.as_slice(), val));
    }
  }
  None
}

/// Zero-materialization streaming two-way ordered merge between MVCC data and transaction overlay.
struct TxnScanIter<'a> {
  data_iter: DirIter<'a, state::VerLi>,
  write_iter: DirIter<'a, WriteItem>,
  next_data: Option<KvSlice<'a>>,
  next_write: Option<(&'a [u8], &'a WriteItem)>,
  start_ts: HlcTs,
  reverse: bool,
}

impl<'a> TxnScanIter<'a> {
  fn new(
    data: &'a BTreeMap<Vec<u8>, state::VerLi>,
    write_map: &'a BTreeMap<Vec<u8>, WriteItem>,
    start_ts: HlcTs,
    range: &KeyRange,
  ) -> Self {
    let mut data_iter = dir_range(data, range);
    let mut write_iter = dir_range(write_map, range);
    let next_data = next_live_data(&mut data_iter, start_ts);
    let next_write = write_iter.next().map(|(k, v)| (k.as_slice(), v));
    Self {
      data_iter,
      write_iter,
      next_data,
      next_write,
      start_ts,
      reverse: range.reverse,
    }
  }
}

impl<'a> Iterator for TxnScanIter<'a> {
  type Item = KvSlice<'a>;

  fn next(&mut self) -> Option<Self::Item> {
    loop {
      match (self.next_data, self.next_write) {
        (None, None) => return None,
        (Some((dk, dv)), None) => {
          self.next_data = next_live_data(&mut self.data_iter, self.start_ts);
          return Some((dk, dv));
        }
        (None, Some((wk, item))) => {
          self.next_write = self.write_iter.next().map(|(k, v)| (k.as_slice(), v));
          if let WriteOp::Put(val) = &item.op {
            return Some((wk, val.as_slice()));
          }
        }
        (Some((dk, dv)), Some((wk, item))) => {
          let ord = if self.reverse {
            dk.cmp(wk).reverse()
          } else {
            dk.cmp(wk)
          };
          match ord {
            Ordering::Less => {
              self.next_data = next_live_data(&mut self.data_iter, self.start_ts);
              return Some((dk, dv));
            }
            Ordering::Greater => {
              self.next_write = self.write_iter.next().map(|(k, v)| (k.as_slice(), v));
              if let WriteOp::Put(val) = &item.op {
                return Some((wk, val.as_slice()));
              }
            }
            Ordering::Equal => {
              self.next_data = next_live_data(&mut self.data_iter, self.start_ts);
              self.next_write = self.write_iter.next().map(|(k, v)| (k.as_slice(), v));
              if let WriteOp::Put(val) = &item.op {
                return Some((wk, val.as_slice()));
              }
            }
          }
        }
      }
    }
  }
}

fn push_ver_into<'a, I, F>(
  iter: I,
  ts: HlcTs,
  limit: usize,
  out: &mut KvBatch,
  map_key: &mut F,
) -> KvResult<ScanStatus>
where
  I: Iterator<Item = (&'a Vec<u8>, &'a state::VerLi)>,
  F: FnMut(&[u8]) -> KvResult<&[u8]>,
{
  let mut count = 0_usize;
  for (k, ver_li) in iter {
    if let Some(val) = ver_li
      .iter()
      .rev()
      .find(|(ver_ts, _)| *ver_ts <= ts)
      .and_then(|(_, v)| v.as_deref())
    {
      if count >= limit {
        return Ok(ScanStatus::More(ScanStop::Limit));
      }
      let logical_key = map_key(k.as_slice())?;
      match out.try_push_pair(logical_key, val) {
        Ok(()) => {
          count += 1;
        }
        Err(KvBatchPushErr::BatchFull) => return Ok(ScanStatus::More(ScanStop::BatchFull)),
        Err(KvBatchPushErr::RowTooLarge) => {
          if count == 0 {
            return Err(KvErr::RowTooLarge);
          }
          return Ok(ScanStatus::More(ScanStop::BatchFull));
        }
      }
    }
  }
  Ok(ScanStatus::Exhausted)
}
