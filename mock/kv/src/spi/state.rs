//! Internal MVCC state and helpers for [`super::MemKvStore`].

use core::task::Waker;
use std::{
  cell::RefCell,
  collections::{BTreeMap, VecDeque},
  ops::Bound,
  rc::Rc,
};

use anydb_spi_kv::{
  CdcEvent, CdcOp, KeyRange, KeyVersion, KvErr, KvPair, KvResult, LockMode, ShardFence,
  TenantUsage, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio_exec::{try_now_ms, try_now_ns, yield_now};
use hlc_clock::HlcTs;
use ihash::HashSet;
use smallvec::SmallVec;

/// One MVCC version tuple `(commit_ts, optional value)`.
pub(super) type VerEntry = (HlcTs, Option<Vec<u8>>);

/// Version history of a single key ordered ascending by commit timestamp.
pub(super) type VerLi = SmallVec<[VerEntry; 4]>;

type TryLockErr = (KvErr, Option<Vec<u8>>);
type CdcBatchItem = (Vec<u8>, CdcOp, Option<Vec<u8>>);

/// Active pessimistic lock holders on one key.
pub(super) type LockHolderLi = SmallVec<[(u64, LockMode); 2]>;

pub(super) struct WaitSlot {
  pub(super) id: u64,
  pub(super) waker: Waker,
}

pub(super) struct State {
  pub(super) shard: ShardId,
  pub(super) owner: NodeId,
  pub(super) epoch: u64,
  pub(super) clock: HlcTs,
  pub(super) next_txn_id: u64,
  pub(super) next_waiter_id: u64,
  pub(super) data: BTreeMap<Vec<u8>, VerLi>,
  pub(super) locks: BTreeMap<Vec<u8>, LockHolderLi>,
  pub(super) lock_waiters: BTreeMap<Vec<u8>, VecDeque<WaitSlot>>,
  pub(super) cdc_log: Vec<CdcEvent>,
  pub(super) usage_log: Vec<TenantUsage>,
  pub(super) max_key_len: usize,
  pub(super) scan_call_cnt: u64,
  pub(super) lock_call_cnt: u64,
  pub(super) scan_limit_li: Vec<u32>,
  pub(super) yield_each_call: bool,
  pub(super) yield_grant_cnt: usize,
}

impl State {
  pub(super) fn next_ts(&mut self) -> KvResult<HlcTs> {
    self
      .clock
      .tick(self.clock.physical_ms)
      .map_err(|err| KvErr::Internal(err.to_string().into_boxed_str()))
  }

  pub(super) fn alloc_txn_id(&mut self) -> u64 {
    let id = self.next_txn_id;
    self.next_txn_id = self.next_txn_id.saturating_add(1);
    id
  }

  pub(super) fn latest_at(&self, key: &[u8], read_ts: HlcTs) -> Option<Vec<u8>> {
    let ver_li = self.data.get(key)?;
    latest_from_ver(ver_li, read_ts)
  }

  pub(super) fn latest_versioned_at(&self, key: &[u8], read_ts: HlcTs) -> Option<VersionedVal> {
    let ver_li = self.data.get(key)?;
    for (ts, val) in ver_li.iter().rev() {
      if *ts <= read_ts {
        return val.as_ref().map(|v| VersionedVal {
          val: v.clone(),
          version: KeyVersion::from_hlc(*ts),
        });
      }
    }
    None
  }

  pub(super) fn latest_ts(&self, key: &[u8]) -> Option<HlcTs> {
    self.data.get(key).and_then(|v| v.last().map(|(ts, _)| *ts))
  }

  pub(super) fn current_fence(&self) -> ShardFence {
    ShardFence::new(self.shard, self.owner, Epoch::new(self.epoch))
  }

  pub(super) fn verify_fence_li(&self, fence_li: &[ShardFence]) -> KvResult<()> {
    let Some(fence) = fence_li.iter().find(|f| f.shard == self.shard) else {
      return Err(KvErr::StaleEpoch {
        expected: Epoch::new(self.epoch),
        actual: Epoch::new(0),
      });
    };
    if fence.epoch.get() != self.epoch {
      return Err(KvErr::StaleEpoch {
        expected: Epoch::new(self.epoch),
        actual: fence.epoch,
      });
    }
    if fence.owner != self.owner {
      return Err(KvErr::NotOwner {
        expected: self.owner,
        actual: fence.owner,
      });
    }
    Ok(())
  }

  pub(super) fn scan_at(&self, range: &KeyRange, read_ts: HlcTs) -> KvResult<Vec<KvPair>> {
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let bounds = if range.end.is_empty() {
      self
        .data
        .range::<[u8], _>((Bound::Included(range.start.as_slice()), Bound::Unbounded))
    } else {
      self.data.range::<[u8], _>((
        Bound::Included(range.start.as_slice()),
        Bound::Excluded(range.end.as_slice()),
      ))
    };
    if range.reverse {
      for (k, ver_li) in bounds.rev() {
        if let Some(val) = latest_from_ver(ver_li, read_ts) {
          out.push(KvPair {
            key: k.clone(),
            val,
          });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    } else {
      for (k, ver_li) in bounds {
        if let Some(val) = latest_from_ver(ver_li, read_ts) {
          out.push(KvPair {
            key: k.clone(),
            val,
          });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    }
    Ok(out)
  }

  pub(super) fn validate_key(&self, key: &[u8]) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    if key.len() > self.max_key_len {
      return Err(KvErr::KeyTooLarge);
    }
    Ok(())
  }

  pub(super) fn validate_cond(&self, key: &[u8], cond: WriteCond, at_ts: HlcTs) -> KvResult<()> {
    match cond {
      WriteCond::None => Ok(()),
      WriteCond::IfAbsent => {
        if self.latest_at(key, at_ts).is_some() {
          Err(KvErr::AlreadyExists)
        } else {
          Ok(())
        }
      }
      WriteCond::IfPresent => {
        if self.latest_at(key, at_ts).is_none() {
          Err(KvErr::KeyNotFound)
        } else {
          Ok(())
        }
      }
      WriteCond::IfVersion(expected) => match self.latest_versioned_at(key, at_ts) {
        Some(ver) if ver.version == expected => Ok(()),
        _ => Err(KvErr::VersionMismatch),
      },
    }
  }

  pub(super) fn check_write_lock(&self, key: &[u8], writer_txn_id: Option<u64>) -> KvResult<()> {
    let Some(holder_li) = self.locks.get(key) else {
      return Ok(());
    };
    if holder_li
      .iter()
      .any(|(holder_id, _)| Some(*holder_id) != writer_txn_id)
    {
      return Err(KvErr::KeyLocked);
    }
    Ok(())
  }

  pub(super) fn can_lock(&self, key: &[u8], txn_id: u64, mode: LockMode) -> bool {
    let Some(holder_li) = self.locks.get(key) else {
      return true;
    };
    holder_li.iter().all(|(holder_id, holder_mode)| {
      *holder_id == txn_id || (mode == LockMode::Shared && *holder_mode == LockMode::Shared)
    })
  }

  pub(super) fn register_or_update_waiter(
    &mut self,
    key: &[u8],
    waiter_id: Option<u64>,
    waker: &Waker,
  ) -> u64 {
    if let Some(id) = waiter_id
      && let Some(q) = self.lock_waiters.get_mut(key)
      && let Some(slot) = q.iter_mut().find(|slot| slot.id == id)
    {
      if !slot.waker.will_wake(waker) {
        slot.waker = waker.clone();
      }
      return id;
    }
    let id = self.next_waiter_id;
    self.next_waiter_id = self.next_waiter_id.wrapping_add(1).max(1);
    let q = self.lock_waiters.entry(key.to_vec()).or_default();
    q.push_back(WaitSlot {
      id,
      waker: waker.clone(),
    });
    id
  }

  pub(super) fn remove_waiter(&mut self, key: &[u8], waiter_id: u64) {
    let Some(q) = self.lock_waiters.get_mut(key) else {
      return;
    };
    q.retain(|slot| slot.id != waiter_id);
    if q.is_empty() {
      self.lock_waiters.remove(key);
    }
  }

  pub(super) fn take_waiters(&mut self, key_li: &[&[u8]]) -> Vec<Waker> {
    let mut out = Vec::new();
    for key in key_li {
      if let Some(q) = self.lock_waiters.remove(*key) {
        out.extend(q.into_iter().map(|slot| slot.waker));
      }
    }
    out
  }

  pub(super) fn try_lock_keys(
    &mut self,
    txn_id: u64,
    key_li: &[&[u8]],
    mode: LockMode,
  ) -> Result<Vec<Vec<u8>>, TryLockErr> {
    for key in key_li {
      if let Err(err) = self.validate_key(key) {
        return Err((err, None));
      }
    }
    for key in key_li {
      if !self.can_lock(key, txn_id, mode) {
        return Err((KvErr::KeyLocked, Some((*key).to_vec())));
      }
    }
    let mut newly_locked = Vec::with_capacity(key_li.len());
    for key in key_li {
      let holder_li = self.locks.entry((*key).to_vec()).or_default();
      if let Some((_, existing_mode)) = holder_li.iter_mut().find(|(id, _)| *id == txn_id) {
        if mode == LockMode::Exclusive {
          *existing_mode = LockMode::Exclusive;
        }
      } else {
        holder_li.push((txn_id, mode));
        newly_locked.push((*key).to_vec());
      }
    }
    Ok(newly_locked)
  }

  pub(super) fn unlock_keys(&mut self, txn_id: u64, key_li: &[&[u8]]) -> Vec<Waker> {
    let mut changed_li = Vec::new();
    for key in key_li {
      if let Some(holder_li) = self.locks.get_mut(*key) {
        let before = holder_li.len();
        holder_li.retain(|(id, _)| *id != txn_id);
        if holder_li.len() != before {
          changed_li.push(*key);
        }
        if holder_li.is_empty() {
          self.locks.remove(*key);
        }
      }
    }
    self.take_waiters(&changed_li)
  }

  pub(super) fn release_owned_locks(&mut self, txn_id: u64, key_set: &HashSet<Vec<u8>>) -> Vec<Waker> {
    let mut out = Vec::new();
    for key in key_set {
      if let Some(holder_li) = self.locks.get_mut(key.as_slice()) {
        let before = holder_li.len();
        holder_li.retain(|(id, _)| *id != txn_id);
        if holder_li.len() != before
          && let Some(q) = self.lock_waiters.remove(key.as_slice())
        {
          out.extend(q.into_iter().map(|slot| slot.waker));
        }
        if holder_li.is_empty() {
          self.locks.remove(key.as_slice());
        }
      }
    }
    out
  }

  pub(super) fn apply_all(&mut self, item_li: &[WriteItem], txn_source: u8, commit_ts: HlcTs) {
    let mut cdc_batch: Vec<CdcBatchItem> = Vec::with_capacity(item_li.len());
    for item in item_li {
      let (val_opt, op) = match &item.op {
        WriteOp::Put(v) => (Some(v.clone()), CdcOp::Put),
        WriteOp::Delete => (None, CdcOp::Delete),
      };
      self
        .data
        .entry(item.key.clone())
        .or_default()
        .push((commit_ts, val_opt.clone()));
      cdc_batch.push((item.key.clone(), op, val_opt));
    }
    cdc_batch.sort_by(|a, b| a.0.cmp(&b.0));
    for (idx, (key, op, val)) in cdc_batch.into_iter().enumerate() {
      let seq = u32::try_from(idx.saturating_add(1)).unwrap_or(u32::MAX);
      self.cdc_log.push(CdcEvent {
        commit_ts,
        seq,
        txn_source,
        op,
        key,
        val,
      });
    }
  }

  pub(super) fn record_scan(&mut self, limit: usize) {
    self.scan_call_cnt = self.scan_call_cnt.saturating_add(1);
    self
      .scan_limit_li
      .push(u32::try_from(limit).unwrap_or(u32::MAX));
  }
}

pub(super) fn wake_all(waker_li: Vec<Waker>) {
  for w in waker_li {
    w.wake();
  }
}

pub(super) fn merge_write_cond(prev: WriteCond, next: WriteCond) -> KvResult<WriteCond> {
  match (prev, next) {
    (WriteCond::None, cond) | (cond, WriteCond::None) => Ok(cond),
    (a, b) if a == b => Ok(a),
    _ => Err(KvErr::Conflict),
  }
}

pub(super) fn latest_from_ver(ver_li: &VerLi, read_ts: HlcTs) -> Option<Vec<u8>> {
  for (ts, val) in ver_li.iter().rev() {
    if *ts <= read_ts {
      return val.clone();
    }
  }
  None
}

/// Checks an optional logical deadline without failing when `None`.
pub(super) fn check_deadline(deadline: Option<DeadlineMs>) -> KvResult<()> {
  if let Some(limit) = deadline {
    if limit.get() == 0 {
      return Err(KvErr::LockTimeout);
    }
    let now = try_now_ms()
      .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
    if now >= limit.get() {
      return Err(KvErr::LockTimeout);
    }
  }
  Ok(())
}

/// Converts a logical [`DeadlineMs`] into an async runtime nanosecond deadline for waiting futures.
pub(super) fn deadline_to_ns(deadline: Option<DeadlineMs>) -> KvResult<Option<u64>> {
  let Some(limit) = deadline else {
    return Ok(None);
  };
  if limit.get() == 0 {
    return Err(KvErr::LockTimeout);
  }
  let now_ns = try_now_ns()
    .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
  let limit_ns = limit.get().saturating_mul(1_000_000);
  if now_ns >= limit_ns {
    return Err(KvErr::LockTimeout);
  }
  Ok(Some(limit_ns))
}

pub(super) async fn maybe_yield_before_scan(state: &Rc<RefCell<State>>) {
  let need_yield = {
    let mut s = state.borrow_mut();
    if !s.yield_each_call {
      false
    } else if s.yield_grant_cnt > 0 {
      s.yield_grant_cnt -= 1;
      false
    } else {
      true
    }
  };
  if need_yield {
    yield_now().await;
  }
}

pub(super) async fn maybe_yield_after_scan(state: &Rc<RefCell<State>>) {
  if state.borrow().yield_each_call {
    yield_now().await;
  }
}
