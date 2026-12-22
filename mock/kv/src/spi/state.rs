//! Internal MVCC state and helpers for [`super::MemKvStore`].

use std::{
  cell::RefCell,
  collections::BTreeMap,
  ops::Bound,
  rc::Rc,
  time::Instant,
};

use anydb_spi_kv::{
  CdcEvent, CdcOp, CommitMode, KeyRange, KvErr, KvPair, KvResult, LockMode, TenantUsage,
  WriteCond, WriteItem, WriteOp,
};
use hio_exec::yield_now;
use hlc_clock::HlcTs;
use ihash::HashSet;
use smallvec::SmallVec;

/// One MVCC version tuple `(commit_ts, optional value)`.
pub(super) type VerEntry = (HlcTs, Option<Vec<u8>>);

/// Version history of a single key ordered ascending by commit timestamp.
pub(super) type VerLi = SmallVec<[VerEntry; 4]>;

/// Active pessimistic lock holders on one key.
pub(super) type LockHolderLi = SmallVec<[(u64, LockMode); 2]>;

pub(super) struct State {
  pub(super) epoch: u64,
  pub(super) clock: HlcTs,
  pub(super) next_txn_id: u64,
  pub(super) data: BTreeMap<Vec<u8>, VerLi>,
  pub(super) locks: BTreeMap<Vec<u8>, LockHolderLi>,
  pub(super) cdc_log: Vec<CdcEvent>,
  pub(super) usage_log: Vec<TenantUsage>,
  pub(super) max_key_len: usize,
  pub(super) shard_prefix_len: usize,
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

  pub(super) fn latest_ts(&self, key: &[u8]) -> Option<HlcTs> {
    self.data.get(key).and_then(|v| v.last().map(|(ts, _)| *ts))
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
      WriteCond::EpochAtLeast(expected) => {
        if self.epoch < expected.get() {
          Err(KvErr::StaleEpoch {
            expected,
            actual: anydb_spi_type::Epoch::new(self.epoch),
          })
        } else {
          Ok(())
        }
      }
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

  pub(super) fn try_lock_keys(
    &mut self,
    txn_id: u64,
    key_li: &[&[u8]],
    mode: LockMode,
  ) -> KvResult<Vec<Vec<u8>>> {
    for key in key_li {
      self.validate_key(key)?;
    }
    for key in key_li {
      if !self.can_lock(key, txn_id, mode) {
        return Err(KvErr::KeyLocked);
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

  pub(super) fn unlock_keys(&mut self, txn_id: u64, key_li: &[&[u8]]) {
    for key in key_li {
      if let Some(holder_li) = self.locks.get_mut(*key) {
        holder_li.retain(|(id, _)| *id != txn_id);
        if holder_li.is_empty() {
          self.locks.remove(*key);
        }
      }
    }
  }

  pub(super) fn release_owned_locks(&mut self, txn_id: u64, key_set: &HashSet<Vec<u8>>) {
    for key in key_set {
      if let Some(holder_li) = self.locks.get_mut(key.as_slice()) {
        holder_li.retain(|(id, _)| *id != txn_id);
        if holder_li.is_empty() {
          self.locks.remove(key.as_slice());
        }
      }
    }
  }

  pub(super) fn commit_mode(&self, item_li: &[WriteItem]) -> CommitMode {
    if self.shard_prefix_len == 0 || item_li.len() <= 1 {
      return CommitMode::SingleShard;
    }
    let Some(first) = item_li.first() else {
      return CommitMode::SingleShard;
    };
    let head = shard_slice(&first.key, self.shard_prefix_len);
    for item in &item_li[1..] {
      if shard_slice(&item.key, self.shard_prefix_len) != head {
        return CommitMode::CrossShard2pc;
      }
    }
    CommitMode::SingleShard
  }

  pub(super) fn apply_all(&mut self, item_li: &[WriteItem], commit_ts: HlcTs) {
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
      self.cdc_log.push(CdcEvent {
        commit_ts,
        op,
        key: item.key.clone(),
        val: val_opt,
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

pub(super) fn shard_slice(key: &[u8], prefix_len: usize) -> &[u8] {
  let end = key.len().min(prefix_len);
  &key[..end]
}

pub(super) fn latest_from_ver(ver_li: &VerLi, read_ts: HlcTs) -> Option<Vec<u8>> {
  for (ts, val) in ver_li.iter().rev() {
    if *ts <= read_ts {
      return val.clone();
    }
  }
  None
}

/// Checks an optional deadline without reading the wall clock when `None`.
pub(super) fn check_deadline(deadline: Option<Instant>) -> KvResult<()> {
  if let Some(limit) = deadline
    && Instant::now() >= limit
  {
    return Err(KvErr::LockTimeout);
  }
  Ok(())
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
