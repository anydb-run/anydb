//! Deterministic in-memory `!Send` implementation of `anydb_spi_kv`.

mod cluster;
mod state;

use std::{
  cell::RefCell,
  collections::BTreeMap,
  ops::Bound,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_spi_kv::{
  CdcEvent, CdcOp, CdcSource, CommitMode, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult,
  KvStore, KvTxn, LockMode, LockWaitPolicy, TenantUsage, UsageSink, WriteCond, WriteItem, WriteOp,
};
pub use cluster::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use hio_exec::sleep;
use hlc_clock::HlcTs;
use ihash::{HashSet, HashSetExt};
use state::{
  State, check_deadline, latest_from_ver, maybe_yield_after_scan, maybe_yield_before_scan,
};

/// Default maximum encoded key length enforced by [`MemKvStore`].
pub const MAX_KEY_LEN: usize = 4096;

/// Poll interval used by [`LockWaitPolicy::Block`] waits.
const LOCK_POLL_STEP: Duration = Duration::from_millis(1);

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
  /// Constructs an empty store starting at epoch `1`.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(State {
        epoch: 1,
        clock: HlcTs::new(1, 0),
        next_txn_id: 1,
        data: BTreeMap::new(),
        locks: BTreeMap::new(),
        cdc_log: Vec::new(),
        usage_log: Vec::new(),
        max_key_len: MAX_KEY_LEN,
        shard_prefix_len: 1,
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

  /// Configures how many leading key bytes determine the shard for commit mode selection.
  pub fn with_shard_prefix_len(self, shard_prefix_len: usize) -> Self {
    self.state.borrow_mut().shard_prefix_len = shard_prefix_len;
    self
  }

  /// Advances the authoritative routing epoch.
  pub fn set_epoch(&self, epoch: u64) {
    self.state.borrow_mut().epoch = epoch;
  }

  /// Returns a snapshot of all usage records reported to this store.
  pub fn usage_log(&self) -> Vec<TenantUsage> {
    self.state.borrow().usage_log.clone()
  }

  /// Returns the number of currently locked keys across all active transactions.
  pub fn active_lock_cnt(&self) -> usize {
    self.state.borrow().locks.len()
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
  write_map: BTreeMap<Vec<u8>, WriteItem>,
  held_lock_set: HashSet<Vec<u8>>,
  lock_ts_map: BTreeMap<Vec<u8>, HlcTs>,
}

impl Drop for MemKvTxn {
  fn drop(&mut self) {
    if !self.held_lock_set.is_empty() {
      self
        .state
        .borrow_mut()
        .release_owned_locks(self.txn_id, &self.held_lock_set);
      self.held_lock_set.clear();
    }
    self.lock_ts_map.clear();
  }
}

impl MemKvTxn {
  fn stage(&mut self, key: Vec<u8>, op: WriteOp, cond: WriteCond) -> KvResult<()> {
    self.state.borrow().validate_key(&key)?;
    self
      .write_map
      .insert(key.clone(), WriteItem { key, op, cond });
    Ok(())
  }

  fn release_all(&mut self) {
    if !self.held_lock_set.is_empty() {
      self
        .state
        .borrow_mut()
        .release_owned_locks(self.txn_id, &self.held_lock_set);
      self.held_lock_set.clear();
    }
    self.lock_ts_map.clear();
  }
}

impl KvTxn for MemKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.start_ts
  }

  async fn get(&self, key: &[u8], deadline: Option<Instant>) -> KvResult<Option<Vec<u8>>> {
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
    deadline: Option<Instant>,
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

  async fn scan(&self, range: &KeyRange, deadline: Option<Instant>) -> KvResult<Vec<KvPair>> {
    check_deadline(deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(Vec::new());
    }
    maybe_yield_before_scan(&self.state).await;
    // Overlay uncommitted writes on top of the snapshot view for the range.
    let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    {
      let mut state = self.state.borrow_mut();
      state.record_scan(range.limit);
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
      for (k, ver_li) in bounds {
        if let Some(val) = latest_from_ver(ver_li, self.start_ts) {
          merged.insert(k.clone(), val);
        }
      }
    }
    let write_bounds = if range.end.is_empty() {
      self
        .write_map
        .range::<[u8], _>((Bound::Included(range.start.as_slice()), Bound::Unbounded))
    } else {
      self.write_map.range::<[u8], _>((
        Bound::Included(range.start.as_slice()),
        Bound::Excluded(range.end.as_slice()),
      ))
    };
    for (k, item) in write_bounds {
      match &item.op {
        WriteOp::Put(v) => {
          merged.insert(k.clone(), v.clone());
        }
        WriteOp::Delete => {
          merged.remove(k);
        }
      }
    }
    let mut out = Vec::new();
    if range.reverse {
      for (key, val) in merged.into_iter().rev() {
        out.push(KvPair { key, val });
        if out.len() >= range.limit {
          break;
        }
      }
    } else {
      for (key, val) in merged {
        out.push(KvPair { key, val });
        if out.len() >= range.limit {
          break;
        }
      }
    }
    maybe_yield_after_scan(&self.state).await;
    Ok(out)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<Instant>,
  ) -> KvResult<bool> {
    check_deadline(deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(false);
    }
    maybe_yield_before_scan(&self.state).await;
    let hit_limit = {
      let mut merged: BTreeMap<&[u8], &[u8]> = BTreeMap::new();
      let state = self.state.borrow();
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
      for (k, ver_li) in bounds {
        if let Some(val) = ver_li
          .iter()
          .rev()
          .find(|(ts, _)| *ts <= self.start_ts)
          .and_then(|(_, v)| v.as_deref())
        {
          merged.insert(k.as_slice(), val);
        }
      }
      let write_bounds = if range.end.is_empty() {
        self
          .write_map
          .range::<[u8], _>((Bound::Included(range.start.as_slice()), Bound::Unbounded))
      } else {
        self.write_map.range::<[u8], _>((
          Bound::Included(range.start.as_slice()),
          Bound::Excluded(range.end.as_slice()),
        ))
      };
      for (k, item) in write_bounds {
        match &item.op {
          WriteOp::Put(v) => {
            merged.insert(k.as_slice(), v.as_slice());
          }
          WriteOp::Delete => {
            merged.remove(k.as_slice());
          }
        }
      }
      let mut count = 0_usize;
      let mut capped = false;
      if range.reverse {
        for (key, val) in merged.into_iter().rev() {
          out.push_pair(key, val);
          count += 1;
          if count >= range.limit {
            capped = true;
            break;
          }
        }
      } else {
        for (key, val) in merged {
          out.push_pair(key, val);
          count += 1;
          if count >= range.limit {
            capped = true;
            break;
          }
        }
      }
      capped
    };
    self.state.borrow_mut().record_scan(range.limit);
    maybe_yield_after_scan(&self.state).await;
    Ok(hit_limit)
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
    deadline: Option<Instant>,
  ) -> KvResult<()> {
    if !key_li.is_empty() {
      let mut state = self.state.borrow_mut();
      state.lock_call_cnt = state.lock_call_cnt.saturating_add(1);
    }
    loop {
      check_deadline(deadline)?;
      let res = self
        .state
        .borrow_mut()
        .try_lock_keys(self.txn_id, key_li, mode);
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
          let step = match deadline {
            Some(limit) => {
              let now = Instant::now();
              if now >= limit {
                return Err(KvErr::LockTimeout);
              }
              limit.saturating_duration_since(now).min(LOCK_POLL_STEP)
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
    self.state.borrow_mut().unlock_keys(self.txn_id, key_li);
    for key in key_li {
      self.held_lock_set.remove(*key);
      self.lock_ts_map.remove(*key);
    }
    Ok(())
  }

  async fn commit(mut self, deadline: Option<Instant>) -> KvResult<CommitRes> {
    check_deadline(deadline)?;
    let item_li: Vec<WriteItem> = self.write_map.values().cloned().collect();
    let res = {
      let mut state = self.state.borrow_mut();
      if item_li.is_empty() {
        state.next_ts().map(|commit_ts| CommitRes {
          commit_ts,
          mode: CommitMode::SingleShard,
        })
      } else {
        let head_ts = state.clock;
        // Validate lock ownership, write-write conflicts, and preconditions atomically.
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
            let mode = state.commit_mode(&item_li);
            state.next_ts().map(|commit_ts| {
              state.apply_all(&item_li, commit_ts);
              CommitRes { commit_ts, mode }
            })
          }
          Err(err) => Err(err),
        }
      }
    };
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

  fn epoch(&self) -> anydb_spi_type::Epoch {
    anydb_spi_type::Epoch::new(self.state.borrow().epoch)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Option<Vec<u8>>> {
    check_deadline(deadline)?;
    let state = self.state.borrow();
    let ts = read_ts.unwrap_or(state.clock);
    Ok(state.latest_at(key, ts))
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_deadline(deadline)?;
    let state = self.state.borrow();
    let ts = read_ts.unwrap_or(state.clock);
    Ok(key_li.iter().map(|k| state.latest_at(k, ts)).collect())
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<KvPair>> {
    check_deadline(deadline)?;
    if range.limit == 0 {
      if !range.end.is_empty() && range.start > range.end {
        return Err(KvErr::InvalidRange);
      }
      return Ok(Vec::new());
    }
    maybe_yield_before_scan(&self.state).await;
    let out = {
      let mut state = self.state.borrow_mut();
      if range.end.is_empty() || range.start <= range.end {
        state.record_scan(range.limit);
      }
      let ts = read_ts.unwrap_or(state.clock);
      state.scan_at(range, ts)
    };
    maybe_yield_after_scan(&self.state).await;
    out
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<Instant>,
  ) -> KvResult<bool> {
    check_deadline(deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(false);
    }
    maybe_yield_before_scan(&self.state).await;
    let hit_limit = {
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
      let mut count = 0_usize;
      let mut capped = false;
      if range.reverse {
        for (k, ver_li) in bounds.rev() {
          if let Some(val) = ver_li
            .iter()
            .rev()
            .find(|(ver_ts, _)| *ver_ts <= ts)
            .and_then(|(_, v)| v.as_deref())
          {
            out.push_pair(k.as_slice(), val);
            count += 1;
            if count >= range.limit {
              capped = true;
              break;
            }
          }
        }
      } else {
        for (k, ver_li) in bounds {
          if let Some(val) = ver_li
            .iter()
            .rev()
            .find(|(ver_ts, _)| *ver_ts <= ts)
            .and_then(|(_, v)| v.as_deref())
          {
            out.push_pair(k.as_slice(), val);
            count += 1;
            if count >= range.limit {
              capped = true;
              break;
            }
          }
        }
      }
      capped
    };
    maybe_yield_after_scan(&self.state).await;
    Ok(hit_limit)
  }

  async fn write_batch(&self, item_li: &[WriteItem], deadline: Option<Instant>) -> KvResult<HlcTs> {
    check_deadline(deadline)?;
    let mut state = self.state.borrow_mut();
    let head_ts = state.clock;
    for item in item_li {
      state.validate_key(&item.key)?;
      state.check_write_lock(&item.key, None)?;
      state.validate_cond(&item.key, item.cond, head_ts)?;
    }
    let commit_ts = state.next_ts()?;
    state.apply_all(item_li, commit_ts);
    Ok(commit_ts)
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<Instant>,
  ) -> KvResult<u64> {
    check_deadline(deadline)?;
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange);
    }
    if !end.is_empty() && start == end {
      return Ok(0);
    }
    let mut state = self.state.borrow_mut();
    let upper = if end.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(end)
    };
    if state
      .locks
      .range::<[u8], _>((Bound::Included(start), upper))
      .next()
      .is_some()
    {
      return Err(KvErr::KeyLocked);
    }
    let head_ts = state.clock;
    let key_li: Vec<Vec<u8>> = state
      .data
      .range::<[u8], _>((Bound::Included(start), upper))
      .map(|(k, _)| k.clone())
      .collect();
    if key_li.is_empty() {
      return Ok(0);
    }
    let mut removed_live = 0_u64;
    let mut live_key_li = Vec::new();
    for k in key_li {
      if let Some(ver_li) = state.data.remove(&k)
        && latest_from_ver(&ver_li, head_ts).is_some()
      {
        removed_live = removed_live.saturating_add(1);
        live_key_li.push(k);
      }
    }
    if !live_key_li.is_empty() {
      let commit_ts = state.next_ts()?;
      for key in live_key_li {
        state.cdc_log.push(CdcEvent {
          commit_ts,
          op: CdcOp::Delete,
          key,
          val: None,
        });
      }
    }
    Ok(removed_live)
  }

  async fn begin(&self, deadline: Option<Instant>) -> KvResult<Self::Txn> {
    check_deadline(deadline)?;
    let mut state = self.state.borrow_mut();
    let start_ts = state.next_ts()?;
    let txn_id = state.alloc_txn_id();
    Ok(MemKvTxn {
      state: Rc::clone(&self.state),
      txn_id,
      start_ts,
      write_map: BTreeMap::new(),
      held_lock_set: HashSet::new(),
      lock_ts_map: BTreeMap::new(),
    })
  }
}

impl CdcSource for MemKvStore {
  async fn poll_cdc(
    &self,
    after_ts: HlcTs,
    limit: usize,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<CdcEvent>> {
    check_deadline(deadline)?;
    if limit == 0 {
      return Ok(Vec::new());
    }
    let state = self.state.borrow();
    let mut out = Vec::new();
    for ev in &state.cdc_log {
      if ev.commit_ts > after_ts {
        out.push(ev.clone());
        if out.len() >= limit {
          break;
        }
      }
    }
    Ok(out)
  }
}

impl UsageSink for MemKvStore {
  async fn report_usage(&self, usage: TenantUsage, deadline: Option<Instant>) -> KvResult<()> {
    check_deadline(deadline)?;
    self.state.borrow_mut().usage_log.push(usage);
    Ok(())
  }
}
