//! Deterministic in-memory `!Send` implementation of `anydb_kv_spi`.

use std::{cell::RefCell, collections::BTreeMap, ops::Bound, rc::Rc, time::Instant};

use anydb_kv_spi::{
  CdcEvent, CdcOp, CdcSource, CommitMode, CommitRes, HlcTs, KeyRange, KvErr, KvPair, KvResult,
  KvStore, KvTxn, TenantUsage, UsageSink, WriteCond, WriteItem, WriteOp,
};
use smallvec::SmallVec;

/// Default maximum encoded key length enforced by [`MemKvStore`].
pub const MAX_KEY_LEN: usize = 4096;

/// One MVCC version tuple `(commit_ts, optional value)`.
type VerEntry = (HlcTs, Option<Vec<u8>>);

/// Version history of a single key ordered ascending by commit timestamp.
type VerLi = SmallVec<[VerEntry; 4]>;

struct State {
  epoch: u64,
  clock: HlcTs,
  data: BTreeMap<Vec<u8>, VerLi>,
  cdc_log: Vec<CdcEvent>,
  usage_log: Vec<TenantUsage>,
  max_key_len: usize,
  shard_prefix_len: usize,
}

impl State {
  fn next_ts(&mut self) -> HlcTs {
    self.clock.tick(self.clock.physical_ms)
  }

  fn latest_at(&self, key: &[u8], read_ts: HlcTs) -> Option<Vec<u8>> {
    let ver_li = self.data.get(key)?;
    for (ts, val) in ver_li.iter().rev() {
      if *ts <= read_ts {
        return val.clone();
      }
    }
    None
  }

  fn latest_ts(&self, key: &[u8]) -> Option<HlcTs> {
    self.data.get(key).and_then(|v| v.last().map(|(ts, _)| *ts))
  }

  fn scan_at(&self, range: &KeyRange, read_ts: HlcTs) -> KvResult<Vec<KvPair>> {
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

  fn validate_key(&self, key: &[u8]) -> KvResult<()> {
    if key.len() > self.max_key_len {
      return Err(KvErr::KeyTooLarge);
    }
    Ok(())
  }

  fn validate_cond(&self, key: &[u8], cond: WriteCond, at_ts: HlcTs) -> KvResult<()> {
    match cond {
      WriteCond::None => Ok(()),
      WriteCond::IfAbsent => {
        if self.latest_at(key, at_ts).is_some() {
          Err(KvErr::AlreadyExists)
        } else {
          Ok(())
        }
      }
      WriteCond::EpochAtLeast(expected) => {
        if self.epoch < expected {
          Err(KvErr::StaleEpoch {
            expected,
            actual: self.epoch,
          })
        } else {
          Ok(())
        }
      }
    }
  }

  fn commit_mode(&self, item_li: &[WriteItem]) -> CommitMode {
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

  fn apply_all(&mut self, item_li: &[WriteItem], commit_ts: HlcTs) {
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
}

fn shard_slice(key: &[u8], prefix_len: usize) -> &[u8] {
  let end = key.len().min(prefix_len);
  &key[..end]
}

fn latest_from_ver(ver_li: &VerLi, read_ts: HlcTs) -> Option<Vec<u8>> {
  for (ts, val) in ver_li.iter().rev() {
    if *ts <= read_ts {
      return val.clone();
    }
  }
  None
}

/// Checks an optional deadline without reading the wall clock when `None`.
fn check_deadline(deadline: Option<Instant>) -> KvResult<()> {
  if let Some(limit) = deadline
    && Instant::now() >= limit
  {
    return Err(KvErr::LockTimeout);
  }
  Ok(())
}

/// Single-threaded deterministic MVCC store implementing `anydb_kv_spi`.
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
        data: BTreeMap::new(),
        cdc_log: Vec::new(),
        usage_log: Vec::new(),
        max_key_len: MAX_KEY_LEN,
        shard_prefix_len: 1,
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
}

/// Active snapshot-isolated transaction on [`MemKvStore`].
pub struct MemKvTxn {
  state: Rc<RefCell<State>>,
  start_ts: HlcTs,
  write_map: BTreeMap<Vec<u8>, WriteItem>,
}

impl MemKvTxn {
  fn stage(&mut self, key: Vec<u8>, op: WriteOp, cond: WriteCond) -> KvResult<()> {
    self.state.borrow().validate_key(&key)?;
    self
      .write_map
      .insert(key.clone(), WriteItem { key, op, cond });
    Ok(())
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
    // Overlay uncommitted writes on top of the snapshot view for the range.
    let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    {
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
    Ok(out)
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

  async fn commit(self, deadline: Option<Instant>) -> KvResult<CommitRes> {
    check_deadline(deadline)?;
    let mut state = self.state.borrow_mut();
    let item_li: Vec<WriteItem> = self.write_map.into_values().collect();
    if item_li.is_empty() {
      let commit_ts = state.next_ts();
      return Ok(CommitRes {
        commit_ts,
        mode: CommitMode::SingleShard,
      });
    }
    let head_ts = state.clock;
    // Validate write-write conflicts and preconditions atomically before mutating.
    for item in &item_li {
      state.validate_key(&item.key)?;
      if let Some(latest_ts) = state.latest_ts(&item.key)
        && latest_ts > self.start_ts
      {
        return Err(KvErr::Conflict);
      }
      state.validate_cond(&item.key, item.cond, head_ts)?;
    }
    let mode = state.commit_mode(&item_li);
    let commit_ts = state.next_ts();
    state.apply_all(&item_li, commit_ts);
    Ok(CommitRes { commit_ts, mode })
  }

  async fn rollback(self) -> KvResult<()> {
    Ok(())
  }
}

impl KvStore for MemKvStore {
  type Txn = MemKvTxn;

  fn epoch(&self) -> u64 {
    self.state.borrow().epoch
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
    let state = self.state.borrow();
    let ts = read_ts.unwrap_or(state.clock);
    state.scan_at(range, ts)
  }

  async fn write_batch(&self, item_li: &[WriteItem], deadline: Option<Instant>) -> KvResult<HlcTs> {
    check_deadline(deadline)?;
    let mut state = self.state.borrow_mut();
    let head_ts = state.clock;
    for item in item_li {
      state.validate_key(&item.key)?;
      state.validate_cond(&item.key, item.cond, head_ts)?;
    }
    let commit_ts = state.next_ts();
    state.apply_all(item_li, commit_ts);
    Ok(commit_ts)
  }

  async fn begin(&self, deadline: Option<Instant>) -> KvResult<Self::Txn> {
    check_deadline(deadline)?;
    let start_ts = self.state.borrow_mut().next_ts();
    Ok(MemKvTxn {
      state: Rc::clone(&self.state),
      start_ts,
      write_map: BTreeMap::new(),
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
