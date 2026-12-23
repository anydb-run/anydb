//! `KvStore` implementation with single-shard fast path and cross-shard 2PC.

mod lock_mgr;
mod txn;

use core::iter::empty;
use std::{cell::Cell, collections::BTreeMap, rc::Rc, time::{Duration, Instant}};

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmEngine, LsmErr};
use anydb_spi_kv::{
  KeyRange, KeyVersion, KvBatch, KvBatchPushErr, KvErr, KvPair, KvResult, KvStore, KvTxn,
  ScanStatus, ScanStop, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, colocation_shard_slice};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcClock, HlcTs, WallClock};
use lock_mgr::LockMgr;
use memento_hash::bucket_in;
type MvccEntry = (HlcTs, Option<Vec<u8>>);
type LatestOptIter = Box<dyn Iterator<Item = (Vec<u8>, Option<Vec<u8>>)>>;

pub use txn::LsmKvTxn;

use crate::mvcc::{
  decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_mvcc_val, encode_user_end,
  encode_user_prefix,
};

/// Default maximum encoded key length enforced by [`LsmKvStore`].
pub const MAX_KEY_LEN: usize = 4096;

struct Shared<O, C: WallClock, D: FsExtDriver> {
  clock: HlcClock<C>,
  shard_li: Vec<LsmEngine<O, D>>,
  lock_mgr: LockMgr,
  next_txn_id: Cell<u64>,
  owner: Cell<NodeId>,
  max_key_len: usize,
  epoch: u64,
}

/// Multi-shard MVCC KV store backed by [`LsmEngine`] and [`HlcClock`].
pub struct LsmKvStore<O, C: WallClock, D: FsExtDriver> {
  shared: Rc<Shared<O, C, D>>,
}

impl<O, C: WallClock, D: FsExtDriver> Clone for LsmKvStore<O, C, D> {
  fn clone(&self) -> Self {
    Self {
      shared: Rc::clone(&self.shared),
    }
  }
}

impl<O: ObjStore, C: WallClock, D: FsExtDriver> LsmKvStore<O, C, D> {
  /// Constructs a KV store routing keys across `shard_li` using deterministic hashing.
  pub fn new(clock: HlcClock<C>, shard_li: Vec<LsmEngine<O, D>>, epoch: u64) -> KvResult<Self> {
    if shard_li.is_empty() {
      return Err(KvErr::Internal(Box::from("shard_li cannot be empty")));
    }
    Ok(Self {
      shared: Rc::new(Shared {
        clock,
        shard_li,
        lock_mgr: LockMgr::new(),
        next_txn_id: Cell::new(1),
        owner: Cell::new(NodeId::new(1)),
        max_key_len: MAX_KEY_LEN,
        epoch,
      }),
    })
  }

  /// Overrides the lease owner identifier reported in [`ShardFence`].
  pub fn set_owner(&self, owner: NodeId) {
    self.shared.owner.set(owner);
  }

  /// Overrides the maximum allowed user key length in bytes.
  pub fn with_max_key_len(self, max_key_len: usize) -> KvResult<Self> {
    let mut inner = Rc::try_unwrap(self.shared)
      .map_err(|_| KvErr::Internal(Box::from("cannot reconfigure shared store")))?;
    inner.max_key_len = max_key_len;
    Ok(Self {
      shared: Rc::new(inner),
    })
  }

  pub(super) fn validate_key(&self, key: &[u8]) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    if key.len() > self.shared.max_key_len {
      return Err(KvErr::KeyTooLarge);
    }
    Ok(())
  }

  pub(super) fn verify_fence_li<I>(
    &self,
    touched_shards: I,
    fence_li: &[ShardFence],
  ) -> KvResult<()>
  where
    I: IntoIterator<Item = usize>,
  {
    let auth_owner = self.shared.owner.get();
    if fence_li.is_empty() {
      let fallback_epoch = self
        .shared
        .shard_li
        .first()
        .map_or(Epoch::new(self.shared.epoch), LsmEngine::epoch);
      return Err(KvErr::StaleEpoch {
        expected: fallback_epoch,
        actual: Epoch::new(0),
      });
    }
    for f in fence_li {
      if let Some(eng) = self
        .shared
        .shard_li
        .iter()
        .find(|e| ShardId::new(e.shard_id()) == f.shard)
      {
        if f.epoch != eng.epoch() {
          return Err(KvErr::StaleEpoch {
            expected: eng.epoch(),
            actual: f.epoch,
          });
        }
        if f.owner != auth_owner {
          return Err(KvErr::NotOwner {
            expected: auth_owner,
            actual: f.owner,
          });
        }
      }
    }
    for shard_idx in touched_shards {
      let eng = &self.shared.shard_li[shard_idx];
      let target = ShardId::new(eng.shard_id());
      let Some(f) = fence_li.iter().find(|f| f.shard == target) else {
        return Err(KvErr::StaleEpoch {
          expected: eng.epoch(),
          actual: Epoch::new(0),
        });
      };
      if f.epoch != eng.epoch() {
        return Err(KvErr::StaleEpoch {
          expected: eng.epoch(),
          actual: f.epoch,
        });
      }
      if f.owner != auth_owner {
        return Err(KvErr::NotOwner {
          expected: auth_owner,
          actual: f.owner,
        });
      }
    }
    Ok(())
  }

  /// Resolves the virtual shard index owning `key`.
  pub fn shard_for(&self, key: &[u8]) -> KvResult<usize> {
    let route_key = colocation_shard_slice(key)
      .map_err(|e| KvErr::Internal(e.to_string().into()))?;
    let n = u32::try_from(self.shared.shard_li.len())
      .map_err(|_| KvErr::Internal(Box::from("shard count overflow")))?;
    let idx = bucket_in(route_key, n).map_err(|e| KvErr::Internal(e.to_string().into()))?;
    Ok(idx as usize)
  }

  /// Exposes a shard engine reference (for tests, flush, or compaction triggers).
  pub fn shard(&self, idx: usize) -> Option<&LsmEngine<O, D>> {
    self.shared.shard_li.get(idx)
  }

  /// Returns how many keys currently hold active 2PC or pessimistic locks.
  pub fn active_lock_cnt(&self) -> usize {
    self.shared.lock_mgr.active_lock_cnt()
  }

  /// Returns the total number of queued lock waiters across all keys.
  pub fn active_waiter_cnt(&self) -> usize {
    self.shared.lock_mgr.active_waiter_cnt()
  }

  /// Returns the number of queued lock waiters blocked specifically on `key`.
  pub fn waiter_cnt_on(&self, key: &[u8]) -> usize {
    self.shared.lock_mgr.waiter_cnt_on(key)
  }

  /// Returns the primary key recorded on an active 2PC or pessimistic lock, if any.
  pub fn lock_primary(&self, key: &[u8]) -> Option<Vec<u8>> {
    self.shared.lock_mgr.lock_primary(key)
  }

  async fn latest_version(&self, key: &[u8]) -> KvResult<Option<(HlcTs, Option<Vec<u8>>)>> {
    let shard_idx = self.shard_for(key)?;
    let start = encode_user_prefix(key);
    let end = encode_user_end(key);
    let rows = self.shared.shard_li[shard_idx]
      .scan(&start, &end, false, 1)
      .await
      .map_err(map_lsm_err)?;
    let Some((raw_k, raw_v)) = rows.into_iter().next() else {
      return Ok(None);
    };
    let (_, ts) =
      decode_mvcc_key(&raw_k).ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
    let val = decode_mvcc_val(&raw_v)
      .ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc val")))?
      .map(<[u8]>::to_vec);
    Ok(Some((ts, val)))
  }

  async fn get_versioned_at(&self, key: &[u8], read_ts: HlcTs) -> KvResult<Option<VersionedVal>> {
    let shard_idx = self.shard_for(key)?;
    let start = encode_mvcc_key(key, read_ts);
    let end = encode_user_end(key);
    let rows = self.shared.shard_li[shard_idx]
      .scan(&start, &end, false, 1)
      .await
      .map_err(map_lsm_err)?;
    let Some((raw_k, raw_v)) = rows.into_iter().next() else {
      return Ok(None);
    };
    let (_, ver_ts) =
      decode_mvcc_key(&raw_k).ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
    match decode_mvcc_val(&raw_v) {
      Some(Some(val)) => Ok(KeyVersion::from_hlc(ver_ts).map(|version| VersionedVal {
        val: val.to_vec(),
        version,
      })),
      Some(None) => Ok(None),
      None => Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
    }
  }

  async fn get_at(&self, key: &[u8], read_ts: HlcTs) -> KvResult<Option<Vec<u8>>> {
    self
      .get_versioned_at(key, read_ts)
      .await
      .map(|opt| opt.map(|v| v.val))
  }

  async fn scan_latest_map(
    &self,
    range: &KeyRange,
    read_ts: HlcTs,
  ) -> KvResult<BTreeMap<Vec<u8>, Option<Vec<u8>>>> {
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(BTreeMap::new());
    }
    let start_enc = encode_user_prefix(&range.start);
    let end_enc = if range.end.is_empty() {
      Vec::new()
    } else {
      encode_user_prefix(&range.end)
    };
    let mut latest_map: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for shard in &self.shared.shard_li {
      let rows = shard
        .scan(&start_enc, &end_enc, false, usize::MAX)
        .await
        .map_err(map_lsm_err)?;
      for (raw_k, raw_v) in rows {
        let Some((user_k, ts)) = decode_mvcc_key(&raw_k) else {
          continue;
        };
        if ts > read_ts {
          continue;
        }
        if !range.end.is_empty() && user_k.as_slice() >= range.end.as_slice() {
          continue;
        }
        if user_k.as_slice() < range.start.as_slice() {
          continue;
        }
        let val = decode_mvcc_val(&raw_v)
          .ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc val")))?
          .map(<[u8]>::to_vec);
        // Keys arrive newest-ts first per user_k, so keep the first visible version.
        latest_map.entry(user_k).or_insert(val);
      }
    }
    Ok(latest_map)
  }

  async fn scan_at(&self, range: &KeyRange, read_ts: HlcTs) -> KvResult<Vec<KvPair>> {
    let latest_map = self.scan_latest_map(range, read_ts).await?;
    Ok(emit_pair_li(latest_map, range.reverse, range.limit))
  }

  async fn scan_into_at(
    &self,
    range: &KeyRange,
    read_ts: HlcTs,
    out: &mut KvBatch,
  ) -> KvResult<ScanStatus> {
    out.clear();
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(ScanStatus::Exhausted);
    }
    let latest_map = self.scan_latest_map(range, read_ts).await?;
    emit_into_batch(latest_map, range.reverse, range.limit, out)
  }

  fn check_cond(&self, cond: WriteCond, latest: Option<&MvccEntry>) -> KvResult<()> {
    match cond {
      WriteCond::None => Ok(()),
      WriteCond::IfAbsent => {
        if matches!(latest, Some((_, Some(_)))) {
          Err(KvErr::AlreadyExists)
        } else {
          Ok(())
        }
      }
      WriteCond::IfPresent => {
        if matches!(latest, Some((_, Some(_)))) {
          Ok(())
        } else {
          Err(KvErr::KeyNotFound)
        }
      }
      WriteCond::IfVersion(expected) => match latest {
        Some((ts, Some(_))) if KeyVersion::from_hlc(*ts) == Some(expected) => Ok(()),
        _ => Err(KvErr::VersionMismatch),
      },
    }
  }

  async fn delete_range_inner(
    &self,
    start: &[u8],
    end: &[u8],
    fence_li: Option<&[ShardFence]>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    check_deadline(deadline)?;
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange);
    }
    if let Some(fences) = fence_li {
      self.verify_fence_li(empty::<usize>(), fences)?;
    }
    if !end.is_empty() && start == end {
      return Ok(0);
    }
    if self.shared.lock_mgr.has_lock_in_range(start, end) {
      return Err(KvErr::KeyLocked);
    }
    let read_ts = self
      .shared
      .clock
      .now()
      .map_err(|e| KvErr::Internal(e.to_string().into()))?;
    let pair_li = self
      .scan_at(&KeyRange::forward(start, end, usize::MAX), read_ts)
      .await?;
    if pair_li.is_empty() {
      return Ok(0);
    }

    let sorted_keys: Vec<Vec<u8>> = pair_li.iter().map(|p| p.key.clone()).collect();
    let del_txn_id = self.shared.next_txn_id.get();
    self.shared.next_txn_id.set(del_txn_id.saturating_add(1));
    let _lock_guard = DeleteRangeLockGuard {
      mgr: &self.shared.lock_mgr,
      txn_id: del_txn_id,
    };
    self.shared.lock_mgr.try_reserve_exclusive_sorted(
      del_txn_id,
      &sorted_keys,
      &sorted_keys[0],
    )?;

    // Re-verify under exclusive locks that no concurrent writer committed over these keys.
    for key in &sorted_keys {
      if let Some((latest_ts, _)) = self.latest_version(key).await?
        && latest_ts > read_ts
      {
        return Err(KvErr::Conflict);
      }
    }

    let commit_ts = self
      .shared
      .clock
      .now()
      .map_err(|e| KvErr::Internal(e.to_string().into()))?;
    let count = u64::try_from(pair_li.len())
      .map_err(|_| KvErr::Internal(Box::from("delete_range pair count overflow")))?;
    let mut shard_batch_map: BTreeMap<usize, Vec<WalOp>> = BTreeMap::new();
    for pair in pair_li {
      let shard_idx = self.shard_for(&pair.key)?;
      shard_batch_map
        .entry(shard_idx)
        .or_default()
        .push(WalOp::put(
          encode_mvcc_key(&pair.key, commit_ts),
          encode_mvcc_val(&WriteOp::Delete),
        ));
    }
    if let Some(fences) = fence_li {
      self.verify_fence_li(shard_batch_map.keys().copied(), fences)?;
    }
    for (shard_idx, op_li) in shard_batch_map {
      self.shared.shard_li[shard_idx]
        .write_batch(op_li, Some(DurabilityMode::SyncWal))
        .await
        .map_err(map_lsm_err)?;
    }
    Ok(count)
  }
}

struct DeleteRangeLockGuard<'a> {
  mgr: &'a LockMgr,
  txn_id: u64,
}

impl Drop for DeleteRangeLockGuard<'_> {
  fn drop(&mut self) {
    self.mgr.release_txn_all(self.txn_id);
  }
}

impl<O: ObjStore, C: WallClock, D: FsExtDriver> KvStore for LsmKvStore<O, C, D> {
  type Txn = LsmKvTxn<O, C, D>;

  fn epoch(&self) -> Epoch {
    Epoch::new(self.shared.epoch)
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    if key.len() > self.shared.max_key_len {
      return Err(KvErr::KeyTooLarge);
    }
    let shard_idx = self.shard_for(key)?;
    let engine = &self.shared.shard_li[shard_idx];
    Ok(ShardFence::new(
      ShardId::new(engine.shard_id()),
      self.shared.owner.get(),
      engine.epoch(),
    ))
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    check_deadline(deadline)?;
    let ts = match read_ts {
      Some(t) => t,
      None => self
        .shared
        .clock
        .now()
        .map_err(|e| KvErr::Internal(e.to_string().into()))?,
    };
    self.get_at(key, ts).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    check_deadline(deadline)?;
    let ts = match read_ts {
      Some(t) => t,
      None => self
        .shared
        .clock
        .now()
        .map_err(|e| KvErr::Internal(e.to_string().into()))?,
    };
    self.get_versioned_at(key, ts).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_deadline(deadline)?;
    let ts = match read_ts {
      Some(t) => t,
      None => self
        .shared
        .clock
        .now()
        .map_err(|e| KvErr::Internal(e.to_string().into()))?,
    };
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      out.push(self.get_at(key, ts).await?);
    }
    Ok(out)
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    check_deadline(deadline)?;
    let ts = match read_ts {
      Some(t) => t,
      None => self
        .shared
        .clock
        .now()
        .map_err(|e| KvErr::Internal(e.to_string().into()))?,
    };
    self.scan_at(range, ts).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    out.clear();
    check_deadline(deadline)?;
    let ts = match read_ts {
      Some(t) => t,
      None => self
        .shared
        .clock
        .now()
        .map_err(|e| KvErr::Internal(e.to_string().into()))?,
    };
    self.scan_into_at(range, ts, out).await
  }

  async fn write_batch(
    &self,
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let mut txn = self.begin(deadline).await?;
    for item in item_li {
      match &item.op {
        WriteOp::Put(val) => txn.put_cond(item.key.clone(), val.clone(), item.cond)?,
        WriteOp::Delete => txn.delete_cond(item.key.clone(), item.cond)?,
      }
    }
    let res = txn.commit(deadline).await?;
    Ok(res.commit_ts)
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let mut txn = self.begin(deadline).await?;
    for item in item_li {
      match &item.op {
        WriteOp::Put(val) => txn.put_cond(item.key.clone(), val.clone(), item.cond)?,
        WriteOp::Delete => txn.delete_cond(item.key.clone(), item.cond)?,
      }
    }
    let res = txn.commit_fenced(fence_li, deadline).await?;
    Ok(res.commit_ts)
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.delete_range_inner(start, end, None, deadline).await
  }

  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .delete_range_inner(start, end, Some(fence_li), deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    check_deadline(deadline)?;
    let start_ts = self
      .shared
      .clock
      .now()
      .map_err(|e| KvErr::Internal(e.to_string().into()))?;
    let txn_id = self.shared.next_txn_id.get();
    self.shared.next_txn_id.set(txn_id.saturating_add(1));
    Ok(LsmKvTxn::new(self.clone(), txn_id, start_ts))
  }
}

fn emit_pair_li(
  map: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
  reverse: bool,
  limit: usize,
) -> Vec<KvPair> {
  if limit == 0 {
    return Vec::new();
  }
  let mut out = Vec::new();
  if reverse {
    for (k, v) in map.into_iter().rev() {
      if let Some(val) = v {
        out.push(KvPair { key: k, val });
        if out.len() >= limit {
          break;
        }
      }
    }
  } else {
    for (k, v) in map {
      if let Some(val) = v {
        out.push(KvPair { key: k, val });
        if out.len() >= limit {
          break;
        }
      }
    }
  }
  out
}

fn emit_into_batch(
  map: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
  reverse: bool,
  limit: usize,
  out: &mut KvBatch,
) -> KvResult<ScanStatus> {
  if limit == 0 {
    return Ok(ScanStatus::Exhausted);
  }
  let mut pushed = 0_usize;
  let iter: LatestOptIter = if reverse {
    Box::new(map.into_iter().rev())
  } else {
    Box::new(map.into_iter())
  };
  for (k, v) in iter {
    if let Some(val) = v {
      if pushed >= limit {
        return Ok(ScanStatus::More(ScanStop::Limit));
      }
      match out.try_push_pair(&k, &val) {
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
  }
  Ok(ScanStatus::Exhausted)
}

pub(super) fn check_deadline(deadline: Option<DeadlineMs>) -> KvResult<()> {
  if let Some(limit) = deadline {
    if limit.get() == 0 {
      return Err(KvErr::LockTimeout);
    }
    if let Ok(now) = hio_exec::try_now_ms()
      && now >= limit.get()
    {
      return Err(KvErr::LockTimeout);
    }
  }
  Ok(())
}

pub(super) fn deadline_to_instant(deadline: Option<DeadlineMs>) -> KvResult<Option<Instant>> {
  let Some(limit) = deadline else {
    return Ok(None);
  };
  if limit.get() == 0 {
    return Err(KvErr::LockTimeout);
  }
  let rem = if let Ok(now) = hio_exec::try_now_ms() {
    limit.get().saturating_sub(now)
  } else {
    limit.get()
  };
  if rem == 0 {
    return Err(KvErr::LockTimeout);
  }
  Ok(Some(Instant::now() + Duration::from_millis(rem)))
}

fn map_lsm_err(err: LsmErr) -> KvErr {
  match err {
    LsmErr::Fenced { expected, actual } => KvErr::StaleEpoch {
      expected,
      actual,
    },
    other => KvErr::Internal(other.to_string().into()),
  }
}
