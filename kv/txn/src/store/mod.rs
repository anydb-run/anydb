//! `KvStore` implementation with single-shard fast path and cross-shard 2PC.

mod lock_mgr;
mod txn;

use std::{cell::Cell, collections::BTreeMap, rc::Rc, time::Instant};

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{LsmEngine, LsmErr};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::ObjStore;
use hlc_clock::{HlcClock, HlcTs, SysWallClock, WallClock};
use lock_mgr::LockMgr;
use memento_hash::bucket_in;
pub use txn::LsmKvTxn;

use crate::mvcc::{
  decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_mvcc_val, encode_user_end,
  encode_user_prefix,
};

struct Shared<O, C: WallClock> {
  clock: HlcClock<C>,
  shard_li: Vec<LsmEngine<O>>,
  lock_mgr: LockMgr,
  next_txn_id: Cell<u64>,
  epoch: u64,
}

/// Multi-shard MVCC KV store backed by [`LsmEngine`] and [`HlcClock`].
pub struct LsmKvStore<O, C: WallClock = SysWallClock> {
  shared: Rc<Shared<O, C>>,
}

impl<O, C: WallClock> Clone for LsmKvStore<O, C> {
  fn clone(&self) -> Self {
    Self {
      shared: Rc::clone(&self.shared),
    }
  }
}

impl<O: ObjStore, C: WallClock> LsmKvStore<O, C> {
  /// Constructs a KV store routing keys across `shard_li` using deterministic hashing.
  pub fn new(clock: HlcClock<C>, shard_li: Vec<LsmEngine<O>>, epoch: u64) -> KvResult<Self> {
    if shard_li.is_empty() {
      return Err(KvErr::Internal(Box::from("shard_li cannot be empty")));
    }
    Ok(Self {
      shared: Rc::new(Shared {
        clock,
        shard_li,
        lock_mgr: LockMgr::new(),
        next_txn_id: Cell::new(1),
        epoch,
      }),
    })
  }

  /// Resolves the virtual shard index owning `key`.
  pub fn shard_for(&self, key: &[u8]) -> KvResult<usize> {
    let n = u32::try_from(self.shared.shard_li.len())
      .map_err(|_| KvErr::Internal(Box::from("shard count overflow")))?;
    let idx = bucket_in(key, n).map_err(|e| KvErr::Internal(e.to_string().into()))?;
    Ok(idx as usize)
  }

  /// Exposes a shard engine reference (for tests, flush, or compaction triggers).
  pub fn shard(&self, idx: usize) -> Option<&LsmEngine<O>> {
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

  async fn get_at(&self, key: &[u8], read_ts: HlcTs) -> KvResult<Option<Vec<u8>>> {
    let shard_idx = self.shard_for(key)?;
    let start = encode_mvcc_key(key, read_ts);
    let end = encode_user_end(key);
    let rows = self.shared.shard_li[shard_idx]
      .scan(&start, &end, false, 1)
      .await
      .map_err(map_lsm_err)?;
    let Some((_, raw_v)) = rows.into_iter().next() else {
      return Ok(None);
    };
    match decode_mvcc_val(&raw_v) {
      Some(Some(val)) => Ok(Some(val.to_vec())),
      Some(None) => Ok(None),
      None => Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
    }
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
  ) -> KvResult<bool> {
    let latest_map = self.scan_latest_map(range, read_ts).await?;
    Ok(emit_into_batch(latest_map, range.reverse, range.limit, out))
  }

  fn check_cond(&self, cond: WriteCond, latest_val: Option<&[u8]>) -> KvResult<()> {
    match cond {
      WriteCond::None => Ok(()),
      WriteCond::IfAbsent => {
        if latest_val.is_some() {
          Err(KvErr::AlreadyExists)
        } else {
          Ok(())
        }
      }
      WriteCond::IfPresent => {
        if latest_val.is_none() {
          Err(KvErr::KeyNotFound)
        } else {
          Ok(())
        }
      }
      WriteCond::EpochAtLeast(expected) => {
        if self.shared.epoch < expected.get() {
          Err(KvErr::StaleEpoch {
            expected,
            actual: anydb_spi_type::Epoch::new(self.shared.epoch),
          })
        } else {
          Ok(())
        }
      }
    }
  }
}

impl<O: ObjStore, C: WallClock> KvStore for LsmKvStore<O, C> {
  type Txn = LsmKvTxn<O, C>;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    anydb_spi_type::Epoch::new(self.shared.epoch)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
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

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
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
    deadline: Option<Instant>,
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
    deadline: Option<Instant>,
  ) -> KvResult<bool> {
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

  async fn write_batch(&self, item_li: &[WriteItem], deadline: Option<Instant>) -> KvResult<HlcTs> {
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
    let commit_ts = self
      .shared
      .clock
      .now()
      .map_err(|e| KvErr::Internal(e.to_string().into()))?;
    let count = u64::try_from(pair_li.len()).unwrap_or(u64::MAX);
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
    for (shard_idx, op_li) in shard_batch_map {
      self.shared.shard_li[shard_idx]
        .write_batch(op_li, None)
        .await
        .map_err(map_lsm_err)?;
    }
    Ok(count)
  }

  async fn begin(&self, deadline: Option<Instant>) -> KvResult<Self::Txn> {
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
) -> bool {
  if limit == 0 {
    return false;
  }
  let mut pushed = 0_usize;
  let mut push_one = |k: &[u8], v: Option<Vec<u8>>| {
    if let Some(val) = v {
      out.push_pair(k, &val);
      pushed += 1;
      return pushed >= limit;
    }
    false
  };
  if reverse {
    for (k, v) in map.into_iter().rev() {
      if push_one(&k, v) {
        return true;
      }
    }
  } else {
    for (k, v) in map {
      if push_one(&k, v) {
        return true;
      }
    }
  }
  false
}

fn check_deadline(deadline: Option<Instant>) -> KvResult<()> {
  if let Some(limit) = deadline
    && Instant::now() >= limit
  {
    return Err(KvErr::LockTimeout);
  }
  Ok(())
}

fn map_lsm_err(err: LsmErr) -> KvErr {
  match err {
    LsmErr::Fenced { expected, actual } => KvErr::StaleEpoch {
      expected: anydb_spi_type::Epoch::new(expected.0),
      actual: anydb_spi_type::Epoch::new(actual.0),
    },
    other => KvErr::Internal(other.to_string().into()),
  }
}
