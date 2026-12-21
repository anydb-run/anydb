//! `KvStore` and `KvTxn` implementations with single-shard fast path and cross-shard 2PC.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  rc::Rc,
  time::Instant,
};

use anydb_cluster_hash::bucket_in;
use anydb_cluster_hlc::{HlcClock, SysWallClock, WallClock};
use anydb_kv_format::WalOp;
use anydb_kv_lsm::{LsmEngine, LsmErr};
use anydb_kv_spi::{
  CommitMode, CommitRes, HlcTs, KeyRange, KvErr, KvPair, KvResult, KvStore, KvTxn, WriteCond,
  WriteItem, WriteOp,
};
use anydb_obj_api::ObjStore;
use ihash::{HashMap, HashMapExt};

use crate::mvcc::{
  decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_mvcc_val, encode_user_end,
  encode_user_prefix,
};

#[derive(Debug, Clone)]
struct TxnLock {
  txn_id: u64,
  primary: Vec<u8>,
}

type LockTable = HashMap<Vec<u8>, TxnLock>;

struct Shared<O, C: WallClock> {
  clock: HlcClock<C>,
  shard_li: Vec<LsmEngine<O>>,
  lock_map: RefCell<LockTable>,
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
        lock_map: RefCell::new(HashMap::new()),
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

  /// Returns how many keys currently hold active 2PC prewrite locks.
  pub fn active_lock_cnt(&self) -> usize {
    self.shared.lock_map.borrow().len()
  }

  /// Returns the primary key recorded on an active 2PC prewrite lock, if any.
  pub fn lock_primary(&self, key: &[u8]) -> Option<Vec<u8>> {
    self
      .shared
      .lock_map
      .borrow()
      .get(key)
      .map(|lock| lock.primary.clone())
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

  async fn scan_at(&self, range: &KeyRange, read_ts: HlcTs) -> KvResult<Vec<KvPair>> {
    if range.limit == 0 {
      return Ok(Vec::new());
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

    let mut out = Vec::new();
    if range.reverse {
      for (k, v) in latest_map.into_iter().rev() {
        if let Some(val) = v {
          out.push(KvPair { key: k, val });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    } else {
      for (k, v) in latest_map {
        if let Some(val) = v {
          out.push(KvPair { key: k, val });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    }
    Ok(out)
  }

  fn check_cond(
    &self,
    cond: WriteCond,
    latest_val: Option<&[u8]>,
  ) -> KvResult<()> {
    match cond {
      WriteCond::None => Ok(()),
      WriteCond::IfAbsent => {
        if latest_val.is_some() {
          Err(KvErr::AlreadyExists)
        } else {
          Ok(())
        }
      }
      WriteCond::EpochAtLeast(expected) => {
        if self.shared.epoch < expected {
          Err(KvErr::StaleEpoch {
            expected,
            actual: self.shared.epoch,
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

  fn epoch(&self) -> u64 {
    self.shared.epoch
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    _deadline: Option<Instant>,
  ) -> KvResult<Option<Vec<u8>>> {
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
    _deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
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
    _deadline: Option<Instant>,
  ) -> KvResult<Vec<KvPair>> {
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

  async fn write_batch(
    &self,
    item_li: &[WriteItem],
    deadline: Option<Instant>,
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

  async fn begin(&self, _deadline: Option<Instant>) -> KvResult<Self::Txn> {
    let start_ts = self
      .shared
      .clock
      .now()
      .map_err(|e| KvErr::Internal(e.to_string().into()))?;
    let txn_id = self.shared.next_txn_id.get();
    self.shared.next_txn_id.set(txn_id.saturating_add(1));
    Ok(LsmKvTxn {
      store: self.clone(),
      txn_id,
      start_ts,
      buf: BTreeMap::new(),
    })
  }
}

type ShardBatchMap = BTreeMap<usize, Vec<(Vec<u8>, BufferedWrite)>>;

#[derive(Debug, Clone)]
struct BufferedWrite {
  op: WriteOp,
  cond: WriteCond,
}

/// Active `!Send` MVCC transaction supporting single-shard fast path and 2PC.
pub struct LsmKvTxn<O, C: WallClock = SysWallClock> {
  store: LsmKvStore<O, C>,
  txn_id: u64,
  start_ts: HlcTs,
  buf: BTreeMap<Vec<u8>, BufferedWrite>,
}

impl<O: ObjStore, C: WallClock> KvTxn for LsmKvTxn<O, C> {
  fn start_ts(&self) -> HlcTs {
    self.start_ts
  }

  async fn get(&self, key: &[u8], _deadline: Option<Instant>) -> KvResult<Option<Vec<u8>>> {
    if let Some(staged) = self.buf.get(key) {
      return Ok(match &staged.op {
        WriteOp::Put(val) => Some(val.clone()),
        WriteOp::Delete => None,
      });
    }
    self.store.get_at(key, self.start_ts).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      out.push(self.get(key, deadline).await?);
    }
    Ok(out)
  }

  async fn scan(&self, range: &KeyRange, _deadline: Option<Instant>) -> KvResult<Vec<KvPair>> {
    if range.limit == 0 {
      return Ok(Vec::new());
    }
    // Fetch unbounded slice when merging local write buffer so limit stays accurate.
    let mut base_range = range.clone();
    base_range.limit = usize::MAX;
    let base_rows = self.store.scan_at(&base_range, self.start_ts).await?;
    let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for pair in base_rows {
      merged.insert(pair.key, Some(pair.val));
    }
    for (k, w) in &self.buf {
      if k.as_slice() < range.start.as_slice() {
        continue;
      }
      if !range.end.is_empty() && k.as_slice() >= range.end.as_slice() {
        continue;
      }
      match &w.op {
        WriteOp::Put(val) => {
          merged.insert(k.clone(), Some(val.clone()));
        }
        WriteOp::Delete => {
          merged.insert(k.clone(), None);
        }
      }
    }
    let mut out = Vec::new();
    if range.reverse {
      for (k, v) in merged.into_iter().rev() {
        if let Some(val) = v {
          out.push(KvPair { key: k, val });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    } else {
      for (k, v) in merged {
        if let Some(val) = v {
          out.push(KvPair { key: k, val });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    }
    Ok(out)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.put_cond(key, val, WriteCond::None)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    self.buf.insert(
      key,
      BufferedWrite {
        op: WriteOp::Put(val),
        cond,
      },
    );
    Ok(())
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.delete_cond(key, WriteCond::None)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    self.buf.insert(
      key,
      BufferedWrite {
        op: WriteOp::Delete,
        cond,
      },
    );
    Ok(())
  }

  async fn commit(self, _deadline: Option<Instant>) -> KvResult<CommitRes> {
    if self.buf.is_empty() {
      return Ok(CommitRes {
        commit_ts: self.start_ts,
        mode: CommitMode::SingleShard,
      });
    }

    // Partition mutations by target virtual shard.
    let mut shard_batch_map = ShardBatchMap::new();
    for (k, w) in self.buf {
      let shard_idx = self.store.shard_for(&k)?;
      shard_batch_map.entry(shard_idx).or_default().push((k, w));
    }
    let is_single = shard_batch_map.len() == 1;
    let primary_key = shard_batch_map
      .values()
      .next()
      .and_then(|li| li.first())
      .map(|(k, _)| k.clone())
      .unwrap_or_default();

    // Phase 1: prewrite validation + lock acquisition across all participating shards.
    let mut locked_key_li: Vec<Vec<u8>> = Vec::new();
    for items in shard_batch_map.values() {
      for (k, w) in items {
        let locked_by_other = self
          .store
          .shared
          .lock_map
          .borrow()
          .get(k)
          .is_some_and(|l| l.txn_id != self.txn_id);
        if locked_by_other {
          release_locks(&self.store.shared.lock_map, &locked_key_li);
          return Err(KvErr::Conflict);
        }
        let latest = match self.store.latest_version(k).await {
          Ok(v) => v,
          Err(err) => {
            release_locks(&self.store.shared.lock_map, &locked_key_li);
            return Err(err);
          }
        };
        if let Some((latest_ts, _)) = &latest
          && *latest_ts > self.start_ts
        {
          release_locks(&self.store.shared.lock_map, &locked_key_li);
          return Err(KvErr::Conflict);
        }
        let latest_val = latest.as_ref().and_then(|(_, v)| v.as_deref());
        if let Err(err) = self.store.check_cond(w.cond, latest_val) {
          release_locks(&self.store.shared.lock_map, &locked_key_li);
          return Err(err);
        }
        if !is_single {
          self.store.shared.lock_map.borrow_mut().insert(
            k.clone(),
            TxnLock {
              txn_id: self.txn_id,
              primary: primary_key.clone(),
            },
          );
          locked_key_li.push(k.clone());
        }
      }
    }

    // Phase 2: commit with newly minted monotonic HLC timestamp.
    let commit_ts = match self.store.shared.clock.now() {
      Ok(ts) => ts,
      Err(err) => {
        release_locks(&self.store.shared.lock_map, &locked_key_li);
        return Err(KvErr::Internal(err.to_string().into()));
      }
    };
    for (shard_idx, items) in shard_batch_map {
      let op_li: Vec<WalOp> = items
        .into_iter()
        .map(|(k, w)| WalOp::put(encode_mvcc_key(&k, commit_ts), encode_mvcc_val(&w.op)))
        .collect();
      if let Err(err) = self.store.shared.shard_li[shard_idx]
        .write_batch(op_li, None)
        .await
      {
        release_locks(&self.store.shared.lock_map, &locked_key_li);
        return Err(map_lsm_err(err));
      }
    }
    release_locks(&self.store.shared.lock_map, &locked_key_li);

    Ok(CommitRes {
      commit_ts,
      mode: if is_single {
        CommitMode::SingleShard
      } else {
        CommitMode::CrossShard2pc
      },
    })
  }

  async fn rollback(self) -> KvResult<()> {
    Ok(())
  }
}

fn release_locks(lock_map: &RefCell<LockTable>, key_li: &[Vec<u8>]) {
  let mut guard = lock_map.borrow_mut();
  for k in key_li {
    guard.remove(k);
  }
}

fn map_lsm_err(err: LsmErr) -> KvErr {
  match err {
    LsmErr::Fenced { expected, actual } => KvErr::StaleEpoch {
      expected: expected.0,
      actual: actual.0,
    },
    other => KvErr::Internal(other.to_string().into()),
  }
}
