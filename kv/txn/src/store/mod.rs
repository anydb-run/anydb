//! `KvStore` implementation with single-shard fast path and cross-shard 2PC.

mod intent;
mod lock_mgr;
mod txn;
mod util;

use core::iter::empty;
use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  rc::Rc,
};

use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcPage, CdcSource, KeyRange, KeyVersion, KvBatch, KvErr, KvPair, KvResult,
  KvStore, KvTxn, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, colocation_shard_slice};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcClock, HlcTs, WallClock};
pub(crate) use intent::acquire_txn_gate;
pub use intent::{GatePermit, acquire_key_gate_li};
use intent::join_concurrent;
use lock_mgr::LockMgr;
use memento_hash::bucket_in;
pub use txn::LsmKvTxn;
use util::{check_deadline, deadline_to_ns, emit_into_batch, emit_pair_li, map_lsm_err};

const BATCH_CONCURRENCY: usize = 32;
type MvccEntry = (HlcTs, Option<Vec<u8>>);

use crate::{
  cdc::{ShardWalCdcCache, merge_shard_cdc_pages_with_ts_cache, poll_shard_cdc_cached},
  mvcc::{
    decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_user_end, encode_user_prefix,
    is_meta_key,
  },
  participant::{IntentReadAction, check_intent_for_read, scan_intents_in_range},
};
use anydb_kv_lsm::LsmEngine;

/// Default maximum encoded key length enforced by [`LsmKvStore`].
pub const MAX_KEY_LEN: usize = 4096;
/// Default durable 2PC lock TTL in milliseconds.
pub const DEFAULT_LOCK_TTL_MS: u64 = 5_000;

struct SameTsMergeCache {
  commit_ts: HlcTs,
  watermarks: Vec<u64>,
  events: Vec<CdcEvent>,
}

struct Shared<O, C: WallClock, D: FsExtDriver> {
  clock: HlcClock<C>,
  shard_li: Vec<LsmEngine<O, D>>,
  cdc_cache_li: Vec<RefCell<ShardWalCdcCache>>,
  same_ts_cache: RefCell<Option<SameTsMergeCache>>,
  lock_mgr: LockMgr,
  next_txn_id: Cell<u64>,
  cross_shard_coord_cnt: Cell<u64>,
  owner: Cell<NodeId>,
  max_key_len: usize,
  lock_ttl_ms: u64,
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
    let cdc_cache_li = (0..shard_li.len())
      .map(|_| RefCell::new(ShardWalCdcCache::new()))
      .collect();
    Ok(Self {
      shared: Rc::new(Shared {
        clock,
        shard_li,
        cdc_cache_li,
        same_ts_cache: RefCell::new(None),
        lock_mgr: LockMgr::new(),
        next_txn_id: Cell::new(1),
        cross_shard_coord_cnt: Cell::new(0),
        owner: Cell::new(NodeId::new(1)),
        max_key_len: MAX_KEY_LEN,
        lock_ttl_ms: DEFAULT_LOCK_TTL_MS,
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

  /// Overrides the durable 2PC intent lock TTL in milliseconds.
  pub fn with_lock_ttl_ms(self, lock_ttl_ms: u64) -> KvResult<Self> {
    if lock_ttl_ms == 0 {
      return Err(KvErr::Internal(Box::from("lock_ttl_ms must be > 0")));
    }
    let mut inner = Rc::try_unwrap(self.shared)
      .map_err(|_| KvErr::Internal(Box::from("cannot reconfigure shared store")))?;
    inner.lock_ttl_ms = lock_ttl_ms;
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

  /// Returns how many committed transactions entered cross-shard coordination.
  pub fn cross_shard_coord_cnt(&self) -> u64 {
    self.shared.cross_shard_coord_cnt.get()
  }

  /// Counts persisted 2PC intents currently stored across all local shards.
  pub async fn durable_intent_cnt(&self) -> KvResult<usize> {
    let mut total = 0_usize;
    for shard in &self.shared.shard_li {
      total = total.saturating_add(scan_intents_in_range(shard, b"", b"").await?.len());
    }
    Ok(total)
  }

  async fn latest_version(&self, key: &[u8]) -> KvResult<Option<(HlcTs, Option<Vec<u8>>)>> {
    let shard_idx = self.shard_for(key)?;
    if let IntentReadAction::Resolve(intent) = check_intent_for_read(
      &self.shared.shard_li[shard_idx],
      key,
      HlcTs::new(u64::MAX, u32::MAX),
    )
    .await?
    {
      self.resolve_intent(shard_idx, key, &intent).await?;
    }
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

  pub(super) async fn latest_version_batch(
    &self,
    key_li: &[&[u8]],
  ) -> KvResult<Vec<Option<MvccEntry>>> {
    let mut out = Vec::with_capacity(key_li.len());
    for chunk in key_li.chunks(BATCH_CONCURRENCY) {
      let fut_li: Vec<_> = chunk.iter().map(|key| self.latest_version(key)).collect();
      for res in join_concurrent(fut_li).await {
        out.push(res?);
      }
    }
    Ok(out)
  }

  async fn get_versioned_at(&self, key: &[u8], read_ts: HlcTs) -> KvResult<Option<VersionedVal>> {
    let shard_idx = self.shard_for(key)?;
    if let IntentReadAction::Resolve(intent) =
      check_intent_for_read(&self.shared.shard_li[shard_idx], key, read_ts).await?
    {
      self.resolve_intent(shard_idx, key, &intent).await?;
    }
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
      Some(Some(val)) => Ok(Some(VersionedVal {
        val: val.to_vec(),
        version: KeyVersion::from_hlc(ver_ts),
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
    let intent_fut_li: Vec<_> = self
      .shared
      .shard_li
      .iter()
      .enumerate()
      .map(|(shard_idx, shard)| async move {
        let intent_li = scan_intents_in_range(shard, &range.start, &range.end).await?;
        let mut resolve_li = Vec::new();
        for (user_k, intent) in intent_li {
          if intent.start_ts <= read_ts {
            resolve_li.push((user_k, intent));
          }
        }
        for chunk in resolve_li.chunks(BATCH_CONCURRENCY) {
          let fut_li: Vec<_> = chunk
            .iter()
            .map(|(user_k, intent)| self.resolve_intent(shard_idx, user_k, intent))
            .collect();
          for res in join_concurrent(fut_li).await {
            res?;
          }
        }
        Ok::<(), KvErr>(())
      })
      .collect();
    for res in join_concurrent(intent_fut_li).await {
      res?;
    }

    let start_enc = encode_user_prefix(&range.start);
    let end_enc = if range.end.is_empty() {
      Vec::new()
    } else {
      encode_user_prefix(&range.end)
    };
    let scan_fut_li: Vec<_> = self
      .shared
      .shard_li
      .iter()
      .map(|shard| async {
        shard
          .scan(&start_enc, &end_enc, false, usize::MAX)
          .await
          .map_err(map_lsm_err)
      })
      .collect();
    let shard_rows_li = join_concurrent(scan_fut_li).await;
    let mut latest_map: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for rows_res in shard_rows_li {
      for (raw_k, raw_v) in rows_res? {
        if is_meta_key(&raw_k) {
          continue;
        }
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
        Some((ts, Some(_))) if KeyVersion::from_hlc(*ts) == expected => Ok(()),
        _ => Err(KvErr::VersionMismatch),
      },
    }
  }

  async fn delete_range_inner(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    check_deadline(deadline)?;
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange);
    }
    self.verify_fence_li(empty::<usize>(), fence_li)?;
    if !end.is_empty() && start == end {
      return Ok(0);
    }
    if self.shared.lock_mgr.has_lock_in_range(start, end) {
      return Err(KvErr::KeyLocked);
    }
    let mut txn = self.begin(deadline).await?;
    let pair_li = self
      .scan_at(&KeyRange::forward(start, end, usize::MAX), txn.start_ts())
      .await?;
    if pair_li.is_empty() {
      return Ok(0);
    }

    let count = u64::try_from(pair_li.len())
      .map_err(|_| KvErr::Internal(Box::from("delete_range pair count overflow")))?;
    for pair in pair_li {
      txn.delete(pair.key)?;
    }
    txn.commit(fence_li, deadline).await?;
    Ok(count)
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
    for chunk in key_li.chunks(BATCH_CONCURRENCY) {
      let fut_li: Vec<_> = chunk.iter().map(|key| self.get_at(key, ts)).collect();
      for res in join_concurrent(fut_li).await {
        out.push(res?);
      }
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
    let res = txn.commit(fence_li, deadline).await?;
    Ok(res.commit_ts)
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.delete_range_inner(fence_li, start, end, deadline).await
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

impl<O: ObjStore, C: WallClock, D: FsExtDriver> CdcSource for LsmKvStore<O, C, D> {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    check_deadline(deadline)?;
    if limit == 0 {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    if self.shared.shard_li.len() == 1 {
      let sp = poll_shard_cdc_cached(
        &self.shared.shard_li[0],
        &self.shared.cdc_cache_li[0],
        after,
        limit,
        false,
      )
      .await
      .map_err(KvErr::from)?;
      return Ok(sp.page);
    }

    if after > CdcCursor::ZERO {
      let cached_slice = {
        let guard = self.shared.same_ts_cache.borrow();
        guard.as_ref().and_then(|c| {
          let start = after.seq as usize;
          let w_ok = self
            .shared
            .shard_li
            .iter()
            .zip(c.watermarks.iter())
            .all(|(s, &w)| s.low_watermark_seq() == w);
          let flight_ok = self.shared.shard_li.iter().all(|s| {
            s.min_in_flight_commit_ts()
              .is_none_or(|(ms, log)| HlcTs::new(ms, log) > c.commit_ts)
          });
          if c.commit_ts == after.commit_ts
            && w_ok
            && flight_ok
            && start.saturating_add(limit) < c.events.len()
          {
            Some(c.events[start..start.saturating_add(limit)].to_vec())
          } else {
            None
          }
        })
      };
      if let Some(event_li) = cached_slice {
        let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
        return Ok(CdcPage {
          event_li,
          next_cursor,
          has_more: true,
        });
      }
    }

    let watermarks: Vec<u64> = self
      .shared
      .shard_li
      .iter()
      .map(LsmEngine::low_watermark_seq)
      .collect();
    let include_same_ts = after > CdcCursor::ZERO;
    let fetch_limit = limit.saturating_add(1);
    let fut_li: Vec<_> = self
      .shared
      .shard_li
      .iter()
      .zip(self.shared.cdc_cache_li.iter())
      .map(|(shard, cache)| async move {
        let mut sp = poll_shard_cdc_cached(shard, cache, after, fetch_limit, include_same_ts)
          .await
          .map_err(KvErr::from)?;
        while include_same_ts
          && sp.page.has_more
          && sp
            .page
            .event_li
            .last()
            .is_some_and(|ev| ev.commit_ts == after.commit_ts)
        {
          let next_sp = poll_shard_cdc_cached(
            shard,
            cache,
            sp.page.next_cursor,
            fetch_limit.max(256),
            false,
          )
          .await
          .map_err(KvErr::from)?;
          sp.resolved_ts = sp.resolved_ts.min(next_sp.resolved_ts);
          sp.page.has_more = next_sp.page.has_more;
          sp.page.next_cursor = next_sp.page.next_cursor;
          sp.page.event_li.extend(next_sp.page.event_li);
        }
        Ok::<_, KvErr>(sp)
      })
      .collect();
    let res_li = join_concurrent(fut_li).await;
    let mut shard_pages = Vec::with_capacity(res_li.len());
    for res in res_li {
      shard_pages.push(res?);
    }
    let (page, cache_cand) = merge_shard_cdc_pages_with_ts_cache(shard_pages, after, limit);
    if let Some((commit_ts, events)) = cache_cand {
      *self.shared.same_ts_cache.borrow_mut() = Some(SameTsMergeCache {
        commit_ts,
        watermarks,
        events,
      });
    }
    Ok(page)
  }
}
