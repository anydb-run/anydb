//! `KvStore` implementation with single-shard fast path and cross-shard 2PC.

mod intent;
mod lock_mgr;
mod meter;
mod scan;
mod txn;
mod util;

use core::iter::empty;
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcPage, CdcSource, KeyRange, KeyVersion, KvBatch, KvErr, KvPair, KvResult,
  KvStore, KvTxn, ScanStatus, ShardFence, VersionedVal, WriteItem, WriteOp,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, colocation_shard_slice};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcClock, HlcTs, WallClock};
pub use intent::{GatePermit, KeyGateMgr, join_concurrent};
pub use lock_mgr::{
  PessAcquireCtx, PessBatchGuard, PessLockClock, PessLockMgr, PessTryAcquire, PessWaitCtx,
  PessWaiterGuard,
};
use memento_hash::bucket_in;
pub use meter::{CommitUsageMeter, KvNamespace, NamespaceUsageDelta};
pub use scan::scan_shard_mvcc_page;
pub use txn::{LsmKvTxn, merge_write_cond};
pub(crate) use util::cold_stack;
use util::{check_deadline, deadline_to_ns};

const BATCH_CONCURRENCY: usize = 32;
type MvccEntry = (HlcTs, Option<Vec<u8>>);

use anydb_kv_lsm::LsmEngine;

use crate::{
  cdc::{
    ShardWalCdcCache, compute_shard_resolved_bound_cached, merge_shard_cdc_pages_with_ts_cache,
    poll_shard_cdc_cached,
  },
  mvcc::{decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_user_end, encode_user_prefix},
  participant::{IntentReadAction, check_intent_for_read, map_lsm_err, scan_intents_in_range},
};

/// Default maximum encoded key length enforced by [`LsmKvStore`].
pub const MAX_KEY_LEN: usize = 4096;
/// Default durable 2PC lock TTL in milliseconds.
pub const DEFAULT_LOCK_TTL_MS: u64 = 5_000;

struct SameTsMergeCache {
  commit_ts: HlcTs,
  watermarks: Vec<u64>,
  events: Rc<[CdcEvent]>,
}

struct Shared<O, C: WallClock, D: FsExtDriver> {
  clock: HlcClock<C>,
  shard_li: Vec<LsmEngine<O, D>>,
  cdc_cache_li: Vec<RefCell<ShardWalCdcCache>>,
  same_ts_cache: RefCell<Option<SameTsMergeCache>>,
  lock_mgr: PessLockMgr,
  key_gates: KeyGateMgr,
  commit_meter: RefCell<Option<Rc<CommitUsageMeter>>>,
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
        lock_mgr: PessLockMgr::new(),
        key_gates: KeyGateMgr::new(),
        commit_meter: RefCell::new(None),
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

  /// Registers a single-point commit-boundary namespace storage meter on this store.
  pub fn set_commit_meter(&self, meter: Rc<CommitUsageMeter>) {
    *self.shared.commit_meter.borrow_mut() = Some(meter);
  }

  pub(super) fn commit_meter(&self) -> Option<Rc<CommitUsageMeter>> {
    self.shared.commit_meter.borrow().as_ref().map(Rc::clone)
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
    let route_key =
      colocation_shard_slice(key).map_err(|e| KvErr::Internal(e.to_string().into()))?;
    let n = u32::try_from(self.shared.shard_li.len())
      .map_err(|_| KvErr::Internal(Box::from("shard count overflow")))?;
    let idx = bucket_in(route_key, n).map_err(|e| KvErr::Internal(e.to_string().into()))?;
    Ok(idx as usize)
  }

  pub(super) fn lock_shard_for(&self, key: &[u8]) -> KvResult<ShardId> {
    let idx = self.shard_for(key)?;
    Ok(ShardId::new(self.shared.shard_li[idx].shard_id()))
  }

  pub(super) fn release_txn_locks(&self, txn_id: u64) {
    for eng in &self.shared.shard_li {
      self
        .shared
        .lock_mgr
        .release_txn_shard(ShardId::new(eng.shard_id()), txn_id);
    }
  }

  /// Exposes this store's isolated per-core serialization gate manager.
  pub fn key_gates(&self) -> &KeyGateMgr {
    &self.shared.key_gates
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
    let Ok(shard) = self.lock_shard_for(key) else {
      return 0;
    };
    self.shared.lock_mgr.waiter_cnt_on(shard, key)
  }

  /// Returns the primary key recorded on an active 2PC or pessimistic lock, if any.
  pub fn lock_primary(&self, key: &[u8]) -> Option<Vec<u8>> {
    let shard = self.lock_shard_for(key).ok()?;
    self.shared.lock_mgr.lock_primary(shard, key)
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
    let rows = cold_stack(self.shared.shard_li[shard_idx].scan(&start, &end, false, 1))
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
    let rows = cold_stack(self.shared.shard_li[shard_idx].scan(&start, &end, false, 1))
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
    cold_stack(self.get_versioned_at(key, read_ts))
      .await
      .map(|opt| opt.map(|v| v.val))
  }

  async fn scan_at(&self, range: &KeyRange, read_ts: HlcTs) -> KvResult<Vec<KvPair>> {
    cold_stack(self.scan_pairs_with_overlay(range, read_ts, None)).await
  }

  async fn scan_into_at(
    &self,
    range: &KeyRange,
    read_ts: HlcTs,
    out: &mut KvBatch,
  ) -> KvResult<ScanStatus> {
    cold_stack(self.scan_batch_with_overlay(range, read_ts, None, out)).await
  }

  async fn delete_range_inner(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    const DELETE_RANGE_BATCH: usize = 1024;
    check_deadline(deadline)?;
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange);
    }
    self.verify_fence_li(empty::<usize>(), fence_li)?;
    if !end.is_empty() && start == end {
      return Ok(0);
    }
    for eng in &self.shared.shard_li {
      if self
        .shared
        .lock_mgr
        .has_lock_in_range(ShardId::new(eng.shard_id()), start, end, None)
      {
        return Err(KvErr::KeyLocked);
      }
    }

    let read_ts = self
      .shared
      .clock
      .now()
      .map_err(|e| KvErr::Internal(e.to_string().into()))?;
    let mut cursor = start.to_vec();
    let mut total_deleted = 0_u64;

    loop {
      check_deadline(deadline)?;
      let pair_li = self
        .scan_at(
          &KeyRange::forward(cursor.as_slice(), end, DELETE_RANGE_BATCH),
          read_ts,
        )
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let next_cursor = pair_li.last().map(|p| {
        let mut next = p.key.clone();
        next.push(0);
        next
      });
      let batch_cnt = u64::try_from(pair_li.len())
        .map_err(|_| KvErr::Internal(Box::from("delete_range pair count overflow")))?;
      let mut txn = self.begin(deadline).await?;
      for pair in pair_li {
        txn.delete(pair.key)?;
      }
      txn.commit(fence_li, deadline).await?;
      total_deleted = total_deleted.saturating_add(batch_cnt);
      if batch_cnt < DELETE_RANGE_BATCH as u64 {
        break;
      }
      let Some(next) = next_cursor else {
        break;
      };
      if !end.is_empty() && next.as_slice() >= end {
        break;
      }
      cursor = next;
    }
    Ok(total_deleted)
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
    let res = cold_stack(txn.commit(fence_li, deadline)).await?;
    Ok(res.commit_ts)
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    cold_stack(self.delete_range_inner(fence_li, start, end, deadline)).await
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
      let fast_candidate = {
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
            Some((c.commit_ts, Rc::clone(&c.events)))
          } else {
            None
          }
        })
      };
      if let Some((cached_ts, events_rc)) = fast_candidate {
        let mut resolved_ok = true;
        for (shard, cache) in self
          .shared
          .shard_li
          .iter()
          .zip(self.shared.cdc_cache_li.iter())
        {
          let (shard_resolved, _) = compute_shard_resolved_bound_cached(shard, cache)
            .await
            .map_err(KvErr::from)?;
          if shard_resolved <= cached_ts {
            resolved_ok = false;
            break;
          }
        }
        if resolved_ok {
          let start = after.seq as usize;
          let event_li = events_rc[start..start.saturating_add(limit)].to_vec();
          let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
          return Ok(CdcPage {
            event_li,
            next_cursor,
            has_more: true,
          });
        }
        *self.shared.same_ts_cache.borrow_mut() = None;
      } else {
        *self.shared.same_ts_cache.borrow_mut() = None;
      }
    } else {
      *self.shared.same_ts_cache.borrow_mut() = None;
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
        let mut gt_cnt = sp
          .page
          .event_li
          .iter()
          .filter(|ev| ev.commit_ts > after.commit_ts)
          .count();
        loop {
          let still_same_ts = include_same_ts
            && sp
              .page
              .event_li
              .last()
              .is_some_and(|ev| ev.commit_ts == after.commit_ts);
          if !sp.page.has_more || (!still_same_ts && gt_cnt >= fetch_limit) {
            break;
          }
          let batch_limit = if still_same_ts {
            fetch_limit.max(256)
          } else {
            fetch_limit.saturating_sub(gt_cnt)
          };
          let next_sp =
            poll_shard_cdc_cached(shard, cache, sp.page.next_cursor, batch_limit, false)
              .await
              .map_err(KvErr::from)?;
          gt_cnt = gt_cnt.saturating_add(
            next_sp
              .page
              .event_li
              .iter()
              .filter(|ev| ev.commit_ts > after.commit_ts)
              .count(),
          );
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
