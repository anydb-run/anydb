//! [`ShardKvStore`] implementation backed by [`ShardMgr`] and durable 2PC participant logs.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  rc::Rc,
};

use anydb_kv_shard::{ShardErr, ShardMgr};
use anydb_kv_txn::{
  CdcPollErr, KeyGateMgr, ShardWalCdcCache, TxnStatus, bound_intent_window, decode_intent_key,
  decode_intent_record, decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_user_end,
  encode_user_prefix, find_blocking_intent_in_window, participant_status, poll_shard_cdc_cached,
  scan_shard_mvcc_page,
};
use anydb_spi_kv::{CdcCursor, WriteCond, WriteOp};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_trait::FsExtDriver;
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, HlcTs, SysWallClock, WallClock};
use ihash::{HashMap, HashMapExt};

use crate::{
  pess_lock::{PessLockClock, PessLockMgr},
  proto::{
    KV_WIRE_VERSION, KvRpcErr, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq,
    KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp,
    KvTxnLockReq, KvTxnLockResp, KvTxnPrepareItem, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq,
    KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
    TXN_GET_LOCKED, TXN_GET_OK, TXN_SCAN_LOCKED, TXN_SCAN_OK, map_kv_to_rpc_err,
  },
  proto_cdc::{KvCdcEvent, KvPollCdcReq, KvPollCdcResp},
  server::KvLocalStore,
};

pub(crate) const MAX_KEY_LEN: usize = 4096;
const MAX_CDC_CACHE_SHARDS: usize = 4096;
const DELETE_RANGE_BATCH: u32 = 4096;
type CdcCacheEntry = Rc<RefCell<ShardWalCdcCache>>;

/// Deterministic LRU table of per-shard CDC decoders with lazy stamp compaction.
/// The front of `order` names the coldest resident shard, each queued stamp is
/// popped at most once, and stale runs compact at twice the capacity.
struct CdcCacheLru {
  cap: usize,
  seq: u64,
  index: HashMap<ShardId, (CdcCacheEntry, u64)>,
  order: VecDeque<(ShardId, u64)>,
}

impl CdcCacheLru {
  fn new(cap: usize) -> Self {
    Self {
      cap,
      seq: 0,
      index: HashMap::new(),
      order: VecDeque::new(),
    }
  }
  fn touch_entry(&mut self, shard: ShardId) -> Option<CdcCacheEntry> {
    let (slot, stamp) = self.index.get_mut(&shard)?;
    self.seq = self.seq.wrapping_add(1);
    *stamp = self.seq;
    let cache = Rc::clone(slot);
    self.push_order(shard);
    Some(cache)
  }
  fn insert(&mut self, shard: ShardId, cache: CdcCacheEntry) {
    self.seq = self.seq.wrapping_add(1);
    if let Some((slot, stamp)) = self.index.get_mut(&shard) {
      *slot = cache;
      *stamp = self.seq;
    } else {
      if self.index.len() >= self.cap {
        self.evict_one();
      }
      self.index.insert(shard, (cache, self.seq));
    }
    self.push_order(shard);
  }
  fn evict_one(&mut self) {
    while let Some((shard, stamp)) = self.order.pop_front() {
      if self.index.get(&shard).is_some_and(|(_, cur)| *cur == stamp) {
        let _ = self.index.remove(&shard);
        return;
      }
    }
  }
  fn retain(&mut self, mut keep: impl FnMut(ShardId) -> bool) {
    self.index.retain(|shard, _| keep(*shard));
    self.compact_order();
  }
  fn push_order(&mut self, shard: ShardId) {
    self.order.push_back((shard, self.seq));
    if self.order.len() > self.cap.saturating_mul(2) {
      self.compact_order();
    }
  }
  fn compact_order(&mut self) {
    let index = &self.index;
    self
      .order
      .retain(|(shard, stamp)| index.get(shard).is_some_and(|(_, cur)| cur == stamp));
  }
}

/// [`KvLocalStore`] adapter backed by [`ShardMgr`] and durable 2PC participant logs.
pub struct ShardKvStore<O, D: FsExtDriver, W: WallClock = SysWallClock> {
  pub(crate) mgr: Rc<ShardMgr<O, D>>,
  clock: Rc<HlcClock<W>>,
  clock_override: Option<Rc<Cell<u64>>>,
  pub(crate) pess_locks: PessLockMgr,
  pub(crate) key_gates: KeyGateMgr,
  cdc_cache_map: Rc<RefCell<CdcCacheLru>>,
}

impl<O, D: FsExtDriver, W: WallClock> Clone for ShardKvStore<O, D, W> {
  fn clone(&self) -> Self {
    Self {
      mgr: Rc::clone(&self.mgr),
      clock: Rc::clone(&self.clock),
      clock_override: self.clock_override.as_ref().map(Rc::clone),
      pess_locks: self.pess_locks.clone(),
      key_gates: self.key_gates.clone(),
      cdc_cache_map: Rc::clone(&self.cdc_cache_map),
    }
  }
}

impl<O: ObjStore + Clone + 'static, D: FsExtDriver> ShardKvStore<O, D, SysWallClock> {
  /// Wraps a shard manager reading live lease expiration in `mgr`'s clock / `hio_exec::try_now_ms()` domain.
  pub fn try_new(mgr: Rc<ShardMgr<O, D>>) -> Result<Self, KvRpcErr> {
    let clock = HlcClock::system(DEFAULT_MAX_DRIFT_MS)
      .map_err(|err| KvRpcErr::Internal(err.to_string().into()))?;
    Ok(Self {
      mgr,
      clock: Rc::new(clock),
      clock_override: None,
      pess_locks: PessLockMgr::new(),
      key_gates: KeyGateMgr::new(),
      cdc_cache_map: Rc::new(RefCell::new(CdcCacheLru::new(MAX_CDC_CACHE_SHARDS))),
    })
  }
}

impl<O: ObjStore + Clone + 'static, D: FsExtDriver, W: WallClock> ShardKvStore<O, D, W> {
  /// Wraps a shard manager with an explicit HLC clock and shared logical clock reading.
  pub fn with_clock(
    mgr: Rc<ShardMgr<O, D>>,
    clock: Rc<HlcClock<W>>,
    now_ms: Rc<Cell<u64>>,
  ) -> Self {
    Self {
      mgr,
      clock,
      clock_override: Some(Rc::clone(&now_ms)),
      pess_locks: PessLockMgr::with_clock(PessLockClock::Custom(now_ms)),
      key_gates: KeyGateMgr::new(),
      cdc_cache_map: Rc::new(RefCell::new(CdcCacheLru::new(MAX_CDC_CACHE_SHARDS))),
    }
  }

  /// Exposes this store's isolated per-core serialization gate manager.
  pub fn key_gates(&self) -> &KeyGateMgr {
    &self.key_gates
  }

  pub(crate) fn clock(&self) -> &HlcClock<W> {
    &self.clock
  }

  fn cdc_cache_for(&self, shard: ShardId) -> Rc<RefCell<ShardWalCdcCache>> {
    let mut lru = self.cdc_cache_map.borrow_mut();
    if let Some(cache) = lru.touch_entry(shard) {
      return cache;
    }
    let cache = Rc::new(RefCell::new(ShardWalCdcCache::new()));
    lru.insert(shard, Rc::clone(&cache));
    cache
  }

  /// Touches or creates the cached shard CDC decoder for `shard`, marking it most recently used.
  pub fn cdc_cache_touch(&self, shard: ShardId) {
    let _ = self.cdc_cache_for(shard);
  }

  /// Lists resident shard CDC decoder cache keys (used by eviction tests).
  pub fn cdc_cache_shard_li(&self) -> Vec<ShardId> {
    self.cdc_cache_map.borrow().index.keys().copied().collect()
  }

  fn retain_leased_cdc_cache(&self, now_ms: u64) {
    self
      .cdc_cache_map
      .borrow_mut()
      .retain(|shard| self.mgr.engine(shard, now_ms).is_ok());
  }

  pub(crate) fn live_now_ms(&self) -> Result<u64, KvRpcErr> {
    match &self.clock_override {
      Some(c) => Ok(c.get()),
      None => self
        .mgr
        .try_current_now_ms()
        .map_err(|e| KvRpcErr::Internal(e.to_string().into())),
    }
  }

  /// Number of keys currently holding active pessimistic locks on this store.
  pub fn active_lock_cnt(&self) -> usize {
    self.purge_stale_locks();
    self.pess_locks.active_lock_cnt()
  }

  /// Number of queued pessimistic lock waiters on this store.
  pub fn active_waiter_cnt(&self) -> usize {
    self.purge_stale_locks();
    self.pess_locks.active_waiter_cnt()
  }

  /// Cumulative lock-table slot/heap probes performed on this store (for complexity tests).
  pub fn lock_probe_cnt(&self) -> u64 {
    self.pess_locks.probe_cnt()
  }

  /// Purges pessimistic locks belonging to evicted or epoch-changed shards.
  pub fn purge_stale_locks(&self) {
    let Ok(now_ms) = self.live_now_ms() else {
      return;
    };
    self.pess_locks.purge_expired();
    self.pess_locks.purge_stale_shards(|shard, lock_epoch| {
      let Some(lease) = self.mgr.lease(shard) else {
        return true;
      };
      lock_epoch.is_some_and(|ep| ep != lease.epoch)
        || matches!(
          self.mgr.engine(shard, now_ms),
          Err(ShardErr::Draining(_) | ShardErr::ShardNotHeld(_) | ShardErr::LeaseExpired(_))
        )
    });
    self.retain_leased_cdc_cache(now_ms);
  }

  fn check_epoch(&self, shard: ShardId, req_epoch: Option<Epoch>) -> Result<(), KvRpcErr> {
    if let Some(lease) = self.mgr.lease(shard)
      && req_epoch != Some(lease.epoch)
    {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected: lease.epoch,
        hint_owner: Some(lease.owner),
      });
    }
    Ok(())
  }

  pub(crate) fn engine_for(
    &self,
    shard: ShardId,
    req_epoch: Option<Epoch>,
  ) -> Result<anydb_kv_lsm::LsmEngine<O, D>, KvRpcErr> {
    self.check_epoch(shard, req_epoch)?;
    let now_ms = self.live_now_ms()?;
    self.mgr.engine(shard, now_ms).map_err(|err| {
      self.retain_leased_cdc_cache(now_ms);
      map_shard_err(err)
    })
  }

  pub(super) fn clock_now(&self) -> Result<HlcTs, KvRpcErr> {
    self
      .clock()
      .now()
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))
  }
}

impl<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver, W: WallClock>
  ShardKvStore<O, D, W>
{
  async fn commit_point_ops(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    ops: Vec<(Vec<u8>, WriteOp)>,
  ) -> Result<(), KvRpcErr> {
    let Some((primary_key, _)) = ops.first() else {
      return Ok(());
    };
    let _ = self.engine_for(shard, epoch)?;
    let primary_key = primary_key.clone();
    let (start_ts, commit_ts) = (self.clock_now()?, self.clock_now()?);
    let _ = self
      .txn_single_commit_impl(
        shard,
        epoch,
        KvTxnPrepareReq {
          shard_id: shard.0,
          epoch: epoch.map(|e| e.0),
          txn_id: 0,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
          primary_key,
          is_primary: true,
          lock_ttl_ms: 0,
          item_li: ops
            .into_iter()
            .map(|(k, op)| KvTxnPrepareItem::from_parts(k, op, WriteCond::None, 0, commit_ts))
            .collect(),
        },
        commit_ts,
      )
      .await?;
    Ok(())
  }
}

impl<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver, W: WallClock> KvLocalStore
  for ShardKvStore<O, D, W>
{
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    let resp = self
      .txn_get(
        shard,
        epoch,
        KvTxnGetReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: shard.0,
          epoch: epoch.map(|e| e.0),
          key: key.to_vec(),
          read_ms: u64::MAX,
          read_log: u32::MAX,
        },
      )
      .await?;
    if resp.state == TXN_GET_LOCKED {
      return Err(KvRpcErr::KeyLocked);
    }
    Ok(if resp.found { Some(resp.val) } else { None })
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self
      .commit_point_ops(shard, epoch, vec![(key, WriteOp::Put(val))])
      .await
  }

  async fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self
      .commit_point_ops(shard, epoch, vec![(key, WriteOp::Delete)])
      .await
  }

  async fn scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    let resp = self
      .txn_scan(
        shard,
        epoch,
        KvTxnScanReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: shard.0,
          epoch: epoch.map(|e| e.0),
          start: req.start.clone(),
          end: req.end.clone(),
          reverse: req.reverse,
          limit: req.limit,
          read_ms: u64::MAX,
          read_log: u32::MAX,
        },
      )
      .await?;
    if resp.state == TXN_SCAN_LOCKED {
      return Err(KvRpcErr::KeyLocked);
    }
    Ok(resp.item_li)
  }

  async fn txn_prepare(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    self.txn_prepare_impl(shard, epoch, req).await
  }

  async fn txn_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self.txn_commit_impl(shard, epoch, req).await
  }

  async fn txn_abort(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    self.txn_abort_impl(shard, epoch, req).await
  }

  async fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    self.txn_status_impl(shard, epoch, req).await
  }

  async fn txn_unlock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    self.txn_unlock_impl(shard, epoch, req).await
  }

  async fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    let base = KvTxnGetResp {
      state: TXN_GET_OK,
      found: false,
      val: Vec::new(),
      ver_ms: 0,
      ver_log: 0,
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    };
    let mut rows = engine
      .scan(
        &encode_user_prefix(&req.key),
        &encode_user_end(&req.key),
        false,
        2,
      )
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?
      .into_iter();
    let Some((k0, v0)) = rows.next() else {
      return Ok(base);
    };
    let data_row = if decode_intent_key(&k0).as_deref() == Some(req.key.as_slice()) {
      let intent = decode_intent_record(&v0).map_err(map_kv_to_rpc_err)?;
      if intent.start_ts <= read_ts {
        let lock_primary = if intent.primary_key.is_empty()
          && let TxnStatus::Pending { primary_key, .. } =
            participant_status(&engine, intent.txn_id, intent.start_ts)
              .await
              .map_err(map_kv_to_rpc_err)?
        {
          primary_key
        } else {
          intent.primary_key
        };
        return Ok(KvTxnGetResp {
          state: TXN_GET_LOCKED,
          lock_txn_id: intent.txn_id,
          lock_start_ms: intent.start_ts.physical_ms,
          lock_start_log: intent.start_ts.logical,
          lock_primary,
          lock_expire_ms: intent.expire_ms,
          ..base
        });
      }
      rows.next()
    } else {
      Some((k0, v0))
    };

    let Some((raw_k, raw_v)) = data_row else {
      return Ok(base);
    };
    let (uk, ver_ts) =
      decode_mvcc_key(&raw_k).ok_or_else(|| KvRpcErr::Internal("corrupt mvcc key".into()))?;
    if uk != req.key {
      return Ok(base);
    }
    let (resolved_ts, resolved_val) = if ver_ts <= read_ts {
      (ver_ts, raw_v)
    } else {
      let Some((ts_k, ts_v)) = engine
        .scan(
          &encode_mvcc_key(&req.key, read_ts),
          &encode_user_end(&req.key),
          false,
          1,
        )
        .await
        .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?
        .into_iter()
        .next()
      else {
        return Ok(base);
      };
      let (ts_uk, ts) =
        decode_mvcc_key(&ts_k).ok_or_else(|| KvRpcErr::Internal("corrupt mvcc key".into()))?;
      if ts_uk != req.key {
        return Ok(base);
      }
      (ts, ts_v)
    };
    match decode_mvcc_val(&resolved_val) {
      Some(Some(val)) => Ok(KvTxnGetResp {
        found: true,
        val: val.to_vec(),
        ver_ms: resolved_ts.physical_ms,
        ver_log: resolved_ts.logical,
        ..base
      }),
      Some(None) => Ok(base),
      None => Err(KvRpcErr::Internal("corrupt mvcc val".into())),
    }
  }

  async fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self
      .txn_single_commit_impl(shard, epoch, req, commit_ts)
      .await
  }

  async fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    if !req.end.is_empty() && req.start > req.end {
      return Err(KvRpcErr::InvalidRange);
    }
    let base = KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li: Vec::new(),
      has_more: false,
      lock_key: Vec::new(),
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    };
    if req.limit == 0 || (!req.end.is_empty() && req.start == req.end) {
      return Ok(base);
    }
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    let limit = req.limit as usize;
    let (pairs, has_more) =
      scan_shard_mvcc_page(&engine, &req.start, &req.end, read_ts, req.reverse, limit)
        .await
        .map_err(map_kv_to_rpc_err)?;
    let boundary = pairs
      .last()
      .filter(|_| pairs.len() >= limit)
      .map(|(k, _)| k.as_slice());
    let (win_start, win_end) = bound_intent_window(&req.start, &req.end, boundary, req.reverse);
    if let Some((lock_key, intent)) =
      find_blocking_intent_in_window(&engine, &win_start, &win_end, read_ts, req.reverse, limit)
        .await
        .map_err(map_kv_to_rpc_err)?
    {
      return Ok(KvTxnScanResp {
        state: TXN_SCAN_LOCKED,
        lock_key,
        lock_txn_id: intent.txn_id,
        lock_start_ms: intent.start_ts.physical_ms,
        lock_start_log: intent.start_ts.logical,
        lock_primary: intent.primary_key,
        lock_expire_ms: intent.expire_ms,
        ..base
      });
    }
    Ok(KvTxnScanResp {
      item_li: pairs
        .into_iter()
        .map(|(key, val)| KvScanItem { key, val })
        .collect(),
      has_more,
      ..base
    })
  }

  async fn txn_lock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    self.txn_lock_impl(shard, epoch, req, deadline).await
  }

  async fn txn_unlock_pess(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    let _now_ms = self.live_now_ms()?;
    self.pess_locks.purge_expired();
    if let Err(err) = self.engine_for(shard, epoch) {
      match self.mgr.lease(shard) {
        Some(lease) => self
          .pess_locks
          .purge_shard_mismatched_epoch(shard, lease.epoch),
        None => self.pess_locks.purge_shard(shard),
      }
      return Err(err);
    }
    if req.key_li.is_empty() {
      self.pess_locks.release_txn_shard(shard, req.txn_id);
    } else {
      self.pess_locks.unlock_keys(shard, req.txn_id, &req.key_li);
    }
    Ok(())
  }

  async fn txn_delete_range(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    let _engine = self.engine_for(shard, epoch)?;
    if !req.end.is_empty() && req.start > req.end {
      return Err(KvRpcErr::InvalidRange);
    }
    if self.pess_locks.has_lock_in_range(
      shard,
      &req.start,
      &req.end,
      self.mgr.lease(shard).map(|l| l.epoch),
    ) {
      return Err(KvRpcErr::KeyLocked);
    }
    if req.check_only || (!req.end.is_empty() && req.start == req.end) {
      return Ok(KvTxnDeleteRangeResp { deleted: 0 });
    }
    let read_ts = self.clock_now()?;
    let mut cur_start = req.start;
    let mut deleted = 0_u64;
    loop {
      let resp = self
        .txn_scan(
          shard,
          epoch,
          KvTxnScanReq {
            wire_ver: KV_WIRE_VERSION,
            shard_id: shard.0,
            epoch: epoch.map(|e| e.0),
            start: cur_start,
            end: req.end.clone(),
            reverse: false,
            limit: DELETE_RANGE_BATCH,
            read_ms: read_ts.physical_ms,
            read_log: read_ts.logical,
          },
        )
        .await?;
      if resp.state == TXN_SCAN_LOCKED {
        return Err(KvRpcErr::KeyLocked);
      }
      let Some(last) = resp.item_li.last() else {
        break;
      };
      let mut next_start = last.key.clone();
      next_start.push(0);
      let (batch_cnt, has_more) = (resp.item_li.len() as u64, resp.has_more);
      let ops = resp
        .item_li
        .into_iter()
        .map(|i| (i.key, WriteOp::Delete))
        .collect();
      self.commit_point_ops(shard, epoch, ops).await?;
      deleted = deleted.saturating_add(batch_cnt);
      if !has_more || (!req.end.is_empty() && next_start >= req.end) {
        break;
      }
      cur_start = next_start;
    }
    Ok(KvTxnDeleteRangeResp { deleted })
  }

  async fn poll_cdc(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    let cache = self.cdc_cache_for(shard);
    let after = CdcCursor::new(HlcTs::new(req.after_ms, req.after_log), req.after_seq);
    let sp = poll_shard_cdc_cached(
      &engine,
      &cache,
      after,
      req.limit as usize,
      req.include_same_ts,
    )
    .await
    .map_err(|err| match err {
      CdcPollErr::Expired(c) => KvRpcErr::CdcCursorExpired {
        shard,
        cursor_ms: c.commit_ts.physical_ms,
        cursor_log: c.commit_ts.logical,
        cursor_seq: c.seq,
      },
      CdcPollErr::Kv(e) => map_kv_to_rpc_err(e),
    })?;
    Ok(KvPollCdcResp {
      event_li: sp
        .page
        .event_li
        .into_iter()
        .map(KvCdcEvent::from_spi)
        .collect(),
      next_ms: sp.page.next_cursor.commit_ts.physical_ms,
      next_log: sp.page.next_cursor.commit_ts.logical,
      next_seq: sp.page.next_cursor.seq,
      has_more: sp.page.has_more,
      resolved_ms: sp.resolved_ts.physical_ms,
      resolved_log: sp.resolved_ts.logical,
    })
  }
}

fn map_shard_err(err: ShardErr) -> KvRpcErr {
  match err {
    ShardErr::ShardNotHeld(s) | ShardErr::Draining(s) | ShardErr::LeaseExpired(s) => {
      KvRpcErr::NotHeld(s)
    }
    ShardErr::Fenced {
      shard, expected, ..
    } => KvRpcErr::StaleEpoch {
      shard,
      expected,
      hint_owner: None,
    },
    other => KvRpcErr::Internal(other.to_string().into()),
  }
}
