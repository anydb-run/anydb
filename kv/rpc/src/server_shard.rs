//! [`ShardKvStore`] implementation backed by [`ShardMgr`] and durable 2PC participant logs.

#[macro_use]
mod read;
mod read_batch;
mod read_err;
mod scan;

#[cfg(feature = "test-support")]
use std::cell::Cell;
use std::{cell::RefCell, rc::Rc};

use anydb_kv_lsm::ReadSpan;
use anydb_kv_shard::{ShardErr, ShardMgr};
use anydb_kv_txn::{
  CdcPollErr, CommitUsageMeter, KeyGateMgr, ShardWalCdcCache, poll_shard_cdc_cached,
};
use anydb_spi_kv::{CdcCursor, WriteCond, WriteOp};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_trait::FsExtDriver;
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, HlcTs, SysWallClock, WallClock};
use wsieve::WSieve;

#[cfg(feature = "test-support")]
use crate::pess_lock::PessLockClock;
use crate::{
  pess_lock::PessLockMgr,
  proto::{
    KV_WIRE_VERSION, KvRpcErr, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnBatchGetReq,
    KvTxnBatchGetResp, KvTxnCleanupReq, KvTxnCleanupResp, KvTxnCommitReq, KvTxnCommitResp,
    KvTxnConfirmShardsReq, KvTxnConfirmShardsResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp,
    KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareItem, KvTxnPrepareReq,
    KvTxnPrepareResp, KvTxnRegisterShardsReq, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
    KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_GET_LOCKED, TXN_SCAN_LOCKED,
    map_kv_to_rpc_err,
  },
  proto_cdc::{KvCdcEvent, KvPollCdcReq, KvPollCdcResp},
  proto_reader::{
    KvMemberSafeReportReq, KvMemberSafeReportResp, KvReaderLease, KvReaderRegReq,
    KvReaderReleaseReq, KvReaderRenewReq, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp,
    KvTxnGetLeasedReq, KvTxnScanLeasedReq,
  },
  server::KvLocalStore,
};

pub(crate) const MAX_KEY_LEN: usize = 4096;
const MAX_CDC_CACHE_SHARDS: usize = 4096;
const DELETE_RANGE_BATCH: u32 = 4096;
type CdcCacheEntry = Rc<RefCell<ShardWalCdcCache>>;

/// Bounded cache of per-shard CDC decoders backed by [`WSieve`].
struct CdcCacheLru {
  entries: WSieve<ShardId, CdcCacheEntry>,
}

impl CdcCacheLru {
  fn new(cap: usize) -> Self {
    Self {
      entries: WSieve::with_capacity_clamped(cap),
    }
  }
  fn touch_entry(&mut self, shard: ShardId) -> Option<CdcCacheEntry> {
    self.entries.get(&shard).map(Rc::clone)
  }
  fn insert(&mut self, shard: ShardId, cache: CdcCacheEntry) {
    let _ = self.entries.insert_on_evict(shard, cache, 1, |_, _, _| {});
  }
  fn retain(&mut self, mut keep: impl FnMut(ShardId) -> bool) {
    let _ = self.entries.remove_where(|shard, _| !keep(*shard));
  }
  fn keys(&self) -> Vec<ShardId> {
    self.entries.iter().map(|(shard, ..)| *shard).collect()
  }
}

/// [`KvLocalStore`] adapter backed by [`ShardMgr`] and durable 2PC participant logs.
pub struct ShardKvStore<O, D: FsExtDriver, W: WallClock = SysWallClock> {
  pub(crate) mgr: Rc<ShardMgr<O, D>>,
  clock: Rc<HlcClock<W>>,
  #[cfg(feature = "test-support")]
  mono_clock_override: Option<Rc<Cell<u64>>>,
  pub(crate) pess_locks: PessLockMgr,
  pub(crate) key_gates: KeyGateMgr,
  cdc_cache_map: Rc<RefCell<CdcCacheLru>>,
  pub(super) commit_meter: Rc<RefCell<Option<Rc<CommitUsageMeter>>>>,
}

impl<O, D: FsExtDriver, W: WallClock> Clone for ShardKvStore<O, D, W> {
  fn clone(&self) -> Self {
    Self {
      mgr: Rc::clone(&self.mgr),
      clock: Rc::clone(&self.clock),
      #[cfg(feature = "test-support")]
      mono_clock_override: self.mono_clock_override.as_ref().map(Rc::clone),
      pess_locks: self.pess_locks.clone(),
      key_gates: self.key_gates.clone(),
      cdc_cache_map: Rc::clone(&self.cdc_cache_map),
      commit_meter: Rc::clone(&self.commit_meter),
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
      #[cfg(feature = "test-support")]
      mono_clock_override: None,
      pess_locks: PessLockMgr::new(),
      key_gates: KeyGateMgr::new(),
      cdc_cache_map: Rc::new(RefCell::new(CdcCacheLru::new(MAX_CDC_CACHE_SHARDS))),
      commit_meter: Rc::new(RefCell::new(None)),
    })
  }
}

impl<O: ObjStore + Clone + 'static, D: FsExtDriver, W: WallClock> ShardKvStore<O, D, W> {
  /// Wraps a shard manager with an explicit HLC clock and monotonic lease/lock millisecond cell.
  #[cfg(feature = "test-support")]
  pub fn with_clock(
    mgr: Rc<ShardMgr<O, D>>,
    clock: Rc<HlcClock<W>>,
    mono_now_ms: Rc<Cell<u64>>,
  ) -> Self {
    Self {
      mgr,
      clock,
      mono_clock_override: Some(Rc::clone(&mono_now_ms)),
      pess_locks: PessLockMgr::with_clock(PessLockClock::Custom(mono_now_ms)),
      key_gates: KeyGateMgr::new(),
      cdc_cache_map: Rc::new(RefCell::new(CdcCacheLru::new(MAX_CDC_CACHE_SHARDS))),
      commit_meter: Rc::new(RefCell::new(None)),
    }
  }

  /// Overrides only the pessimistic lock manager's monotonic clock cell independently of `mgr`.
  #[cfg(feature = "test-support")]
  #[must_use]
  pub fn with_lock_clock_ms(mut self, lock_now_ms: Rc<Cell<u64>>) -> Self {
    self.pess_locks = PessLockMgr::with_clock(PessLockClock::Custom(lock_now_ms));
    self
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
    self.cdc_cache_map.borrow().keys()
  }

  fn retain_leased_cdc_cache(&self, now_ms: u64) {
    self
      .cdc_cache_map
      .borrow_mut()
      .retain(|shard| self.mgr.engine(shard, now_ms).is_ok());
  }

  pub(crate) fn live_now_ms(&self) -> Result<u64, KvRpcErr> {
    #[cfg(feature = "test-support")]
    if let Some(c) = &self.mono_clock_override {
      return Ok(c.get());
    }
    self
      .mgr
      .try_current_now_ms()
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))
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

  /// Advances this shard store's HLC clock to observe an incoming snapshot timestamp.
  pub fn observe_read_ts(&self, read_ts: HlcTs) -> Result<(), KvRpcErr> {
    const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);
    if read_ts != LATEST && read_ts != HlcTs::ZERO && self.clock().last() <= read_ts {
      self
        .clock()
        .observe(read_ts)
        .map_err(|err| KvRpcErr::Internal(err.to_string().into()))?;
    }
    Ok(())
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
  fn local_commit_floor(&self, shard: ShardId, epoch: Epoch) -> Result<HlcTs, KvRpcErr> {
    let served = self
      .mgr
      .served_through(shard, epoch)
      .map_err(map_shard_err)?;
    Ok(served.max(self.clock().last()))
  }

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
          key_only: false,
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

  batch_get_trait_methods!(
    txn_get / txn_get_ref(KvTxnGetReq) -> KvTxnGetResp => txn_get_impl,
    txn_scan / txn_scan_ref(KvTxnScanReq) -> KvTxnScanResp => txn_scan_impl,
    txn_batch_get / txn_batch_get_ref(KvTxnBatchGetReq) -> KvTxnBatchGetResp => txn_batch_get_impl,
    txn_batch_get_leased / txn_batch_get_leased_ref(KvTxnBatchGetLeasedReq)
      -> KvTxnBatchGetLeasedResp => txn_batch_get_leased_impl,
  );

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
    let engine = self.engine_for(shard, epoch)?;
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
    // A continuation must keep the same read window even across batch commits.
    let guard = self.begin_snapshot(shard, engine.epoch(), read_ts).await?;
    let mut scan = KvTxnScanReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: shard.0,
      epoch: epoch.map(|e| e.0),
      start: req.start,
      end: req.end,
      reverse: false,
      key_only: true,
      limit: DELETE_RANGE_BATCH,
      read_ms: read_ts.physical_ms,
      read_log: read_ts.logical,
    };
    let mut deleted = 0_u64;
    loop {
      self
        .mgr
        .validate_read(&guard, self.live_now_ms()?)
        .map_err(map_shard_err)?;
      let span = ReadSpan::Range(&scan.start, &scan.end);
      let seq = read::snapshot_seq(&engine, read_ts, span)?;
      let resp = scan::txn_scan(engine.clone(), &scan, read_ts).await?;
      self
        .mgr
        .validate_read(&guard, self.live_now_ms()?)
        .map_err(map_shard_err)?;
      if seq != read::snapshot_seq(&engine, read_ts, span)? {
        return Err(KvRpcErr::KeyLocked);
      }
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
      self
        .commit_point_ops(shard, Some(engine.epoch()), ops)
        .await?;
      deleted = deleted.saturating_add(batch_cnt);
      if !has_more || (!scan.end.is_empty() && next_start >= scan.end) {
        break;
      }
      scan.start = next_start;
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

  async fn reader_register(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRegReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    self.reader_register_impl(shard, epoch, req).await
  }

  async fn reader_renew(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRenewReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    self.reader_renew_impl(shard, epoch, req).await
  }

  async fn reader_release(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderReleaseReq,
  ) -> Result<(), KvRpcErr> {
    self.reader_release_impl(shard, epoch, req).await
  }

  async fn reader_report_safe(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvMemberSafeReportReq,
  ) -> Result<KvMemberSafeReportResp, KvRpcErr> {
    self.reader_report_safe_impl(shard, epoch, req).await
  }

  batch_get_trait_methods!(
    txn_get_leased / txn_get_leased_ref(KvTxnGetLeasedReq) -> KvTxnGetResp => txn_get_leased_impl,
    txn_scan_leased / txn_scan_leased_ref(KvTxnScanLeasedReq) -> KvTxnScanResp
      => txn_scan_leased_impl,
  );

  async fn txn_register_shards(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnRegisterShardsReq,
  ) -> Result<(), KvRpcErr> {
    self.txn_register_shards_impl(shard, epoch, req).await
  }

  async fn txn_confirm_shards(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnConfirmShardsReq,
  ) -> Result<KvTxnConfirmShardsResp, KvRpcErr> {
    self.txn_confirm_shards_impl(shard, epoch, req).await
  }

  async fn txn_cleanup_txns(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCleanupReq,
  ) -> Result<KvTxnCleanupResp, KvRpcErr> {
    self.txn_cleanup_txns_impl(shard, epoch, req).await
  }
}

pub(crate) fn map_shard_err(err: ShardErr) -> KvRpcErr {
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
    ShardErr::SnapshotTooOld { .. } => KvRpcErr::SnapshotTooOld,
    other => KvRpcErr::Internal(other.to_string().into()),
  }
}
