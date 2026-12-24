//! [`ShardKvStore`] implementation backed by [`ShardMgr`] and durable 2PC participant logs.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  rc::Rc,
};

use anydb_kv_shard::{ShardErr, ShardMgr};
use anydb_kv_txn::{
  CdcPollErr, IntentReadAction, ShardWalCdcCache, TxnDecision, TxnStatus, check_intent_for_read,
  decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_user_end, encode_user_prefix,
  is_meta_key, participant_abort, participant_commit, participant_status, participant_unlock,
  poll_shard_cdc_cached, scan_intents_in_range,
};
use anydb_spi_kv::CdcCursor;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_trait::FsExtDriver;
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, HlcTs, SysWallClock, WallClock};
use ihash::{HashMap, HashMapExt};

use crate::{
  pess_lock::PessLockMgr,
  proto::{
    KV_WIRE_VERSION, KvRpcErr, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq,
    KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp,
    KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp,
    KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_DECISION_ABORTED,
    TXN_DECISION_COMMITTED, TXN_DECISION_PENDING, TXN_GET_LOCKED, TXN_GET_OK, TXN_SCAN_LOCKED,
    TXN_SCAN_OK, TXN_STATUS_ABORTED, TXN_STATUS_COMMITTED, TXN_STATUS_PENDING, TXN_STATUS_UNKNOWN,
    map_kv_to_rpc_err,
  },
  proto_cdc::{KvCdcEvent, KvPollCdcReq, KvPollCdcResp},
  server::KvLocalStore,
};

pub(crate) const MAX_KEY_LEN: usize = 4096;
const MAX_CDC_CACHE_SHARDS: usize = 4096;
type CdcCacheEntry = Rc<RefCell<ShardWalCdcCache>>;
type CdcCacheMap = Rc<RefCell<HashMap<ShardId, CdcCacheEntry>>>;

/// [`KvLocalStore`] adapter backed by [`ShardMgr`] and durable 2PC participant logs.
pub struct ShardKvStore<O, D: FsExtDriver, W: WallClock = SysWallClock> {
  pub(crate) mgr: Rc<ShardMgr<O, D>>,
  pub(crate) clock: Rc<HlcClock<W>>,
  clock_override: Option<Rc<Cell<u64>>>,
  pub(crate) pess_locks: PessLockMgr,
  cdc_cache_map: CdcCacheMap,
}

impl<O, D: FsExtDriver, W: WallClock> Clone for ShardKvStore<O, D, W> {
  fn clone(&self) -> Self {
    Self {
      mgr: Rc::clone(&self.mgr),
      clock: Rc::clone(&self.clock),
      clock_override: self.clock_override.as_ref().map(Rc::clone),
      pess_locks: self.pess_locks.clone(),
      cdc_cache_map: Rc::clone(&self.cdc_cache_map),
    }
  }
}

impl<O: ObjStore + Clone, D: FsExtDriver> ShardKvStore<O, D, SysWallClock> {
  /// Wraps a shard manager reading live lease expiration in `mgr`'s clock / `hio_exec::try_now_ms()` domain.
  pub fn new(mgr: Rc<ShardMgr<O, D>>) -> Self {
    let clock = HlcClock::system(DEFAULT_MAX_DRIFT_MS).unwrap_or_else(|_| {
      // `DEFAULT_MAX_DRIFT_MS` is non-zero, so `HlcClock::system` cannot fail here.
      HlcClock::new(SysWallClock, 500).unwrap_or_else(|_| unreachable!())
    });
    Self {
      mgr,
      clock: Rc::new(clock),
      clock_override: None,
      pess_locks: PessLockMgr::new(),
      cdc_cache_map: Rc::new(RefCell::new(HashMap::new())),
    }
  }
}

impl<O: ObjStore + Clone, D: FsExtDriver, W: WallClock> ShardKvStore<O, D, W> {
  /// Wraps a shard manager with an explicit HLC clock and shared logical clock reading.
  pub fn with_clock(
    mgr: Rc<ShardMgr<O, D>>,
    clock: Rc<HlcClock<W>>,
    now_ms: Rc<Cell<u64>>,
  ) -> Self {
    Self {
      mgr,
      clock,
      clock_override: Some(now_ms),
      pess_locks: PessLockMgr::new(),
      cdc_cache_map: Rc::new(RefCell::new(HashMap::new())),
    }
  }

  fn cdc_cache_for(&self, shard: ShardId) -> Rc<RefCell<ShardWalCdcCache>> {
    let mut map = self.cdc_cache_map.borrow_mut();
    if let Some(cache) = map.get(&shard) {
      return Rc::clone(cache);
    }
    if map.len() >= MAX_CDC_CACHE_SHARDS {
      map.retain(|sid, _| self.mgr.lease(*sid).is_some());
      if map.len() >= MAX_CDC_CACHE_SHARDS
        && let Some(&evict_sid) = map.keys().next()
      {
        map.remove(&evict_sid);
      }
    }
    let cache = Rc::new(RefCell::new(ShardWalCdcCache::new()));
    map.insert(shard, Rc::clone(&cache));
    cache
  }

  pub(crate) fn live_now_ms(&self) -> u64 {
    self
      .clock_override
      .as_ref()
      .map_or_else(|| self.mgr.current_now_ms(), |c| c.get())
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
    let now_ms = self.live_now_ms();
    self.pess_locks.purge_expired(now_ms);
    self.pess_locks.purge_stale_shards(|shard, lock_epoch| {
      let Some(lease) = self.mgr.lease(shard) else {
        return true;
      };
      if let Some(ep) = lock_epoch
        && ep != lease.epoch
      {
        return true;
      }
      matches!(
        self.mgr.engine(shard, now_ms),
        Err(ShardErr::Draining(_) | ShardErr::ShardNotHeld(_) | ShardErr::LeaseExpired(_))
      )
    });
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
    self
      .mgr
      .engine(shard, self.live_now_ms())
      .map_err(map_shard_err)
  }
}

impl<O: ObjStore + Clone, D: FsExtDriver, W: WallClock> KvLocalStore for ShardKvStore<O, D, W> {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    if let IntentReadAction::Resolve(_) =
      check_intent_for_read(&engine, key, HlcTs::new(u64::MAX, u32::MAX))
        .await
        .map_err(map_kv_to_rpc_err)?
    {
      return Err(KvRpcErr::KeyLocked);
    }
    engine
      .get(key)
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    engine
      .put(key, val)
      .await
      .map(|_| ())
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))
  }

  async fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    engine
      .delete(key)
      .await
      .map(|_| ())
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))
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
    let engine = self.engine_for(shard, epoch)?;
    let res = participant_commit(
      &engine,
      &self.clock,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      HlcTs::new(req.commit_ms, req.commit_log),
    )
    .await
    .map_err(map_kv_to_rpc_err)?;
    Ok(KvTxnCommitResp {
      commit_ms: res.commit_ts.physical_ms,
      commit_log: res.commit_ts.logical,
    })
  }

  async fn txn_abort(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    participant_abort(
      &engine,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      &req.primary_key,
    )
    .await
    .map_err(map_kv_to_rpc_err)
  }

  async fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    let st = participant_status(
      &engine,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
    )
    .await
    .map_err(map_kv_to_rpc_err)?;
    let hlc_now_ms = self
      .clock
      .now()
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?
      .physical_ms;
    Ok(match st {
      TxnStatus::Unknown => KvTxnStatusResp {
        status: TXN_STATUS_UNKNOWN,
        commit_ms: 0,
        commit_log: 0,
        expire_ms: 0,
        hlc_now_ms,
        primary_key: Vec::new(),
      },
      TxnStatus::Pending {
        expire_ms,
        primary_key,
      } => KvTxnStatusResp {
        status: TXN_STATUS_PENDING,
        commit_ms: 0,
        commit_log: 0,
        expire_ms,
        hlc_now_ms,
        primary_key,
      },
      TxnStatus::Committed { commit_ts } => KvTxnStatusResp {
        status: TXN_STATUS_COMMITTED,
        commit_ms: commit_ts.physical_ms,
        commit_log: commit_ts.logical,
        expire_ms: 0,
        hlc_now_ms,
        primary_key: Vec::new(),
      },
      TxnStatus::Aborted => KvTxnStatusResp {
        status: TXN_STATUS_ABORTED,
        commit_ms: 0,
        commit_log: 0,
        expire_ms: 0,
        hlc_now_ms,
        primary_key: Vec::new(),
      },
    })
  }

  async fn txn_unlock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    let hint = match req.decision_kind {
      TXN_DECISION_PENDING => Some(TxnDecision::Pending),
      TXN_DECISION_COMMITTED => Some(TxnDecision::Committed {
        commit_ts: HlcTs::new(req.commit_ms, req.commit_log),
      }),
      TXN_DECISION_ABORTED => Some(TxnDecision::Aborted),
      _ => None,
    };
    participant_unlock(
      &engine,
      &self.clock,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      &req.key_li,
      hint,
    )
    .await
    .map_err(map_kv_to_rpc_err)
  }

  async fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    if let IntentReadAction::Resolve(intent) = check_intent_for_read(&engine, &req.key, read_ts)
      .await
      .map_err(map_kv_to_rpc_err)?
    {
      return Ok(KvTxnGetResp {
        state: TXN_GET_LOCKED,
        found: false,
        val: Vec::new(),
        ver_ms: 0,
        ver_log: 0,
        lock_txn_id: intent.txn_id,
        lock_start_ms: intent.start_ts.physical_ms,
        lock_start_log: intent.start_ts.logical,
        lock_primary: intent.primary_key,
        lock_expire_ms: intent.expire_ms,
      });
    }
    let start = encode_mvcc_key(&req.key, read_ts);
    let end = encode_user_end(&req.key);
    let rows = engine
      .scan(&start, &end, false, 1)
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    let Some((raw_k, raw_v)) = rows.into_iter().next() else {
      return Ok(KvTxnGetResp {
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
      });
    };
    let (_, ver_ts) =
      decode_mvcc_key(&raw_k).ok_or_else(|| KvRpcErr::Internal("corrupt mvcc key".into()))?;
    match decode_mvcc_val(&raw_v) {
      Some(Some(val)) => Ok(KvTxnGetResp {
        state: TXN_GET_OK,
        found: true,
        val: val.to_vec(),
        ver_ms: ver_ts.physical_ms,
        ver_log: ver_ts.logical,
        lock_txn_id: 0,
        lock_start_ms: 0,
        lock_start_log: 0,
        lock_primary: Vec::new(),
        lock_expire_ms: 0,
      }),
      Some(None) => Ok(KvTxnGetResp {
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
      }),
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
    self.txn_single_commit_impl(shard, epoch, req, commit_ts).await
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
    if req.limit == 0 || (!req.end.is_empty() && req.start == req.end) {
      return Ok(KvTxnScanResp {
        state: TXN_SCAN_OK,
        item_li: Vec::new(),
        has_more: false,
        lock_key: Vec::new(),
        lock_txn_id: 0,
        lock_start_ms: 0,
        lock_start_log: 0,
        lock_primary: Vec::new(),
        lock_expire_ms: 0,
      });
    }
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    let intent_li = scan_intents_in_range(&engine, &req.start, &req.end)
      .await
      .map_err(map_kv_to_rpc_err)?;
    let blocking_intent = if req.reverse {
      intent_li
        .into_iter()
        .rev()
        .find(|(_, intent)| intent.start_ts <= read_ts)
    } else {
      intent_li
        .into_iter()
        .find(|(_, intent)| intent.start_ts <= read_ts)
    };
    if let Some((lock_key, intent)) = blocking_intent {
      return Ok(KvTxnScanResp {
        state: TXN_SCAN_LOCKED,
        item_li: Vec::new(),
        has_more: false,
        lock_key,
        lock_txn_id: intent.txn_id,
        lock_start_ms: intent.start_ts.physical_ms,
        lock_start_log: intent.start_ts.logical,
        lock_primary: intent.primary_key,
        lock_expire_ms: intent.expire_ms,
      });
    }

    let start_enc = encode_user_prefix(&req.start);
    let end_enc = if req.end.is_empty() {
      Vec::new()
    } else {
      encode_user_prefix(&req.end)
    };
    let rows = engine
      .scan(&start_enc, &end_enc, false, usize::MAX)
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    let mut latest_map: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for (raw_k, raw_v) in rows {
      if is_meta_key(&raw_k) {
        continue;
      }
      let Some((user_k, ts)) = decode_mvcc_key(&raw_k) else {
        continue;
      };
      if ts > read_ts {
        continue;
      }
      if !req.end.is_empty() && user_k.as_slice() >= req.end.as_slice() {
        continue;
      }
      if user_k.as_slice() < req.start.as_slice() {
        continue;
      }
      let val = decode_mvcc_val(&raw_v)
        .ok_or_else(|| KvRpcErr::Internal("corrupt mvcc val".into()))?
        .map(<[u8]>::to_vec);
      latest_map.entry(user_k).or_insert(val);
    }

    let limit = req.limit as usize;
    let mut item_li = Vec::with_capacity(limit.min(latest_map.len()));
    let mut has_more = false;
    if req.reverse {
      for (key, val_opt) in latest_map.into_iter().rev() {
        if let Some(val) = val_opt {
          if item_li.len() >= limit {
            has_more = true;
            break;
          }
          item_li.push(KvScanItem { key, val });
        }
      }
    } else {
      for (key, val_opt) in latest_map {
        if let Some(val) = val_opt {
          if item_li.len() >= limit {
            has_more = true;
            break;
          }
          item_li.push(KvScanItem { key, val });
        }
      }
    }
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li,
      has_more,
      lock_key: Vec::new(),
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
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
    let now_ms = self.live_now_ms();
    self.pess_locks.purge_expired(now_ms);
    if let Err(err) = self.engine_for(shard, epoch) {
      if let Some(lease) = self.mgr.lease(shard) {
        self.pess_locks.purge_shard_mismatched_epoch(shard, lease.epoch);
      } else {
        self.pess_locks.purge_shard(shard);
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
    let lease_epoch = self.mgr.lease(shard).map(|l| l.epoch);
    if self.pess_locks.has_lock_in_range(
      shard,
      &req.start,
      &req.end,
      self.live_now_ms(),
      lease_epoch,
    ) {
      return Err(KvRpcErr::KeyLocked);
    }
    if !req.check_only {
      return Err(KvRpcErr::Internal(
        "direct shard delete_range requires check_only=true with 2pc".into(),
      ));
    }
    Ok(KvTxnDeleteRangeResp { deleted: 0 })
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
