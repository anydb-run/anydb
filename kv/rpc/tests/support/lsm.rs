//! Shared `TestLsmStore` `KvLocalStore` harness backed by `LsmEngine` shards.

use core::cell::RefCell;
use std::{
  collections::BTreeMap,
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine};
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvCdcEvent, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcErr, KvScanItem,
  KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq, LOCK_MODE_EXCLUSIVE, TXN_DECISION_ABORTED,
  TXN_DECISION_COMMITTED, TXN_GET_LOCKED, TXN_GET_OK, TXN_SCAN_LOCKED, TXN_SCAN_OK,
  TXN_STATUS_ABORTED, TXN_STATUS_COMMITTED, TXN_STATUS_PENDING, TXN_STATUS_UNKNOWN,
  map_kv_to_rpc_err,
};
use anydb_kv_txn::{
  CdcPollErr, IntentReadAction, KeyGateMgr, PrepareReq, TxnDecision, TxnStatus, UnlockGateReq,
  check_intent_for_read, decode_intent_key, decode_intent_record, decode_mvcc_key, decode_mvcc_val,
  encode_mvcc_key, encode_mvcc_val_with_source, encode_user_end, encode_user_prefix, is_meta_key,
  participant_abort_with_gate, participant_commit_with_gate, participant_prepare_with_gate,
  participant_status, participant_unlock_with_gate, poll_shard_cdc_raw,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::KvErr;
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio::PlatDriver;
use hio_cache::RegionCfg;
use hlc_clock::{HlcClock, HlcTs};

use crate::support::MockWallClock;

pub type LsmShardMap = Rc<RefCell<BTreeMap<u64, (Epoch, LsmEngine<MemObjStore, PlatDriver>)>>>;
pub type TestLockMap = Rc<RefCell<BTreeMap<(u64, Vec<u8>), (u64, u8)>>>;

/// In-process `KvLocalStore` backed by per-shard `LsmEngine` instances.
#[derive(Clone)]
pub struct TestLsmStore {
  dir: PathBuf,
  tag: String,
  obj: MemObjStore,
  clock: Rc<HlcClock<MockWallClock>>,
  pub shards: LsmShardMap,
  pub locks: TestLockMap,
  pub key_gates: KeyGateMgr,
}

impl TestLsmStore {
  pub fn new(dir: &Path, tag: &str, obj: MemObjStore, clock: Rc<HlcClock<MockWallClock>>) -> Self {
    Self {
      dir: dir.to_path_buf(),
      tag: tag.to_owned(),
      obj,
      clock,
      shards: Rc::new(RefCell::new(BTreeMap::new())),
      locks: Rc::new(RefCell::new(BTreeMap::new())),
      key_gates: KeyGateMgr::new(),
    }
  }

  pub async fn attach_shard(&self, shard_id: u64, epoch: Epoch) {
    let driver = hio::try_current_driver().expect("active hio driver");
    let cache_dir = self
      .dir
      .join(format!("cache-{}-s{shard_id}-e{}", self.tag, epoch.0));
    let disk = open_region_cache(driver, RegionCfg::new(&cache_dir, 2, 16 * 1024))
      .await
      .unwrap();
    let cache = HybridCache::new(512 * 1024, disk, self.obj.clone());
    let eng = LsmEngine::open(LsmCfg::new(shard_id, epoch), self.obj.clone(), cache)
      .await
      .unwrap();
    self.shards.borrow_mut().insert(shard_id, (epoch, eng));
  }

  fn engine_checked(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
  ) -> Result<LsmEngine<MemObjStore, PlatDriver>, KvRpcErr> {
    let map = self.shards.borrow();
    let Some((held_epoch, eng)) = map.get(&shard.0) else {
      return Err(KvRpcErr::NotHeld(shard));
    };
    if let Some(req_ep) = epoch
      && req_ep != *held_epoch
    {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected: *held_epoch,
        hint_owner: None,
      });
    }
    Ok(eng.clone())
  }
}

fn map_kv_err_rpc(err: KvErr) -> KvRpcErr {
  match err {
    KvErr::AlreadyExists => KvRpcErr::AlreadyExists,
    KvErr::KeyNotFound => KvRpcErr::KeyNotFound,
    KvErr::VersionMismatch => KvRpcErr::VersionMismatch,
    KvErr::KeyLocked => KvRpcErr::KeyLocked,
    KvErr::Conflict => KvRpcErr::Conflict,
    KvErr::LockTimeout => KvRpcErr::Timeout,
    KvErr::InvalidRange => KvRpcErr::InvalidRange,
    KvErr::KeyTooLarge => KvRpcErr::KeyTooLarge,
    KvErr::NotOwner { expected, actual } => KvRpcErr::NotOwner { expected, actual },
    KvErr::StaleEpoch { expected, .. } => KvRpcErr::StaleEpoch {
      shard: ShardId(0),
      expected,
      hint_owner: None,
    },
    other => KvRpcErr::Internal(other.to_string().into()),
  }
}

impl KvLocalStore for TestLsmStore {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let read_ts = self.clock.now().unwrap();
    let rows = eng
      .scan(&encode_user_prefix(key), &encode_user_end(key), false, 8)
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    for (rk, rv) in rows {
      if let Some((uk, ts)) = decode_mvcc_key(&rk)
        && uk == key
        && ts <= read_ts
      {
        return Ok(decode_mvcc_val(&rv).flatten().map(<[u8]>::to_vec));
      }
    }
    Ok(None)
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let ts = self.clock.now().unwrap();
    eng
      .write_batch(
        vec![WalOp::put(
          encode_mvcc_key(&key, ts),
          encode_mvcc_val_with_source(&anydb_spi_kv::WriteOp::Put(val), 0),
        )],
        Some(DurabilityMode::SyncWal),
      )
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    Ok(())
  }

  async fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let ts = self.clock.now().unwrap();
    eng
      .write_batch(
        vec![WalOp::put(
          encode_mvcc_key(&key, ts),
          encode_mvcc_val_with_source(&anydb_spi_kv::WriteOp::Delete, 0),
        )],
        Some(DurabilityMode::SyncWal),
      )
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    Ok(())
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
          shard_id: req.shard_id,
          epoch: req.epoch,
          start: req.start.clone(),
          end: req.end.clone(),
          reverse: req.reverse,
          limit: req.limit,
          read_ms: u64::MAX,
          read_log: u32::MAX,
        },
      )
      .await?;
    Ok(resp.item_li)
  }

  async fn txn_prepare(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let mut items = Vec::with_capacity(req.item_li.len());
    for raw in req.item_li {
      let item = raw.into_prepare_item()?;
      if let Some((holder, _)) = self.locks.borrow().get(&(shard.0, item.key.clone()))
        && *holder != req.txn_id
      {
        return Err(KvRpcErr::KeyLocked);
      }
      items.push(item);
    }
    let observed = participant_prepare_with_gate(
      &eng,
      &self.clock,
      PrepareReq {
        txn_id: req.txn_id,
        start_ts: HlcTs::new(req.start_ms, req.start_log),
        primary_key: req.primary_key,
        is_primary: req.is_primary,
        lock_ttl_ms: req.lock_ttl_ms,
        item_li: items,
      },
      &self.key_gates,
    )
    .await
    .map_err(map_kv_err_rpc)?;
    Ok(KvTxnPrepareResp {
      observed_ms: observed.physical_ms,
      observed_log: observed.logical,
    })
  }

  async fn txn_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let res = participant_commit_with_gate(
      &eng,
      &self.clock,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      HlcTs::new(req.commit_ms, req.commit_log),
      &self.key_gates,
    )
    .await
    .map_err(map_kv_err_rpc)?;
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
    let eng = self.engine_checked(shard, epoch)?;
    participant_abort_with_gate(
      &eng,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      &req.primary_key,
      &self.key_gates,
    )
    .await
    .map_err(map_kv_err_rpc)
  }

  async fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let st = participant_status(&eng, req.txn_id, HlcTs::new(req.start_ms, req.start_log))
      .await
      .map_err(map_kv_err_rpc)?;
    let hlc_now_ms = self.clock.now().unwrap().physical_ms;
    Ok(match st {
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
      TxnStatus::Unknown => KvTxnStatusResp {
        status: TXN_STATUS_UNKNOWN,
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
    let eng = self.engine_checked(shard, epoch)?;
    let hint = match req.decision_kind {
      TXN_DECISION_COMMITTED => Some(TxnDecision::Committed {
        commit_ts: HlcTs::new(req.commit_ms, req.commit_log),
      }),
      TXN_DECISION_ABORTED => Some(TxnDecision::Aborted),
      _ => None,
    };
    participant_unlock_with_gate(
      &eng,
      &self.clock,
      UnlockGateReq {
        txn_id: req.txn_id,
        start_ts: HlcTs::new(req.start_ms, req.start_log),
        key_li: &req.key_li,
        decision_hint: hint,
      },
      &self.key_gates,
    )
    .await
    .map_err(map_kv_err_rpc)
  }

  async fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    if req.wire_ver != KV_WIRE_VERSION {
      return Err(KvRpcErr::InvalidRange);
    }
    let eng = self.engine_checked(shard, epoch)?;
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    let mut rows = eng
      .scan(
        &encode_user_prefix(&req.key),
        &encode_user_end(&req.key),
        false,
        2,
      )
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?
      .into_iter();
    let data_row = match rows.next() {
      None => None,
      Some((k0, v0)) => {
        if decode_intent_key(&k0).as_deref() == Some(req.key.as_slice()) {
          let intent = decode_intent_record(&v0).map_err(map_kv_err_rpc)?;
          if intent.start_ts <= read_ts {
            let lock_primary = if intent.primary_key.is_empty()
              && let TxnStatus::Pending { primary_key, .. } =
                participant_status(&eng, intent.txn_id, intent.start_ts)
                  .await
                  .map_err(map_kv_err_rpc)?
            {
              primary_key
            } else {
              intent.primary_key
            };
            return Ok(KvTxnGetResp {
              state: TXN_GET_LOCKED,
              found: false,
              val: Vec::new(),
              ver_ms: 0,
              ver_log: 0,
              lock_txn_id: intent.txn_id,
              lock_start_ms: intent.start_ts.physical_ms,
              lock_start_log: intent.start_ts.logical,
              lock_primary,
              lock_expire_ms: intent.expire_ms,
            });
          }
          rows.next()
        } else {
          Some((k0, v0))
        }
      }
    };

    if let Some((rk, rv)) = data_row
      && let Some((uk, ts)) = decode_mvcc_key(&rk)
      && uk == req.key
    {
      let picked = if ts <= read_ts {
        Some((ts, rv))
      } else {
        eng
          .scan(
            &encode_mvcc_key(&req.key, read_ts),
            &encode_user_end(&req.key),
            false,
            1,
          )
          .await
          .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?
          .into_iter()
          .find_map(|(k, v)| {
            let (k_uk, k_ts) = decode_mvcc_key(&k)?;
            (k_uk == req.key && k_ts <= read_ts).then_some((k_ts, v))
          })
      };
      if let Some((ver_ts, raw_v)) = picked {
        return Ok(match decode_mvcc_val(&raw_v).flatten() {
          Some(v) => KvTxnGetResp {
            state: TXN_GET_OK,
            found: true,
            val: v.to_vec(),
            ver_ms: ver_ts.physical_ms,
            ver_log: ver_ts.logical,
            lock_txn_id: 0,
            lock_start_ms: 0,
            lock_start_log: 0,
            lock_primary: Vec::new(),
            lock_expire_ms: 0,
          },
          None => KvTxnGetResp {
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
          },
        });
      }
    }
    Ok(KvTxnGetResp {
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
    })
  }

  async fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self.txn_prepare(shard, epoch, req.clone()).await?;
    self
      .txn_commit(
        shard,
        epoch,
        KvTxnCommitReq {
          shard_id: shard.0,
          epoch: epoch.map(|e| e.0),
          txn_id: req.txn_id,
          start_ms: req.start_ms,
          start_log: req.start_log,
          commit_ms: commit_ts.physical_ms,
          commit_log: commit_ts.logical,
        },
      )
      .await
  }

  async fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    if req.wire_ver != KV_WIRE_VERSION {
      return Err(KvRpcErr::InvalidRange);
    }
    let eng = self.engine_checked(shard, epoch)?;
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    let start_bound = if req.start.is_empty() {
      Vec::new()
    } else {
      encode_user_prefix(&req.start)
    };
    let end_bound = if req.end.is_empty() {
      Vec::new()
    } else {
      encode_user_prefix(&req.end)
    };
    let rows = eng
      .scan(&start_bound, &end_bound, false, usize::MAX)
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    let mut visible: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for (rk, rv) in rows {
      if is_meta_key(&rk) {
        continue;
      }
      let Some((uk, ts)) = decode_mvcc_key(&rk) else {
        continue;
      };
      if uk.as_slice() < req.start.as_slice()
        || (!req.end.is_empty() && uk.as_slice() >= req.end.as_slice())
      {
        continue;
      }
      if ts > read_ts || visible.contains_key(&uk) {
        continue;
      }
      if let IntentReadAction::Resolve(intent) = check_intent_for_read(&eng, &uk, read_ts)
        .await
        .map_err(map_kv_err_rpc)?
      {
        return Ok(KvTxnScanResp {
          state: TXN_SCAN_LOCKED,
          item_li: Vec::new(),
          has_more: false,
          lock_key: uk,
          lock_txn_id: intent.txn_id,
          lock_start_ms: intent.start_ts.physical_ms,
          lock_start_log: intent.start_ts.logical,
          lock_primary: intent.primary_key,
          lock_expire_ms: intent.expire_ms,
        });
      }
      visible.insert(uk, decode_mvcc_val(&rv).flatten().map(<[u8]>::to_vec));
    }
    let mut out: Vec<KvScanItem> = visible
      .into_iter()
      .filter_map(|(k, v)| v.map(|val| KvScanItem { key: k, val }))
      .collect();
    if req.reverse {
      out.reverse();
    }
    let limit = req.limit as usize;
    let has_more = out.len() > limit;
    if has_more {
      out.truncate(limit);
    }
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li: out,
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
    _deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    if req.wire_ver != KV_WIRE_VERSION {
      return Err(KvRpcErr::InvalidRange);
    }
    let _ = self.engine_checked(shard, epoch)?;
    let mut locks = self.locks.borrow_mut();
    for k in &req.key_li {
      if let Some((holder, mode)) = locks.get(&(shard.0, k.clone()))
        && *holder != req.txn_id
        && (*mode == LOCK_MODE_EXCLUSIVE || req.mode == LOCK_MODE_EXCLUSIVE)
      {
        return Err(KvRpcErr::KeyLocked);
      }
    }
    for k in req.key_li {
      locks.insert((shard.0, k), (req.txn_id, req.mode));
    }
    let ts = self.clock.now().unwrap();
    Ok(KvTxnLockResp {
      lock_ms: ts.physical_ms,
      lock_log: ts.logical,
    })
  }

  async fn txn_unlock_pess(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    if req.wire_ver != KV_WIRE_VERSION {
      return Err(KvRpcErr::InvalidRange);
    }
    let _ = self.engine_checked(shard, epoch)?;
    let mut locks = self.locks.borrow_mut();
    if req.key_li.is_empty() {
      locks.retain(|(s, _), (h, _)| !(*s == shard.0 && *h == req.txn_id));
    } else {
      for k in req.key_li {
        if let Some((h, _)) = locks.get(&(shard.0, k.clone()))
          && *h == req.txn_id
        {
          locks.remove(&(shard.0, k));
        }
      }
    }
    Ok(())
  }

  async fn txn_delete_range(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    if req.wire_ver != KV_WIRE_VERSION {
      return Err(KvRpcErr::InvalidRange);
    }
    let _ = self.engine_checked(shard, epoch)?;
    if !req.end.is_empty() && req.start > req.end {
      return Err(KvRpcErr::InvalidRange);
    }
    for (s, k) in self.locks.borrow().keys() {
      if *s == shard.0
        && k.as_slice() >= req.start.as_slice()
        && (req.end.is_empty() || k.as_slice() < req.end.as_slice())
      {
        return Err(KvRpcErr::KeyLocked);
      }
    }
    Ok(KvTxnDeleteRangeResp { deleted: 0 })
  }

  async fn poll_cdc(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let after =
      anydb_spi_kv::CdcCursor::new(HlcTs::new(req.after_ms, req.after_log), req.after_seq);
    let sp = poll_shard_cdc_raw(&eng, after, req.limit as usize, req.include_same_ts)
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
