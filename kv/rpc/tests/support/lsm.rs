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
  KV_WIRE_VERSION, KvCdcEvent, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderLease,
  KvReaderRegReq, KvReaderReleaseReq, KvReaderRenewReq, KvRpcErr, KvScanItem, KvScanReq,
  KvTxnAbortReq, KvTxnBatchGetItem, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp,
  KvTxnBatchGetLock, KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetLeasedReq, KvTxnGetReq, KvTxnGetResp,
  KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanLeasedReq, KvTxnScanReq,
  KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
  LOCK_MODE_EXCLUSIVE, TXN_DECISION_ABORTED, TXN_DECISION_COMMITTED, TXN_GET_LOCKED, TXN_GET_OK,
  TXN_SCAN_LOCKED, TXN_SCAN_OK, TXN_STATUS_ABORTED, TXN_STATUS_COMMITTED, TXN_STATUS_PENDING,
  TXN_STATUS_UNKNOWN, map_kv_to_rpc_err,
};
use anydb_kv_txn::{
  CdcPollErr, IntentReadAction, KeyGateMgr, PrepareReq, TxnDecision, TxnStatus, UnlockGateReq,
  check_intent_for_read, decode_intent_key, decode_intent_record, decode_mvcc_key, decode_mvcc_val,
  encode_mvcc_key, encode_mvcc_val_with_source, encode_user_end, encode_user_prefix, is_meta_key,
  participant_abort_with_gate, participant_commit_with_gate, participant_prepare_with_gate,
  participant_status, participant_unlock_with_gate, poll_shard_cdc_raw,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio::{PlatDriver, buf::io_align};
use hio_cache::RegionCfg;
use hlc_clock::{HlcClock, HlcTs};
use ihash::{HashMap, HashMapExt};

use crate::support::MockWallClock;

pub type LsmShardMap = Rc<RefCell<BTreeMap<u64, (Epoch, LsmEngine<MemObjStore, PlatDriver>)>>>;
pub type TestLockMap = Rc<RefCell<BTreeMap<(u64, Vec<u8>), (u64, u8)>>>;

type Sh = ShardId;
type Ep = Option<Epoch>;
type Dl = Option<DeadlineMs>;
type R<T> = Result<T, KvRpcErr>;

/// Snapshot timestamp admitting unleased reads; every other timestamp is historical.
const LATEST_TS: HlcTs = HlcTs::new(u64::MAX, u32::MAX);

/// Empty `TXN_GET_OK` point read response used as the base of every result.
const EMPTY_GET_RESP: KvTxnGetResp = KvTxnGetResp {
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
  leases: Rc<RefCell<HashMap<(u64, u64), KvReaderLease>>>,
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
      leases: Rc::new(RefCell::new(HashMap::new())),
    }
  }

  pub async fn attach_shard(&self, shard_id: u64, epoch: Epoch) {
    let driver = hio::try_current_driver().expect("active hio driver");
    let cache_dir = self
      .dir
      .join(format!("cache-{}-s{shard_id}-e{}", self.tag, epoch.0));
    let disk = open_region_cache(
      driver,
      RegionCfg::new(&cache_dir, 2, (4 * io_align() as u64).max(256 * 1024)),
    )
    .await
    .unwrap();
    let cache = HybridCache::new(512 * 1024, disk);
    let eng = LsmEngine::open(LsmCfg::mvcc(shard_id, epoch), self.obj.clone(), cache)
      .await
      .unwrap();
    self.shards.borrow_mut().insert(shard_id, (epoch, eng));
  }

  fn engine_checked_with_epoch(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
  ) -> R<(Epoch, LsmEngine<MemObjStore, PlatDriver>)> {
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
    Ok((*held_epoch, eng.clone()))
  }

  fn engine_checked(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
  ) -> R<LsmEngine<MemObjStore, PlatDriver>> {
    self
      .engine_checked_with_epoch(shard, epoch)
      .map(|(_, eng)| eng)
  }

  fn active_lease(&self, shard: ShardId, lease: &KvReaderLease) -> Result<KvReaderLease, KvRpcErr> {
    let leases = self.leases.borrow();
    let held = leases
      .get(&(shard.0, lease.reader_id))
      .copied()
      .ok_or(KvRpcErr::SnapshotTooOld)?;
    if held.shard_id != shard.0 || held.token != lease.token {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    Ok(held)
  }

  async fn write_one(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    op: WriteOp,
  ) -> Result<(), KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let ts = self.clock.now().unwrap();
    eng
      .write_batch(
        vec![WalOp::put(
          encode_mvcc_key(&key, ts),
          encode_mvcc_val_with_source(&op, 0),
        )],
        Some(DurabilityMode::SyncWal),
      )
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    Ok(())
  }

  async fn read_txn_get_at(
    &self,
    eng: &LsmEngine<MemObjStore, PlatDriver>,
    key: &[u8],
    read_ts: HlcTs,
  ) -> R<KvTxnGetResp> {
    let suf = encode_user_end(key);
    let mut rows = eng
      .scan(&encode_user_prefix(key), &suf, false, 2)
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?
      .into_iter();
    let data_row = match rows.next() {
      None => None,
      Some((k0, v0)) => {
        if decode_intent_key(&k0).as_deref() == Some(key) {
          let intent = decode_intent_record(&v0).map_err(map_kv_to_rpc_err)?;
          if intent.start_ts <= read_ts {
            let lock_primary = if intent.primary_key.is_empty()
              && let TxnStatus::Pending { primary_key, .. } =
                participant_status(eng, intent.txn_id, intent.start_ts)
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
              ..EMPTY_GET_RESP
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
      && uk == key
    {
      let picked = if ts <= read_ts {
        Some((ts, rv))
      } else {
        eng
          .scan(&encode_mvcc_key(key, read_ts), &suf, false, 1)
          .await
          .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?
          .into_iter()
          .find_map(|(k, v)| {
            let (k_uk, k_ts) = decode_mvcc_key(&k)?;
            (k_uk == key && k_ts <= read_ts).then_some((k_ts, v))
          })
      };
      if let Some((ver_ts, raw_v)) = picked {
        return Ok(match decode_mvcc_val(&raw_v).flatten() {
          Some(v) => KvTxnGetResp {
            found: true,
            val: v.to_vec(),
            ver_ms: ver_ts.physical_ms,
            ver_log: ver_ts.logical,
            ..EMPTY_GET_RESP
          },
          None => EMPTY_GET_RESP,
        });
      }
    }
    Ok(EMPTY_GET_RESP)
  }

  async fn read_txn_get(&self, shard: Sh, epoch: Ep, req: KvTxnGetReq) -> R<KvTxnGetResp> {
    check_wire(req.wire_ver)?;
    let eng = self.engine_checked(shard, epoch)?;
    self
      .read_txn_get_at(&eng, &req.key, HlcTs::new(req.read_ms, req.read_log))
      .await
  }

  async fn read_txn_batch_get_at(
    &self,
    eng: &LsmEngine<MemObjStore, PlatDriver>,
    key_li: &[Vec<u8>],
    read_ts: HlcTs,
  ) -> R<KvTxnBatchGetResp> {
    let mut item_li = Vec::with_capacity(key_li.len());
    let mut lock_li = Vec::new();
    for (idx, key) in key_li.iter().enumerate() {
      let slot = u32::try_from(idx)
        .map_err(|_| KvRpcErr::Internal("batch_get key list too large".into()))?;
      let resp = self.read_txn_get_at(eng, key, read_ts).await?;
      if resp.state == TXN_GET_LOCKED {
        lock_li.push(KvTxnBatchGetLock {
          idx: slot,
          key: key.clone(),
          txn_id: resp.lock_txn_id,
          start_ms: resp.lock_start_ms,
          start_log: resp.lock_start_log,
          primary_key: resp.lock_primary,
          expire_ms: resp.lock_expire_ms,
        });
      } else {
        item_li.push(KvTxnBatchGetItem {
          idx: slot,
          found: resp.found,
          val: resp.val,
          ver_ms: resp.ver_ms,
          ver_log: resp.ver_log,
        });
      }
    }
    Ok(KvTxnBatchGetResp { item_li, lock_li })
  }

  async fn read_txn_scan(&self, shard: Sh, epoch: Ep, req: KvTxnScanReq) -> R<KvTxnScanResp> {
    check_wire(req.wire_ver)?;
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
        .map_err(map_kv_to_rpc_err)?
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
}

fn check_wire(ver: u16) -> R<()> {
  (ver == KV_WIRE_VERSION)
    .then_some(())
    .ok_or(KvRpcErr::InvalidRange)
}

impl KvLocalStore for TestLsmStore {
  async fn get(&self, shard: Sh, epoch: Ep, key: &[u8]) -> R<Option<Vec<u8>>> {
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

  async fn put(&self, shard: Sh, epoch: Ep, key: Vec<u8>, val: Vec<u8>) -> R<()> {
    self.write_one(shard, epoch, key, WriteOp::Put(val)).await
  }

  async fn delete(&self, shard: Sh, epoch: Ep, key: Vec<u8>) -> R<()> {
    self.write_one(shard, epoch, key, WriteOp::Delete).await
  }

  async fn scan(&self, shard: Sh, epoch: Ep, req: &KvScanReq) -> R<Vec<KvScanItem>> {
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
          key_only: false,
          limit: req.limit,
          read_ms: u64::MAX,
          read_log: u32::MAX,
        },
      )
      .await?;
    Ok(resp.item_li)
  }

  async fn txn_prepare(&self, shard: Sh, epoch: Ep, req: KvTxnPrepareReq) -> R<KvTxnPrepareResp> {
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
    .map_err(map_kv_to_rpc_err)?;
    Ok(KvTxnPrepareResp {
      observed_ms: observed.physical_ms,
      observed_log: observed.logical,
    })
  }

  async fn txn_commit(&self, shard: Sh, epoch: Ep, req: KvTxnCommitReq) -> R<KvTxnCommitResp> {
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
    .map_err(map_kv_to_rpc_err)?;
    Ok(KvTxnCommitResp {
      commit_ms: res.commit_ts.physical_ms,
      commit_log: res.commit_ts.logical,
    })
  }

  async fn txn_abort(&self, shard: Sh, epoch: Ep, req: KvTxnAbortReq) -> R<()> {
    let eng = self.engine_checked(shard, epoch)?;
    participant_abort_with_gate(
      &eng,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      &req.primary_key,
      &self.key_gates,
    )
    .await
    .map_err(map_kv_to_rpc_err)
  }

  async fn txn_status(&self, shard: Sh, epoch: Ep, req: KvTxnStatusReq) -> R<KvTxnStatusResp> {
    let eng = self.engine_checked(shard, epoch)?;
    let st = participant_status(&eng, req.txn_id, HlcTs::new(req.start_ms, req.start_log))
      .await
      .map_err(map_kv_to_rpc_err)?;
    let hlc_now_ms = self.clock.now().unwrap().physical_ms;
    let (status, commit_ts, expire_ms, primary_key) = match st {
      TxnStatus::Committed { commit_ts } => (TXN_STATUS_COMMITTED, commit_ts, 0, Vec::new()),
      TxnStatus::Aborted => (TXN_STATUS_ABORTED, HlcTs::ZERO, 0, Vec::new()),
      TxnStatus::Pending {
        expire_ms,
        primary_key,
      } => (TXN_STATUS_PENDING, HlcTs::ZERO, expire_ms, primary_key),
      TxnStatus::Unknown => (TXN_STATUS_UNKNOWN, HlcTs::ZERO, 0, Vec::new()),
    };
    Ok(KvTxnStatusResp {
      status,
      commit_ms: commit_ts.physical_ms,
      commit_log: commit_ts.logical,
      expire_ms,
      hlc_now_ms,
      primary_key,
    })
  }

  async fn txn_unlock(&self, shard: Sh, epoch: Ep, req: KvTxnUnlockReq) -> R<()> {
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
    .map_err(map_kv_to_rpc_err)
  }

  async fn txn_get(&self, shard: Sh, epoch: Ep, req: KvTxnGetReq) -> R<KvTxnGetResp> {
    if HlcTs::new(req.read_ms, req.read_log) != LATEST_TS {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    self.read_txn_get(shard, epoch, req).await
  }

  async fn txn_batch_get(
    &self,
    shard: Sh,
    epoch: Ep,
    req: KvTxnBatchGetReq,
  ) -> R<KvTxnBatchGetResp> {
    check_wire(req.wire_ver)?;
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    if read_ts != LATEST_TS {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let eng = self.engine_checked(shard, epoch)?;
    self.read_txn_batch_get_at(&eng, &req.key_li, read_ts).await
  }

  async fn txn_single_commit(
    &self,
    shard: Sh,
    epoch: Ep,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> R<KvTxnCommitResp> {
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

  async fn txn_scan(&self, shard: Sh, epoch: Ep, req: KvTxnScanReq) -> R<KvTxnScanResp> {
    if HlcTs::new(req.read_ms, req.read_log) != LATEST_TS {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    self.read_txn_scan(shard, epoch, req).await
  }

  async fn txn_lock(
    &self,
    shard: Sh,
    epoch: Ep,
    req: KvTxnLockReq,
    _deadline: Dl,
  ) -> R<KvTxnLockResp> {
    check_wire(req.wire_ver)?;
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

  async fn txn_unlock_pess(&self, shard: Sh, epoch: Ep, req: KvTxnUnlockPessReq) -> R<()> {
    check_wire(req.wire_ver)?;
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
    shard: Sh,
    epoch: Ep,
    req: KvTxnDeleteRangeReq,
  ) -> R<KvTxnDeleteRangeResp> {
    check_wire(req.wire_ver)?;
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

  async fn poll_cdc(&self, shard: Sh, epoch: Ep, req: KvPollCdcReq) -> R<KvPollCdcResp> {
    let eng = self.engine_checked(shard, epoch)?;
    let after = CdcCursor::new(HlcTs::new(req.after_ms, req.after_log), req.after_seq);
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

  async fn reader_register(&self, shard: Sh, epoch: Ep, req: KvReaderRegReq) -> R<KvReaderLease> {
    if req.shard_id != shard.0 || req.reader_id == 0 || req.ttl_ms == 0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let held = {
      let map = self.shards.borrow();
      let (epoch, _) = map.get(&shard.0).ok_or(KvRpcErr::NotHeld(shard))?;
      *epoch
    };
    if epoch.is_some_and(|e| e != held) || req.epoch.is_some_and(|e| e != held.0) {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let lease = KvReaderLease {
      shard_id: shard.0,
      epoch: req.epoch.unwrap_or_else(|| epoch.map_or(1, |e| e.0)),
      coverage_ver: 1,
      reader_id: req.reader_id,
      token: 1,
      member: req.member,
      read_ms: req.read_ms,
      read_log: req.read_log,
      expire_ms: u64::MAX / 2,
    };
    let lease_key = (shard.0, lease.reader_id);
    self.leases.borrow_mut().insert(lease_key, lease);
    Ok(lease)
  }

  async fn reader_renew(&self, shard: Sh, epoch: Ep, req: KvReaderRenewReq) -> R<KvReaderLease> {
    let _ = self.engine_checked(shard, epoch)?;
    self.active_lease(shard, &req.lease)?;
    Ok(req.lease)
  }

  async fn reader_release(&self, shard: Sh, epoch: Ep, req: KvReaderReleaseReq) -> R<()> {
    let _ = self.engine_checked(shard, epoch)?;
    self.active_lease(shard, &req.lease)?;
    let lease_key = (shard.0, req.lease.reader_id);
    self.leases.borrow_mut().remove(&lease_key);
    Ok(())
  }

  async fn txn_get_leased(&self, shard: Sh, epoch: Ep, req: KvTxnGetLeasedReq) -> R<KvTxnGetResp> {
    let lease = self.active_lease(shard, &req.lease)?;
    let inner = KvTxnGetReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: shard.0,
      epoch: epoch.map(|e| e.0),
      key: req.key,
      read_ms: lease.read_ms,
      read_log: lease.read_log,
    };
    self.read_txn_get(shard, epoch, inner).await
  }

  async fn txn_batch_get_leased(
    &self,
    shard: Sh,
    epoch: Ep,
    req: KvTxnBatchGetLeasedReq,
  ) -> R<KvTxnBatchGetLeasedResp> {
    check_wire(req.wire_ver)?;
    if req.lease.shard_id != shard.0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let (held_epoch, eng) = self.engine_checked_with_epoch(shard, epoch)?;
    if req.lease.epoch != held_epoch.0 {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected: held_epoch,
        hint_owner: None,
      });
    }
    let lease = self.active_lease(shard, &req.lease)?;
    let resp = self
      .read_txn_batch_get_at(&eng, &req.key_li, HlcTs::new(lease.read_ms, lease.read_log))
      .await?;
    Ok(KvTxnBatchGetLeasedResp {
      item_li: resp.item_li,
      lock_li: resp.lock_li,
    })
  }

  async fn txn_scan_leased(
    &self,
    shard: Sh,
    epoch: Ep,
    req: KvTxnScanLeasedReq,
  ) -> R<KvTxnScanResp> {
    let lease = self.active_lease(shard, &req.lease)?;
    let inner = KvTxnScanReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: shard.0,
      epoch: epoch.map(|e| e.0),
      start: req.start,
      end: req.end,
      reverse: req.reverse,
      key_only: req.key_only,
      limit: req.limit,
      read_ms: lease.read_ms,
      read_log: lease.read_log,
    };
    self.read_txn_scan(shard, epoch, inner).await
  }
}
