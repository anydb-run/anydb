//! Batch MVCC read execution and zero-allocation single-key MVCC lookups for [`ShardKvStore`].

use anydb_kv_lsm::{LsmEngine, PrefixScanReq};
use anydb_kv_shard::ReadGuard;
use anydb_kv_txn::{
  MVCC_KIND_DATA, MVCC_KIND_INTENT, MVCC_TRAILER_LEN, TxnStatus, decode_intent_record,
  decode_mvcc_ts_only, decode_mvcc_val, participant_status,
};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{Epoch, ShardId};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{
  ShardKvStore,
  read::{SNAPSHOT_BLOCK_WAIT, fence_ts, finish_read_attempt, require_latest_read},
  read_err::GuardErrCtx,
};
use crate::{
  proto::{
    KvRpcErr, KvTxnBatchGetItem, KvTxnBatchGetLock, KvTxnBatchGetReq, KvTxnBatchGetResp,
    KvTxnGetReq, KvTxnGetResp, TXN_GET_LOCKED, TXN_GET_OK, map_kv_to_rpc_err,
    validate_batch_get_len,
  },
  proto_reader::{KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp},
};

const STACK_MVCC_KEY_CAP: usize = 64;

enum MvccKeyBuf {
  Stack {
    len: usize,
    buf: [u8; STACK_MVCC_KEY_CAP],
  },
  Heap(Vec<u8>),
}

impl MvccKeyBuf {
  fn with_trailer(user_key: &[u8], trailer_fill: u8) -> Self {
    let total = user_key.len() + MVCC_TRAILER_LEN;
    if total <= STACK_MVCC_KEY_CAP {
      let mut buf = [trailer_fill; STACK_MVCC_KEY_CAP];
      buf[..user_key.len()].copy_from_slice(user_key);
      Self::Stack { len: total, buf }
    } else {
      let mut out = Vec::with_capacity(total);
      out.extend_from_slice(user_key);
      out.resize(total, trailer_fill);
      Self::Heap(out)
    }
  }

  fn user_prefix(user_key: &[u8]) -> Self {
    Self::with_trailer(user_key, 0x00)
  }

  fn user_end(user_key: &[u8]) -> Self {
    Self::with_trailer(user_key, 0xFF)
  }

  fn set_mvcc_ts(&mut self, ts: HlcTs) {
    let bytes = match self {
      Self::Stack { len, buf } => &mut buf[..*len],
      Self::Heap(vec) => vec.as_mut_slice(),
    };
    let ts_off = bytes.len() - MVCC_TRAILER_LEN;
    bytes[ts_off..ts_off + 8].copy_from_slice(&(!ts.physical_ms).to_be_bytes());
    bytes[ts_off + 8..ts_off + 12].copy_from_slice(&(!ts.logical).to_be_bytes());
    bytes[ts_off + 12] = MVCC_KIND_DATA;
  }

  fn as_slice(&self) -> &[u8] {
    match self {
      Self::Stack { len, buf } => &buf[..*len],
      Self::Heap(vec) => vec.as_slice(),
    }
  }
}

#[inline]
fn is_intent_key_for(raw: &[u8], key: &[u8]) -> bool {
  raw.len() == key.len() + MVCC_TRAILER_LEN
    && raw.starts_with(key)
    && raw[key.len()..raw.len() - 1] == [0_u8; 12]
    && raw[raw.len() - 1] == MVCC_KIND_INTENT
}

#[inline]
fn split_mvcc_key(raw: &[u8]) -> Option<(&[u8], HlcTs)> {
  let ts = decode_mvcc_ts_only(raw)?;
  let uk_len = raw.len().checked_sub(MVCC_TRAILER_LEN)?;
  Some((&raw[..uk_len], ts))
}

impl<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver, W: WallClock>
  ShardKvStore<O, D, W>
{
  async fn read_batch_with_guard(
    &self,
    engine: LsmEngine<O, D>,
    guard: ReadGuard,
    read_ts: HlcTs,
    key_li: &[Vec<u8>],
    ctx: GuardErrCtx,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    Box::pin(self.read_batch_with_guard_inner(engine, guard, read_ts, key_li, ctx)).await
  }

  async fn read_batch_with_guard_inner(
    &self,
    engine: LsmEngine<O, D>,
    guard: ReadGuard,
    read_ts: HlcTs,
    key_li: &[Vec<u8>],
    ctx: GuardErrCtx,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    validate_batch_get_len(key_li.len())?;
    let shard = ShardId(engine.shard_id());
    let mut pending: Option<KvTxnBatchGetResp> = None;
    for _ in 0..super::read::READ_ATTEMPT_MAX {
      let seq = snapshot_seq_for_keys_wait(&engine, read_ts, key_li).await?;
      let mut item_li = Vec::with_capacity(key_li.len());
      let mut lock_li = Vec::new();
      if let [key] = key_li {
        let resp = txn_get_key(&engine, key.as_slice(), read_ts).await?;
        push_batch_result(0, key, resp, &mut item_li, &mut lock_li)?;
      } else {
        batch_txn_get_keys(&engine, key_li, read_ts, &mut item_li, &mut lock_li).await?;
      }
      let after_seq = snapshot_seq_for_keys_wait(&engine, read_ts, key_li).await?;
      self
        .mgr
        .validate_read(&guard, self.live_now_ms()?)
        .map_err(|err| self.map_guard_err(shard, ctx, err))?;
      let response = KvTxnBatchGetResp { item_li, lock_li };
      if let Some(out) = finish_read_attempt(&mut pending, response, seq == after_seq) {
        return out;
      }
    }
    Err(KvRpcErr::KeyLocked)
  }

  pub(super) async fn txn_batch_get_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvTxnBatchGetReq,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    validate_batch_get_len(req.key_li.len())?;
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    require_latest_read(read_ts)?;
    let engine = self.engine_for(shard, epoch)?;
    if req.key_li.is_empty() {
      return Ok(KvTxnBatchGetResp {
        item_li: Vec::new(),
        lock_li: Vec::new(),
      });
    }
    let guard = self.begin_snapshot(shard, engine.epoch(), read_ts).await?;
    self
      .read_batch_with_guard(
        engine,
        guard,
        read_ts,
        &req.key_li,
        GuardErrCtx::Unregistered,
      )
      .await
  }

  pub(super) async fn txn_batch_get_leased_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvTxnBatchGetLeasedReq,
  ) -> Result<KvTxnBatchGetLeasedResp, KvRpcErr> {
    validate_batch_get_len(req.key_li.len())?;
    if req.lease.shard_id != shard.0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let engine = self.engine_for(shard, epoch)?;
    if req.lease.epoch != engine.epoch().0 {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected: engine.epoch(),
        hint_owner: self.mgr.lease(shard).map(|l| l.owner),
      });
    }
    let lease = req.lease.into_shard();
    let read_ts = lease.read_ts;
    let guard = self
      .mgr
      .admit_registered_read(&lease, self.live_now_ms()?)
      .map_err(|err| self.map_reader_err(shard, err))?;
    if req.key_li.is_empty() {
      return Ok(KvTxnBatchGetLeasedResp {
        item_li: Vec::new(),
        lock_li: Vec::new(),
      });
    }
    let guard = self
      .prepare_snapshot_guard(shard, guard, read_ts, GuardErrCtx::Registered)
      .await?;
    let resp = self
      .read_batch_with_guard(engine, guard, read_ts, &req.key_li, GuardErrCtx::Registered)
      .await?;
    Ok(KvTxnBatchGetLeasedResp {
      item_li: resp.item_li,
      lock_li: resp.lock_li,
    })
  }
}

fn snapshot_seq_for_keys<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  read_ts: HlcTs,
  key_li: &[Vec<u8>],
) -> Result<u64, KvRpcErr> {
  if engine.blocks_snapshot_keys(fence_ts(read_ts), key_li) {
    return Err(KvRpcErr::KeyLocked);
  }
  Ok(engine.durable_wal_seq())
}

async fn snapshot_seq_for_keys_wait<
  O: ObjStore + ObjStreamStore + Clone + 'static,
  D: FsExtDriver,
>(
  engine: &LsmEngine<O, D>,
  read_ts: HlcTs,
  key_li: &[Vec<u8>],
) -> Result<u64, KvRpcErr> {
  match snapshot_seq_for_keys(engine, read_ts, key_li) {
    Err(KvRpcErr::KeyLocked) => {
      let _ = engine
        .wait_snapshot_keys_unblocked(fence_ts(read_ts), key_li, SNAPSHOT_BLOCK_WAIT)
        .await;
      snapshot_seq_for_keys(engine, read_ts, key_li)
    }
    res => res,
  }
}

fn push_batch_result(
  idx: usize,
  key: &[u8],
  resp: KvTxnGetResp,
  item_li: &mut Vec<KvTxnBatchGetItem>,
  lock_li: &mut Vec<KvTxnBatchGetLock>,
) -> Result<(), KvRpcErr> {
  let slot =
    u32::try_from(idx).map_err(|_| KvRpcErr::Internal("batch_get key list too large".into()))?;
  match resp.state {
    TXN_GET_OK => {
      item_li.push(KvTxnBatchGetItem {
        idx: slot,
        found: resp.found,
        val: resp.val,
        ver_ms: resp.ver_ms,
        ver_log: resp.ver_log,
      });
      Ok(())
    }
    TXN_GET_LOCKED => {
      lock_li.push(KvTxnBatchGetLock {
        idx: slot,
        key: key.to_vec(),
        txn_id: resp.lock_txn_id,
        start_ms: resp.lock_start_ms,
        start_log: resp.lock_start_log,
        primary_key: resp.lock_primary,
        expire_ms: resp.lock_expire_ms,
      });
      Ok(())
    }
    _ => Err(KvRpcErr::Internal("unknown txn_get state".into())),
  }
}

#[inline]
fn empty_batch_item(slot: u32) -> KvTxnBatchGetItem {
  KvTxnBatchGetItem {
    idx: slot,
    found: false,
    val: Vec::new(),
    ver_ms: 0,
    ver_log: 0,
  }
}

async fn batch_txn_get_keys<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key_li: &[Vec<u8>],
  read_ts: HlcTs,
  item_li: &mut Vec<KvTxnBatchGetItem>,
  lock_li: &mut Vec<KvTxnBatchGetLock>,
) -> Result<(), KvRpcErr> {
  let mut key_bounds: Vec<(MvccKeyBuf, MvccKeyBuf)> = key_li
    .iter()
    .map(|key| (MvccKeyBuf::user_prefix(key), MvccKeyBuf::user_end(key)))
    .collect();
  let reqs: Vec<PrefixScanReq<'_>> = key_li
    .iter()
    .zip(&key_bounds)
    .map(|(key, (start_buf, end_buf))| PrefixScanReq {
      prefix: key.as_slice(),
      seek_start: start_buf.as_slice(),
      range_end: end_buf.as_slice(),
    })
    .collect();
  let rows_li = engine
    .batch_scan_latest_by_prefix(&reqs, 2)
    .await
    .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
  let mut hist_fallbacks: Vec<(usize, usize)> = Vec::new();
  for (idx, (key, rows)) in key_li.iter().zip(rows_li).enumerate() {
    let slot =
      u32::try_from(idx).map_err(|_| KvRpcErr::Internal("batch_get key list too large".into()))?;
    let mut iter = rows.into_iter();
    let Some((k0, v0)) = iter.next() else {
      item_li.push(empty_batch_item(slot));
      continue;
    };
    let data_row = if is_intent_key_for(&k0, key) {
      let intent = decode_intent_record(&v0).map_err(map_kv_to_rpc_err)?;
      if intent.start_ts <= read_ts {
        let lock_primary = if intent.primary_key.is_empty() {
          Box::pin(resolve_intent_primary(
            engine,
            intent.txn_id,
            intent.start_ts,
          ))
          .await?
        } else {
          intent.primary_key
        };
        lock_li.push(KvTxnBatchGetLock {
          idx: slot,
          key: key.clone(),
          txn_id: intent.txn_id,
          start_ms: intent.start_ts.physical_ms,
          start_log: intent.start_ts.logical,
          primary_key: lock_primary,
          expire_ms: intent.expire_ms,
        });
        continue;
      }
      iter.next()
    } else {
      Some((k0, v0))
    };
    let Some((raw_k, mut raw_v)) = data_row else {
      item_li.push(empty_batch_item(slot));
      continue;
    };
    let (uk, ver_ts) =
      split_mvcc_key(&raw_k).ok_or_else(|| KvRpcErr::Internal("corrupt mvcc key".into()))?;
    if uk != key.as_slice() {
      item_li.push(empty_batch_item(slot));
      continue;
    }
    if ver_ts <= read_ts {
      let val_len = match decode_mvcc_val(&raw_v) {
        Some(Some(val)) => val.len(),
        Some(None) => {
          item_li.push(empty_batch_item(slot));
          continue;
        }
        None => return Err(KvRpcErr::Internal("corrupt mvcc val".into())),
      };
      raw_v.truncate(val_len);
      item_li.push(KvTxnBatchGetItem {
        idx: slot,
        found: true,
        val: raw_v,
        ver_ms: ver_ts.physical_ms,
        ver_log: ver_ts.logical,
      });
    } else {
      let item_pos = item_li.len();
      item_li.push(empty_batch_item(slot));
      key_bounds[idx].0.set_mvcc_ts(read_ts);
      hist_fallbacks.push((idx, item_pos));
    }
  }
  if !hist_fallbacks.is_empty() {
    let hist_reqs: Vec<PrefixScanReq<'_>> = hist_fallbacks
      .iter()
      .map(|&(key_idx, _)| PrefixScanReq {
        prefix: key_li[key_idx].as_slice(),
        seek_start: key_bounds[key_idx].0.as_slice(),
        range_end: key_bounds[key_idx].1.as_slice(),
      })
      .collect();
    let hist_rows_li = engine
      .batch_scan_latest_by_prefix(&hist_reqs, 1)
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    for (&(key_idx, item_pos), hist_rows) in hist_fallbacks.iter().zip(hist_rows_li) {
      let Some((ts_k, mut ts_v)) = hist_rows.into_iter().next() else {
        continue;
      };
      let (ts_uk, ts) =
        split_mvcc_key(&ts_k).ok_or_else(|| KvRpcErr::Internal("corrupt mvcc key".into()))?;
      if ts_uk != key_li[key_idx].as_slice() {
        continue;
      }
      let val_len = match decode_mvcc_val(&ts_v) {
        Some(Some(val)) => val.len(),
        Some(None) => continue,
        None => return Err(KvRpcErr::Internal("corrupt mvcc val".into())),
      };
      ts_v.truncate(val_len);
      item_li[item_pos] = KvTxnBatchGetItem {
        idx: item_li[item_pos].idx,
        found: true,
        val: ts_v,
        ver_ms: ts.physical_ms,
        ver_log: ts.logical,
      };
    }
  }
  Ok(())
}

pub(super) async fn txn_get<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: LsmEngine<O, D>,
  req: &KvTxnGetReq,
  read_ts: HlcTs,
) -> Result<KvTxnGetResp, KvRpcErr> {
  txn_get_key(&engine, &req.key, read_ts).await
}

pub(super) async fn txn_get_borrowed<
  O: ObjStore + ObjStreamStore + Clone + 'static,
  D: FsExtDriver,
>(
  engine: LsmEngine<O, D>,
  key: &[u8],
  read_ts: HlcTs,
) -> Result<KvTxnGetResp, KvRpcErr> {
  txn_get_key(&engine, key, read_ts).await
}

pub(super) async fn txn_get_key<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
  read_ts: HlcTs,
) -> Result<KvTxnGetResp, KvRpcErr> {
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
  let mut prefix_buf = MvccKeyBuf::user_prefix(key);
  let end_buf = MvccKeyBuf::user_end(key);
  let mut rows = engine
    .scan_latest_by_prefix(key, prefix_buf.as_slice(), end_buf.as_slice(), 2)
    .await
    .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?
    .into_iter();
  let Some((k0, v0)) = rows.next() else {
    return Ok(base);
  };
  let data_row = if is_intent_key_for(&k0, key) {
    let intent = decode_intent_record(&v0).map_err(map_kv_to_rpc_err)?;
    if intent.start_ts <= read_ts {
      let lock_primary = if intent.primary_key.is_empty() {
        Box::pin(resolve_intent_primary(
          engine,
          intent.txn_id,
          intent.start_ts,
        ))
        .await?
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
    split_mvcc_key(&raw_k).ok_or_else(|| KvRpcErr::Internal("corrupt mvcc key".into()))?;
  if uk != key {
    return Ok(base);
  }
  let (resolved_ts, mut resolved_val) = if ver_ts <= read_ts {
    (ver_ts, raw_v)
  } else {
    prefix_buf.set_mvcc_ts(read_ts);
    let Some(pair) = Box::pin(txn_get_historical_fallback(
      engine,
      key,
      prefix_buf.as_slice(),
      end_buf.as_slice(),
    ))
    .await?
    else {
      return Ok(base);
    };
    pair
  };
  let val_len = match decode_mvcc_val(&resolved_val) {
    Some(Some(val)) => val.len(),
    Some(None) => return Ok(base),
    None => return Err(KvRpcErr::Internal("corrupt mvcc val".into())),
  };
  resolved_val.truncate(val_len);
  Ok(KvTxnGetResp {
    found: true,
    val: resolved_val,
    ver_ms: resolved_ts.physical_ms,
    ver_log: resolved_ts.logical,
    ..base
  })
}

async fn resolve_intent_primary<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  txn_id: u64,
  start_ts: HlcTs,
) -> Result<Vec<u8>, KvRpcErr> {
  if let TxnStatus::Pending { primary_key, .. } = participant_status(engine, txn_id, start_ts)
    .await
    .map_err(map_kv_to_rpc_err)?
  {
    Ok(primary_key)
  } else {
    Ok(Vec::new())
  }
}

async fn txn_get_historical_fallback<
  O: ObjStore + ObjStreamStore + Clone + 'static,
  D: FsExtDriver,
>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
  seek_start: &[u8],
  range_end: &[u8],
) -> Result<Option<(HlcTs, Vec<u8>)>, KvRpcErr> {
  let Some((ts_k, ts_v)) = engine
    .get_latest_by_prefix(key, seek_start, range_end)
    .await
    .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?
  else {
    return Ok(None);
  };
  let (ts_uk, ts) =
    split_mvcc_key(&ts_k).ok_or_else(|| KvRpcErr::Internal("corrupt mvcc key".into()))?;
  if ts_uk != key {
    return Ok(None);
  }
  Ok(Some((ts, ts_v)))
}
