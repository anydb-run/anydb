//! Durable 2PC participant tracking, confirmation, and absorbed safe-point cleanup.

use core::future::Future;

use anydb_kv_format::{WalOp, WalRecord};
use anydb_kv_lsm::{LsmEngine, LsmErr};
use anydb_spi_kv::{KvErr, KvResult};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio_exec::cold_stack;
use hio_trait::FsExtDriver;
use hlc_clock::HlcTs;

use crate::{
  mvcc::{TXN_FLOOR_KEY, decode_txn_key, encode_txn_key, encode_txn_track_key, txn_key_end},
  participant::{TxnDecision, TxnRecord, map_lsm_err, read_intent_raw_only, read_txn_raw},
  participant_codec::{
    TxnCleanupFloor, TxnTrackRecord, decode_txn_cleanup_floor, decode_txn_track,
    encode_txn_cleanup_floor, encode_txn_track,
  },
  store::KeyGateMgr,
  ts::prev_ts,
};

const DEFAULT_CLEANUP_BATCH: usize = 256;
const CLEANUP_SCAN_PAGE: usize = 256;
const FLOOR_VAL_LEN: usize = 30;

/// Result of confirming participant resolution on the primary shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfirmStatus {
  /// Some participant shards still await confirmation.
  PendingOthers {
    /// Number of participant shards still pending.
    remaining_cnt: usize,
  },
  /// Every participant shard confirmed resolution.
  AllConfirmed,
  /// The transaction record and tracking metadata were already reclaimed.
  AlreadyCleaned,
}

/// Safe point input for bounded 2PC terminal record cleanup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnCleanupSafePoint {
  /// Terminal decisions at or below this timestamp are reclaimable.
  pub safe_ts: HlcTs,
  /// Explicit absorbed WAL sequence; `None` uses the durable sequence.
  pub absorbed_seq: Option<u64>,
  /// Maximum records reclaimed in one batch; `0` uses the default batch size.
  pub batch_limit: usize,
}

/// Result of one 2PC terminal record cleanup pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnCleanupStats {
  /// Number of terminal transaction records reclaimed in this pass.
  pub cleaned_cnt: usize,
  /// Number of terminal records retained because confirmation or absorption is pending.
  pub retained_cnt: usize,
  /// Safe timestamp persisted in the cleanup floor after this pass.
  pub persisted_safe_ts: HlcTs,
  /// Whether another cleanup batch may have work remaining.
  pub has_more: bool,
}

pub(crate) async fn read_txn_track_raw<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start_ts: HlcTs,
  txn_id: u64,
) -> KvResult<Option<TxnTrackRecord>> {
  let key = encode_txn_track_key(start_ts, txn_id);
  let Some(raw) = engine.get(&key).await.map_err(map_lsm_err)? else {
    return Ok(None);
  };
  decode_txn_track(&raw).map(Some)
}

pub(crate) async fn read_txn_cleanup_floor<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
) -> KvResult<Option<TxnCleanupFloor>> {
  let Some(raw) = engine.get(&TXN_FLOOR_KEY).await.map_err(map_lsm_err)? else {
    return Ok(None);
  };
  decode_txn_cleanup_floor(&raw).map(Some)
}

/// Returns the sorted participant shards still awaiting confirmation, if tracked.
pub async fn participant_pending_shards<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  txn_id: u64,
  start_ts: HlcTs,
) -> KvResult<Option<Vec<u64>>> {
  Ok(
    read_txn_track_raw(engine, start_ts, txn_id)
      .await?
      .map(|track| track.pending_shard_li),
  )
}

/// Returns the persisted 2PC cleanup floor record, if any.
pub async fn participant_cleanup_floor<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
) -> KvResult<Option<TxnCleanupFloor>> {
  read_txn_cleanup_floor(engine).await
}

/// Registers participant shards into the primary tracking record under the txn gate.
pub async fn participant_register_shards_with_gate<O: ObjStore + ObjStreamStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  txn_id: u64,
  start_ts: HlcTs,
  shard_li: &[u64],
  gate: &KeyGateMgr,
) -> KvResult<()> {
  let shard_id = engine.shard_id();
  let txn_guard = gate.acquire_txn_gate(shard_id, txn_id, start_ts).await;
  let existing = read_txn_track_raw(engine, start_ts, txn_id).await?;
  let is_new = existing.is_none();
  if is_new
    && let Some(floor) = read_txn_cleanup_floor(engine).await?
    && floor.safe_ts >= start_ts
  {
    return Err(KvErr::Conflict);
  }
  let mut track = existing.unwrap_or(TxnTrackRecord {
    txn_id,
    start_ts,
    min_wal_seq: engine.next_seq(),
    pending_shard_li: vec![shard_id],
  });
  let before_len = track.pending_shard_li.len();
  for &sid in shard_li {
    if !track.pending_shard_li.contains(&sid) {
      track.pending_shard_li.push(sid);
    }
  }
  track.pending_shard_li.sort_unstable();
  if !is_new && track.pending_shard_li.len() == before_len {
    return Ok(());
  }
  track.min_wal_seq = track.min_wal_seq.max(engine.next_seq());
  let op = WalOp::put(
    encode_txn_track_key(start_ts, txn_id),
    encode_txn_track(&track)?,
  );
  let seq = engine
    .write_registered_sync(vec![op], None, vec![txn_guard])
    .await
    .map_err(map_lsm_err)?;
  gate.record_txn_wal_seq(shard_id, txn_id, start_ts, seq);
  Ok(())
}

/// Confirms participant resolution on the primary shard under the txn gate.
pub async fn participant_confirm_shards_with_gate<O: ObjStore + ObjStreamStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  txn_id: u64,
  start_ts: HlcTs,
  confirmed_shard_li: &[u64],
  gate: &KeyGateMgr,
) -> KvResult<ConfirmStatus> {
  let shard_id = engine.shard_id();
  let txn_guard = gate.acquire_txn_gate(shard_id, txn_id, start_ts).await;
  let Some(rec) = read_txn_raw(engine, start_ts, txn_id).await? else {
    if let Some(floor) = read_txn_cleanup_floor(engine).await?
      && floor.safe_ts >= start_ts
    {
      return Ok(ConfirmStatus::AlreadyCleaned);
    }
    return Err(KvErr::KeyNotFound);
  };
  if matches!(rec.decision, TxnDecision::Pending) {
    return Err(KvErr::KeyLocked);
  }
  let Some(mut track) = read_txn_track_raw(engine, start_ts, txn_id).await? else {
    return Ok(ConfirmStatus::AllConfirmed);
  };
  let before_len = track.pending_shard_li.len();
  track
    .pending_shard_li
    .retain(|sid| *sid != shard_id && !confirmed_shard_li.contains(sid));
  if track.pending_shard_li.len() != before_len {
    track.min_wal_seq = track.min_wal_seq.max(engine.next_seq());
    let op = WalOp::put(
      encode_txn_track_key(start_ts, txn_id),
      encode_txn_track(&track)?,
    );
    let seq = engine
      .write_registered_sync(vec![op], None, vec![txn_guard])
      .await
      .map_err(map_lsm_err)?;
    gate.record_txn_wal_seq(shard_id, txn_id, start_ts, seq);
  }
  if track.pending_shard_li.is_empty() {
    Ok(ConfirmStatus::AllConfirmed)
  } else {
    Ok(ConfirmStatus::PendingOthers {
      remaining_cnt: track.pending_shard_li.len(),
    })
  }
}

async fn has_own_intent<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  rec: &TxnRecord,
  txn_id: u64,
  start_ts: HlcTs,
) -> KvResult<bool> {
  for key in &rec.key_li {
    if let Some((intent, _)) = read_intent_raw_only(engine, key).await?
      && intent.txn_id == txn_id
      && intent.start_ts == start_ts
    {
      return Ok(true);
    }
  }
  Ok(false)
}

fn track_delete_ops(
  track_opt: Option<&TxnTrackRecord>,
  start_ts: HlcTs,
  txn_id: u64,
) -> (WalOp, Option<WalOp>) {
  let txn_op = WalOp::delete(encode_txn_key(start_ts, txn_id));
  let track_op = track_opt.map(|_| WalOp::delete(encode_txn_track_key(start_ts, txn_id)));
  (txn_op, track_op)
}

fn floor_batch_fits(op_cnt: usize, key_bytes: usize, add_ops: usize, add_bytes: usize) -> bool {
  op_cnt.saturating_add(add_ops).saturating_add(1) <= WalRecord::COLUMN_LIMIT
    && key_bytes
      .saturating_add(add_bytes)
      .saturating_add(TXN_FLOOR_KEY.len())
      <= WalRecord::COLUMN_LIMIT
    && FLOOR_VAL_LEN <= WalRecord::COLUMN_LIMIT
}

/// Reclaims confirmed terminal 2PC records covered by `safe_point` in one bounded batch.
pub async fn participant_cleanup_txns_with_gate<O: ObjStore + ObjStreamStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  safe_point: TxnCleanupSafePoint,
  gate: &KeyGateMgr,
) -> KvResult<TxnCleanupStats> {
  cleanup_txns_with_filter(engine, safe_point, gate, |_rec| async {
    Ok::<bool, KvErr>(true)
  })
  .await
}

/// Reclaims terminal 2PC records with an extra async eligibility filter for secondary records.
pub(crate) async fn cleanup_txns_with_filter<O, D, F, Fut>(
  engine: &LsmEngine<O, D>,
  safe_point: TxnCleanupSafePoint,
  gate: &KeyGateMgr,
  mut secondary_filter: F,
) -> KvResult<TxnCleanupStats>
where
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  F: FnMut(TxnRecord) -> Fut,
  Fut: Future<Output = KvResult<bool>>,
{
  let prev_floor = read_txn_cleanup_floor(engine).await?;
  let prev_safe_ts = prev_floor.as_ref().map_or(HlcTs::ZERO, |f| f.safe_ts);
  let durable_seq = engine.durable_wal_seq();
  let absorbed_seq = match safe_point.absorbed_seq {
    Some(seq) => seq.min(durable_seq),
    None => durable_seq,
  };
  if absorbed_seq == 0 {
    return Ok(TxnCleanupStats {
      cleaned_cnt: 0,
      retained_cnt: 0,
      persisted_safe_ts: prev_safe_ts,
      has_more: false,
    });
  }
  let effective_safe_ts = match engine.min_in_flight_commit_ts() {
    Some((ms, log)) => safe_point.safe_ts.min(prev_ts(HlcTs::new(ms, log))),
    None => safe_point.safe_ts,
  };
  let batch_limit = if safe_point.batch_limit == 0 {
    DEFAULT_CLEANUP_BATCH
  } else {
    safe_point.batch_limit
  };
  let page_size = batch_limit.clamp(1, CLEANUP_SCAN_PAGE);
  let shard_id = engine.shard_id();
  let scan_end = txn_key_end();
  let mut cursor = encode_txn_key(HlcTs::ZERO, 0);
  let mut wal_op_li: Vec<WalOp> = Vec::new();
  let mut permit_li = Vec::new();
  let mut key_bytes = 0_usize;
  let mut cleaned_cnt = 0_usize;
  let mut retained_cnt = 0_usize;
  let mut has_more = false;
  let mut done = false;
  let mut earliest_uncleaned_ts: Option<HlcTs> = None;
  let mut cleaned_txn_li: Vec<(u64, HlcTs, usize, usize)> = Vec::new();
  while !done {
    let rows = cold_stack(engine.scan(&cursor, &scan_end, false, page_size))
      .await
      .map_err(map_lsm_err)?;
    let row_cnt = rows.len();
    if row_cnt == 0 {
      break;
    }
    let mut last_key = Vec::new();
    for (raw_k, _raw_v) in rows {
      last_key = raw_k;
      let Some((start_ts, txn_id)) = decode_txn_key(&last_key) else {
        continue;
      };
      if start_ts > effective_safe_ts {
        done = true;
        break;
      }
      if cleaned_cnt >= batch_limit {
        has_more = true;
        done = true;
        earliest_uncleaned_ts =
          Some(earliest_uncleaned_ts.map_or(start_ts, |prev| prev.min(start_ts)));
        break;
      }
      let guard = gate.acquire_txn_gate(shard_id, txn_id, start_ts).await;
      let Some(rec) = read_txn_raw(engine, start_ts, txn_id).await? else {
        continue;
      };
      let track_opt = read_txn_track_raw(engine, start_ts, txn_id).await?;
      let decision_ts = match rec.decision {
        TxnDecision::Pending => {
          retained_cnt += 1;
          earliest_uncleaned_ts = Some(start_ts);
          done = true;
          break;
        }
        TxnDecision::Committed { commit_ts } => commit_ts,
        TxnDecision::Aborted => start_ts,
      };
      if decision_ts > effective_safe_ts {
        retained_cnt += 1;
        earliest_uncleaned_ts = Some(start_ts);
        done = true;
        break;
      }
      let seq_ready = match gate.txn_wal_seq(shard_id, txn_id, start_ts) {
        Some(exact_seq) => exact_seq <= absorbed_seq,
        None => {
          (safe_point.absorbed_seq.is_none() || absorbed_seq >= durable_seq)
            && track_opt
              .as_ref()
              .is_none_or(|track| track.min_wal_seq <= absorbed_seq)
        }
      };
      let eligible = if rec.is_primary {
        track_opt
          .as_ref()
          .is_some_and(|track| track.pending_shard_li.is_empty())
          && seq_ready
      } else {
        !has_own_intent(engine, &rec, txn_id, start_ts).await?
          && seq_ready
          && secondary_filter(rec).await?
      };
      if !eligible {
        retained_cnt += 1;
        earliest_uncleaned_ts = Some(start_ts);
        done = true;
        break;
      }
      let (txn_op, track_op) = track_delete_ops(track_opt.as_ref(), start_ts, txn_id);
      let add_ops = 1 + usize::from(track_op.is_some());
      let add_bytes = txn_op.key.len() + track_op.as_ref().map_or(0, |op| op.key.len());
      if !floor_batch_fits(wal_op_li.len(), key_bytes, add_ops, add_bytes) {
        has_more = true;
        done = true;
        earliest_uncleaned_ts =
          Some(earliest_uncleaned_ts.map_or(start_ts, |prev| prev.min(start_ts)));
        break;
      }
      key_bytes += add_bytes;
      wal_op_li.push(txn_op);
      if let Some(op) = track_op {
        wal_op_li.push(op);
      }
      permit_li.push(guard);
      cleaned_txn_li.push((txn_id, start_ts, add_ops, add_bytes));
      cleaned_cnt += 1;
    }
    if done || row_cnt < page_size {
      break;
    }
    if last_key.last() == Some(&u8::MAX) {
      break;
    }
    if let Some(last) = last_key.last_mut() {
      *last += 1;
    }
    cursor = last_key;
  }
  if let Some(u_ts) = earliest_uncleaned_ts {
    while let Some(&(_, start_ts, op_cnt, txn_bytes)) = cleaned_txn_li.last() {
      if start_ts < u_ts {
        break;
      }
      cleaned_txn_li.pop();
      permit_li.pop();
      for _ in 0..op_cnt {
        wal_op_li.pop();
      }
      key_bytes = key_bytes.saturating_sub(txn_bytes);
      cleaned_cnt -= 1;
      retained_cnt += 1;
    }
  }
  if wal_op_li.is_empty() {
    return Ok(TxnCleanupStats {
      cleaned_cnt,
      retained_cnt,
      persisted_safe_ts: prev_safe_ts,
      has_more,
    });
  }
  let capped_safe_ts = match earliest_uncleaned_ts {
    Some(u_ts) => effective_safe_ts.min(prev_ts(u_ts)),
    None => effective_safe_ts,
  };
  let new_safe_ts = prev_safe_ts.max(capped_safe_ts);
  let prev_absorbed = prev_floor.as_ref().map_or(0, |f| f.absorbed_seq);
  let prev_reclaimed = prev_floor.as_ref().map_or(0, |f| f.reclaimed_cnt);
  let cleaned_u64 =
    u64::try_from(cleaned_cnt).map_err(|_| KvErr::Internal(Box::from("cleanup count overflow")))?;
  let floor = TxnCleanupFloor {
    safe_ts: new_safe_ts,
    absorbed_seq: prev_absorbed.max(absorbed_seq),
    reclaimed_cnt: prev_reclaimed.saturating_add(cleaned_u64),
  };
  wal_op_li.push(WalOp::put(
    TXN_FLOOR_KEY.to_vec(),
    encode_txn_cleanup_floor(&floor)?,
  ));
  WalRecord::validate_ops(&wal_op_li).map_err(|e| map_lsm_err(LsmErr::Format(e)))?;
  engine
    .write_registered_sync(wal_op_li, None, permit_li)
    .await
    .map_err(map_lsm_err)?;
  for (txn_id, start_ts, ..) in cleaned_txn_li {
    gate.clear_txn_wal_seq(shard_id, txn_id, start_ts);
  }
  Ok(TxnCleanupStats {
    cleaned_cnt,
    retained_cnt,
    persisted_safe_ts: new_safe_ts,
    has_more,
  })
}
