//! Durable shard-local 2PC participant storing intents, primary refs, and txn decisions in LSM WAL.

use anydb_kv_format::{BlockBuilder, EntryKind, FormatErr, WalOp, WalRecord};
use anydb_kv_lsm::{LsmEngine, LsmErr};
use anydb_spi_kv::{KeyVersion, KvErr, KvResult, WriteCond, WriteOp};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcClock, HlcErr, HlcTs, WallClock};
use icode::varint::varint_len;

use crate::{
  mvcc::{
    MVCC_TRAILER_LEN, encode_intent_key, encode_txn_key, encode_txn_track_key, mvcc_val_tail_len,
  },
  participant_cleanup::read_txn_cleanup_floor,
  participant_codec::{
    TxnTrackRecord, decode_intent_record_with_flag, decode_txn_record, encode_intent_from_write_op,
    encode_txn_record, encode_txn_track,
  },
  participant_read::{
    LatestMvccEntry, batch_scan_intent_and_latest_raw, decode_intent_and_latest_rows,
    read_intent_and_latest,
  },
  store::{KeyGateMgr, check_mvcc_domain},
};

/// Operation stored inside a durable 2PC [`IntentRecord`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntentOp {
  /// Pessimistic lock with no staged mutation.
  LockOnly,
  /// Prewritten `Put` mutation waiting for commit decision.
  Put(Vec<u8>),
  /// Prewritten `Delete` tombstone waiting for commit decision.
  Delete,
}

/// Reserved Async Commit metadata attached to durable 2PC records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AsyncCommitSpec {
  /// Minimum commit timestamp lower bound (`> start_ts`).
  pub min_commit_ts: HlcTs,
  /// Strictly sorted secondary keys tracked for Async Commit recovery.
  pub secondary_key_li: Vec<Vec<u8>>,
}

/// Durable prewrite lock/intent persisted in the participant shard's LSM/WAL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntentRecord {
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp.
  pub start_ts: HlcTs,
  /// Primary key identifying the coordinator's commit-point shard.
  pub primary_key: Vec<u8>,
  /// Staged mutation or lock-only marker.
  pub op: IntentOp,
  /// Replication anti-loop origin tag (`0` for local transactions).
  pub txn_source: u64,
  /// Wall-clock expiration deadline in milliseconds for stale lock cleanup.
  pub expire_ms: u64,
  /// Optional reserved Async Commit metadata (`None` for classic 2PC).
  pub async_commit: Option<AsyncCommitSpec>,
}

/// Authoritative per-shard transaction lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnDecision {
  /// Prepared on this participant; awaiting primary commit or abort.
  Pending,
  /// Atomically committed at `commit_ts`.
  Committed {
    /// Authoritative HLC commit timestamp.
    commit_ts: HlcTs,
  },
  /// Atomically aborted and rolled back.
  Aborted,
}

/// Durable transaction decision record persisted in the participant shard's LSM/WAL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnRecord {
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp.
  pub start_ts: HlcTs,
  /// Primary key identifying the commit-point shard.
  pub primary_key: Vec<u8>,
  /// Whether this shard hosts `primary_key`.
  pub is_primary: bool,
  /// Durable decision state.
  pub decision: TxnDecision,
  /// Sorted keys locked/prepared by this transaction on this shard.
  pub key_li: Vec<Vec<u8>>,
  /// Optional reserved Async Commit metadata (`None` for classic 2PC).
  pub async_commit: Option<AsyncCommitSpec>,
}

/// Single key mutation submitted in a 2PC `prepare` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareItem {
  /// User key bytes.
  pub key: Vec<u8>,
  /// Mutation payload.
  pub op: WriteOp,
  /// Optional CAS precondition verified under lock before persisting the intent.
  pub cond: WriteCond,
  /// Replication anti-loop origin tag (`0` for local transactions).
  pub txn_source: u64,
  /// Effective conflict-check timestamp (`start_ts` or pessimistic `lock_ts`).
  pub conflict_ts: HlcTs,
}

/// 2PC `prepare` (prewrite) request for one participant shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareReq {
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp.
  pub start_ts: HlcTs,
  /// Primary key used as single atomic commit point.
  pub primary_key: Vec<u8>,
  /// Whether this shard owns `primary_key`.
  pub is_primary: bool,
  /// Lock time-to-live in milliseconds anchored on participant HLC clock.
  pub lock_ttl_ms: u64,
  /// Mutations targeting this shard.
  pub item_li: Vec<PrepareItem>,
}

/// Result returned by querying a participant or primary shard for transaction status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxnStatus {
  /// No durable transaction record exists for `(txn_id, start_ts)`.
  Unknown,
  /// Prepared and still awaiting final commit/abort resolution.
  Pending {
    /// Lock expiration deadline in milliseconds from the primary/participant intent.
    expire_ms: u64,
    /// Primary key recorded on the transaction.
    primary_key: Vec<u8>,
  },
  /// Committed at `commit_ts`.
  Committed {
    /// Authoritative HLC commit timestamp.
    commit_ts: HlcTs,
  },
  /// Explicitly aborted.
  Aborted,
}

/// Outcome of inspecting a durable intent during an MVCC read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntentReadAction {
  /// No conflicting intent affects `read_ts`.
  Clear,
  /// Active intent found at `start_ts <= read_ts`; caller must resolve `intent.primary_key`.
  Resolve(IntentRecord),
}

pub(crate) fn map_lsm_err(err: LsmErr) -> KvErr {
  match err {
    LsmErr::Fenced { expected, actual } => KvErr::StaleEpoch { expected, actual },
    other => KvErr::Internal(other.to_string().into()),
  }
}

pub(crate) fn map_hlc_err(err: HlcErr) -> KvErr {
  KvErr::Internal(err.to_string().into())
}

const WAL_INTENT_HDR_LEN: usize = 40;
const WAL_TXN_HDR_LEN: usize = 44;
const WAL_TXN_KEY_LEN: usize = 23;
const WAL_TRACK_HDR_LEN: usize = 34;
const WAL_TRACK_KEY_LEN: usize = 23;

/// Pre-validates aggregate and per-entry WAL bounds for a commit or prepare batch.
pub(crate) fn validate_wal_entry_bounds(
  item_li: &[PrepareItem],
  pk_len: Option<usize>,
  track_shard_cnt: Option<usize>,
) -> KvResult<()> {
  let extra_cnt = usize::from(pk_len.is_some()) + usize::from(track_shard_cnt.is_some());
  if item_li.len() + extra_cnt > WalRecord::COLUMN_LIMIT {
    return Err(map_lsm_err(LsmErr::Format(FormatErr::WalTooLarge)));
  }
  let (mut key_left, mut val_left) = (WalRecord::COLUMN_LIMIT, WalRecord::COLUMN_LIMIT);
  let too_large = || map_lsm_err(LsmErr::Format(FormatErr::WalTooLarge));
  let mut check = |k_len: usize, v_len: usize| -> KvResult<()> {
    key_left = key_left.checked_sub(k_len).ok_or_else(too_large)?;
    val_left = val_left.checked_sub(v_len).ok_or_else(too_large)?;
    BlockBuilder::validate_single_entry(k_len, EntryKind::Put, v_len)
      .map_err(|e| map_lsm_err(LsmErr::Format(e)))
  };
  for item in item_li {
    let k_len = item.key.len() + MVCC_TRAILER_LEN;
    let ext_intent_len = if u8::try_from(item.txn_source).is_ok() {
      0
    } else {
      2 + varint_len(item.txn_source)
    };
    let v_len = match (pk_len, &item.op) {
      (None, WriteOp::Put(v)) => v.len() + mvcc_val_tail_len(item.txn_source),
      (None, WriteOp::Delete) => mvcc_val_tail_len(item.txn_source),
      (Some(_), WriteOp::Put(v)) if v.len() > 4 => WAL_INTENT_HDR_LEN + ext_intent_len + v.len(),
      (Some(_), _) => WAL_INTENT_HDR_LEN + ext_intent_len,
    };
    check(k_len, v_len)?;
  }
  if let Some(pk) = pk_len {
    let v_len = item_li
      .iter()
      .fold(WAL_TXN_HDR_LEN.saturating_add(pk), |acc, item| {
        acc.saturating_add(varint_len(item.key.len() as u64) + item.key.len())
      });
    check(WAL_TXN_KEY_LEN, v_len)?;
  }
  if let Some(shard_cnt) = track_shard_cnt {
    let v_len = WAL_TRACK_HDR_LEN.saturating_add(shard_cnt.saturating_mul(8));
    check(WAL_TRACK_KEY_LEN, v_len)?;
  }
  Ok(())
}

fn build_pending_shard_li(shard_id: u64, participant_shard_li: &[u64]) -> Vec<u64> {
  let mut out = Vec::with_capacity(participant_shard_li.len().saturating_add(1));
  out.push(shard_id);
  out.extend_from_slice(participant_shard_li);
  out.sort_unstable();
  out.dedup();
  out
}

pub(crate) async fn read_intent_raw_only<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
) -> KvResult<Option<(IntentRecord, bool)>> {
  let ikey = encode_intent_key(key);
  let Some(raw) = engine.get(&ikey).await.map_err(map_lsm_err)? else {
    return Ok(None);
  };
  decode_intent_record_with_flag(&raw).map(Some)
}

pub(crate) async fn read_intent_raw<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
) -> KvResult<Option<IntentRecord>> {
  let Some((mut rec, pk_in_txn)) = read_intent_raw_only(engine, key).await? else {
    return Ok(None);
  };
  if pk_in_txn
    && rec.primary_key.is_empty()
    && let Some(txn) = read_txn_raw(engine, rec.start_ts, rec.txn_id).await?
  {
    rec.primary_key = txn.primary_key;
  }
  Ok(Some(rec))
}

pub(crate) async fn read_txn_raw<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start_ts: HlcTs,
  txn_id: u64,
) -> KvResult<Option<TxnRecord>> {
  let tkey = encode_txn_key(start_ts, txn_id);
  let Some(raw) = engine.get(&tkey).await.map_err(map_lsm_err)? else {
    return Ok(None);
  };
  decode_txn_record(&raw).map(Some)
}

pub(crate) fn check_write_cond(cond: WriteCond, latest: Option<&LatestMvccEntry>) -> KvResult<()> {
  let live = matches!(latest, Some((_, Some(_))));
  match cond {
    WriteCond::None => Ok(()),
    WriteCond::IfAbsent => {
      if live {
        Err(KvErr::AlreadyExists)
      } else {
        Ok(())
      }
    }
    WriteCond::IfPresent => {
      if live {
        Ok(())
      } else {
        Err(KvErr::KeyNotFound)
      }
    }
    WriteCond::IfVersion(exp) => match latest {
      Some((ts, Some(_))) if KeyVersion::from_hlc(*ts) == exp => Ok(()),
      _ => Err(KvErr::VersionMismatch),
    },
  }
}

fn intent_matches_item(intent: &IntentRecord, item: &PrepareItem) -> bool {
  if intent.txn_source != item.txn_source {
    return false;
  }
  match (&intent.op, &item.op) {
    (IntentOp::Put(a), WriteOp::Put(b)) => a == b,
    (IntentOp::Delete, WriteOp::Delete) => true,
    _ => false,
  }
}

/// Reads any active durable intent on `key` for a reader at `read_ts`.
pub async fn check_intent_for_read<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
  read_ts: HlcTs,
) -> KvResult<IntentReadAction> {
  let Some(intent) = read_intent_raw(engine, key).await? else {
    return Ok(IntentReadAction::Clear);
  };
  if intent.start_ts > read_ts {
    return Ok(IntentReadAction::Clear);
  }
  Ok(IntentReadAction::Resolve(intent))
}

/// Atomically prewrites intents, primary key refs, and `Pending` txn record under an explicit [`KeyGateMgr`].
///
/// Idempotent across retries and restarts; merges `req.start_ts` into `clock` and returns a
/// strictly larger observed timestamp.
pub async fn participant_prepare_with_gate<
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  req: PrepareReq,
  gate: &KeyGateMgr,
) -> KvResult<HlcTs> {
  participant_prepare_inner(engine, clock, gate, req, None, |_| Ok(()), |_, _| {}).await
}

/// Atomically prewrites intents and primary participant tracking under an explicit [`KeyGateMgr`].
pub async fn participant_prepare_tracked_with_gate<
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  req: PrepareReq,
  participant_shard_li: &[u64],
  gate: &KeyGateMgr,
) -> KvResult<HlcTs> {
  participant_prepare_inner(
    engine,
    clock,
    gate,
    req,
    Some(participant_shard_li),
    |_| Ok(()),
    |_, _| {},
  )
  .await
}

/// Atomically prewrites intents and primary participant tracking, invoking `on_latest`
/// under lock with the single-pass latest committed entry for each prepared key.
pub(crate) async fn participant_prepare_tracked_with_observer<O, D, W, M>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  req: PrepareReq,
  participant_shard_li: &[u64],
  gate: &KeyGateMgr,
  on_latest: M,
) -> KvResult<HlcTs>
where
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
  M: FnMut(&PrepareItem, Option<&LatestMvccEntry>),
{
  participant_prepare_inner(
    engine,
    clock,
    gate,
    req,
    Some(participant_shard_li),
    |_| Ok(()),
    on_latest,
  )
  .await
}

/// Atomically prewrites intents and primary participant tracking with `pre_write_check`.
pub async fn participant_prepare_tracked_with_guard<O, D, W, F>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  gate: &KeyGateMgr,
  req: PrepareReq,
  participant_shard_li: &[u64],
  pre_write_check: F,
) -> KvResult<HlcTs>
where
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
  F: FnMut(&[PrepareItem]) -> KvResult<()>,
{
  participant_prepare_inner(
    engine,
    clock,
    gate,
    req,
    Some(participant_shard_li),
    pre_write_check,
    |_, _| {},
  )
  .await
}

async fn participant_prepare_inner<O, D, W, F, M>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  gate: &KeyGateMgr,
  mut req: PrepareReq,
  participant_shard_li: Option<&[u64]>,
  mut pre_write_check: F,
  mut on_latest: M,
) -> KvResult<HlcTs>
where
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
  F: FnMut(&[PrepareItem]) -> KvResult<()>,
  M: FnMut(&PrepareItem, Option<&LatestMvccEntry>),
{
  check_mvcc_domain(engine.key_domain())?;
  if req.item_li.is_empty() || req.primary_key.is_empty() {
    return Err(KvErr::InvalidRange);
  }
  let shard_id = engine.shard_id();
  let txn_id = req.txn_id;
  let start_ts = req.start_ts;
  let track_shard_cnt = match participant_shard_li {
    Some(shard_li) if req.is_primary => Some(shard_li.len().saturating_add(1)),
    _ => None,
  };
  validate_wal_entry_bounds(&req.item_li, Some(req.primary_key.len()), track_shard_cnt)?;
  let observed_ts = clock.observe(req.start_ts).map_err(map_hlc_err)?;
  req.item_li.sort_by(|a, b| a.key.cmp(&b.key));
  if req.item_li.windows(2).any(|p| p[0].key == p[1].key) {
    return Err(KvErr::Conflict);
  }

  let key_li: Vec<Vec<u8>> = req.item_li.iter().map(|i| i.key.clone()).collect();
  let txn_guard = gate
    .acquire_txn_gate(shard_id, req.txn_id, req.start_ts)
    .await;
  let mut key_guard_li = gate.acquire_key_gate_li(shard_id, &key_li).await;
  pre_write_check(&req.item_li)?;

  if let Some(existing) = read_txn_raw(engine, req.start_ts, req.txn_id).await? {
    return match existing.decision {
      TxnDecision::Aborted | TxnDecision::Committed { .. } => Err(KvErr::Conflict),
      TxnDecision::Pending => {
        if existing.primary_key != req.primary_key
          || existing.is_primary != req.is_primary
          || existing.key_li != key_li
        {
          return Err(KvErr::Conflict);
        }
        for item in &req.item_li {
          let Some((intent, _)) = read_intent_raw_only(engine, &item.key).await? else {
            return Err(KvErr::Conflict);
          };
          if intent.txn_id != req.txn_id
            || intent.start_ts != req.start_ts
            || (!intent.primary_key.is_empty() && intent.primary_key != req.primary_key)
            || !intent_matches_item(&intent, item)
          {
            return Err(KvErr::Conflict);
          }
        }
        // Include reads admitted while the retry waited on gates or storage.
        Ok(clock.last())
      }
    };
  }

  if let Some(floor) = read_txn_cleanup_floor(engine).await?
    && floor.safe_ts >= req.start_ts
  {
    return Err(KvErr::Conflict);
  }

  let mut wal_op_li = Vec::with_capacity(req.item_li.len() + 2);
  let expire_ms = observed_ts.physical_ms.saturating_add(req.lock_ttl_ms);
  let use_batch = req.item_li.len() > 1;
  let mut batch_rows = if use_batch {
    let keys: Vec<&[u8]> = req.item_li.iter().map(|item| item.key.as_slice()).collect();
    batch_scan_intent_and_latest_raw(engine, &keys)
      .await?
      .into_iter()
  } else {
    Vec::new().into_iter()
  };
  for item in &req.item_li {
    let (intent_opt, latest) = if use_batch {
      let rows = batch_rows
        .next()
        .ok_or_else(|| KvErr::Internal(Box::from("batch scan count mismatch")))?;
      decode_intent_and_latest_rows(engine, &item.key, rows).await?
    } else {
      read_intent_and_latest(engine, &item.key).await?
    };
    if let Some((intent, _)) = intent_opt
      && (intent.txn_id != req.txn_id || intent.start_ts != req.start_ts)
    {
      return Err(KvErr::KeyLocked);
    }
    if let Some((latest_ts, _)) = &latest
      && *latest_ts > item.conflict_ts
    {
      return Err(KvErr::Conflict);
    }
    check_write_cond(item.cond, latest.as_ref())?;
    on_latest(item, latest.as_ref());

    wal_op_li.push(WalOp::put(
      encode_intent_key(&item.key),
      encode_intent_from_write_op(
        req.txn_id,
        req.start_ts,
        expire_ms,
        item.txn_source,
        &item.op,
      )?,
    ));
  }

  let txn_rec = TxnRecord {
    txn_id: req.txn_id,
    start_ts: req.start_ts,
    primary_key: req.primary_key,
    is_primary: req.is_primary,
    decision: TxnDecision::Pending,
    key_li,
    async_commit: None,
  };
  wal_op_li.push(WalOp::put(
    encode_txn_key(req.start_ts, req.txn_id),
    encode_txn_record(&txn_rec)?,
  ));
  if req.is_primary
    && let Some(shard_li) = participant_shard_li
  {
    let track = TxnTrackRecord {
      txn_id: req.txn_id,
      start_ts: req.start_ts,
      min_wal_seq: engine.next_seq(),
      pending_shard_li: build_pending_shard_li(shard_id, shard_li),
    };
    wal_op_li.push(WalOp::put(
      encode_txn_track_key(req.start_ts, req.txn_id),
      encode_txn_track(&track)?,
    ));
  }
  key_guard_li.push(txn_guard);
  WalRecord::validate_ops(&wal_op_li).map_err(|e| map_lsm_err(LsmErr::Format(e)))?;
  let seq = engine
    .write_registered_sync(wal_op_li, None, key_guard_li)
    .await
    .map_err(map_lsm_err)?;
  gate.record_txn_wal_seq(shard_id, txn_id, start_ts, seq);
  // Once the intent is visible, later conflicting reads must resolve it.
  // Earlier reads can have advanced the local clock during the WAL write.
  Ok(clock.last())
}
