//! Durable shard-local 2PC participant storing intents, primary refs, and txn decisions in LSM WAL.

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmEngine, LsmErr};
use anydb_spi_kv::{CommitRes, KeyVersion, KvErr, KvResult, WriteCond, WriteOp};
use anydb_spi_obj::ObjStore;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcClock, HlcErr, HlcTs, SysWallClock, WallClock};

use crate::{
  mvcc::{
    INTENT_KEY_PREFIX, INTENT_KEY_PREFIX_END, decode_intent_key, decode_mvcc_key, decode_mvcc_val,
    encode_intent_key, encode_mvcc_key, encode_mvcc_val_with_source, encode_txn_key,
    encode_user_end, encode_user_prefix,
  },
  participant_codec::{
    decode_intent_record, decode_txn_record, encode_intent_record, encode_txn_record,
  },
  store::{acquire_key_gate_li, acquire_txn_gate},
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
  /// Low-byte CDC anti-loop origin tag.
  pub txn_source: u8,
  /// Wall-clock expiration deadline in milliseconds for stale lock cleanup.
  pub expire_ms: u64,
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
  /// Low-byte CDC origin tag.
  pub txn_source: u8,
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
  /// Lock expiration deadline in milliseconds.
  pub lock_expire_ms: u64,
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

fn map_lsm_err(err: LsmErr) -> KvErr {
  match err {
    LsmErr::Fenced { expected, actual } => KvErr::StaleEpoch { expected, actual },
    other => KvErr::Internal(other.to_string().into()),
  }
}

fn map_hlc_err(err: HlcErr) -> KvErr {
  KvErr::Internal(err.to_string().into())
}

async fn read_intent_raw<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
) -> KvResult<Option<IntentRecord>> {
  let ikey = encode_intent_key(key);
  let Some(raw) = engine.get(&ikey).await.map_err(map_lsm_err)? else {
    return Ok(None);
  };
  decode_intent_record(&raw).map(Some)
}

async fn read_txn_raw<O: ObjStore, D: FsExtDriver>(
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

async fn latest_mvcc_entry<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  key: &[u8],
) -> KvResult<Option<(HlcTs, Option<Vec<u8>>)>> {
  let start = encode_user_prefix(key);
  let end = encode_user_end(key);
  let rows = engine.scan(&start, &end, false, 1).await.map_err(map_lsm_err)?;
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

type LatestMvccEntry = (HlcTs, Option<Vec<u8>>);

fn check_write_cond(cond: WriteCond, latest: Option<&LatestMvccEntry>) -> KvResult<()> {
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

/// Scans all active durable intents falling inside user range `[start_key, end_key)`.
pub async fn scan_intents_in_range<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start_key: &[u8],
  end_key: &[u8],
) -> KvResult<Vec<(Vec<u8>, IntentRecord)>> {
  let start = if start_key.is_empty() {
    INTENT_KEY_PREFIX.to_vec()
  } else {
    encode_intent_key(start_key)
  };
  let end = if end_key.is_empty() {
    INTENT_KEY_PREFIX_END.to_vec()
  } else {
    encode_intent_key(end_key)
  };
  let rows = engine
    .scan(&start, &end, false, usize::MAX)
    .await
    .map_err(map_lsm_err)?;
  let mut out = Vec::with_capacity(rows.len());
  for (raw_k, raw_v) in rows {
    let Some(user_k) = decode_intent_key(&raw_k) else {
      continue;
    };
    if user_k.as_slice() < start_key {
      continue;
    }
    if !end_key.is_empty() && user_k.as_slice() >= end_key {
      continue;
    }
    out.push((user_k, decode_intent_record(&raw_v)?));
  }
  Ok(out)
}

impl PrepareReq {
  /// Atomically commits a single-shard fast-path batch under per-`(shard, key)` serialization.
  pub async fn single_commit<O: ObjStore, D: FsExtDriver, W: WallClock>(
    engine: &LsmEngine<O, D>,
    clock: &HlcClock<W>,
    start_ts: HlcTs,
    commit_ts: HlcTs,
    mut item_li: Vec<PrepareItem>,
  ) -> KvResult<CommitRes> {
    if commit_ts <= start_ts {
      return Err(KvErr::Conflict);
    }
    let _ = clock.observe(commit_ts).map_err(map_hlc_err)?;
    if item_li.is_empty() {
      return Ok(CommitRes { commit_ts });
    }
    item_li.sort_by(|a, b| a.key.cmp(&b.key));
    for pair in item_li.windows(2) {
      if pair[0].key == pair[1].key {
        return Err(KvErr::Conflict);
      }
    }
    let key_li: Vec<Vec<u8>> = item_li.iter().map(|i| i.key.clone()).collect();
    let _key_guard_li = acquire_key_gate_li(engine.shard_id(), &key_li).await;

    let mut wal_op_li = Vec::with_capacity(item_li.len());
    for item in &item_li {
      if read_intent_raw(engine, &item.key).await?.is_some() {
        return Err(KvErr::KeyLocked);
      }
      let latest = latest_mvcc_entry(engine, &item.key).await?;
      if let Some((latest_ts, _)) = &latest
        && *latest_ts > item.conflict_ts
      {
        return Err(KvErr::Conflict);
      }
      check_write_cond(item.cond, latest.as_ref())?;
      wal_op_li.push(WalOp::put(
        encode_mvcc_key(&item.key, commit_ts),
        encode_mvcc_val_with_source(&item.op, item.txn_source),
      ));
    }
    engine
      .write_batch(wal_op_li, Some(DurabilityMode::SyncWal))
      .await
      .map_err(map_lsm_err)?;
    Ok(CommitRes { commit_ts })
  }
}

/// Atomically prewrites intents, primary key refs, and `Pending` txn record in the shard WAL/LSM.
///
/// Idempotent across retries and restarts; merges `req.start_ts` into `clock` and returns a
/// strictly larger observed timestamp.
pub async fn participant_prepare<O: ObjStore, D: FsExtDriver, W: WallClock>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  mut req: PrepareReq,
) -> KvResult<HlcTs> {
  if req.item_li.is_empty() || req.primary_key.is_empty() {
    return Err(KvErr::InvalidRange);
  }
  let observed_ts = clock.observe(req.start_ts).map_err(map_hlc_err)?;
  req.item_li.sort_by(|a, b| a.key.cmp(&b.key));
  for pair in req.item_li.windows(2) {
    if pair[0].key == pair[1].key {
      return Err(KvErr::Conflict);
    }
  }

  let shard_id = engine.shard_id();
  let key_li: Vec<Vec<u8>> = req.item_li.iter().map(|i| i.key.clone()).collect();
  let _txn_guard = acquire_txn_gate(shard_id, req.txn_id, req.start_ts).await;
  let _key_guard_li = acquire_key_gate_li(shard_id, &key_li).await;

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
          let Some(intent) = read_intent_raw(engine, &item.key).await? else {
            return Err(KvErr::Conflict);
          };
          if intent.txn_id != req.txn_id
            || intent.start_ts != req.start_ts
            || intent.primary_key != req.primary_key
            || !intent_matches_item(&intent, item)
          {
            return Err(KvErr::Conflict);
          }
        }
        Ok(observed_ts)
      }
    };
  }

  let mut wal_op_li = Vec::with_capacity(req.item_li.len() + 1);
  for item in &req.item_li {
    if let Some(intent) = read_intent_raw(engine, &item.key).await?
      && (intent.txn_id != req.txn_id || intent.start_ts != req.start_ts)
    {
      return Err(KvErr::KeyLocked);
    }
    let latest = latest_mvcc_entry(engine, &item.key).await?;
    if let Some((latest_ts, _)) = &latest
      && *latest_ts > item.conflict_ts
    {
      return Err(KvErr::Conflict);
    }
    check_write_cond(item.cond, latest.as_ref())?;

    let op = match &item.op {
      WriteOp::Put(val) => IntentOp::Put(val.clone()),
      WriteOp::Delete => IntentOp::Delete,
    };
    let intent = IntentRecord {
      txn_id: req.txn_id,
      start_ts: req.start_ts,
      primary_key: req.primary_key.clone(),
      op,
      txn_source: item.txn_source,
      expire_ms: req.lock_expire_ms,
    };
    wal_op_li.push(WalOp::put(
      encode_intent_key(&item.key),
      encode_intent_record(&intent)?,
    ));
  }

  let txn_rec = TxnRecord {
    txn_id: req.txn_id,
    start_ts: req.start_ts,
    primary_key: req.primary_key,
    is_primary: req.is_primary,
    decision: TxnDecision::Pending,
    key_li,
  };
  wal_op_li.push(WalOp::put(
    encode_txn_key(req.start_ts, req.txn_id),
    encode_txn_record(&txn_rec)?,
  ));
  engine
    .write_batch(wal_op_li, Some(DurabilityMode::SyncWal))
    .await
    .map_err(map_lsm_err)?;
  Ok(observed_ts)
}

enum ResolveMode<'a> {
  Commit {
    commit_ts: HlcTs,
  },
  Abort {
    primary_key_hint: &'a [u8],
  },
  Unlock {
    key_li: &'a [Vec<u8>],
    decision_hint: Option<TxnDecision>,
  },
}

struct ResolvePlan {
  rec: TxnRecord,
  commit_ts: Option<HlcTs>,
  write_rec: bool,
  require_all_rec_keys: bool,
}

fn collect_sorted_key_li(rec_key_li: &[Vec<u8>], extra_key_li: &[Vec<u8>]) -> Vec<Vec<u8>> {
  let mut out = Vec::with_capacity(rec_key_li.len() + extra_key_li.len());
  out.extend(rec_key_li.iter().cloned());
  out.extend(extra_key_li.iter().cloned());
  out.sort();
  out.dedup();
  out
}

fn build_resolve_plan(
  existing: Option<TxnRecord>,
  txn_id: u64,
  start_ts: HlcTs,
  mode: &ResolveMode<'_>,
) -> KvResult<ResolvePlan> {
  let Some(rec) = existing else {
    return match mode {
      ResolveMode::Commit { .. } => Err(KvErr::KeyNotFound),
      ResolveMode::Abort { primary_key_hint } => Ok(ResolvePlan {
        rec: TxnRecord {
          txn_id,
          start_ts,
          primary_key: primary_key_hint.to_vec(),
          is_primary: false,
          decision: TxnDecision::Aborted,
          key_li: Vec::new(),
        },
        commit_ts: None,
        write_rec: true,
        require_all_rec_keys: false,
      }),
      ResolveMode::Unlock {
        key_li,
        decision_hint,
      } => {
        let mut sorted_unlock_li = key_li.to_vec();
        sorted_unlock_li.sort();
        sorted_unlock_li.dedup();
        let commit_ts = match decision_hint {
          Some(TxnDecision::Committed { commit_ts }) => Some(*commit_ts),
          _ => None,
        };
        Ok(ResolvePlan {
          rec: TxnRecord {
            txn_id,
            start_ts,
            primary_key: sorted_unlock_li.first().cloned().unwrap_or_default(),
            is_primary: false,
            decision: commit_ts.map_or(TxnDecision::Aborted, |ts| TxnDecision::Committed {
              commit_ts: ts,
            }),
            key_li: sorted_unlock_li,
          },
          commit_ts,
          write_rec: true,
          require_all_rec_keys: false,
        })
      }
    };
  };

  match rec.decision {
    TxnDecision::Committed { commit_ts: prev } => {
      match mode {
        ResolveMode::Abort { .. }
        | ResolveMode::Unlock {
          decision_hint: Some(TxnDecision::Aborted),
          ..
        } => return Err(KvErr::Conflict),
        ResolveMode::Commit { commit_ts }
        | ResolveMode::Unlock {
          decision_hint: Some(TxnDecision::Committed { commit_ts }),
          ..
        } if *commit_ts != prev => return Err(KvErr::Conflict),
        _ => {}
      }
      Ok(ResolvePlan {
        rec,
        commit_ts: Some(prev),
        write_rec: false,
        require_all_rec_keys: false,
      })
    }
    TxnDecision::Aborted => {
      if matches!(
        mode,
        ResolveMode::Commit { .. }
          | ResolveMode::Unlock {
            decision_hint: Some(TxnDecision::Committed { .. }),
            ..
          }
      ) {
        return Err(KvErr::Conflict);
      }
      Ok(ResolvePlan {
        rec,
        commit_ts: None,
        write_rec: false,
        require_all_rec_keys: false,
      })
    }
    TxnDecision::Pending => {
      let commit_ts = match mode {
        ResolveMode::Commit { commit_ts }
        | ResolveMode::Unlock {
          decision_hint: Some(TxnDecision::Committed { commit_ts }),
          ..
        } => Some(*commit_ts),
        ResolveMode::Unlock {
          decision_hint: Some(TxnDecision::Pending),
          ..
        } => return Err(KvErr::KeyLocked),
        ResolveMode::Abort { .. } | ResolveMode::Unlock { .. } => None,
      };
      Ok(ResolvePlan {
        rec,
        commit_ts,
        write_rec: true,
        require_all_rec_keys: commit_ts.is_some(),
      })
    }
  }
}

async fn resolve_txn_serialized<O: ObjStore, D: FsExtDriver, W: WallClock>(
  engine: &LsmEngine<O, D>,
  clock: Option<&HlcClock<W>>,
  txn_id: u64,
  start_ts: HlcTs,
  mode: ResolveMode<'_>,
) -> KvResult<Option<CommitRes>> {
  match mode {
    ResolveMode::Commit { commit_ts }
    | ResolveMode::Unlock {
      decision_hint: Some(TxnDecision::Committed { commit_ts }),
      ..
    } => {
      if commit_ts <= start_ts {
        return Err(KvErr::Conflict);
      }
      if let Some(c) = clock {
        let _ = c.observe(commit_ts).map_err(map_hlc_err)?;
      }
    }
    ResolveMode::Unlock {
      decision_hint: Some(TxnDecision::Pending),
      ..
    } => return Err(KvErr::KeyLocked),
    _ => {}
  }

  let shard_id = engine.shard_id();
  let _txn_guard = acquire_txn_gate(shard_id, txn_id, start_ts).await;
  let existing = read_txn_raw(engine, start_ts, txn_id).await?;
  let mut plan = build_resolve_plan(existing, txn_id, start_ts, &mode)?;
  let extra_key_li = match mode {
    ResolveMode::Unlock { key_li, .. } => key_li,
    _ => &[],
  };
  let sorted_key_li = collect_sorted_key_li(&plan.rec.key_li, extra_key_li);
  let _key_guard_li = acquire_key_gate_li(shard_id, &sorted_key_li).await;

  let mut wal_op_li = Vec::with_capacity(sorted_key_li.len() * 2 + usize::from(plan.write_rec));
  for key in &sorted_key_li {
    match read_intent_raw(engine, key).await? {
      Some(intent) if intent.txn_id == txn_id && intent.start_ts == start_ts => {
        if plan.rec.primary_key.is_empty() && !intent.primary_key.is_empty() {
          plan.rec.primary_key.clone_from(&intent.primary_key);
        }
        if let Some(ts) = plan.commit_ts {
          push_commit_intent_ops(key, &intent, ts, &mut wal_op_li);
        } else {
          wal_op_li.push(WalOp::delete(encode_intent_key(key)));
        }
      }
      _ if plan.require_all_rec_keys && plan.rec.key_li.iter().any(|k| k == key) => {
        return Err(KvErr::Conflict);
      }
      _ => {}
    }
  }
  if plan.write_rec {
    plan.rec.decision = plan
      .commit_ts
      .map_or(TxnDecision::Aborted, |ts| TxnDecision::Committed {
        commit_ts: ts,
      });
    wal_op_li.push(WalOp::put(
      encode_txn_key(start_ts, txn_id),
      encode_txn_record(&plan.rec)?,
    ));
  }
  if !wal_op_li.is_empty() {
    engine
      .write_batch(wal_op_li, Some(DurabilityMode::SyncWal))
      .await
      .map_err(map_lsm_err)?;
  }
  Ok(plan.commit_ts.map(|ts| CommitRes { commit_ts: ts }))
}

/// Atomically commits a prepared shard participant at `commit_ts` in the shard WAL/LSM.
///
/// Mutually exclusive with `participant_abort` and idempotent across retries and restarts.
pub async fn participant_commit<O: ObjStore, D: FsExtDriver, W: WallClock>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  txn_id: u64,
  start_ts: HlcTs,
  commit_ts: HlcTs,
) -> KvResult<CommitRes> {
  resolve_txn_serialized(
    engine,
    Some(clock),
    txn_id,
    start_ts,
    ResolveMode::Commit { commit_ts },
  )
  .await?
  .ok_or_else(|| KvErr::Internal(Box::from("missing commit result")))
}

fn push_commit_intent_ops(
  key: &[u8],
  intent: &IntentRecord,
  commit_ts: HlcTs,
  wal_op_li: &mut Vec<WalOp>,
) {
  match &intent.op {
    IntentOp::LockOnly => {}
    IntentOp::Put(val) => {
      wal_op_li.push(WalOp::put(
        encode_mvcc_key(key, commit_ts),
        encode_mvcc_val_with_source(&WriteOp::Put(val.clone()), intent.txn_source),
      ));
    }
    IntentOp::Delete => {
      wal_op_li.push(WalOp::put(
        encode_mvcc_key(key, commit_ts),
        encode_mvcc_val_with_source(&WriteOp::Delete, intent.txn_source),
      ));
    }
  }
  wal_op_li.push(WalOp::delete(encode_intent_key(key)));
}

/// Atomically aborts `(txn_id, start_ts)` and removes its shard-local intents in the WAL/LSM.
///
/// Mutually exclusive with `participant_commit` and idempotent across retries and restarts.
pub async fn participant_abort<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  txn_id: u64,
  start_ts: HlcTs,
  primary_key_hint: &[u8],
) -> KvResult<()> {
  let _ = resolve_txn_serialized::<O, D, SysWallClock>(
    engine,
    None,
    txn_id,
    start_ts,
    ResolveMode::Abort { primary_key_hint },
  )
  .await?;
  Ok(())
}

/// Queries the durable status of `(txn_id, start_ts)` on this shard.
pub async fn participant_status<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  txn_id: u64,
  start_ts: HlcTs,
) -> KvResult<TxnStatus> {
  let Some(rec) = read_txn_raw(engine, start_ts, txn_id).await? else {
    return Ok(TxnStatus::Unknown);
  };
  match rec.decision {
    TxnDecision::Committed { commit_ts } => Ok(TxnStatus::Committed { commit_ts }),
    TxnDecision::Aborted => Ok(TxnStatus::Aborted),
    TxnDecision::Pending => {
      let mut expire_ms = 0_u64;
      if let Some(first_key) = rec.key_li.first()
        && let Some(intent) = read_intent_raw(engine, first_key).await?
        && intent.txn_id == txn_id
        && intent.start_ts == start_ts
      {
        expire_ms = intent.expire_ms;
      }
      Ok(TxnStatus::Pending {
        expire_ms,
        primary_key: rec.primary_key,
      })
    }
  }
}

/// Resolves and unlocks `key_li` belonging to `(txn_id, start_ts)` according to `decision_hint`.
///
/// Idempotent across repeated calls and restarts; enforces commit/abort mutual exclusion.
pub async fn participant_unlock<O: ObjStore, D: FsExtDriver, W: WallClock>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  txn_id: u64,
  start_ts: HlcTs,
  key_li: &[Vec<u8>],
  decision_hint: Option<TxnDecision>,
) -> KvResult<()> {
  let _ = resolve_txn_serialized(
    engine,
    Some(clock),
    txn_id,
    start_ts,
    ResolveMode::Unlock {
      key_li,
      decision_hint,
    },
  )
  .await?;
  Ok(())
}
