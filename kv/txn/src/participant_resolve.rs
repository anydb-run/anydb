//! Durable 2PC participant resolution (commit, abort, status, unlock) under key serialization gates.

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmEngine};
use anydb_spi_kv::{CommitRes, KvErr, KvResult, WriteOp};
use anydb_spi_obj::ObjStore;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcClock, HlcTs, SysWallClock, WallClock};

use crate::{
  mvcc::{
    encode_intent_key, encode_mvcc_key, encode_mvcc_put_slice, encode_mvcc_val_with_source,
    encode_txn_key,
  },
  participant::{
    IntentOp, IntentRecord, TxnDecision, TxnRecord, TxnStatus, map_hlc_err, map_lsm_err,
    read_intent_raw_only, read_txn_raw,
  },
  participant_codec::encode_txn_record,
  store::{KeyGateMgr, acquire_key_gate_li_in, acquire_txn_gate},
};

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
  gate: Option<&KeyGateMgr>,
  txn_id: u64,
  start_ts: HlcTs,
  mode: ResolveMode<'_>,
) -> KvResult<Option<CommitRes>> {
  let _commit_guard = match mode {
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
      Some(engine.begin_commit_ts(commit_ts.physical_ms, commit_ts.logical))
    }
    ResolveMode::Unlock {
      decision_hint: Some(TxnDecision::Pending),
      ..
    } => return Err(KvErr::KeyLocked),
    _ => None,
  };

  let shard_id = engine.shard_id();
  let _txn_guard = acquire_txn_gate(gate, shard_id, txn_id, start_ts).await;
  let existing = read_txn_raw(engine, start_ts, txn_id).await?;
  let mut plan = build_resolve_plan(existing, txn_id, start_ts, &mode)?;
  let extra_key_li = match mode {
    ResolveMode::Unlock { key_li, .. } => key_li,
    _ => &[],
  };
  let sorted_key_li = collect_sorted_key_li(&plan.rec.key_li, extra_key_li);
  let _key_guard_li = acquire_key_gate_li_in(gate, shard_id, &sorted_key_li).await;

  let mut wal_op_li = Vec::with_capacity(sorted_key_li.len() * 2 + usize::from(plan.write_rec));
  for key in &sorted_key_li {
    match read_intent_raw_only(engine, key).await? {
      Some((intent, _)) if intent.txn_id == txn_id && intent.start_ts == start_ts => {
        if plan.rec.primary_key.is_empty() && !intent.primary_key.is_empty() {
          plan.rec.primary_key.clone_from(&intent.primary_key);
        }
        if let Some(ts) = plan.commit_ts {
          push_commit_intent_ops(key, intent, ts, &mut wal_op_li);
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
    None,
    txn_id,
    start_ts,
    ResolveMode::Commit { commit_ts },
  )
  .await?
  .ok_or_else(|| KvErr::Internal(Box::from("missing commit result")))
}

/// Atomically commits a prepared shard participant under an explicit [`KeyGateMgr`].
pub async fn participant_commit_with_gate<O: ObjStore, D: FsExtDriver, W: WallClock>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  txn_id: u64,
  start_ts: HlcTs,
  commit_ts: HlcTs,
  gate: &KeyGateMgr,
) -> KvResult<CommitRes> {
  resolve_txn_serialized(
    engine,
    Some(clock),
    Some(gate),
    txn_id,
    start_ts,
    ResolveMode::Commit { commit_ts },
  )
  .await?
  .ok_or_else(|| KvErr::Internal(Box::from("missing commit result")))
}

fn push_commit_intent_ops(
  key: &[u8],
  intent: IntentRecord,
  commit_ts: HlcTs,
  wal_op_li: &mut Vec<WalOp>,
) {
  match intent.op {
    IntentOp::LockOnly => {}
    IntentOp::Put(val) => {
      wal_op_li.push(WalOp::put(
        encode_mvcc_key(key, commit_ts),
        encode_mvcc_put_slice(&val, intent.txn_source),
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
    None,
    txn_id,
    start_ts,
    ResolveMode::Abort { primary_key_hint },
  )
  .await?;
  Ok(())
}

/// Atomically aborts `(txn_id, start_ts)` under an explicit [`KeyGateMgr`].
pub async fn participant_abort_with_gate<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  txn_id: u64,
  start_ts: HlcTs,
  primary_key_hint: &[u8],
  gate: &KeyGateMgr,
) -> KvResult<()> {
  let _ = resolve_txn_serialized::<O, D, SysWallClock>(
    engine,
    None,
    Some(gate),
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
        && let Some((intent, _)) = read_intent_raw_only(engine, first_key).await?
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
    None,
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

/// Resolves and unlocks `key_li` under an explicit [`KeyGateMgr`].
pub async fn participant_unlock_with_gate<O: ObjStore, D: FsExtDriver, W: WallClock>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  txn_id: u64,
  start_ts: HlcTs,
  key_li: &[Vec<u8>],
  decision_hint: Option<TxnDecision>,
  gate: &KeyGateMgr,
) -> KvResult<()> {
  let _ = resolve_txn_serialized(
    engine,
    Some(clock),
    Some(gate),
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
