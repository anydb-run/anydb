//! Durable 2PC participant resolution (commit, abort, status, unlock) under key serialization gates.

use std::rc::Rc;

use anydb_kv_format::WalOp;
use anydb_kv_lsm::LsmEngine;
use anydb_spi_kv::{CommitRes, KvErr, KvResult, WriteOp};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcClock, HlcTs, SysWallClock, WallClock};

use crate::{
  mvcc::{
    encode_intent_key, encode_mvcc_key, encode_mvcc_put_owned, encode_mvcc_val_with_source,
    encode_txn_key, encode_txn_track_key,
  },
  participant::{
    IntentOp, IntentRecord, TxnDecision, TxnRecord, TxnStatus, map_hlc_err, map_lsm_err,
    read_intent_raw_only, read_txn_raw,
  },
  participant_cleanup::{read_txn_cleanup_floor, read_txn_track_raw},
  participant_codec::{encode_txn_record, encode_txn_track},
  participant_read::{
    batch_scan_intent_and_latest_raw, decode_intent_and_latest_rows, read_intent_and_latest,
  },
  store::{KeyGateMgr, KvNamespace, NamespaceUsageDelta},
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
          async_commit: None,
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
            async_commit: None,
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

struct ResolveTarget<'a> {
  txn_id: u64,
  start_ts: HlcTs,
  mode: ResolveMode<'a>,
}

async fn resolve_txn_serialized<O: ObjStore + ObjStreamStore, D: FsExtDriver, W: WallClock>(
  engine: &LsmEngine<O, D>,
  clock: Option<&HlcClock<W>>,
  gate: &KeyGateMgr,
  target: ResolveTarget<'_>,
  delta_out: Option<&mut NamespaceUsageDelta>,
) -> KvResult<Option<CommitRes>> {
  let ResolveTarget {
    txn_id,
    start_ts,
    mode,
  } = target;
  let register = |commit_ts: HlcTs| {
    if commit_ts <= start_ts {
      return Err(KvErr::Conflict);
    }
    if let Some(c) = clock {
      c.observe(commit_ts).map_err(map_hlc_err)?;
    }
    Ok(engine.begin_commit_ts(commit_ts.physical_ms, commit_ts.logical))
  };
  let mut commit_guard = match mode {
    ResolveMode::Commit { commit_ts }
    | ResolveMode::Unlock {
      decision_hint: Some(TxnDecision::Committed { commit_ts }),
      ..
    } => Some(register(commit_ts)?),
    ResolveMode::Unlock {
      decision_hint: Some(TxnDecision::Pending),
      ..
    } => return Err(KvErr::KeyLocked),
    _ => None,
  };

  let shard_id = engine.shard_id();
  let txn_guard = gate.acquire_txn_gate(shard_id, txn_id, start_ts).await;
  let existing = read_txn_raw(engine, start_ts, txn_id).await?;
  let floor_covered = if existing.is_none() {
    read_txn_cleanup_floor(engine)
      .await?
      .is_some_and(|floor| start_ts <= floor.safe_ts)
  } else {
    false
  };
  if floor_covered
    && !matches!(
      mode,
      ResolveMode::Unlock {
        decision_hint: Some(_),
        ..
      }
    )
  {
    return Err(KvErr::Conflict);
  }
  let existing_terminal = existing
    .as_ref()
    .is_some_and(|rec| !matches!(rec.decision, TxnDecision::Pending));
  let mut plan = build_resolve_plan(existing, txn_id, start_ts, &mode)?;
  // An unlock without a hint can inherit a committed decision from storage.
  // Register before waiting for any keys and transfer the guard with the WAL.
  if commit_guard.is_none()
    && let Some(commit_ts) = plan.commit_ts
  {
    commit_guard = Some(register(commit_ts)?);
  }
  let extra_key_li = match mode {
    ResolveMode::Unlock { key_li, .. } => key_li,
    _ => &[],
  };
  let sorted_key_li = collect_sorted_key_li(&plan.rec.key_li, extra_key_li);
  let sorted_key_li = if let Some(guard) = commit_guard.as_mut() {
    guard.track_keys(sorted_key_li)
  } else {
    Rc::new(sorted_key_li)
  };
  let mut key_guard_li = gate.acquire_key_gate_li(shard_id, &sorted_key_li).await;

  let mut wal_op_li = Vec::with_capacity(sorted_key_li.len() * 2 + usize::from(plan.write_rec));
  let mut own_intent_found = false;
  let track_delta = delta_out.is_some() && plan.write_rec && plan.commit_ts.is_some();
  let metered_cnt = if track_delta && sorted_key_li.len() > 1 {
    sorted_key_li
      .iter()
      .filter(|key| KvNamespace::from_key(key).is_some())
      .count()
  } else {
    0
  };
  let mut batch_rows = if metered_cnt > 1 {
    let metered_keys: Vec<&[u8]> = sorted_key_li
      .iter()
      .filter(|key| KvNamespace::from_key(key).is_some())
      .map(Vec::as_slice)
      .collect();
    batch_scan_intent_and_latest_raw(engine, &metered_keys)
      .await?
      .into_iter()
  } else {
    Vec::new().into_iter()
  };
  let mut local_delta = NamespaceUsageDelta::default();
  for key in sorted_key_li.iter() {
    let (intent_opt, latest_opt) = if track_delta && KvNamespace::from_key(key).is_some() {
      if metered_cnt > 1 {
        let rows = batch_rows
          .next()
          .ok_or_else(|| KvErr::Internal(Box::from("batch scan count mismatch")))?;
        decode_intent_and_latest_rows(engine, key, rows).await?
      } else {
        read_intent_and_latest(engine, key).await?
      }
    } else {
      (read_intent_raw_only(engine, key).await?, None)
    };
    match intent_opt {
      Some((intent, _)) if intent.txn_id == txn_id && intent.start_ts == start_ts => {
        own_intent_found = true;
        if plan.rec.primary_key.is_empty() && !intent.primary_key.is_empty() {
          plan.rec.primary_key.clone_from(&intent.primary_key);
        }
        if let Some(ts) = plan.commit_ts {
          if track_delta {
            let prev_val = latest_opt.as_ref().and_then(|(_, v)| v.as_deref());
            match &intent.op {
              IntentOp::LockOnly => {}
              IntentOp::Put(val) => local_delta.record_write(key, Some(val.len()), prev_val),
              IntentOp::Delete => local_delta.record_write(key, None, prev_val),
            }
          }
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
  if floor_covered && !own_intent_found {
    return Err(KvErr::Conflict);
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
  if (plan.write_rec || existing_terminal)
    && let Some(mut track) = read_txn_track_raw(engine, start_ts, txn_id).await?
    && let Some(pos) = track
      .pending_shard_li
      .iter()
      .position(|&sid| sid == shard_id)
  {
    track.pending_shard_li.remove(pos);
    track.min_wal_seq = track.min_wal_seq.max(engine.next_seq());
    wal_op_li.push(WalOp::put(
      encode_txn_track_key(start_ts, txn_id),
      encode_txn_track(&track)?,
    ));
  }
  if !wal_op_li.is_empty() {
    key_guard_li.push(txn_guard);
    let seq = engine
      .write_registered_sync(wal_op_li, commit_guard, key_guard_li)
      .await
      .map_err(map_lsm_err)?;
    gate.record_txn_wal_seq(shard_id, txn_id, start_ts, seq);
  }
  if let Some(out) = delta_out
    && track_delta
  {
    out.add_assign(local_delta);
  }
  Ok(plan.commit_ts.map(|ts| CommitRes { commit_ts: ts }))
}

/// Atomically commits a prepared shard participant at `commit_ts` under an explicit [`KeyGateMgr`].
///
/// Mutually exclusive with `participant_abort_with_gate` and idempotent across retries and restarts.
pub async fn participant_commit_with_gate<
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
>(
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
    gate,
    ResolveTarget {
      txn_id,
      start_ts,
      mode: ResolveMode::Commit { commit_ts },
    },
    None,
  )
  .await?
  .ok_or_else(|| KvErr::Internal(Box::from("missing commit result")))
}

/// Atomically commits a prepared shard participant and returns the namespace delta applied on the
/// `Pending -> Committed` transition (or zero when already committed).
pub async fn participant_commit_with_gate_metered<
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  txn_id: u64,
  start_ts: HlcTs,
  commit_ts: HlcTs,
  gate: &KeyGateMgr,
) -> KvResult<(CommitRes, NamespaceUsageDelta)> {
  let mut delta = NamespaceUsageDelta::default();
  let res = resolve_txn_serialized(
    engine,
    Some(clock),
    gate,
    ResolveTarget {
      txn_id,
      start_ts,
      mode: ResolveMode::Commit { commit_ts },
    },
    Some(&mut delta),
  )
  .await?
  .ok_or_else(|| KvErr::Internal(Box::from("missing commit result")))?;
  Ok((res, delta))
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
        encode_mvcc_put_owned(val, intent.txn_source),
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

/// Atomically aborts `(txn_id, start_ts)` and removes its shard-local intents under an explicit [`KeyGateMgr`].
///
/// Mutually exclusive with `participant_commit_with_gate` and idempotent across retries and restarts.
pub async fn participant_abort_with_gate<O: ObjStore + ObjStreamStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  txn_id: u64,
  start_ts: HlcTs,
  primary_key_hint: &[u8],
  gate: &KeyGateMgr,
) -> KvResult<()> {
  let _ = resolve_txn_serialized::<O, D, SysWallClock>(
    engine,
    None,
    gate,
    ResolveTarget {
      txn_id,
      start_ts,
      mode: ResolveMode::Abort { primary_key_hint },
    },
    None,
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

/// Input parameters for unlocking intent keys under an explicit [`KeyGateMgr`].
pub struct UnlockGateReq<'a> {
  /// Transaction identifier owning the intents.
  pub txn_id: u64,
  /// Transaction start timestamp.
  pub start_ts: HlcTs,
  /// Intent keys to unlock on this shard.
  pub key_li: &'a [Vec<u8>],
  /// Optional caller hint indicating the known transaction decision.
  pub decision_hint: Option<TxnDecision>,
}

/// Resolves and unlocks `req.key_li` belonging to `(req.txn_id, req.start_ts)` under an explicit [`KeyGateMgr`].
///
/// Idempotent across repeated calls and restarts; enforces commit/abort mutual exclusion.
pub async fn participant_unlock_with_gate<
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  req: UnlockGateReq<'_>,
  gate: &KeyGateMgr,
) -> KvResult<()> {
  let _ = resolve_txn_serialized(
    engine,
    Some(clock),
    gate,
    ResolveTarget {
      txn_id: req.txn_id,
      start_ts: req.start_ts,
      mode: ResolveMode::Unlock {
        key_li: req.key_li,
        decision_hint: req.decision_hint,
      },
    },
    None,
  )
  .await?;
  Ok(())
}

/// Resolves and unlocks `req.key_li` under an explicit [`KeyGateMgr`], returning the namespace
/// delta applied if this call transitioned a pending participant transaction to committed.
pub async fn participant_unlock_with_gate_metered<
  O: ObjStore + ObjStreamStore,
  D: FsExtDriver,
  W: WallClock,
>(
  engine: &LsmEngine<O, D>,
  clock: &HlcClock<W>,
  req: UnlockGateReq<'_>,
  gate: &KeyGateMgr,
) -> KvResult<NamespaceUsageDelta> {
  let mut delta = NamespaceUsageDelta::default();
  let _ = resolve_txn_serialized(
    engine,
    Some(clock),
    gate,
    ResolveTarget {
      txn_id: req.txn_id,
      start_ts: req.start_ts,
      mode: ResolveMode::Unlock {
        key_li: req.key_li,
        decision_hint: req.decision_hint,
      },
    },
    Some(&mut delta),
  )
  .await?;
  Ok(delta)
}
