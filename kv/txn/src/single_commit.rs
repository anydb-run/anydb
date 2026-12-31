//! Atomic single-shard MVCC commit path serialized through key gates.

use anydb_kv_format::{WalOp, WalRecord};
use anydb_kv_lsm::{LsmEngine, LsmErr};
use anydb_spi_kv::{CommitRes, KvErr, KvResult, WriteOp};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcClock, HlcTs, WallClock};

use crate::{
  mvcc::{encode_mvcc_key, encode_mvcc_val_owned},
  participant::{
    PrepareItem, PrepareReq, check_write_cond, map_hlc_err, map_lsm_err, validate_wal_entry_bounds,
  },
  participant_read::{
    batch_scan_intent_and_latest_raw, decode_intent_and_latest_rows, read_intent_and_latest,
  },
  store::{KeyGateMgr, check_mvcc_domain},
};

/// Input batch and timestamps for a single-shard atomic MVCC commit.
pub struct SingleCommitSpec {
  /// Transaction start timestamp used to validate write preconditions.
  pub start_ts: HlcTs,
  /// Assigned commit timestamp, or a proposal for the guarded local RPC path.
  pub commit_ts: HlcTs,
  /// Write items staged for atomic commit.
  pub item_li: Vec<PrepareItem>,
}

impl PrepareReq {
  /// Atomically commits a single-shard batch under an explicit [`KeyGateMgr`].
  pub async fn single_commit_with_gate<
    O: ObjStore + ObjStreamStore,
    D: FsExtDriver,
    W: WallClock,
  >(
    engine: &LsmEngine<O, D>,
    clock: &HlcClock<W>,
    start_ts: HlcTs,
    commit_ts: HlcTs,
    item_li: Vec<PrepareItem>,
    gate: &KeyGateMgr,
  ) -> KvResult<CommitRes> {
    let spec = SingleCommitSpec {
      start_ts,
      commit_ts,
      item_li,
    };
    Self::single_commit_with_observer(engine, clock, gate, spec, |_| Ok(()), |_, _, _| {}).await
  }

  /// Atomically commits a single-shard batch under an explicit [`KeyGateMgr`],
  /// running `pre_write_check` inside the key gate and invoking `on_checked_item`
  /// for each validated item alongside its prior committed value.
  pub async fn single_commit_with_guard_and_observer<O, D, W, F, M>(
    engine: &LsmEngine<O, D>,
    clock: &HlcClock<W>,
    gate: &KeyGateMgr,
    mut spec: SingleCommitSpec,
    pre_write_check: F,
    on_checked_item: M,
  ) -> KvResult<CommitRes>
  where
    O: ObjStore + ObjStreamStore,
    D: FsExtDriver,
    W: WallClock,
    F: FnMut(&[PrepareItem]) -> KvResult<()>,
    M: FnMut(&[u8], &WriteOp, Option<&[u8]>),
  {
    // A shared clock can have assigned the proposal itself. Only advance a
    // lagging proposal, before registration and the first suspension point.
    if spec.commit_ts <= spec.start_ts {
      return Err(KvErr::Conflict);
    }
    if !spec.item_li.is_empty() {
      spec.commit_ts = spec.commit_ts.max(clock.last());
    }
    Self::single_commit_with_observer(engine, clock, gate, spec, pre_write_check, on_checked_item)
      .await
  }

  pub(crate) async fn single_commit_with_observer<O, D, W, F, M>(
    engine: &LsmEngine<O, D>,
    clock: &HlcClock<W>,
    gate: &KeyGateMgr,
    spec: SingleCommitSpec,
    mut pre_write_check: F,
    mut on_checked_item: M,
  ) -> KvResult<CommitRes>
  where
    O: ObjStore + ObjStreamStore,
    D: FsExtDriver,
    W: WallClock,
    F: FnMut(&[PrepareItem]) -> KvResult<()>,
    M: FnMut(&[u8], &WriteOp, Option<&[u8]>),
  {
    check_mvcc_domain(engine.key_domain())?;
    let SingleCommitSpec {
      start_ts,
      commit_ts,
      mut item_li,
    } = spec;
    if commit_ts <= start_ts {
      return Err(KvErr::Conflict);
    }
    validate_wal_entry_bounds(&item_li, None, None)?;
    let mut commit_guard = engine.begin_commit_ts(commit_ts.physical_ms, commit_ts.logical);
    let _ = clock.observe(commit_ts).map_err(map_hlc_err)?;
    if item_li.is_empty() {
      return Ok(CommitRes { commit_ts });
    }
    item_li.sort_by(|a, b| a.key.cmp(&b.key));
    if item_li.windows(2).any(|p| p[0].key == p[1].key) {
      return Err(KvErr::Conflict);
    }
    let key_li: Vec<Vec<u8>> = item_li.iter().map(|i| i.key.clone()).collect();
    let key_li = commit_guard.track_keys(key_li);
    let key_guard_li = gate.acquire_key_gate_li(engine.shard_id(), &key_li).await;
    pre_write_check(&item_li)?;

    let use_batch = item_li.len() > 1;
    let mut batch_rows = if use_batch {
      let keys: Vec<&[u8]> = item_li.iter().map(|item| item.key.as_slice()).collect();
      batch_scan_intent_and_latest_raw(engine, &keys)
        .await?
        .into_iter()
    } else {
      Vec::new().into_iter()
    };
    for item in &item_li {
      let (intent_opt, latest) = if use_batch {
        let rows = batch_rows
          .next()
          .ok_or_else(|| KvErr::Internal(Box::from("batch scan count mismatch")))?;
        decode_intent_and_latest_rows(engine, &item.key, rows).await?
      } else {
        read_intent_and_latest(engine, &item.key).await?
      };
      if intent_opt.is_some() {
        return Err(KvErr::KeyLocked);
      }
      if let Some((latest_ts, _)) = &latest
        && *latest_ts > item.conflict_ts
      {
        return Err(KvErr::Conflict);
      }
      check_write_cond(item.cond, latest.as_ref())?;
      on_checked_item(
        &item.key,
        &item.op,
        latest.as_ref().and_then(|(_, v)| v.as_deref()),
      );
    }
    let mut wal_op_li = Vec::with_capacity(item_li.len());
    for item in item_li {
      wal_op_li.push(WalOp::put(
        encode_mvcc_key(&item.key, commit_ts),
        encode_mvcc_val_owned(item.op, item.txn_source),
      ));
    }
    WalRecord::validate_ops(&wal_op_li).map_err(|e| map_lsm_err(LsmErr::Format(e)))?;
    engine
      .write_registered_sync(wal_op_li, Some(commit_guard), key_guard_li)
      .await
      // No transaction record exists on this path. A lost WAL reply or a
      // failure applying a durable batch cannot prove that nothing landed.
      .map_err(|err| match err {
        LsmErr::Obj(_) | LsmErr::Format(_) => KvErr::Undetermined,
        other => map_lsm_err(other),
      })?;
    Ok(CommitRes { commit_ts })
  }
}
