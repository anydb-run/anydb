//! Key-gated pessimistic lock, prepare, and single-commit execution helpers for [`ShardKvStore`].

use core::slice;
use std::rc::Rc;

use anydb_kv_txn::{
  CommitUsageMeter, ConfirmStatus, IntentReadAction, NamespaceUsageDelta, PrepareReq,
  SingleCommitSpec, TxnCleanupSafePoint, TxnDecision, TxnStatus, UnlockGateReq,
  check_intent_for_read, participant_abort_with_gate, participant_cleanup_txns_with_gate,
  participant_commit_with_gate, participant_commit_with_gate_metered,
  participant_confirm_shards_with_gate, participant_prepare_tracked_with_guard,
  participant_register_shards_with_gate, participant_status, participant_unlock_with_gate,
  participant_unlock_with_gate_metered,
};
use anydb_spi_kv::{LockMode, LockWaitPolicy};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};

use crate::{
  pess_lock::{PessAcquireCtx, PessTryAcquire, PessWaitCtx, PessWaiterGuard},
  proto::{
    CONFIRM_ALL_CONFIRMED, CONFIRM_ALREADY_CLEANED, CONFIRM_PENDING_OTHERS, KvRpcErr,
    KvTxnAbortReq, KvTxnCleanupReq, KvTxnCleanupResp, KvTxnCommitReq, KvTxnCommitResp,
    KvTxnConfirmShardsReq, KvTxnConfirmShardsResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
    KvTxnPrepareResp, KvTxnRegisterShardsReq, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockReq,
    LOCK_MODE_EXCLUSIVE, LOCK_MODE_SHARED, LOCK_WAIT_BLOCK, LOCK_WAIT_NO_WAIT,
    TXN_DECISION_ABORTED, TXN_DECISION_COMMITTED, TXN_DECISION_PENDING, TXN_STATUS_ABORTED,
    TXN_STATUS_COMMITTED, TXN_STATUS_PENDING, TXN_STATUS_UNKNOWN, map_kv_to_rpc_err,
  },
  server_shard::{MAX_KEY_LEN, ShardKvStore, map_shard_err},
};

fn record_shard_meter(
  meter: &CommitUsageMeter,
  shard: ShardId,
  txn_id: u64,
  delta: NamespaceUsageDelta,
) {
  if txn_id == 0 {
    meter.record_unkeyed_commit(delta);
  } else {
    meter.record_shard_commit(shard.0, txn_id, delta);
  }
}

impl<O, D: FsExtDriver, W: WallClock> ShardKvStore<O, D, W> {
  /// Registers a single-point commit-boundary namespace storage meter on this store.
  pub fn set_commit_meter(&self, meter: Rc<CommitUsageMeter>) {
    *self.commit_meter.borrow_mut() = Some(meter);
  }

  /// Returns the registered commit-boundary namespace storage meter, if any.
  pub fn commit_meter(&self) -> Option<Rc<CommitUsageMeter>> {
    self.commit_meter.borrow().as_ref().map(Rc::clone)
  }
}

impl<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver, W: WallClock>
  ShardKvStore<O, D, W>
{
  pub(super) async fn txn_prepare_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    let mut item_li = Vec::with_capacity(req.item_li.len());
    for item in req.item_li {
      item_li.push(item.into_prepare_item()?);
    }
    let txn_id = req.txn_id;
    let prep_req = PrepareReq {
      txn_id,
      start_ts: HlcTs::new(req.start_ms, req.start_log),
      primary_key: req.primary_key,
      is_primary: req.is_primary,
      lock_ttl_ms: req.lock_ttl_ms,
      item_li,
    };
    let _now_ms = self.live_now_ms()?;
    self.observe_served(shard, engine.epoch())?;
    let observed = participant_prepare_tracked_with_guard(
      &engine,
      self.clock(),
      &self.key_gates,
      prep_req,
      &[],
      |sorted_items| {
        let lease_epoch = self.mgr.lease(shard).map(|l| l.epoch);
        for item in sorted_items {
          self
            .pess_locks
            .check_write_conflict(shard, txn_id, &item.key, lease_epoch)?;
        }
        Ok(())
      },
    )
    .await
    .map_err(map_kv_to_rpc_err)?;
    let observed = observed.max(
      self
        .mgr
        .served_through(shard, engine.epoch())
        .map_err(map_shard_err)?,
    );
    Ok(KvTxnPrepareResp {
      observed_ms: observed.physical_ms,
      observed_log: observed.logical,
    })
  }

  pub(super) async fn txn_register_shards_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnRegisterShardsReq,
  ) -> Result<(), KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    participant_register_shards_with_gate(
      &engine,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      &req.shard_li,
      &self.key_gates,
    )
    .await
    .map_err(map_kv_to_rpc_err)
  }

  pub(super) async fn txn_confirm_shards_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnConfirmShardsReq,
  ) -> Result<KvTxnConfirmShardsResp, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    let status = participant_confirm_shards_with_gate(
      &engine,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      &req.confirmed_shard_li,
      &self.key_gates,
    )
    .await
    .map_err(map_kv_to_rpc_err)?;
    Ok(match status {
      ConfirmStatus::PendingOthers { remaining_cnt } => KvTxnConfirmShardsResp {
        status: CONFIRM_PENDING_OTHERS,
        remaining_cnt: u32::try_from(remaining_cnt).unwrap_or(u32::MAX),
      },
      ConfirmStatus::AllConfirmed => KvTxnConfirmShardsResp {
        status: CONFIRM_ALL_CONFIRMED,
        remaining_cnt: 0,
      },
      ConfirmStatus::AlreadyCleaned => KvTxnConfirmShardsResp {
        status: CONFIRM_ALREADY_CLEANED,
        remaining_cnt: 0,
      },
    })
  }

  pub(super) async fn txn_cleanup_txns_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCleanupReq,
  ) -> Result<KvTxnCleanupResp, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    let stats = participant_cleanup_txns_with_gate(
      &engine,
      TxnCleanupSafePoint {
        safe_ts: HlcTs::new(req.safe_ms, req.safe_log),
        absorbed_seq: req.absorbed_seq,
        batch_limit: usize::try_from(req.batch_limit).unwrap_or(usize::MAX),
      },
      &self.key_gates,
    )
    .await
    .map_err(map_kv_to_rpc_err)?;
    Ok(KvTxnCleanupResp {
      cleaned_cnt: u32::try_from(stats.cleaned_cnt).unwrap_or(u32::MAX),
      retained_cnt: u32::try_from(stats.retained_cnt).unwrap_or(u32::MAX),
      safe_ms: stats.persisted_safe_ts.physical_ms,
      safe_log: stats.persisted_safe_ts.logical,
      has_more: stats.has_more,
    })
  }

  pub(super) async fn txn_single_commit_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    let start_ts = HlcTs::new(req.start_ms, req.start_log);
    let txn_id = req.txn_id;
    let mut item_li = Vec::with_capacity(req.item_li.len());
    for wire in req.item_li {
      item_li.push(wire.into_prepare_item()?);
    }
    let _now_ms = self.live_now_ms()?;
    self.observe_served(shard, engine.epoch())?;
    let meter_opt = self.commit_meter();
    let mut commit_delta = NamespaceUsageDelta::default();
    let res = PrepareReq::single_commit_with_guard_and_observer(
      &engine,
      self.clock(),
      &self.key_gates,
      SingleCommitSpec {
        start_ts,
        commit_ts,
        item_li,
      },
      |sorted_items| {
        let lease_epoch = self.mgr.lease(shard).map(|l| l.epoch);
        for item in sorted_items {
          self
            .pess_locks
            .check_write_conflict(shard, txn_id, &item.key, lease_epoch)?;
        }
        Ok(())
      },
      |key, op, prev| {
        if meter_opt.is_some() {
          commit_delta.record_op(key, op, prev);
        }
      },
    )
    .await
    .map_err(map_kv_to_rpc_err)?;
    if let Some(meter) = meter_opt {
      record_shard_meter(&meter, shard, txn_id, commit_delta);
    }
    Ok(KvTxnCommitResp {
      commit_ms: res.commit_ts.physical_ms,
      commit_log: res.commit_ts.logical,
    })
  }

  pub(super) async fn txn_lock_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    let _engine = self.engine_for(shard, epoch)?;
    for key in &req.key_li {
      if key.is_empty() {
        return Err(KvRpcErr::InvalidRange);
      }
      if key.len() > MAX_KEY_LEN {
        return Err(KvRpcErr::KeyTooLarge);
      }
    }
    let mode = match req.mode {
      LOCK_MODE_EXCLUSIVE => LockMode::Exclusive,
      LOCK_MODE_SHARED => LockMode::Shared,
      _ => return Err(KvRpcErr::Internal("invalid lock mode".into())),
    };
    let wait = match req.wait {
      LOCK_WAIT_BLOCK => LockWaitPolicy::Block,
      LOCK_WAIT_NO_WAIT => LockWaitPolicy::NoWait,
      _ => return Err(KvRpcErr::Internal("invalid lock wait policy".into())),
    };

    let mut sorted_keys = req.key_li;
    sorted_keys.sort();
    sorted_keys.dedup();
    let mut batch_guard = self
      .pess_locks
      .begin_batch(shard, req.txn_id, sorted_keys.len());

    for key in sorted_keys {
      let mut waiter_guard = None;
      loop {
        let key_slice = slice::from_ref(&key);
        let key_guard = self.key_gates.acquire_key_gate_li(shard.0, key_slice).await;
        let engine = self.engine_for(shard, epoch)?;
        if let IntentReadAction::Resolve(intent) =
          check_intent_for_read(&engine, &key, HlcTs::new(u64::MAX, u32::MAX))
            .await
            .map_err(map_kv_to_rpc_err)?
          && intent.txn_id != req.txn_id
        {
          return Err(KvRpcErr::KeyLocked);
        }
        let _now_ms = self.live_now_ms()?;
        let lease_epoch = self.mgr.lease(shard).map(|l| l.epoch);
        let existing_waiter = waiter_guard.as_ref().map(PessWaiterGuard::waiter_id);
        let ctx = PessAcquireCtx {
          shard,
          epoch: lease_epoch,
          txn_id: req.txn_id,
          key: &key,
          primary: &req.primary_key,
          mode,
          wait,
          lease_ttl_ms: Some(req.lease_ttl_ms),
        };
        match self
          .pess_locks
          .try_acquire_key(&ctx, existing_waiter, lease_epoch)
        {
          PessTryAcquire::Granted(prev_mode) => {
            if let Some(wg) = waiter_guard.take() {
              wg.disarm();
            }
            drop(key_guard);
            batch_guard.push(key, prev_mode);
            break;
          }
          PessTryAcquire::NoWaitLocked => return Err(KvRpcErr::KeyLocked),
          PessTryAcquire::ConflictDeadlock => return Err(KvRpcErr::Conflict),
          PessTryAcquire::MustWait(wg) => {
            let waiter_id = wg.waiter_id();
            waiter_guard = Some(wg);
            drop(key_guard);
            self
              .pess_locks
              .wait_for_key(&PessWaitCtx {
                shard,
                key: &key,
                waiter_id,
                txn_id: req.txn_id,
                mode,
                deadline,
              })
              .await
              .map_err(map_kv_to_rpc_err)?;
          }
          PessTryAcquire::StillWaiting => {
            let Some(waiter_id) = existing_waiter else {
              return Err(KvRpcErr::Internal("missing waiter id".into()));
            };
            drop(key_guard);
            self
              .pess_locks
              .wait_for_key(&PessWaitCtx {
                shard,
                key: &key,
                waiter_id,
                txn_id: req.txn_id,
                mode,
                deadline,
              })
              .await
              .map_err(map_kv_to_rpc_err)?;
          }
        }
      }
    }

    self.engine_for(shard, epoch)?;
    let lock_ts = self
      .clock()
      .now()
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    batch_guard.commit();
    Ok(KvTxnLockResp {
      lock_ms: lock_ts.physical_ms,
      lock_log: lock_ts.logical,
    })
  }

  pub(super) async fn txn_commit_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    let start_ts = HlcTs::new(req.start_ms, req.start_log);
    let commit_ts = HlcTs::new(req.commit_ms, req.commit_log);
    let meter_opt = self.commit_meter();
    let (res, commit_delta) = if meter_opt.is_some() {
      participant_commit_with_gate_metered(
        &engine,
        self.clock(),
        req.txn_id,
        start_ts,
        commit_ts,
        &self.key_gates,
      )
      .await
      .map_err(map_kv_to_rpc_err)?
    } else {
      let res = participant_commit_with_gate(
        &engine,
        self.clock(),
        req.txn_id,
        start_ts,
        commit_ts,
        &self.key_gates,
      )
      .await
      .map_err(map_kv_to_rpc_err)?;
      (res, NamespaceUsageDelta::default())
    };
    if let Some(meter) = meter_opt {
      record_shard_meter(&meter, shard, req.txn_id, commit_delta);
    }
    Ok(KvTxnCommitResp {
      commit_ms: res.commit_ts.physical_ms,
      commit_log: res.commit_ts.logical,
    })
  }

  pub(super) async fn txn_abort_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    participant_abort_with_gate(
      &engine,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      &req.primary_key,
      &self.key_gates,
    )
    .await
    .map_err(map_kv_to_rpc_err)
  }

  pub(super) async fn txn_status_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    let engine = self.engine_for(shard, epoch)?;
    let st = participant_status(&engine, req.txn_id, HlcTs::new(req.start_ms, req.start_log))
      .await
      .map_err(map_kv_to_rpc_err)?;
    let hlc_now_ms = self.clock_now()?.physical_ms;
    let base = KvTxnStatusResp {
      status: TXN_STATUS_UNKNOWN,
      commit_ms: 0,
      commit_log: 0,
      expire_ms: 0,
      hlc_now_ms,
      primary_key: Vec::new(),
    };
    Ok(match st {
      TxnStatus::Unknown => base,
      TxnStatus::Pending {
        expire_ms,
        primary_key,
      } => KvTxnStatusResp {
        status: TXN_STATUS_PENDING,
        expire_ms,
        primary_key,
        ..base
      },
      TxnStatus::Committed { commit_ts } => KvTxnStatusResp {
        status: TXN_STATUS_COMMITTED,
        commit_ms: commit_ts.physical_ms,
        commit_log: commit_ts.logical,
        ..base
      },
      TxnStatus::Aborted => KvTxnStatusResp {
        status: TXN_STATUS_ABORTED,
        ..base
      },
    })
  }

  pub(super) async fn txn_unlock_impl(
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
    let req_spec = UnlockGateReq {
      txn_id: req.txn_id,
      start_ts: HlcTs::new(req.start_ms, req.start_log),
      key_li: &req.key_li,
      decision_hint: hint,
    };
    if let Some(meter) = self.commit_meter() {
      let commit_delta =
        participant_unlock_with_gate_metered(&engine, self.clock(), req_spec, &self.key_gates)
          .await
          .map_err(map_kv_to_rpc_err)?;
      record_shard_meter(&meter, shard, req.txn_id, commit_delta);
      Ok(())
    } else {
      participant_unlock_with_gate(&engine, self.clock(), req_spec, &self.key_gates)
        .await
        .map_err(map_kv_to_rpc_err)
    }
  }
}
