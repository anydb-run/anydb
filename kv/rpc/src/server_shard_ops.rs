//! Key-gated pessimistic lock, prepare, and single-commit execution helpers for [`ShardKvStore`].

use core::slice;

use anydb_kv_txn::{
  IntentReadAction, PrepareReq, acquire_key_gate_li, check_intent_for_read,
  participant_prepare_with_guard,
};
use anydb_spi_kv::{KvErr, LockMode, LockWaitPolicy};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};

use crate::{
  pess_lock::{AcquireKeyCtx, TryAcquireOutcome, WaitKeyCtx, WaiterGuard},
  proto::{
    KvRpcErr, KvTxnCommitResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp,
    LOCK_MODE_EXCLUSIVE, LOCK_MODE_SHARED, LOCK_WAIT_BLOCK, LOCK_WAIT_NO_WAIT, map_kv_to_rpc_err,
  },
  server_shard::{MAX_KEY_LEN, ShardKvStore},
};

impl<O: ObjStore + Clone, D: FsExtDriver, W: WallClock> ShardKvStore<O, D, W> {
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
    let mut conflict_err: Option<KvRpcErr> = None;
    let observed = participant_prepare_with_guard(&engine, &self.clock, prep_req, |sorted_items| {
      let now_ms = self.live_now_ms();
      let lease_epoch = self.mgr.lease(shard).map(|l| l.epoch);
      for item in sorted_items {
        if let Err(err) = self
          .pess_locks
          .check_write_conflict(shard, txn_id, &item.key, now_ms, lease_epoch)
        {
          conflict_err = Some(err);
          return Err(KvErr::KeyLocked);
        }
      }
      Ok(())
    })
    .await
    .map_err(|err| conflict_err.take().unwrap_or_else(|| map_kv_to_rpc_err(err)))?;
    Ok(KvTxnPrepareResp {
      observed_ms: observed.physical_ms,
      observed_log: observed.logical,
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
    let mut conflict_err: Option<KvRpcErr> = None;
    let res = PrepareReq::single_commit_with_guard(
      &engine,
      &self.clock,
      start_ts,
      commit_ts,
      item_li,
      |sorted_items| {
        let now_ms = self.live_now_ms();
        let lease_epoch = self.mgr.lease(shard).map(|l| l.epoch);
        for item in sorted_items {
          if let Err(err) = self
            .pess_locks
            .check_write_conflict(shard, txn_id, &item.key, now_ms, lease_epoch)
          {
            conflict_err = Some(err);
            return Err(KvErr::KeyLocked);
          }
        }
        Ok(())
      },
    )
    .await
    .map_err(|err| conflict_err.take().unwrap_or_else(|| map_kv_to_rpc_err(err)))?;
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

    let mut sorted_keys = req.key_li.clone();
    sorted_keys.sort();
    sorted_keys.dedup();
    let mut batch_guard = self
      .pess_locks
      .begin_batch(shard, req.txn_id, sorted_keys.len());

    for key in &sorted_keys {
      let mut waiter_guard = None;
      loop {
        let key_slice = slice::from_ref(key);
        let key_guard = acquire_key_gate_li(shard.0, key_slice).await;
        let engine = self.engine_for(shard, epoch)?;
        if let IntentReadAction::Resolve(intent) =
          check_intent_for_read(&engine, key, HlcTs::new(u64::MAX, u32::MAX))
            .await
            .map_err(map_kv_to_rpc_err)?
          && intent.txn_id != req.txn_id
        {
          return Err(KvRpcErr::KeyLocked);
        }
        let now_ms = self.live_now_ms();
        let lease_epoch = self.mgr.lease(shard).map(|l| l.epoch);
        let existing_waiter = waiter_guard.as_ref().map(WaiterGuard::waiter_id);
        let ctx = AcquireKeyCtx {
          shard,
          epoch,
          txn_id: req.txn_id,
          key,
          primary: &req.primary_key,
          mode,
          wait,
          lease_ttl_ms: req.lease_ttl_ms,
          cell_now_ms: now_ms,
        };
        match self.pess_locks.try_acquire_key(&ctx, existing_waiter, lease_epoch) {
          TryAcquireOutcome::Granted(prev_mode) => {
            if let Some(wg) = waiter_guard.take() {
              wg.disarm();
            }
            drop(key_guard);
            batch_guard.push(key.clone(), prev_mode);
            break;
          }
          TryAcquireOutcome::NoWaitLocked => return Err(KvRpcErr::KeyLocked),
          TryAcquireOutcome::ConflictDeadlock => return Err(KvRpcErr::Conflict),
          TryAcquireOutcome::MustWait(wg) => {
            let waiter_id = wg.waiter_id();
            waiter_guard = Some(wg);
            drop(key_guard);
            self
              .pess_locks
              .wait_for_key(&WaitKeyCtx {
                shard,
                key,
                waiter_id,
                txn_id: req.txn_id,
                mode,
                deadline,
                cell_now_ms: now_ms,
              })
              .await?;
          }
          TryAcquireOutcome::StillWaiting => {
            let Some(waiter_id) = existing_waiter else {
              return Err(KvRpcErr::Internal("missing waiter id".into()));
            };
            drop(key_guard);
            self
              .pess_locks
              .wait_for_key(&WaitKeyCtx {
                shard,
                key,
                waiter_id,
                txn_id: req.txn_id,
                mode,
                deadline,
                cell_now_ms: now_ms,
              })
              .await?;
          }
        }
      }
    }

    self.engine_for(shard, epoch)?;
    batch_guard.commit();
    let lock_ts = self
      .clock
      .now()
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    Ok(KvTxnLockResp {
      lock_ms: lock_ts.physical_ms,
      lock_log: lock_ts.logical,
    })
  }
}
