//! Snapshot reads, logical range scans, intent lock resolution, and primary recovery helpers.

use core::time::Duration;
use std::collections::BTreeMap;

use anydb_spi_kv::{
  KeyRange, KeyVersion, KvErr, KvPair, KvResult, ScanStatus, ScanStop, ShardFence, VersionedVal,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio_exec::sleep;
use hio_rpc::CallBudget;
use hio_trait::UdpDriver;
use hlc_clock::{HlcTs, WallClock};

const LOCK_BACKOFF_RETRY_MAX: u32 = 3;
const LOCK_BACKOFF_MS: u64 = 1;

use super::{
  ClusterTxnCoord, INTENT_RESOLVE_MAX_RETRY, IntentLockRef, ReconcileCtx, join_concurrent,
};
use crate::{
  proto::{
    KV_WIRE_VERSION, KvRpcErr, KvTxnAbortReq, KvTxnScanReq, KvTxnUnlockReq, TXN_DECISION_ABORTED,
    TXN_DECISION_COMMITTED, TXN_GET_LOCKED, TXN_GET_OK, TXN_SCAN_LOCKED, TXN_SCAN_OK,
    TXN_STATUS_ABORTED, TXN_STATUS_COMMITTED, TXN_STATUS_PENDING, TXN_STATUS_UNKNOWN,
  },
  server::KvLocalStore,
};

impl<D: UdpDriver + 'static, S: KvLocalStore + 'static, W: WallClock + 'static>
  ClusterTxnCoord<D, S, W>
{
  /// Snapshot read at `read_ts`, resolving any encountered 2PC intents via the primary shard.
  pub async fn get_at(&self, key: &[u8], read_ts: HlcTs) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self
      .get_versioned_at(key, read_ts, None)
      .await
      .map(|opt| opt.map(|v| v.val))
  }

  /// Snapshot versioned read at `read_ts` in 1 RTT (when unlocked), resolving intents if locked.
  pub async fn get_versioned_at(
    &self,
    key: &[u8],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<VersionedVal>, KvRpcErr> {
    let budget = self.client.call_budget(deadline)?;
    let mut lock_backoff_cnt = 0_u32;
    for _ in 0..INTENT_RESOLVE_MAX_RETRY {
      if budget.is_expired() {
        return Err(KvRpcErr::Timeout);
      }
      let now_ms = self.now_ms.get();
      let resp = self
        .client
        .txn_get_with_budget(key, read_ts.physical_ms, read_ts.logical, now_ms, budget)
        .await?;
      if resp.state == TXN_GET_OK {
        return Ok(if resp.found {
          Some(VersionedVal {
            val: resp.val,
            version: KeyVersion::from_hlc(HlcTs::new(resp.ver_ms, resp.ver_log)),
          })
        } else {
          None
        });
      }
      if resp.state != TXN_GET_LOCKED {
        return Err(KvRpcErr::Internal("unknown txn_get state".into()));
      }
      match self
        .resolve_intent_lock_with_budget(
          &IntentLockRef {
            key,
            txn_id: resp.lock_txn_id,
            start_ts: HlcTs::new(resp.lock_start_ms, resp.lock_start_log),
            primary_key: &resp.lock_primary,
            expire_ms: resp.lock_expire_ms,
          },
          budget,
        )
        .await
      {
        Ok(()) => {}
        Err(KvRpcErr::KeyLocked)
          if lock_backoff_cnt < LOCK_BACKOFF_RETRY_MAX
            && budget
              .remaining()
              .is_some_and(|rem| rem > Duration::from_millis(LOCK_BACKOFF_MS * 2)) =>
        {
          lock_backoff_cnt = lock_backoff_cnt.saturating_add(1);
          sleep(Duration::from_millis(LOCK_BACKOFF_MS)).await;
        }
        Err(err) => return Err(err),
      }
    }
    Err(KvRpcErr::KeyLocked)
  }

  /// Snapshot logical MVCC scan across shards at `read_ts`, resolving intents and returning `(pairs, has_more)`.
  pub async fn scan_page(
    &self,
    range: &KeyRange,
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    let budget = self.client.call_budget(deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvRpcErr::InvalidRange);
    }
    if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
      return Ok((Vec::new(), false));
    }

    let now_ms = self.now_ms.get();
    let targets = self
      .client
      .scan_targets(&range.start, &range.end, now_ms)
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    let per_shard_limit = u32::try_from(range.limit).unwrap_or(u32::MAX);

    let fut_li: Vec<_> = targets
      .into_iter()
      .map(|target| {
        let start = range.start.clone();
        let end = range.end.clone();
        let reverse = range.reverse;
        async move {
          let mut lock_backoff_cnt = 0_u32;
          for _ in 0..INTENT_RESOLVE_MAX_RETRY {
            if budget.is_expired() {
              return Err(KvRpcErr::Timeout);
            }
            let req = KvTxnScanReq {
              wire_ver: KV_WIRE_VERSION,
              shard_id: target.shard.0,
              epoch: target.shard_epoch.map(|e| e.0),
              start: start.clone(),
              end: end.clone(),
              reverse,
              limit: per_shard_limit,
              read_ms: read_ts.physical_ms,
              read_log: read_ts.logical,
            };
            let resp = self
              .client
              .txn_scan_shard_with_budget(target, req, budget, now_ms)
              .await?;
            if resp.state == TXN_SCAN_OK {
              return Ok(resp);
            }
            if resp.state != TXN_SCAN_LOCKED {
              return Err(KvRpcErr::Internal("unknown txn_scan state".into()));
            }
            match self
              .resolve_intent_lock_with_budget(
                &IntentLockRef {
                  key: &resp.lock_key,
                  txn_id: resp.lock_txn_id,
                  start_ts: HlcTs::new(resp.lock_start_ms, resp.lock_start_log),
                  primary_key: &resp.lock_primary,
                  expire_ms: resp.lock_expire_ms,
                },
                budget,
              )
              .await
            {
              Ok(()) => {}
              Err(KvRpcErr::KeyLocked)
                if lock_backoff_cnt < LOCK_BACKOFF_RETRY_MAX
                  && budget
                    .remaining()
                    .is_some_and(|rem| rem > Duration::from_millis(LOCK_BACKOFF_MS * 2)) =>
              {
                lock_backoff_cnt = lock_backoff_cnt.saturating_add(1);
                sleep(Duration::from_millis(LOCK_BACKOFF_MS)).await;
              }
              Err(err) => return Err(err),
            }
          }
          Err(KvRpcErr::KeyLocked)
        }
      })
      .collect();

    let res_li = join_concurrent(fut_li).await;
    let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut any_shard_more = false;
    for res in res_li {
      let resp = res?;
      if resp.has_more {
        any_shard_more = true;
      }
      for item in resp.item_li {
        merged.insert(item.key, item.val);
      }
    }

    let total_len = merged.len();
    let has_more = any_shard_more || total_len > range.limit;
    let mut out = Vec::with_capacity(range.limit.min(total_len));
    if range.reverse {
      for (key, val) in merged.into_iter().rev().take(range.limit) {
        out.push(KvPair { key, val });
      }
    } else {
      for (key, val) in merged.into_iter().take(range.limit) {
        out.push(KvPair { key, val });
      }
    }
    Ok((out, has_more))
  }

  /// Resolves a locked `key` by querying `primary_key` status (and aborting if TTL expired).
  pub async fn resolve_intent_lock(
    &self,
    key: &[u8],
    txn_id: u64,
    start_ts: HlcTs,
    primary_key: &[u8],
    intent_expire_ms: u64,
  ) -> Result<(), KvRpcErr> {
    let budget = CallBudget::from_timeout(self.client.timeout());
    self
      .resolve_intent_lock_with_budget(
        &IntentLockRef {
          key,
          txn_id,
          start_ts,
          primary_key,
          expire_ms: intent_expire_ms,
        },
        budget,
      )
      .await
  }

  pub(super) async fn resolve_intent_lock_with_budget(
    &self,
    lock: &IntentLockRef<'_>,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    let key = lock.key;
    let txn_id = lock.txn_id;
    let start_ts = lock.start_ts;
    let primary_key = lock.primary_key;
    let intent_expire_ms = lock.expire_ms;
    let now_ms = self.now_ms.get();
    let status = self
      .client
      .txn_status_with_budget(primary_key, txn_id, start_ts, now_ms, budget)
      .await?;

    match status.status {
      TXN_STATUS_COMMITTED => {
        self
          .client
          .txn_unlock_with_budget(
            key,
            KvTxnUnlockReq {
              shard_id: 0,
              epoch: None,
              txn_id,
              start_ms: start_ts.physical_ms,
              start_log: start_ts.logical,
              key_li: vec![key.to_vec()],
              decision_kind: TXN_DECISION_COMMITTED,
              commit_ms: status.commit_ms,
              commit_log: status.commit_log,
            },
            now_ms,
            budget,
          )
          .await
      }
      TXN_STATUS_ABORTED => {
        self
          .client
          .txn_unlock_with_budget(
            key,
            KvTxnUnlockReq {
              shard_id: 0,
              epoch: None,
              txn_id,
              start_ms: start_ts.physical_ms,
              start_log: start_ts.logical,
              key_li: vec![key.to_vec()],
              decision_kind: TXN_DECISION_ABORTED,
              commit_ms: 0,
              commit_log: 0,
            },
            now_ms,
            budget,
          )
          .await
      }
      TXN_STATUS_PENDING => {
        if status.hlc_now_ms < status.expire_ms || status.hlc_now_ms < intent_expire_ms {
          return Err(KvRpcErr::KeyLocked);
        }
        self
          .abort_primary_and_unlock_secondary(lock, now_ms, budget)
          .await
      }
      TXN_STATUS_UNKNOWN => {
        if status.hlc_now_ms < intent_expire_ms {
          return Err(KvRpcErr::KeyLocked);
        }
        self
          .abort_primary_and_unlock_secondary(lock, now_ms, budget)
          .await
      }
      _ => Err(KvRpcErr::Internal("unknown txn status code".into())),
    }
  }

  async fn abort_primary_and_unlock_secondary(
    &self,
    lock: &IntentLockRef<'_>,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    let key = lock.key;
    let txn_id = lock.txn_id;
    let start_ts = lock.start_ts;
    let primary_key = lock.primary_key;
    match self
      .client
      .txn_abort_with_budget(
        primary_key,
        KvTxnAbortReq {
          shard_id: 0,
          epoch: None,
          txn_id,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
          primary_key: primary_key.to_vec(),
        },
        now_ms,
        budget,
      )
      .await
    {
      Ok(()) => {
        self
          .client
          .txn_unlock_with_budget(
            key,
            KvTxnUnlockReq {
              shard_id: 0,
              epoch: None,
              txn_id,
              start_ms: start_ts.physical_ms,
              start_log: start_ts.logical,
              key_li: vec![key.to_vec()],
              decision_kind: TXN_DECISION_ABORTED,
              commit_ms: 0,
              commit_log: 0,
            },
            now_ms,
            budget,
          )
          .await
      }
      Err(KvRpcErr::Conflict) => {
        let fresh = self
          .client
          .txn_status_with_budget(primary_key, txn_id, start_ts, now_ms, budget)
          .await?;
        if fresh.status != TXN_STATUS_COMMITTED {
          return Err(KvRpcErr::KeyLocked);
        }
        self
          .client
          .txn_unlock_with_budget(
            key,
            KvTxnUnlockReq {
              shard_id: 0,
              epoch: None,
              txn_id,
              start_ms: start_ts.physical_ms,
              start_log: start_ts.logical,
              key_li: vec![key.to_vec()],
              decision_kind: TXN_DECISION_COMMITTED,
              commit_ms: fresh.commit_ms,
              commit_log: fresh.commit_log,
            },
            now_ms,
            budget,
          )
          .await
      }
      Err(err) => Err(err),
    }
  }

  /// Anchors irreversible `Aborted` tombstone on the primary shard before cleaning up secondaries.
  pub(super) async fn abort_primary_then_secondaries(
    &self,
    ctx: &ReconcileCtx<'_>,
    cleanup_budget: CallBudget,
  ) {
    let now_ms = self.now_ms.get();
    if self
      .client
      .txn_abort_with_budget(
        ctx.primary_key,
        KvTxnAbortReq {
          shard_id: 0,
          epoch: None,
          txn_id: ctx.txn_id,
          start_ms: ctx.start_ts.physical_ms,
          start_log: ctx.start_ts.logical,
          primary_key: ctx.primary_key.to_vec(),
        },
        now_ms,
        cleanup_budget,
      )
      .await
      .is_ok()
    {
      let secondaries: Vec<_> = ctx
        .prepared_shards
        .iter()
        .filter(|(_, f)| f.shard != ctx.primary_shard)
        .cloned()
        .collect();
      self
        .abort_prepared(
          &secondaries,
          ctx.txn_id,
          ctx.start_ts,
          ctx.primary_key,
          cleanup_budget,
        )
        .await;
    }
  }

  /// Queries `M_TXN_STATUS` on uncertain primary commit reply before deciding roll-forward vs abort.
  pub(super) async fn reconcile_primary_err(
    &self,
    ctx: &ReconcileCtx<'_>,
    cleanup_budget: CallBudget,
  ) -> Result<Option<HlcTs>, ()> {
    let primary_key = ctx.primary_key;
    let txn_id = ctx.txn_id;
    let start_ts = ctx.start_ts;
    let prepared_shards = ctx.prepared_shards;
    let primary_shard = ctx.primary_shard;
    let now_ms = self.now_ms.get();
    let Ok(status) = self
      .client
      .txn_status_with_budget(primary_key, txn_id, start_ts, now_ms, cleanup_budget)
      .await
    else {
      return Err(());
    };

    match status.status {
      TXN_STATUS_COMMITTED => Ok(Some(HlcTs::new(status.commit_ms, status.commit_log))),
      TXN_STATUS_ABORTED => {
        let secondaries: Vec<_> = prepared_shards
          .iter()
          .filter(|(_, f)| f.shard != primary_shard)
          .cloned()
          .collect();
        self
          .abort_prepared(&secondaries, txn_id, start_ts, primary_key, cleanup_budget)
          .await;
        Ok(None)
      }
      TXN_STATUS_PENDING | TXN_STATUS_UNKNOWN => {
        match self
          .client
          .txn_abort_with_budget(
            primary_key,
            KvTxnAbortReq {
              shard_id: 0,
              epoch: None,
              txn_id,
              start_ms: start_ts.physical_ms,
              start_log: start_ts.logical,
              primary_key: primary_key.to_vec(),
            },
            now_ms,
            cleanup_budget,
          )
          .await
        {
          Ok(()) => {
            let secondaries: Vec<_> = prepared_shards
              .iter()
              .filter(|(_, f)| f.shard != primary_shard)
              .cloned()
              .collect();
            self
              .abort_prepared(&secondaries, txn_id, start_ts, primary_key, cleanup_budget)
              .await;
            Ok(None)
          }
          Err(KvRpcErr::Conflict) => {
            if let Ok(fresh) = self
              .client
              .txn_status_with_budget(primary_key, txn_id, start_ts, now_ms, cleanup_budget)
              .await
              && fresh.status == TXN_STATUS_COMMITTED
            {
              return Ok(Some(HlcTs::new(fresh.commit_ms, fresh.commit_log)));
            }
            Err(())
          }
          Err(_) => Err(()),
        }
      }
      _ => Err(()),
    }
  }

  pub(super) async fn abort_prepared(
    &self,
    prepared_shards: &[(Vec<u8>, ShardFence)],
    txn_id: u64,
    start_ts: HlcTs,
    primary_key: &[u8],
    budget: CallBudget,
  ) {
    let now_ms = self.now_ms.get();
    let abort_fut_li: Vec<_> = prepared_shards
      .iter()
      .map(|(rk, _)| {
        self.client.txn_abort_with_budget(
          rk,
          KvTxnAbortReq {
            shard_id: 0,
            epoch: None,
            txn_id,
            start_ms: start_ts.physical_ms,
            start_log: start_ts.logical,
            primary_key: primary_key.to_vec(),
          },
          now_ms,
          budget,
        )
      })
      .collect();
    let _ = join_concurrent(abort_fut_li).await;
  }
}

/// Maps [`KvRpcErr`] into [`KvErr`], preserving `actual` shard/owner info when present.
pub fn map_rpc_to_kv_err(err: KvRpcErr, actual_epoch: Epoch) -> KvErr {
  match err {
    KvRpcErr::AlreadyExists => KvErr::AlreadyExists,
    KvRpcErr::KeyNotFound => KvErr::KeyNotFound,
    KvRpcErr::VersionMismatch => KvErr::VersionMismatch,
    KvRpcErr::KeyLocked => KvErr::KeyLocked,
    KvRpcErr::Conflict => KvErr::Conflict,
    KvRpcErr::Timeout => KvErr::LockTimeout,
    KvRpcErr::InvalidRange => KvErr::InvalidRange,
    KvRpcErr::KeyTooLarge => KvErr::KeyTooLarge,
    KvRpcErr::NotOwner { expected, actual } => KvErr::NotOwner { expected, actual },
    KvRpcErr::StaleEpoch { expected, .. } => KvErr::StaleEpoch {
      expected,
      actual: actual_epoch,
    },
    KvRpcErr::NotHeld(_) => KvErr::StaleEpoch {
      expected: Epoch::new(0),
      actual: actual_epoch,
    },
    KvRpcErr::CdcCursorExpired {
      shard,
      cursor_ms,
      cursor_log,
      cursor_seq,
    } => KvErr::Internal(
      format!("cdc cursor expired on {shard} at ({cursor_ms}, {cursor_log}, {cursor_seq})").into(),
    ),
    KvRpcErr::Unavailable(msg) => KvErr::Unavailable(msg),
    other => KvErr::Internal(other.to_string().into()),
  }
}

/// Converts [`ScanStatus`] helper result from merged key-value map.
pub fn scan_map_into_batch(
  merged: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
  reverse: bool,
  limit: usize,
  server_has_more: bool,
  out: &mut anydb_spi_kv::KvBatch,
) -> KvResult<ScanStatus> {
  out.clear();
  if limit == 0 {
    return Ok(ScanStatus::Exhausted);
  }
  let mut pushed = 0_usize;
  let mut push_entry = |k: &[u8], v: &[u8]| -> KvResult<Option<ScanStatus>> {
    if pushed >= limit {
      return Ok(Some(ScanStatus::More(ScanStop::Limit)));
    }
    match out.try_push_pair(k, v) {
      Ok(()) => {
        pushed += 1;
        Ok(None)
      }
      Err(anydb_spi_kv::KvBatchPushErr::BatchFull) => {
        Ok(Some(ScanStatus::More(ScanStop::BatchFull)))
      }
      Err(anydb_spi_kv::KvBatchPushErr::RowTooLarge) => {
        if pushed == 0 {
          Err(KvErr::RowTooLarge)
        } else {
          Ok(Some(ScanStatus::More(ScanStop::BatchFull)))
        }
      }
    }
  };

  if reverse {
    for (k, v_opt) in merged.into_iter().rev() {
      if let Some(v) = v_opt
        && let Some(status) = push_entry(&k, &v)?
      {
        return Ok(status);
      }
    }
  } else {
    for (k, v_opt) in merged {
      if let Some(v) = v_opt
        && let Some(status) = push_entry(&k, &v)?
      {
        return Ok(status);
      }
    }
  }
  if server_has_more && pushed >= limit {
    Ok(ScanStatus::More(ScanStop::Limit))
  } else {
    Ok(ScanStatus::Exhausted)
  }
}
