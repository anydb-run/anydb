//! Snapshot reads, logical range scans, intent lock resolution, and primary recovery helpers.

use core::time::Duration;
use std::collections::BTreeMap;

use anydb_cluster_route::RouteTarget;
use anydb_spi_kv::{
  CdcCursor, KeyRange, KeyVersion, KvBatchPushErr, KvErr, KvPair, KvResult, ScanStatus, ScanStop,
  ShardFence, VersionedVal,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio_ctrl::ExpBackoff;
use hio_exec::{cold_pin, debug_cold_pin, join_all, sleep};
use hio_rpc::{CallBudget, RpcConn};
use hio_trait::UdpDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{
  ClusterTxnCoord, INTENT_RESOLVE_MAX_RETRY, IntentLockRef, ReconcileCtx, SnapshotReader,
  cursor::ScanBinding,
};
use crate::{
  client::route_err_to_kv,
  proto::{
    KvRpcErr, KvTxnAbortReq, KvTxnGetResp, KvTxnUnlockReq, TXN_DECISION_ABORTED,
    TXN_DECISION_COMMITTED, TXN_GET_LOCKED, TXN_GET_OK, TXN_STATUS_ABORTED, TXN_STATUS_COMMITTED,
    TXN_STATUS_PENDING, TXN_STATUS_UNKNOWN,
  },
  server::KvLocalStore,
};

pub(super) const LOCK_BACKOFF_RETRY_MAX: u32 = 6;
pub(super) const LOCK_BACKOFF_POLICY: ExpBackoff = ExpBackoff::new(2_000, 32_000, 2);
pub(super) const LOCK_BACKOFF_GUARD: Duration = Duration::from_micros(LOCK_BACKOFF_POLICY.cap_us());

/// Sleeps with bounded exponential jitter after a transient `KeyLocked` response.
pub(super) async fn backoff_key_locked(
  lock_backoff_cnt: &mut u32,
  budget: CallBudget,
) -> Result<(), KvRpcErr> {
  if *lock_backoff_cnt < LOCK_BACKOFF_RETRY_MAX
    && budget
      .remaining()
      .is_some_and(|rem| rem > LOCK_BACKOFF_GUARD)
  {
    let delay = LOCK_BACKOFF_POLICY.equal_jitter_delay(*lock_backoff_cnt);
    *lock_backoff_cnt = lock_backoff_cnt.saturating_add(1);
    sleep(delay).await;
    Ok(())
  } else {
    Err(KvRpcErr::KeyLocked)
  }
}

/// Unleased latest-value sentinel encoded by clients that read the newest visible state.
pub(super) const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);
/// Lease duration granted to the short-lived reader behind a one-shot historical read.
pub(super) const DEFAULT_ONE_SHOT_READER_TTL_MS: u64 = 30_000;

/// Per-page scan context shared by latest-timestamp and leased scan cursors.
#[derive(Clone, Copy)]
pub(super) struct ScanPageCtx<'a> {
  pub(super) range: &'a KeyRange,
  pub(super) read_ts: HlcTs,
  pub(super) binding: ScanBinding,
  pub(super) key_only: bool,
}

impl<
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> ClusterTxnCoord<D, S, W, C>
{
  /// Snapshot read at `read_ts`, resolving any encountered 2PC intents via the primary shard.
  pub async fn get_at(&self, key: &[u8], read_ts: HlcTs) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self
      .get_versioned_at(key, read_ts, None)
      .await
      .map(|opt| opt.map(|v| v.val))
  }

  /// Snapshot versioned read at `read_ts` in 1 RTT (when unlocked), resolving intents if locked.
  ///
  /// Historical timestamps fail closed through a leased [`SnapshotReader`]; only [`LATEST`]
  /// keeps the unleased path.
  pub async fn get_versioned_at(
    &self,
    key: &[u8],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<VersionedVal>, KvRpcErr> {
    if read_ts == LATEST {
      let budget = self.client.call_budget(deadline)?;
      return Box::pin(self.get_versioned_at_with_budget(key, read_ts, budget)).await;
    }
    let mut reader = self.open_reader(read_ts, DEFAULT_ONE_SHOT_READER_TTL_MS)?;
    // Boxing breaks the async type cycle with the LATEST branch in `SnapshotReader`.
    let out = Box::pin(reader.get_versioned(key, deadline)).await;
    release_one_shot(reader, out).await
  }

  pub(super) async fn get_versioned_at_with_budget(
    &self,
    key: &[u8],
    read_ts: HlcTs,
    budget: CallBudget,
  ) -> Result<Option<VersionedVal>, KvRpcErr> {
    let mut lock_backoff_cnt = 0_u32;
    for _ in 0..INTENT_RESOLVE_MAX_RETRY {
      if budget.is_expired() {
        return Err(KvRpcErr::Timeout);
      }
      let now_ms = self.now_ms.get();
      let resp = match self
        .client
        .txn_get_with_budget(key, read_ts.physical_ms, read_ts.logical, now_ms, budget)
        .await
      {
        Ok(resp) => resp,
        Err(KvRpcErr::KeyLocked) => {
          backoff_key_locked(&mut lock_backoff_cnt, budget).await?;
          continue;
        }
        Err(err) => return Err(err),
      };
      if let Some(out) = self
        .finish_txn_get_step(key, resp, budget, &mut lock_backoff_cnt)
        .await?
      {
        return Ok(out);
      }
    }
    Err(KvRpcErr::KeyLocked)
  }

  pub(super) async fn finish_txn_get_step(
    &self,
    key: &[u8],
    resp: KvTxnGetResp,
    budget: CallBudget,
    lock_backoff_cnt: &mut u32,
  ) -> Result<Option<Option<VersionedVal>>, KvRpcErr> {
    if resp.state == TXN_GET_OK {
      return Ok(Some(if resp.found {
        Some(VersionedVal {
          val: resp.val,
          version: KeyVersion::from_hlc(HlcTs::new(resp.ver_ms, resp.ver_log)),
        })
      } else {
        None
      }));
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
      Ok(()) => Ok(None),
      Err(KvRpcErr::KeyLocked) => {
        backoff_key_locked(lock_backoff_cnt, budget).await?;
        Ok(None)
      }
      Err(err) => Err(err),
    }
  }

  /// Snapshot batch read at `read_ts`; any shard/admission failure aborts the entire batch.
  pub async fn batch_get_at(
    &self,
    key_li: &[&[u8]],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    let budget = self.client.call_budget(deadline)?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    if read_ts != LATEST {
      let mut reader = self.open_reader(read_ts, DEFAULT_ONE_SHOT_READER_TTL_MS)?;
      let out = cold_pin(|| reader.batch_get(key_li, deadline)).await;
      return release_one_shot(reader, out).await;
    }
    debug_cold_pin(|| self.batch_get_latest_at(key_li, read_ts, budget)).await
  }

  /// Single-roundtrip unpinned snapshot batch read at `read_ts` across one or more shards.
  ///
  /// Each shard admits and pins `read_ts` locally for the duration of its RPC without
  /// registering or releasing a cross-RPC reader lease.
  pub async fn batch_get_unpinned_fast(
    &self,
    key_li: &[&[u8]],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    let budget = self.client.call_budget(deadline)?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    debug_cold_pin(|| self.batch_get_latest_at(key_li, read_ts, budget)).await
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
    if read_ts != LATEST {
      let mut reader = self.open_reader(read_ts, DEFAULT_ONE_SHOT_READER_TTL_MS)?;
      let out = Box::pin(reader.scan_page(range, deadline)).await;
      return release_one_shot(reader, out).await;
    }

    let mut targets = self.resolve_scan(range)?;
    Box::pin(self.scan_target_page(
      ScanPageCtx {
        range,
        read_ts,
        binding: ScanBinding::Detached,
        key_only: false,
      },
      budget,
      &mut targets,
    ))
    .await
  }

  pub(super) fn resolve_scan(&self, range: &KeyRange) -> Result<Vec<RouteTarget>, KvRpcErr> {
    self
      .client
      .scan_targets(&range.start, &range.end, self.now_ms.get())
      .map_err(route_err_to_kv)
  }
}

/// Releases a one-shot reader, keeping the primary read error when release also fails.
pub(super) async fn release_one_shot<D, S, W, C, T>(
  reader: SnapshotReader<'_, D, S, W, C>,
  out: Result<T, KvRpcErr>,
) -> Result<T, KvRpcErr>
where
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
{
  match (out, reader.release().await) {
    (Err(err), _) | (Ok(_), Err(err)) => Err(err),
    (Ok(val), Ok(())) => Ok(val),
  }
}

impl<
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> ClusterTxnCoord<D, S, W, C>
{
  async fn unlock_and_confirm_secondary(
    &self,
    lock: &IntentLockRef<'_>,
    decision_kind: u8,
    commit_ts: HlcTs,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    self
      .client
      .txn_unlock_with_budget(
        lock.key,
        KvTxnUnlockReq {
          shard_id: 0,
          epoch: None,
          txn_id: lock.txn_id,
          start_ms: lock.start_ts.physical_ms,
          start_log: lock.start_ts.logical,
          key_li: vec![lock.key.to_vec()],
          decision_kind,
          commit_ms: commit_ts.physical_ms,
          commit_log: commit_ts.logical,
        },
        now_ms,
        budget,
      )
      .await?;
    if !lock.primary_key.is_empty()
      && let (Ok(sec), Ok(pri)) = (
        self.client.route_key(lock.key, now_ms),
        self.client.route_key(lock.primary_key, now_ms),
      )
      && sec.shard != pri.shard
    {
      self.queue_pending_confirm(lock.primary_key, lock.txn_id, lock.start_ts, sec.shard.0);
    }
    Ok(())
  }

  pub(super) async fn resolve_intent_lock_with_budget(
    &self,
    lock: &IntentLockRef<'_>,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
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
          .unlock_and_confirm_secondary(
            lock,
            TXN_DECISION_COMMITTED,
            HlcTs::new(status.commit_ms, status.commit_log),
            now_ms,
            budget,
          )
          .await
      }
      TXN_STATUS_ABORTED => {
        self
          .unlock_and_confirm_secondary(lock, TXN_DECISION_ABORTED, HlcTs::ZERO, now_ms, budget)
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
          .unlock_and_confirm_secondary(lock, TXN_DECISION_ABORTED, HlcTs::ZERO, now_ms, budget)
          .await
      }
      Err(KvRpcErr::Conflict) => {
        let fresh = self
          .client
          .txn_status_with_budget(primary_key, txn_id, start_ts, now_ms, budget)
          .await?;
        if fresh.status == TXN_STATUS_UNKNOWN {
          return Err(KvRpcErr::Conflict);
        }
        if fresh.status != TXN_STATUS_COMMITTED {
          return Err(KvRpcErr::KeyLocked);
        }
        self
          .unlock_and_confirm_secondary(
            lock,
            TXN_DECISION_COMMITTED,
            HlcTs::new(fresh.commit_ms, fresh.commit_log),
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
      .map(|(rk, fence)| {
        let shard_id = fence.shard.0;
        async move {
          let res = self
            .client
            .txn_abort_with_budget(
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
            .await;
          (shard_id, res.is_ok())
        }
      })
      .collect();
    for (shard_id, ok) in join_all(abort_fut_li).await {
      if ok {
        self.queue_pending_confirm(primary_key, txn_id, start_ts, shard_id);
      }
    }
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
    KvRpcErr::Undetermined => KvErr::Undetermined,
    KvRpcErr::SnapshotTooOld => KvErr::SnapshotTooOld,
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
      cursor_ms,
      cursor_log,
      cursor_seq,
      ..
    } => KvErr::CdcCursorExpired {
      earliest: Box::new(CdcCursor::new(
        HlcTs::new(cursor_ms, cursor_log),
        cursor_seq,
      )),
    },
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
      Err(KvBatchPushErr::BatchFull) => Ok(Some(ScanStatus::More(ScanStop::BatchFull))),
      Err(KvBatchPushErr::RowTooLarge) => {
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
