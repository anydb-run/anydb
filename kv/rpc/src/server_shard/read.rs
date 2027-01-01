//! Admission covers the complete request, including intent lookups and empty results.
//! Separate RPCs have no shared reader identity and do not authorize history reclamation.

use std::{
  rc::{Rc, Weak},
  time::Duration,
};

use anydb_kv_lsm::{LsmEngine, ReadSpan};
use anydb_kv_shard::{
  KeepaliveStep, READ_RESERVE_MS, READ_RESERVE_PREFETCH_LEAD_MS, ReadGuard, ReadProtectionKind,
  ReaderRegReq, ShardErr, ShardMgr,
};
use anydb_kv_txn::{ScanProjection, ScanWindow, scan_shard_mvcc_window};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{Epoch, ShardId};
use hio_exec::{sleep, try_spawn_local};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{
  ShardKvStore, map_shard_err,
  read_batch::{txn_get as txn_get_op, txn_get_borrowed},
  read_err::GuardErrCtx,
  scan,
};
use crate::{
  proto::{
    KvRpcErr, KvScanItem, KvTxnGetReq, KvTxnGetResp, KvTxnScanReq, KvTxnScanResp,
    MAX_TXN_SCAN_BYTES, MAX_TXN_SCAN_LIMIT, SCAN_ITEM_OVERHEAD_BYTES,
    SCAN_RESP_HEADER_OVERHEAD_BYTES, TXN_SCAN_LOCKED, TXN_SCAN_OK, map_kv_to_rpc_err,
  },
  proto_reader::{
    KvMemberSafeReportReq, KvMemberSafeReportResp, KvReaderLease, KvReaderRegReq,
    KvReaderReleaseReq, KvReaderRenewReq, KvTxnGetLeasedReq, KvTxnScanLeasedReq,
  },
};

macro_rules! batch_get_trait_methods {
  ($($name:ident / $ref_name:ident ($req:ty) -> $resp:ty => $imp:ident),+ $(,)?) => { $(
    async fn $name(
      &self,
      shard: ShardId,
      epoch: Option<Epoch>,
      req: $req,
    ) -> Result<$resp, KvRpcErr> {
      self.$imp(shard, epoch, &req).await
    }

    async fn $ref_name(
      &self,
      shard: ShardId,
      epoch: Option<Epoch>,
      req: &$req,
    ) -> Result<$resp, KvRpcErr> {
      self.$imp(shard, epoch, req).await
    }
  )+ };
}

const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);
const LATEST_FENCE_TS: (u64, u32) = (u64::MAX, u32::MAX);
pub(super) const SNAPSHOT_BLOCK_WAIT: Duration = Duration::from_millis(50);
pub(super) const READ_ATTEMPT_MAX: usize = 2;

/// Unleased RPC entrypoints fail closed for historical reads because no reader lease covers them.
pub(super) fn require_latest_read(read_ts: HlcTs) -> Result<(), KvRpcErr> {
  if read_ts == LATEST {
    Ok(())
  } else {
    Err(KvRpcErr::SnapshotTooOld)
  }
}

struct GuardRead<'a> {
  guard: ReadGuard,
  read_ts: HlcTs,
  span: ReadSpan<'a>,
  ctx: GuardErrCtx,
}

impl<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver, W: WallClock>
  ShardKvStore<O, D, W>
{
  pub(crate) fn observe_served(&self, shard: ShardId, epoch: Epoch) -> Result<(), KvRpcErr> {
    let bound = self
      .mgr
      .served_through(shard, epoch)
      .map_err(map_shard_err)?;
    if bound != HlcTs::ZERO && self.clock().last() <= bound {
      self
        .clock()
        .observe(bound)
        .map_err(|err| KvRpcErr::Internal(err.to_string().into()))?;
    }
    Ok(())
  }

  pub(super) async fn prepare_snapshot_guard(
    &self,
    shard: ShardId,
    guard: ReadGuard,
    read_ts: HlcTs,
    ctx: GuardErrCtx,
  ) -> Result<ReadGuard, KvRpcErr> {
    if read_ts != LATEST && read_ts != HlcTs::ZERO {
      // Reject clock drift before reserving a durable upper bound.
      if self.clock().last() <= read_ts {
        self
          .clock()
          .observe(read_ts)
          .map_err(|err| KvRpcErr::Internal(err.to_string().into()))?;
      }
      if self
        .mgr
        .try_reserve_read_cached(&guard)
        .map_err(|err| self.map_guard_err(shard, ctx, err))?
      {
        if self.mgr.try_claim_reserve_prefetch(&guard) {
          let ceiling_ms = self
            .mgr
            .try_current_wall_ms()
            .ok()
            .and_then(|ms| ms.checked_add(READ_RESERVE_MS));
          if let Some(ceiling_ms) = ceiling_ms {
            let mgr = Rc::clone(&self.mgr);
            let epoch = guard.epoch();
            if let Ok(handle) = try_spawn_local(async move {
              let _ = mgr.prefetch_reserve_read(shard, epoch, ceiling_ms).await;
            }) {
              handle.detach();
            } else {
              self.mgr.clear_reserve_prefetch_queued(&guard);
            }
          } else {
            self.mgr.clear_reserve_prefetch_queued(&guard);
          }
        }
        self.maybe_spawn_unregistered_keepalive(shard, &guard, ctx)?;
        return Ok(guard);
      }
      // Shield `reserve_read` on the single-core executor so RPC stream cancellation
      // or timeout never drops `PublishGuard` mid-write and poisons the shard epoch.
      let mgr = Rc::clone(&self.mgr);
      let (guard, reserve_res) = match try_spawn_local(async move {
        let res = mgr.reserve_read(&guard).await;
        Ok((guard, res))
      }) {
        Ok(handle) => match handle.await {
          Ok(Ok(out)) => out,
          Ok(Err(err)) => return Err(err),
          Err(err) => {
            return Err(KvRpcErr::Internal(
              format!("reserve_read task aborted: {err}").into(),
            ));
          }
        },
        Err(err) => {
          return Err(KvRpcErr::Unavailable(
            format!("read guard reserve unavailable: {err}").into(),
          ));
        }
      };
      reserve_res.map_err(|err| self.map_guard_err(shard, ctx, err))?;
      self
        .mgr
        .validate_read(&guard, self.live_now_ms()?)
        .map_err(|err| self.map_guard_err(shard, ctx, err))?;
      self.maybe_spawn_unregistered_keepalive(shard, &guard, ctx)?;
      return Ok(guard);
    }
    Ok(guard)
  }

  fn maybe_spawn_unregistered_keepalive(
    &self,
    shard: ShardId,
    guard: &ReadGuard,
    ctx: GuardErrCtx,
  ) -> Result<(), KvRpcErr> {
    if !matches!(ctx, GuardErrCtx::Unregistered) || self.clock_override.is_some() {
      return Ok(());
    }
    let now_ms = self.live_now_ms()?;
    let epoch = guard.epoch();
    if self.mgr.note_unregistered_read(guard, now_ms) {
      let mgr_weak = Rc::downgrade(&self.mgr);
      if let Ok(handle) = try_spawn_local(keepalive_reserve_loop(mgr_weak, shard, epoch)) {
        handle.detach();
      } else {
        self.mgr.clear_keepalive_running(shard, epoch);
      }
    }
    Ok(())
  }

  pub(super) async fn begin_snapshot(
    &self,
    shard: ShardId,
    epoch: Epoch,
    read_ts: HlcTs,
  ) -> Result<ReadGuard, KvRpcErr> {
    let guard = self
      .mgr
      .admit_read(shard, epoch, read_ts, self.live_now_ms()?)
      .map_err(map_shard_err)?;
    self
      .prepare_snapshot_guard(shard, guard, read_ts, GuardErrCtx::Unregistered)
      .await
  }

  async fn read_with_guard<T, F>(
    &self,
    engine: LsmEngine<O, D>,
    target: GuardRead<'_>,
    read: impl Fn(LsmEngine<O, D>) -> F,
  ) -> Result<T, KvRpcErr>
  where
    F: Future<Output = Result<T, KvRpcErr>>,
    T: PartialEq,
  {
    let shard = ShardId(engine.shard_id());
    let mut pending: Option<T> = None;
    for _ in 0..READ_ATTEMPT_MAX {
      let seq = snapshot_seq_wait(&engine, target.read_ts, target.span).await?;
      let response = read(engine.clone()).await?;
      let after_seq = snapshot_seq_wait(&engine, target.read_ts, target.span).await?;
      self
        .mgr
        .validate_read(&target.guard, self.live_now_ms()?)
        .map_err(|err| self.map_guard_err(shard, target.ctx, err))?;
      if let Some(out) = finish_read_attempt(&mut pending, response, seq == after_seq) {
        return out;
      }
    }
    Err(KvRpcErr::KeyLocked)
  }

  pub(super) async fn read_snapshot<T, F>(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    read_ts: HlcTs,
    span: ReadSpan<'_>,
    read: impl Fn(LsmEngine<O, D>) -> F,
  ) -> Result<T, KvRpcErr>
  where
    F: Future<Output = Result<T, KvRpcErr>>,
    T: PartialEq,
  {
    require_latest_read(read_ts)?;
    let engine = self.engine_for(shard, epoch)?;
    let guard = self.begin_snapshot(shard, engine.epoch(), read_ts).await?;
    let target = GuardRead {
      guard,
      read_ts,
      span,
      ctx: GuardErrCtx::Unregistered,
    };
    self.read_with_guard(engine, target, read).await
  }

  pub(super) async fn reader_register_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRegReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    if req.shard_id != shard.0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let engine = self.engine_for(shard, epoch)?;
    let expected_epoch = engine.epoch();
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    if req.reader_id == 0 || req.ttl_ms == 0 || read_ts == LATEST {
      return Err(KvRpcErr::Internal(
        "invalid reader registration parameters".into(),
      ));
    }
    // Establish durable read ceiling protection before registering `reader_id`, so a transient
    // quorum/ceiling failure or cancellation leaves `reader_id` unretired for client retries.
    let _snapshot_guard = if read_ts != HlcTs::ZERO {
      let guard = self
        .mgr
        .admit_read(shard, expected_epoch, read_ts, self.live_now_ms()?)
        .map_err(|err| self.map_register_reader_err(shard, expected_epoch, err))?;
      Some(
        self
          .prepare_snapshot_guard(
            shard,
            guard,
            read_ts,
            GuardErrCtx::Registering(expected_epoch),
          )
          .await?,
      )
    } else {
      None
    };
    let shard_req = ReaderRegReq {
      shard,
      epoch: expected_epoch,
      reader_id: req.reader_id,
      member: req.member.into_shard(),
      read_ts,
      ttl_ms: req.ttl_ms,
    };
    let lease = self
      .mgr
      .register_reader(&shard_req)
      .await
      .map_err(|err| self.map_register_reader_err(shard, expected_epoch, err))?;
    Ok(KvReaderLease::from_shard(lease))
  }

  pub(super) async fn reader_renew_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRenewReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    if req.lease.shard_id != shard.0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let _engine = self.engine_for(shard, epoch)?;
    let lease = req.lease.into_shard();
    let renewed = self
      .mgr
      .renew_reader(&lease, req.ttl_ms)
      .await
      .map_err(|err| self.map_reader_err(shard, err))?;
    Ok(KvReaderLease::from_shard(renewed))
  }

  pub(super) async fn reader_release_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderReleaseReq,
  ) -> Result<(), KvRpcErr> {
    if req.lease.shard_id != shard.0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let _engine = self.engine_for(shard, epoch)?;
    let lease = req.lease.into_shard();
    self
      .mgr
      .release_reader(&lease)
      .await
      .map_err(|err| self.map_reader_err(shard, err))
  }

  pub(super) async fn reader_report_safe_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvMemberSafeReportReq,
  ) -> Result<KvMemberSafeReportResp, KvRpcErr> {
    if req.shard_id != shard.0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let engine = self.engine_for(shard, epoch)?;
    let expected_epoch = engine.epoch();
    let owner_epoch = match req.epoch {
      Some(raw) => {
        let presented = Epoch(raw);
        if presented != expected_epoch {
          return Err(KvRpcErr::StaleEpoch {
            shard,
            expected: expected_epoch,
            hint_owner: self.mgr.lease(shard).map(|lease| lease.owner),
          });
        }
        presented
      }
      None => expected_epoch,
    };
    let req_coverage_ver = req.coverage_ver;
    let report = req.into_shard_report(owner_epoch);
    match self
      .mgr
      .submit_member_safe_report(shard, expected_epoch, report)
      .await
    {
      Ok(()) => Ok(KvMemberSafeReportResp {
        accepted: true,
        coverage_ver: req_coverage_ver,
      }),
      Err(err) => {
        if matches!(
          err,
          ShardErr::ReadProtection {
            kind: ReadProtectionKind::Transient,
            ..
          }
        ) && let Ok(Some((active_ver, _))) = self.mgr.active_coverage(shard, expected_epoch)
          && active_ver != req_coverage_ver
        {
          return Ok(KvMemberSafeReportResp {
            accepted: false,
            coverage_ver: active_ver,
          });
        }
        Err(map_shard_err(err))
      }
    }
  }

  pub(super) async fn txn_get_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    require_latest_read(read_ts)?;
    let span = ReadSpan::Point(&req.key);
    self
      .read_snapshot(shard, epoch, read_ts, span, |engine| {
        txn_get_op(engine, req, read_ts)
      })
      .await
  }

  pub(super) async fn txn_scan_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    require_latest_read(read_ts)?;
    let span = ReadSpan::Range(&req.start, &req.end);
    Box::pin(self.read_snapshot(shard, epoch, read_ts, span, |engine| {
      scan::txn_scan(engine, req, read_ts)
    }))
    .await
  }

  pub(super) async fn txn_get_leased_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvTxnGetLeasedReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    if req.lease.shard_id != shard.0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let engine = self.engine_for(shard, epoch)?;
    if req.lease.epoch != engine.epoch().0 {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected: engine.epoch(),
        hint_owner: self.mgr.lease(shard).map(|l| l.owner),
      });
    }
    let lease = req.lease.into_shard();
    let guard = self
      .mgr
      .admit_registered_read(&lease, self.live_now_ms()?)
      .map_err(|err| self.map_reader_err(shard, err))?;
    let guard = self
      .prepare_snapshot_guard(shard, guard, lease.read_ts, GuardErrCtx::Registered)
      .await?;
    let span = ReadSpan::Point(&req.key);
    let target = GuardRead {
      guard,
      read_ts: lease.read_ts,
      span,
      ctx: GuardErrCtx::Registered,
    };
    self
      .read_with_guard(engine, target, |eng| {
        txn_get_borrowed(eng, &req.key, lease.read_ts)
      })
      .await
  }

  pub(super) async fn txn_scan_leased_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvTxnScanLeasedReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    Box::pin(self.txn_scan_leased_inner(shard, epoch, req)).await
  }

  async fn txn_scan_leased_inner(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvTxnScanLeasedReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    if req.lease.shard_id != shard.0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let engine = self.engine_for(shard, epoch)?;
    if req.lease.epoch != engine.epoch().0 {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected: engine.epoch(),
        hint_owner: self.mgr.lease(shard).map(|l| l.owner),
      });
    }
    let lease = req.lease.into_shard();
    let guard = self
      .mgr
      .admit_registered_read(&lease, self.live_now_ms()?)
      .map_err(|err| self.map_reader_err(shard, err))?;
    let guard = self
      .prepare_snapshot_guard(shard, guard, lease.read_ts, GuardErrCtx::Registered)
      .await?;
    let span = ReadSpan::Range(&req.start, &req.end);
    let target = GuardRead {
      guard,
      read_ts: lease.read_ts,
      span,
      ctx: GuardErrCtx::Registered,
    };
    self
      .read_with_guard(engine, target, |eng| {
        scan_leased_window(eng, req, lease.read_ts)
      })
      .await
  }
}

struct KeepaliveRunningGuard<O, D: FsExtDriver> {
  mgr_weak: Weak<ShardMgr<O, D>>,
  shard: ShardId,
  epoch: Epoch,
}

impl<O, D: FsExtDriver> Drop for KeepaliveRunningGuard<O, D> {
  fn drop(&mut self) {
    if let Some(mgr) = self.mgr_weak.upgrade() {
      mgr.clear_keepalive_running(self.shard, self.epoch);
    }
  }
}

async fn keepalive_reserve_loop<O: ObjStore + Clone + 'static, D: FsExtDriver>(
  mgr_weak: Weak<ShardMgr<O, D>>,
  shard: ShardId,
  epoch: Epoch,
) {
  let _running_guard = KeepaliveRunningGuard {
    mgr_weak: Weak::clone(&mgr_weak),
    shard,
    epoch,
  };
  let post_prefetch_sleep_ms = READ_RESERVE_MS
    .saturating_sub(READ_RESERVE_PREFETCH_LEAD_MS)
    .saturating_sub(40)
    .max(50);
  loop {
    let Some(mgr) = mgr_weak.upgrade() else {
      break;
    };
    let Ok(now_ms) = mgr.try_current_now_ms() else {
      break;
    };
    match mgr.next_keepalive_step(shard, epoch, now_ms) {
      None => break,
      Some(KeepaliveStep::SleepMs(ms)) => {
        drop(mgr);
        sleep(Duration::from_millis(ms)).await;
      }
      Some(KeepaliveStep::Prefetch { ceiling_ms }) => {
        if let Some(ceiling_ms) = ceiling_ms {
          let _ = mgr.prefetch_reserve_read(shard, epoch, ceiling_ms).await;
        } else {
          mgr.clear_reserve_prefetch_queued_for(shard, epoch);
          break;
        }
        drop(mgr);
        sleep(Duration::from_millis(post_prefetch_sleep_ms)).await;
      }
    }
  }
}

async fn scan_leased_window<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: LsmEngine<O, D>,
  req: &KvTxnScanLeasedReq,
  read_ts: HlcTs,
) -> Result<KvTxnScanResp, KvRpcErr> {
  if !req.end.is_empty() && req.start > req.end {
    return Err(KvRpcErr::InvalidRange);
  }
  let base = KvTxnScanResp {
    state: TXN_SCAN_OK,
    item_li: Vec::new(),
    has_more: false,
    lock_key: Vec::new(),
    lock_txn_id: 0,
    lock_start_ms: 0,
    lock_start_log: 0,
    lock_primary: Vec::new(),
    lock_expire_ms: 0,
  };
  let limit = usize::try_from(req.limit)
    .unwrap_or(MAX_TXN_SCAN_LIMIT)
    .min(MAX_TXN_SCAN_LIMIT);
  if limit == 0 || (!req.end.is_empty() && req.start == req.end) {
    return Ok(base);
  }
  let window = ScanWindow {
    start: &req.start,
    end: &req.end,
    read_ts,
    reverse: req.reverse,
    limit,
    projection: ScanProjection::from(req.key_only),
  };
  let (pairs, shard_has_more, lock) = scan_shard_mvcc_window(&engine, window)
    .await
    .map_err(map_kv_to_rpc_err)?;
  if let Some((lock_key, intent)) = lock {
    return Ok(KvTxnScanResp {
      state: TXN_SCAN_LOCKED,
      lock_key,
      lock_txn_id: intent.txn_id,
      lock_start_ms: intent.start_ts.physical_ms,
      lock_start_log: intent.start_ts.logical,
      lock_primary: intent.primary_key,
      lock_expire_ms: intent.expire_ms,
      ..base
    });
  }
  let mut item_li = Vec::with_capacity(pairs.len());
  let mut used_bytes = SCAN_RESP_HEADER_OVERHEAD_BYTES;
  let mut byte_truncated = false;
  for (key, val) in pairs {
    let row_bytes = key
      .len()
      .saturating_add(val.len())
      .saturating_add(SCAN_ITEM_OVERHEAD_BYTES);
    if !item_li.is_empty() && used_bytes.saturating_add(row_bytes) > MAX_TXN_SCAN_BYTES {
      byte_truncated = true;
      break;
    }
    used_bytes = used_bytes.saturating_add(row_bytes);
    item_li.push(KvScanItem { key, val });
  }
  Ok(KvTxnScanResp {
    item_li,
    has_more: shard_has_more || byte_truncated,
    ..base
  })
}

/// Accepts a result only when the key-domain fence is stable or two bounded
/// attempts observe the same value. Unrelated writes change the WAL sequence
/// but not this value, while a torn intent resolution changes it.
pub(super) fn finish_read_attempt<T: PartialEq>(
  pending: &mut Option<T>,
  response: T,
  stable: bool,
) -> Option<Result<T, KvRpcErr>> {
  if stable {
    return Some(match pending.take() {
      Some(prev) if prev != response => Err(KvRpcErr::KeyLocked),
      _ => Ok(response),
    });
  }
  match pending.take() {
    Some(prev) if prev == response => Some(Ok(response)),
    Some(_) => Some(Err(KvRpcErr::KeyLocked)),
    None => {
      *pending = Some(response);
      None
    }
  }
}

// Intent resolution may publish rows and remove the intent between scans.
// Reject a torn observation even if the commit registry is empty again.
// Latest reads still use their key span so disjoint writes do not block them.
pub(super) fn fence_ts(read_ts: HlcTs) -> (u64, u32) {
  if read_ts == LATEST {
    LATEST_FENCE_TS
  } else {
    (read_ts.physical_ms, read_ts.logical)
  }
}

pub(super) fn snapshot_seq<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  read_ts: HlcTs,
  span: ReadSpan<'_>,
) -> Result<u64, KvRpcErr> {
  if engine.blocks_snapshot(fence_ts(read_ts), span) {
    return Err(KvRpcErr::KeyLocked);
  }
  Ok(engine.durable_wal_seq())
}

async fn snapshot_seq_wait<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  read_ts: HlcTs,
  span: ReadSpan<'_>,
) -> Result<u64, KvRpcErr> {
  match snapshot_seq(engine, read_ts, span) {
    Err(KvRpcErr::KeyLocked) => {
      // Give an active in-flight commit one short bounded window to finish before
      // surfacing a retryable KeyLocked to the caller.
      let _ = engine
        .wait_snapshot_unblocked(fence_ts(read_ts), span, SNAPSHOT_BLOCK_WAIT)
        .await;
      snapshot_seq(engine, read_ts, span)
    }
    res => res,
  }
}
