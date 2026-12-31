//! Admission covers the complete request, including intent lookups and empty results.
//! Separate RPCs have no shared reader identity and do not authorize history reclamation.

use std::{rc::Rc, time::Duration};

use anydb_kv_lsm::{LsmEngine, ReadSpan};
use anydb_kv_shard::{ReadGuard, ReadProtectionKind, ReaderRegReq, ShardErr};
use anydb_kv_txn::{
  TxnStatus, decode_intent_key, decode_intent_record, decode_mvcc_key, decode_mvcc_val,
  encode_mvcc_key, encode_user_end, encode_user_prefix, participant_status,
};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{Epoch, ShardId};
use hio_exec::{sleep, try_spawn_local};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{ShardKvStore, map_shard_err, read_err::GuardErrCtx, scan};
use crate::{
  proto::{
    KV_WIRE_VERSION, KvRpcErr, KvTxnBatchGetItem, KvTxnBatchGetLock, KvTxnBatchGetReq,
    KvTxnBatchGetResp, KvTxnGetReq, KvTxnGetResp, KvTxnScanReq, KvTxnScanResp, TXN_GET_LOCKED,
    TXN_GET_OK, map_kv_to_rpc_err, validate_batch_get_len,
  },
  proto_reader::{
    KvMemberSafeReportReq, KvMemberSafeReportResp, KvReaderLease, KvReaderRegReq,
    KvReaderReleaseReq, KvReaderRenewReq, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp,
    KvTxnGetLeasedReq, KvTxnScanLeasedReq,
  },
};

macro_rules! batch_get_trait_methods {
  ($($name:ident($req:ty) -> $resp:ty => $imp:ident),+ $(,)?) => { $(
    async fn $name(
      &self,
      shard: ShardId,
      epoch: Option<Epoch>,
      req: $req,
    ) -> Result<$resp, KvRpcErr> {
      self.$imp(shard, epoch, req).await
    }
  )+ };
}

const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);
const LATEST_FENCE_TS: (u64, u32) = (u64::MAX, u32::MAX);
const SNAPSHOT_BLOCK_WAIT: Duration = Duration::from_millis(2);
const READ_ATTEMPT_MAX: usize = 2;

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
      return Ok(guard);
    }
    Ok(guard)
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

  async fn read_batch_with_guard(
    &self,
    engine: LsmEngine<O, D>,
    guard: ReadGuard,
    read_ts: HlcTs,
    key_li: &[Vec<u8>],
    ctx: GuardErrCtx,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    validate_batch_get_len(key_li.len())?;
    let shard = ShardId(engine.shard_id());
    let mut pending: Option<KvTxnBatchGetResp> = None;
    for _ in 0..READ_ATTEMPT_MAX {
      let seq = snapshot_seq_for_keys_wait(&engine, read_ts, key_li).await?;
      let mut item_li = Vec::with_capacity(key_li.len());
      let mut lock_li = Vec::new();
      for (idx, key) in key_li.iter().enumerate() {
        let resp = txn_get_key(engine.clone(), key, read_ts).await?;
        push_batch_result(idx, key, resp, &mut item_li, &mut lock_li)?;
      }
      let after_seq = snapshot_seq_for_keys_wait(&engine, read_ts, key_li).await?;
      self
        .mgr
        .validate_read(&guard, self.live_now_ms()?)
        .map_err(|err| self.map_guard_err(shard, ctx, err))?;
      let response = KvTxnBatchGetResp { item_li, lock_li };
      if let Some(out) = finish_read_attempt(&mut pending, response, seq == after_seq) {
        return out;
      }
    }
    Err(KvRpcErr::KeyLocked)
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

  pub(super) async fn txn_get_leased_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetLeasedReq,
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
    let inner = KvTxnGetReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: shard.0,
      epoch: Some(engine.epoch().0),
      key: req.key,
      read_ms: lease.read_ts.physical_ms,
      read_log: lease.read_ts.logical,
    };
    let span = ReadSpan::Point(&inner.key);
    let target = GuardRead {
      guard,
      read_ts: lease.read_ts,
      span,
      ctx: GuardErrCtx::Registered,
    };
    self
      .read_with_guard(engine, target, |eng| txn_get(eng, &inner, lease.read_ts))
      .await
  }

  pub(super) async fn txn_batch_get_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnBatchGetReq,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    validate_batch_get_len(req.key_li.len())?;
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    require_latest_read(read_ts)?;
    let engine = self.engine_for(shard, epoch)?;
    let guard = self.begin_snapshot(shard, engine.epoch(), read_ts).await?;
    self
      .read_batch_with_guard(
        engine,
        guard,
        read_ts,
        &req.key_li,
        GuardErrCtx::Unregistered,
      )
      .await
  }

  pub(super) async fn txn_batch_get_leased_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnBatchGetLeasedReq,
  ) -> Result<KvTxnBatchGetLeasedResp, KvRpcErr> {
    validate_batch_get_len(req.key_li.len())?;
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
    let read_ts = lease.read_ts;
    let guard = self
      .mgr
      .admit_registered_read(&lease, self.live_now_ms()?)
      .map_err(|err| self.map_reader_err(shard, err))?;
    let guard = self
      .prepare_snapshot_guard(shard, guard, read_ts, GuardErrCtx::Registered)
      .await?;
    let resp = self
      .read_batch_with_guard(engine, guard, read_ts, &req.key_li, GuardErrCtx::Registered)
      .await?;
    Ok(KvTxnBatchGetLeasedResp {
      item_li: resp.item_li,
      lock_li: resp.lock_li,
    })
  }

  pub(super) async fn txn_scan_leased_impl(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanLeasedReq,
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
    let inner = KvTxnScanReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: shard.0,
      epoch: Some(engine.epoch().0),
      start: req.start,
      end: req.end,
      reverse: req.reverse,
      key_only: req.key_only,
      limit: req.limit,
      read_ms: lease.read_ts.physical_ms,
      read_log: lease.read_ts.logical,
    };
    let span = ReadSpan::Range(&inner.start, &inner.end);
    let target = GuardRead {
      guard,
      read_ts: lease.read_ts,
      span,
      ctx: GuardErrCtx::Registered,
    };
    self
      .read_with_guard(engine, target, |eng| {
        scan::txn_scan(eng, &inner, lease.read_ts)
      })
      .await
  }
}

/// Accepts a result only when the key-domain fence is stable or two bounded
/// attempts observe the same value. Unrelated writes change the WAL sequence
/// but not this value, while a torn intent resolution changes it.
fn finish_read_attempt<T: PartialEq>(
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
pub(super) fn snapshot_seq<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  read_ts: HlcTs,
  span: ReadSpan<'_>,
) -> Result<u64, KvRpcErr> {
  let ts = if read_ts == LATEST {
    LATEST_FENCE_TS
  } else {
    (read_ts.physical_ms, read_ts.logical)
  };
  if engine.blocks_snapshot(ts, span) {
    return Err(KvRpcErr::KeyLocked);
  }
  Ok(engine.durable_wal_seq())
}

fn snapshot_seq_for_keys<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  read_ts: HlcTs,
  key_li: &[Vec<u8>],
) -> Result<u64, KvRpcErr> {
  for key in key_li {
    snapshot_seq(engine, read_ts, ReadSpan::Point(key))?;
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
      sleep(SNAPSHOT_BLOCK_WAIT).await;
      snapshot_seq(engine, read_ts, span)
    }
    res => res,
  }
}

async fn snapshot_seq_for_keys_wait<
  O: ObjStore + ObjStreamStore + Clone + 'static,
  D: FsExtDriver,
>(
  engine: &LsmEngine<O, D>,
  read_ts: HlcTs,
  key_li: &[Vec<u8>],
) -> Result<u64, KvRpcErr> {
  match snapshot_seq_for_keys(engine, read_ts, key_li) {
    Err(KvRpcErr::KeyLocked) => {
      sleep(SNAPSHOT_BLOCK_WAIT).await;
      snapshot_seq_for_keys(engine, read_ts, key_li)
    }
    res => res,
  }
}

fn push_batch_result(
  idx: usize,
  key: &[u8],
  resp: KvTxnGetResp,
  item_li: &mut Vec<KvTxnBatchGetItem>,
  lock_li: &mut Vec<KvTxnBatchGetLock>,
) -> Result<(), KvRpcErr> {
  let slot =
    u32::try_from(idx).map_err(|_| KvRpcErr::Internal("batch_get key list too large".into()))?;
  match resp.state {
    TXN_GET_OK => {
      item_li.push(KvTxnBatchGetItem {
        idx: slot,
        found: resp.found,
        val: resp.val,
        ver_ms: resp.ver_ms,
        ver_log: resp.ver_log,
      });
      Ok(())
    }
    TXN_GET_LOCKED => {
      lock_li.push(KvTxnBatchGetLock {
        idx: slot,
        key: key.to_vec(),
        txn_id: resp.lock_txn_id,
        start_ms: resp.lock_start_ms,
        start_log: resp.lock_start_log,
        primary_key: resp.lock_primary,
        expire_ms: resp.lock_expire_ms,
      });
      Ok(())
    }
    _ => Err(KvRpcErr::Internal("unknown txn_get state".into())),
  }
}

pub(super) async fn txn_get<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: LsmEngine<O, D>,
  req: &KvTxnGetReq,
  read_ts: HlcTs,
) -> Result<KvTxnGetResp, KvRpcErr> {
  txn_get_key(engine, &req.key, read_ts).await
}

pub(super) async fn txn_get_key<O: ObjStore + ObjStreamStore + Clone + 'static, D: FsExtDriver>(
  engine: LsmEngine<O, D>,
  key: &[u8],
  read_ts: HlcTs,
) -> Result<KvTxnGetResp, KvRpcErr> {
  let base = KvTxnGetResp {
    state: TXN_GET_OK,
    found: false,
    val: Vec::new(),
    ver_ms: 0,
    ver_log: 0,
    lock_txn_id: 0,
    lock_start_ms: 0,
    lock_start_log: 0,
    lock_primary: Vec::new(),
    lock_expire_ms: 0,
  };
  let mut rows = engine
    .scan_latest_by_prefix(key, &encode_user_prefix(key), &encode_user_end(key), 2)
    .await
    .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?
    .into_iter();
  let Some((k0, v0)) = rows.next() else {
    return Ok(base);
  };
  let data_row = if decode_intent_key(&k0).as_deref() == Some(key) {
    let intent = decode_intent_record(&v0).map_err(map_kv_to_rpc_err)?;
    if intent.start_ts <= read_ts {
      let lock_primary = if intent.primary_key.is_empty()
        && let TxnStatus::Pending { primary_key, .. } =
          participant_status(&engine, intent.txn_id, intent.start_ts)
            .await
            .map_err(map_kv_to_rpc_err)?
      {
        primary_key
      } else {
        intent.primary_key
      };
      return Ok(KvTxnGetResp {
        state: TXN_GET_LOCKED,
        lock_txn_id: intent.txn_id,
        lock_start_ms: intent.start_ts.physical_ms,
        lock_start_log: intent.start_ts.logical,
        lock_primary,
        lock_expire_ms: intent.expire_ms,
        ..base
      });
    }
    rows.next()
  } else {
    Some((k0, v0))
  };

  let Some((raw_k, raw_v)) = data_row else {
    return Ok(base);
  };
  let (uk, ver_ts) =
    decode_mvcc_key(&raw_k).ok_or_else(|| KvRpcErr::Internal("corrupt mvcc key".into()))?;
  if uk != key {
    return Ok(base);
  }
  let (resolved_ts, resolved_val) = if ver_ts <= read_ts {
    (ver_ts, raw_v)
  } else {
    let Some((ts_k, ts_v)) = engine
      .get_latest_by_prefix(key, &encode_mvcc_key(key, read_ts), &encode_user_end(key))
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?
    else {
      return Ok(base);
    };
    let (ts_uk, ts) =
      decode_mvcc_key(&ts_k).ok_or_else(|| KvRpcErr::Internal("corrupt mvcc key".into()))?;
    if ts_uk != key {
      return Ok(base);
    }
    (ts, ts_v)
  };
  match decode_mvcc_val(&resolved_val) {
    Some(Some(val)) => Ok(KvTxnGetResp {
      found: true,
      val: val.to_vec(),
      ver_ms: resolved_ts.physical_ms,
      ver_log: resolved_ts.logical,
      ..base
    }),
    Some(None) => Ok(base),
    None => Err(KvRpcErr::Internal("corrupt mvcc val".into())),
  }
}
