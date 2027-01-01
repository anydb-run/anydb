//! Same-core zero-copy local-primary direct-read and pre-write fence bypass (`wave2`).

use core::time::Duration;
use std::{
  collections::BTreeMap,
  rc::{Rc, Weak},
};

use anydb_cluster_route::RouteTarget;
use anydb_kv_lsm::{LsmEngine, PrefixScanReq, ReadSpan};
use anydb_kv_rpc::{
  KvReaderLease, KvRpcErr, MAX_BATCH_GET_KEYS, MAX_TXN_SCAN_BYTES, MAX_TXN_SCAN_LIMIT,
  ReaderLeaseSnapshot, map_kv_to_rpc_err, map_rpc_to_kv_err,
};
use anydb_kv_shard::{
  KeepaliveStep, READ_RESERVE_MS, READ_RESERVE_PREFETCH_LEAD_MS, ReadGuard, ReadProtectionKind,
  ReaderRegReq, ShardErr, ShardMgr,
};
use anydb_kv_txn::{
  MVCC_KIND_DATA, MVCC_KIND_INTENT, MVCC_TRAILER_LEN, ScanProjection, ScanWindow,
  decode_intent_record, decode_mvcc_ts_only, decode_mvcc_val, scan_shard_mvcc_window,
};
use anydb_spi_kv::{
  KeyRange, KeyVersion, KvBatch, KvErr, KvPair, KvResult, ScanStatus, ShardFence, VersionedVal,
  WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::PlatDriver;
use hio_exec::{join_all, sleep, try_spawn_local};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

use super::{RemoteKvStore, local::NodeLocalKv};
use crate::server::{
  kv_remote::{LATEST, LocalFlightGuard, ReaderLeaseSlot, RemoteKvTxn, push_ordered_into_batch},
  node_kv_dispatch::NodeCoreKvDispatch,
  obj_adapter::NodeObjStore,
};

const STACK_MVCC_KEY_CAP: usize = 64;
const LINEAR_DEDUP_LIMIT: usize = 16;
const READ_ATTEMPT_MAX: usize = 2;
const SNAPSHOT_BLOCK_WAIT: Duration = Duration::from_millis(50);
const SCAN_ITEM_OVERHEAD_BYTES: usize = 64;
const SCAN_HEADER_OVERHEAD_BYTES: usize = 64;

enum MvccKeyBuf {
  Stack {
    len: usize,
    buf: [u8; STACK_MVCC_KEY_CAP],
  },
  Heap(Vec<u8>),
}

impl MvccKeyBuf {
  fn with_trailer(user_key: &[u8], trailer_fill: u8) -> Self {
    let total = user_key.len() + MVCC_TRAILER_LEN;
    if total <= STACK_MVCC_KEY_CAP {
      let mut buf = [trailer_fill; STACK_MVCC_KEY_CAP];
      buf[..user_key.len()].copy_from_slice(user_key);
      Self::Stack { len: total, buf }
    } else {
      let mut out = Vec::with_capacity(total);
      out.extend_from_slice(user_key);
      out.resize(total, trailer_fill);
      Self::Heap(out)
    }
  }

  fn user_prefix(user_key: &[u8]) -> Self {
    Self::with_trailer(user_key, 0x00)
  }

  fn user_end(user_key: &[u8]) -> Self {
    Self::with_trailer(user_key, 0xFF)
  }

  fn set_mvcc_ts(&mut self, ts: HlcTs) {
    let bytes = match self {
      Self::Stack { len, buf } => &mut buf[..*len],
      Self::Heap(vec) => vec.as_mut_slice(),
    };
    let ts_off = bytes.len() - MVCC_TRAILER_LEN;
    bytes[ts_off..ts_off + 8].copy_from_slice(&(!ts.physical_ms).to_be_bytes());
    bytes[ts_off + 8..ts_off + 12].copy_from_slice(&(!ts.logical).to_be_bytes());
    bytes[ts_off + 12] = MVCC_KIND_DATA;
  }

  fn as_slice(&self) -> &[u8] {
    match self {
      Self::Stack { len, buf } => &buf[..*len],
      Self::Heap(vec) => vec.as_slice(),
    }
  }
}

#[inline]
fn is_intent_key_for(raw: &[u8], key: &[u8]) -> bool {
  raw.len() == key.len() + MVCC_TRAILER_LEN
    && raw.starts_with(key)
    && raw[key.len()..raw.len() - 1] == [0_u8; 12]
    && raw[raw.len() - 1] == MVCC_KIND_INTENT
}

#[inline]
fn split_mvcc_key(raw: &[u8]) -> Option<(&[u8], HlcTs)> {
  let ts = decode_mvcc_ts_only(raw)?;
  let uk_len = raw.len().checked_sub(MVCC_TRAILER_LEN)?;
  Some((&raw[..uk_len], ts))
}

#[inline]
fn fence_ts(read_ts: HlcTs) -> (u64, u32) {
  if read_ts == LATEST {
    (u64::MAX, u32::MAX)
  } else {
    (read_ts.physical_ms, read_ts.logical)
  }
}

fn local_dispatch(store: &RemoteKvStore) -> Option<&NodeCoreKvDispatch> {
  match store.client.local_store() {
    NodeLocalKv::Absent => None,
    NodeLocalKv::Sharded(dispatch) => Some(dispatch),
  }
}

fn check_deadline_live(
  dispatch: &NodeCoreKvDispatch,
  deadline: Option<DeadlineMs>,
) -> KvResult<()> {
  let Some(dl) = deadline else {
    return Ok(());
  };
  let now = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  if dl.get() == 0 || now >= dl.get() {
    return Err(KvErr::LockTimeout);
  }
  Ok(())
}

fn map_unregistered_shard_err(err: ShardErr) -> KvErr {
  match err {
    ShardErr::ShardNotHeld(_) | ShardErr::Draining(_) | ShardErr::LeaseExpired(_) => {
      KvErr::StaleEpoch {
        expected: Epoch::new(0),
        actual: Epoch::new(0),
      }
    }
    ShardErr::Fenced { expected, .. } => KvErr::StaleEpoch {
      expected,
      actual: Epoch::new(0),
    },
    ShardErr::SnapshotTooOld { .. } => KvErr::SnapshotTooOld,
    other => KvErr::Internal(other.to_string().into()),
  }
}

fn map_registered_shard_err(dispatch: &NodeCoreKvDispatch, shard: ShardId, err: ShardErr) -> KvErr {
  map_rpc_to_kv_err(
    dispatch.local_store.map_reader_err(shard, err),
    Epoch::new(0),
  )
}

fn map_register_shard_err(
  dispatch: &NodeCoreKvDispatch,
  shard: ShardId,
  expected_epoch: Epoch,
  err: ShardErr,
) -> KvErr {
  let rpc_err = match err {
    ShardErr::LeaseExpired(_) => {
      let now_ms = match dispatch.mgr.try_current_now_ms() {
        Ok(ms) => ms,
        Err(e) => return KvErr::Internal(e.to_string().into()),
      };
      match dispatch.mgr.engine(shard, now_ms) {
        Ok(eng) => {
          if eng.epoch() != expected_epoch {
            KvRpcErr::StaleEpoch {
              shard,
              expected: eng.epoch(),
              hint_owner: dispatch.mgr.lease(shard).map(|l| l.owner),
            }
          } else {
            KvRpcErr::Unavailable("reader registration lease window elapsed".into())
          }
        }
        Err(ShardErr::ShardNotHeld(_) | ShardErr::Draining(_) | ShardErr::LeaseExpired(_)) => {
          KvRpcErr::NotHeld(shard)
        }
        Err(other) => {
          return map_unregistered_shard_err(other);
        }
      }
    }
    other => dispatch.local_store.map_reader_err(shard, other),
  };
  map_rpc_to_kv_err(rpc_err, Epoch::new(0))
}

fn bound_route_mismatch_kv_err(bound: RouteTarget, target: RouteTarget) -> KvErr {
  if let Some(expected) = target.shard_epoch
    && bound.shard_epoch != Some(expected)
  {
    return KvErr::StaleEpoch {
      expected,
      actual: bound.shard_epoch.unwrap_or_else(|| Epoch::new(0)),
    };
  }
  if bound.owner != target.owner {
    return KvErr::NotOwner {
      expected: target.owner,
      actual: bound.owner,
    };
  }
  KvErr::SnapshotTooOld
}

fn check_local_primary_lease(
  dispatch: &NodeCoreKvDispatch,
  shard: ShardId,
  expected_owner: NodeId,
  expected_epoch: Epoch,
  now_ms: u64,
) -> Option<KvResult<()>> {
  if expected_owner != dispatch.self_node {
    return None;
  }
  let lease = dispatch.mgr.lease(shard)?;
  if lease.owner != expected_owner {
    return Some(Err(KvErr::NotOwner {
      expected: lease.owner,
      actual: expected_owner,
    }));
  }
  if lease.epoch != expected_epoch {
    return Some(Err(KvErr::StaleEpoch {
      expected: lease.epoch,
      actual: expected_epoch,
    }));
  }
  match dispatch.mgr.engine(shard, now_ms) {
    Ok(_) => Some(Ok(())),
    Err(ShardErr::Fenced { expected, .. }) => Some(Err(KvErr::StaleEpoch {
      expected,
      actual: expected_epoch,
    })),
    Err(ShardErr::Draining(_) | ShardErr::LeaseExpired(_) | ShardErr::ShardNotHeld(_)) => {
      Some(Err(KvErr::StaleEpoch {
        expected: Epoch::new(0),
        actual: expected_epoch,
      }))
    }
    Err(other) => Some(Err(KvErr::Internal(other.to_string().into()))),
  }
}

/// Validates a same-core local primary shard fence before returning it to callers.
pub(super) fn check_local_shard_fence(
  store: &RemoteKvStore,
  key: &[u8],
) -> KvResult<Option<ShardFence>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  if key.len() > 4096 {
    return Err(KvErr::KeyTooLarge);
  }
  let route_now_ms = store.refresh_now()?;
  let Ok(target) = store.client.route_key(key, route_now_ms) else {
    return Ok(None);
  };
  let Some(epoch) = target.shard_epoch else {
    return Ok(None);
  };
  if !target.is_local {
    return Ok(None);
  }
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  match check_local_primary_lease(dispatch, target.shard, target.owner, epoch, mgr_now_ms) {
    Some(Ok(())) => Ok(Some(ShardFence::new(target.shard, target.owner, epoch))),
    Some(Err(err)) => {
      store.client.invalidate_shard_route(target.shard);
      Err(err)
    }
    None => Ok(None),
  }
}

/// Pre-write check validating locally held shard leases before committing writes.
pub(super) fn check_local_fences(store: &RemoteKvStore, fence_li: &[ShardFence]) -> KvResult<()> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(());
  };
  if fence_li.is_empty() {
    return Ok(());
  }
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  for &fence in fence_li {
    if fence.owner == dispatch.self_node
      && let Some(Err(err)) =
        check_local_primary_lease(dispatch, fence.shard, fence.owner, fence.epoch, mgr_now_ms)
    {
      store.client.invalidate_shard_route(fence.shard);
      return Err(err);
    }
  }
  Ok(())
}

struct KeepaliveRunningGuard {
  mgr_weak: Weak<ShardMgr<NodeObjStore, PlatDriver>>,
  shard: ShardId,
  epoch: Epoch,
}

impl Drop for KeepaliveRunningGuard {
  fn drop(&mut self) {
    if let Some(mgr) = self.mgr_weak.upgrade() {
      mgr.clear_keepalive_running(self.shard, self.epoch);
    }
  }
}

async fn keepalive_reserve_loop(
  mgr_weak: Weak<ShardMgr<NodeObjStore, PlatDriver>>,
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

fn spawn_reserve_prefetch(dispatch: &NodeCoreKvDispatch, shard: ShardId, guard: &ReadGuard) {
  if dispatch.mgr.try_claim_reserve_prefetch(guard) {
    let ceiling_ms = dispatch
      .mgr
      .try_current_wall_ms()
      .ok()
      .and_then(|ms| ms.checked_add(READ_RESERVE_MS));
    if let Some(ceiling_ms) = ceiling_ms {
      let mgr = Rc::clone(&dispatch.mgr);
      let epoch = guard.epoch();
      if let Ok(handle) = try_spawn_local(async move {
        let _ = mgr.prefetch_reserve_read(shard, epoch, ceiling_ms).await;
      }) {
        handle.detach();
      } else {
        dispatch.mgr.clear_reserve_prefetch_queued(guard);
      }
    } else {
      dispatch.mgr.clear_reserve_prefetch_queued(guard);
    }
  }
}

fn maybe_prefetch_and_keepalive(
  dispatch: &NodeCoreKvDispatch,
  shard: ShardId,
  guard: &ReadGuard,
  now_ms: u64,
) {
  spawn_reserve_prefetch(dispatch, shard, guard);
  let epoch = guard.epoch();
  if dispatch.mgr.note_unregistered_read(guard, now_ms) {
    let mgr_weak = Rc::downgrade(&dispatch.mgr);
    if let Ok(handle) = try_spawn_local(keepalive_reserve_loop(mgr_weak, shard, epoch)) {
      handle.detach();
    } else {
      dispatch.mgr.clear_keepalive_running(shard, epoch);
    }
  }
}

type LocalEngine = LsmEngine<NodeObjStore, PlatDriver>;

fn admit_unregistered_local(
  store: &RemoteKvStore,
  dispatch: &NodeCoreKvDispatch,
  target: RouteTarget,
  read_ts: HlcTs,
  mgr_now_ms: u64,
) -> KvResult<Option<(LocalEngine, ReadGuard)>> {
  let Some(route_epoch) = target.shard_epoch else {
    return Ok(None);
  };
  if !target.is_local {
    return Ok(None);
  }
  let Some(lease) = dispatch.mgr.lease(target.shard) else {
    return Ok(None);
  };
  if lease.owner != dispatch.self_node || lease.epoch != route_epoch {
    return Ok(None);
  }
  let Ok(engine) = dispatch.mgr.engine(target.shard, mgr_now_ms) else {
    return Ok(None);
  };
  if engine.epoch() != route_epoch {
    return Ok(None);
  }
  if read_ts != LATEST && read_ts != HlcTs::ZERO && store.clock.last() <= read_ts {
    store
      .clock
      .observe(read_ts)
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  }
  let guard = match dispatch
    .mgr
    .admit_read(target.shard, route_epoch, read_ts, mgr_now_ms)
  {
    Ok(g) => g,
    Err(ShardErr::SnapshotTooOld { .. }) => return Err(KvErr::SnapshotTooOld),
    Err(_) => return Ok(None),
  };
  match dispatch.mgr.try_reserve_read_cached(&guard) {
    Ok(true) => {
      if read_ts != LATEST && read_ts != HlcTs::ZERO {
        maybe_prefetch_and_keepalive(dispatch, target.shard, &guard, mgr_now_ms);
      }
      Ok(Some((engine, guard)))
    }
    Ok(false) => Ok(None),
    Err(ShardErr::SnapshotTooOld { .. })
    | Err(ShardErr::ReadProtection {
      kind: ReadProtectionKind::TerminalLease,
      ..
    }) => Err(KvErr::SnapshotTooOld),
    Err(ShardErr::ReadProtection {
      kind: ReadProtectionKind::Transient,
      reason,
      ..
    }) => Err(KvErr::Unavailable(reason)),
    Err(ShardErr::ReadProtection {
      kind: ReadProtectionKind::Invalid,
      reason,
      ..
    }) => Err(KvErr::Internal(reason)),
    Err(_) => Ok(None),
  }
}

async fn snapshot_seq_wait(
  engine: &LocalEngine,
  read_ts: HlcTs,
  span: ReadSpan<'_>,
) -> Option<u64> {
  let ts = fence_ts(read_ts);
  if !engine.blocks_snapshot(ts, span) {
    return Some(engine.durable_wal_seq());
  }
  let _ = engine
    .wait_snapshot_unblocked(ts, span, SNAPSHOT_BLOCK_WAIT)
    .await;
  if engine.blocks_snapshot(ts, span) {
    None
  } else {
    Some(engine.durable_wal_seq())
  }
}

async fn snapshot_seq_wait_slices(
  engine: &LocalEngine,
  read_ts: HlcTs,
  key_li: &[&[u8]],
) -> Option<u64> {
  let ts = fence_ts(read_ts);
  if let Some(&blocked_key) = key_li
    .iter()
    .find(|&&k| engine.blocks_snapshot(ts, ReadSpan::Point(k)))
  {
    let _ = engine
      .wait_snapshot_unblocked(ts, ReadSpan::Point(blocked_key), SNAPSHOT_BLOCK_WAIT)
      .await;
    if key_li
      .iter()
      .any(|&k| engine.blocks_snapshot(ts, ReadSpan::Point(k)))
    {
      return None;
    }
  }
  Some(engine.durable_wal_seq())
}

fn finish_attempt<T: PartialEq>(
  pending: &mut Option<T>,
  val: T,
  stable: bool,
) -> Option<Result<T, ()>> {
  if stable {
    return Some(match pending.take() {
      Some(prev) if prev != val => Err(()),
      _ => Ok(val),
    });
  }
  match pending.take() {
    Some(prev) if prev == val => Some(Ok(val)),
    Some(_) => Some(Err(())),
    None => {
      *pending = Some(val);
      None
    }
  }
}

#[derive(Clone, Copy)]
enum ValidationMode {
  Unregistered,
  Registered,
}

#[derive(Clone, Copy)]
struct ReadOpts {
  read_ts: HlcTs,
  deadline: Option<DeadlineMs>,
  mode: ValidationMode,
}

fn validate_guard_for_mode(
  dispatch: &NodeCoreKvDispatch,
  shard: ShardId,
  guard: &ReadGuard,
  mode: ValidationMode,
) -> Result<(), Option<KvErr>> {
  let now_ms = match dispatch.mgr.try_current_now_ms() {
    Ok(ms) => ms,
    Err(err) => return Err(Some(KvErr::Internal(err.to_string().into()))),
  };
  let Err(err) = dispatch.mgr.validate_read(guard, now_ms) else {
    return Ok(());
  };
  match mode {
    ValidationMode::Registered => Err(Some(map_registered_shard_err(dispatch, shard, err))),
    ValidationMode::Unregistered => match err {
      ShardErr::SnapshotTooOld { .. }
      | ShardErr::ReadProtection {
        kind: ReadProtectionKind::TerminalLease,
        ..
      } => Err(Some(KvErr::SnapshotTooOld)),
      ShardErr::ReadProtection {
        kind: ReadProtectionKind::Transient,
        reason,
        ..
      } => Err(Some(KvErr::Unavailable(reason))),
      ShardErr::ReadProtection {
        kind: ReadProtectionKind::Invalid,
        reason,
        ..
      } => Err(Some(KvErr::Internal(reason))),
      _ => Err(None),
    },
  }
}

enum PointReadStep {
  Hit(Option<VersionedVal>),
  Fallback,
}

async fn read_point_once(
  engine: &LocalEngine,
  key: &[u8],
  read_ts: HlcTs,
) -> KvResult<PointReadStep> {
  let mut prefix_buf = MvccKeyBuf::user_prefix(key);
  let end_buf = MvccKeyBuf::user_end(key);
  let mut rows = engine
    .scan_latest_by_prefix(key, prefix_buf.as_slice(), end_buf.as_slice(), 2)
    .await
    .map_err(|err| KvErr::Internal(err.to_string().into()))?
    .into_iter();
  let Some((k0, v0)) = rows.next() else {
    return Ok(PointReadStep::Hit(None));
  };
  let data_row = if is_intent_key_for(&k0, key) {
    let intent = decode_intent_record(&v0)?;
    if intent.start_ts <= read_ts {
      return Ok(PointReadStep::Fallback);
    }
    rows.next()
  } else {
    Some((k0, v0))
  };
  let Some((raw_k, raw_v)) = data_row else {
    return Ok(PointReadStep::Hit(None));
  };
  let (uk, ver_ts) =
    split_mvcc_key(&raw_k).ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
  if uk != key {
    return Ok(PointReadStep::Hit(None));
  }
  let (resolved_ts, mut resolved_val) = if ver_ts <= read_ts {
    (ver_ts, raw_v)
  } else {
    prefix_buf.set_mvcc_ts(read_ts);
    let Some((ts_k, ts_v)) = engine
      .get_latest_by_prefix(key, prefix_buf.as_slice(), end_buf.as_slice())
      .await
      .map_err(|err| KvErr::Internal(err.to_string().into()))?
    else {
      return Ok(PointReadStep::Hit(None));
    };
    let (ts_uk, ts) =
      split_mvcc_key(&ts_k).ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
    if ts_uk != key {
      return Ok(PointReadStep::Hit(None));
    }
    (ts, ts_v)
  };
  let val_len = match decode_mvcc_val(&resolved_val) {
    Some(Some(val)) => val.len(),
    Some(None) => return Ok(PointReadStep::Hit(None)),
    None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
  };
  resolved_val.truncate(val_len);
  Ok(PointReadStep::Hit(Some(VersionedVal {
    val: resolved_val,
    version: KeyVersion::from_hlc(resolved_ts),
  })))
}

async fn read_point_with_guard(
  dispatch: &NodeCoreKvDispatch,
  engine: &LocalEngine,
  guard: &ReadGuard,
  key: &[u8],
  opts: ReadOpts,
) -> KvResult<PointReadStep> {
  let shard = ShardId(engine.shard_id());
  let mut pending: Option<Option<VersionedVal>> = None;
  for _ in 0..READ_ATTEMPT_MAX {
    check_deadline_live(dispatch, opts.deadline)?;
    let Some(seq) = snapshot_seq_wait(engine, opts.read_ts, ReadSpan::Point(key)).await else {
      return Ok(PointReadStep::Fallback);
    };
    let candidate = match read_point_once(engine, key, opts.read_ts).await? {
      PointReadStep::Hit(val) => val,
      PointReadStep::Fallback => return Ok(PointReadStep::Fallback),
    };
    let Some(after_seq) = snapshot_seq_wait(engine, opts.read_ts, ReadSpan::Point(key)).await
    else {
      return Ok(PointReadStep::Fallback);
    };
    if let Err(err_opt) = validate_guard_for_mode(dispatch, shard, guard, opts.mode) {
      return match err_opt {
        Some(err) => Err(err),
        None => Ok(PointReadStep::Fallback),
      };
    }
    match finish_attempt(&mut pending, candidate, seq == after_seq) {
      Some(Ok(val)) => return Ok(PointReadStep::Hit(val)),
      Some(Err(())) => return Ok(PointReadStep::Fallback),
      None => {}
    }
  }
  Ok(PointReadStep::Fallback)
}

enum BatchReadStep {
  Hit(Vec<Option<Vec<u8>>>),
  Fallback,
}

async fn read_batch_once(
  engine: &LocalEngine,
  key_li: &[&[u8]],
  read_ts: HlcTs,
) -> KvResult<BatchReadStep> {
  let mut key_bounds: Vec<(MvccKeyBuf, MvccKeyBuf)> = key_li
    .iter()
    .map(|&key| (MvccKeyBuf::user_prefix(key), MvccKeyBuf::user_end(key)))
    .collect();
  let reqs: Vec<PrefixScanReq<'_>> = key_li
    .iter()
    .zip(&key_bounds)
    .map(|(&key, (start_buf, end_buf))| PrefixScanReq {
      prefix: key,
      seek_start: start_buf.as_slice(),
      range_end: end_buf.as_slice(),
    })
    .collect();
  let rows_li = engine
    .batch_scan_latest_by_prefix(&reqs, 2)
    .await
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  if rows_li.len() != key_li.len() {
    return Err(KvErr::Internal(Box::from("batch scan count mismatch")));
  }
  let mut out = Vec::with_capacity(key_li.len());
  let mut hist_fallbacks: Vec<usize> = Vec::new();
  for (idx, (&key, rows)) in key_li.iter().zip(rows_li).enumerate() {
    let mut iter = rows.into_iter();
    let Some((k0, v0)) = iter.next() else {
      out.push(None);
      continue;
    };
    let data_row = if is_intent_key_for(&k0, key) {
      let intent = decode_intent_record(&v0)?;
      if intent.start_ts <= read_ts {
        return Ok(BatchReadStep::Fallback);
      }
      iter.next()
    } else {
      Some((k0, v0))
    };
    let Some((raw_k, mut raw_v)) = data_row else {
      out.push(None);
      continue;
    };
    let (uk, ver_ts) =
      split_mvcc_key(&raw_k).ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
    if uk != key {
      out.push(None);
      continue;
    }
    if ver_ts <= read_ts {
      let val_len = match decode_mvcc_val(&raw_v) {
        Some(Some(val)) => val.len(),
        Some(None) => {
          out.push(None);
          continue;
        }
        None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
      };
      raw_v.truncate(val_len);
      out.push(Some(raw_v));
    } else {
      out.push(None);
      key_bounds[idx].0.set_mvcc_ts(read_ts);
      hist_fallbacks.push(idx);
    }
  }
  if !hist_fallbacks.is_empty() {
    let hist_reqs: Vec<PrefixScanReq<'_>> = hist_fallbacks
      .iter()
      .map(|&idx| PrefixScanReq {
        prefix: key_li[idx],
        seek_start: key_bounds[idx].0.as_slice(),
        range_end: key_bounds[idx].1.as_slice(),
      })
      .collect();
    let hist_rows_li = engine
      .batch_scan_latest_by_prefix(&hist_reqs, 1)
      .await
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    for (&idx, hist_rows) in hist_fallbacks.iter().zip(hist_rows_li) {
      let Some((ts_k, mut ts_v)) = hist_rows.into_iter().next() else {
        continue;
      };
      let (ts_uk, _) =
        split_mvcc_key(&ts_k).ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
      if ts_uk != key_li[idx] {
        continue;
      }
      let val_len = match decode_mvcc_val(&ts_v) {
        Some(Some(val)) => val.len(),
        Some(None) => continue,
        None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
      };
      ts_v.truncate(val_len);
      out[idx] = Some(ts_v);
    }
  }
  Ok(BatchReadStep::Hit(out))
}

async fn read_batch_chunk_with_guard(
  dispatch: &NodeCoreKvDispatch,
  engine: &LocalEngine,
  guard: &ReadGuard,
  key_li: &[&[u8]],
  opts: ReadOpts,
) -> KvResult<BatchReadStep> {
  if key_li.is_empty() {
    return Ok(BatchReadStep::Hit(Vec::new()));
  }
  if let [single] = key_li {
    return match read_point_with_guard(dispatch, engine, guard, single, opts).await? {
      PointReadStep::Hit(opt) => Ok(BatchReadStep::Hit(vec![opt.map(|v| v.val)])),
      PointReadStep::Fallback => Ok(BatchReadStep::Fallback),
    };
  }
  let shard = ShardId(engine.shard_id());
  let mut pending: Option<Vec<Option<Vec<u8>>>> = None;
  for _ in 0..READ_ATTEMPT_MAX {
    check_deadline_live(dispatch, opts.deadline)?;
    let Some(seq) = snapshot_seq_wait_slices(engine, opts.read_ts, key_li).await else {
      return Ok(BatchReadStep::Fallback);
    };
    let candidate = match read_batch_once(engine, key_li, opts.read_ts).await? {
      BatchReadStep::Hit(vals) => vals,
      BatchReadStep::Fallback => return Ok(BatchReadStep::Fallback),
    };
    let Some(after_seq) = snapshot_seq_wait_slices(engine, opts.read_ts, key_li).await else {
      return Ok(BatchReadStep::Fallback);
    };
    if let Err(err_opt) = validate_guard_for_mode(dispatch, shard, guard, opts.mode) {
      return match err_opt {
        Some(err) => Err(err),
        None => Ok(BatchReadStep::Fallback),
      };
    }
    match finish_attempt(&mut pending, candidate, seq == after_seq) {
      Some(Ok(vals)) => return Ok(BatchReadStep::Hit(vals)),
      Some(Err(())) => return Ok(BatchReadStep::Fallback),
      None => {}
    }
  }
  Ok(BatchReadStep::Fallback)
}

async fn read_batch_with_guard(
  dispatch: &NodeCoreKvDispatch,
  engine: &LocalEngine,
  guard: &ReadGuard,
  key_li: &[&[u8]],
  opts: ReadOpts,
) -> KvResult<BatchReadStep> {
  if key_li.len() <= MAX_BATCH_GET_KEYS {
    return read_batch_chunk_with_guard(dispatch, engine, guard, key_li, opts).await;
  }
  let mut out = Vec::with_capacity(key_li.len());
  for chunk in key_li.chunks(MAX_BATCH_GET_KEYS) {
    match read_batch_chunk_with_guard(dispatch, engine, guard, chunk, opts).await? {
      BatchReadStep::Hit(vals) => out.extend(vals),
      BatchReadStep::Fallback => return Ok(BatchReadStep::Fallback),
    }
  }
  Ok(BatchReadStep::Hit(out))
}

fn dedup_slices<'a>(key_li: &[&'a [u8]]) -> (Vec<usize>, Vec<&'a [u8]>) {
  if key_li.len() <= 1 {
    return (vec![0; key_li.len()], key_li.to_vec());
  }
  let mut slot_uid = Vec::with_capacity(key_li.len());
  let mut unique_keys = Vec::with_capacity(key_li.len());
  let mut unique_map =
    (key_li.len() > LINEAR_DEDUP_LIMIT).then(|| HashMap::with_capacity(key_li.len()));
  for &key in key_li {
    let existing = if let Some(map) = &unique_map {
      map.get(key).copied()
    } else {
      unique_keys.iter().position(|&k| k == key)
    };
    if let Some(uid) = existing {
      slot_uid.push(uid);
      continue;
    }
    let uid = unique_keys.len();
    if let Some(map) = &mut unique_map {
      map.insert(key, uid);
    }
    unique_keys.push(key);
    slot_uid.push(uid);
  }
  (slot_uid, unique_keys)
}

fn fill_slots(
  slot_uid: &[usize],
  mut unique_val_li: Vec<Option<Option<Vec<u8>>>>,
) -> KvResult<Vec<Option<Vec<u8>>>> {
  let missing_err = || KvErr::Internal(Box::from("local bypass batch_get missing result slot"));
  let mut out = Vec::with_capacity(slot_uid.len());
  if slot_uid.len() == unique_val_li.len() {
    for &uid in slot_uid {
      let val = unique_val_li
        .get_mut(uid)
        .and_then(Option::take)
        .ok_or_else(missing_err)?;
      out.push(val);
    }
    return Ok(out);
  }
  let mut rem_li = vec![0_usize; unique_val_li.len()];
  for &uid in slot_uid {
    let cnt = rem_li.get_mut(uid).ok_or_else(missing_err)?;
    *cnt = cnt.saturating_add(1);
  }
  for &uid in slot_uid {
    let cnt = rem_li.get_mut(uid).ok_or_else(missing_err)?;
    if *cnt == 0 {
      return Err(missing_err());
    }
    *cnt -= 1;
    let slot = unique_val_li.get_mut(uid).ok_or_else(missing_err)?;
    let val = if *cnt == 0 { slot.take() } else { slot.clone() }.ok_or_else(missing_err)?;
    out.push(val);
  }
  Ok(out)
}

/// Zero-copy same-core direct bypass for unpinned latest point reads (`get` / `get_versioned(None)`).
pub(super) async fn direct_get_latest(
  store: &RemoteKvStore,
  key: &[u8],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Option<VersionedVal>>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  let route_now_ms = store.refresh_now()?;
  let Ok(target) = store.client.route_key(key, route_now_ms) else {
    return Ok(None);
  };
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  let Some((engine, guard)) =
    admit_unregistered_local(store, dispatch, target, LATEST, mgr_now_ms)?
  else {
    return Ok(None);
  };
  match read_point_with_guard(
    dispatch,
    &engine,
    &guard,
    key,
    ReadOpts {
      read_ts: LATEST,
      deadline,
      mode: ValidationMode::Unregistered,
    },
  )
  .await?
  {
    PointReadStep::Hit(val) => {
      store.client.record_local_hit();
      Ok(Some(val))
    }
    PointReadStep::Fallback => Ok(None),
  }
}

/// Zero-copy same-core direct bypass for unpinned single-shard or multi-shard batch reads.
pub(super) async fn direct_batch_get_unpinned(
  store: &RemoteKvStore,
  key_li: &[&[u8]],
  explicit_ts: Option<HlcTs>,
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<Option<Vec<u8>>>>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  let route_now_ms = store.refresh_now()?;
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  if key_li.is_empty() {
    return Ok(Some(Vec::new()));
  }
  if key_li.len() == 1 {
    let Ok(target) = store.client.route_key(key_li[0], route_now_ms) else {
      return Ok(None);
    };
    let ts = explicit_ts.unwrap_or(LATEST);
    let Some((engine, guard)) = admit_unregistered_local(store, dispatch, target, ts, mgr_now_ms)?
    else {
      return Ok(None);
    };
    return match read_point_with_guard(
      dispatch,
      &engine,
      &guard,
      key_li[0],
      ReadOpts {
        read_ts: ts,
        deadline,
        mode: ValidationMode::Unregistered,
      },
    )
    .await?
    {
      PointReadStep::Hit(val) => {
        store.client.record_local_hit();
        Ok(Some(vec![val.map(|v| v.val)]))
      }
      PointReadStep::Fallback => Ok(None),
    };
  }

  let (slot_uid, unique_keys) = dedup_slices(key_li);
  let mut group_map: BTreeMap<(NodeId, ShardId), (RouteTarget, Vec<(usize, &[u8])>)> =
    BTreeMap::new();
  for (uid, &key) in unique_keys.iter().enumerate() {
    let Ok(target) = store.client.route_key(key, route_now_ms) else {
      return Ok(None);
    };
    group_map
      .entry((target.owner, target.shard))
      .or_insert((target, Vec::new()))
      .1
      .push((uid, key));
  }

  let single_target = group_map.len() == 1;
  let ts = match explicit_ts {
    Some(ts) => ts,
    None if single_target => LATEST,
    None => store
      .clock
      .now()
      .map_err(|err| KvErr::Internal(err.to_string().into()))?,
  };

  let mut local_groups = Vec::new();
  let mut remote_groups = Vec::new();
  for (_, (target, key_group)) in group_map {
    if let Some((engine, guard)) =
      admit_unregistered_local(store, dispatch, target, ts, mgr_now_ms)?
    {
      local_groups.push((engine, guard, key_group));
    } else {
      remote_groups.push(key_group);
    }
  }
  if local_groups.is_empty() {
    return Ok(None);
  }

  let mut unique_val_li: Vec<Option<Option<Vec<u8>>>> = vec![None; unique_keys.len()];
  let mut fallback_keys: Vec<(usize, &[u8])> = Vec::new();
  for group in remote_groups {
    fallback_keys.extend(group);
  }

  for (engine, guard, key_group) in local_groups {
    let shard_keys: Vec<&[u8]> = key_group.iter().map(|&(_, k)| k).collect();
    match read_batch_with_guard(
      dispatch,
      &engine,
      &guard,
      &shard_keys,
      ReadOpts {
        read_ts: ts,
        deadline,
        mode: ValidationMode::Unregistered,
      },
    )
    .await?
    {
      BatchReadStep::Hit(vals) => {
        store.client.record_local_hit();
        for ((uid, _), val) in key_group.into_iter().zip(vals) {
          unique_val_li[uid] = Some(val);
        }
      }
      BatchReadStep::Fallback => {
        if ts == LATEST {
          return Ok(None);
        }
        fallback_keys.extend(key_group);
      }
    }
  }

  if !fallback_keys.is_empty() {
    let rem_refs: Vec<&[u8]> = fallback_keys.iter().map(|&(_, k)| k).collect();
    let rem_vals = store
      .coord
      .batch_get_unpinned_fast(&rem_refs, ts, deadline)
      .await
      .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;
    if rem_vals.len() != fallback_keys.len() {
      return Err(KvErr::Internal(Box::from(
        "local bypass remote fallback count mismatch",
      )));
    }
    for ((uid, _), val) in fallback_keys.into_iter().zip(rem_vals) {
      unique_val_li[uid] = Some(val);
    }
  }

  fill_slots(&slot_uid, unique_val_li).map(Some)
}

/// Zero-copy same-core direct bypass for single-shard unpinned latest `batch_get(..., None)`.
pub(super) async fn direct_batch_get_latest_single_shard(
  store: &RemoteKvStore,
  key_li: &[&[u8]],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<Option<Vec<u8>>>>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  let route_now_ms = store.refresh_now()?;
  if key_li.is_empty() {
    return Ok(Some(Vec::new()));
  }
  let Ok(first_target) = store.client.route_key(key_li[0], route_now_ms) else {
    return Ok(None);
  };
  if !first_target.is_local || first_target.shard_epoch.is_none() {
    return Ok(None);
  }
  let (slot_uid, unique_keys) = dedup_slices(key_li);
  for &key in &unique_keys[1..] {
    let Ok(target) = store.client.route_key(key, route_now_ms) else {
      return Ok(None);
    };
    if (target.owner, target.shard) != (first_target.owner, first_target.shard) {
      return Ok(None);
    }
  }
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  let Some((engine, guard)) =
    admit_unregistered_local(store, dispatch, first_target, LATEST, mgr_now_ms)?
  else {
    return Ok(None);
  };
  match read_batch_with_guard(
    dispatch,
    &engine,
    &guard,
    &unique_keys,
    ReadOpts {
      read_ts: LATEST,
      deadline,
      mode: ValidationMode::Unregistered,
    },
  )
  .await?
  {
    BatchReadStep::Hit(vals) => {
      store.client.record_local_hit();
      let unique_slots = vals.into_iter().map(Some).collect();
      fill_slots(&slot_uid, unique_slots).map(Some)
    }
    BatchReadStep::Fallback => Ok(None),
  }
}

async fn direct_scan_page_latest(
  store: &RemoteKvStore,
  range: &KeyRange,
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<(Vec<KvPair>, bool)>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  if !range.end.is_empty() && range.start > range.end {
    return Err(KvErr::InvalidRange);
  }
  if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
    return Ok(Some((Vec::new(), false)));
  }
  let route_now_ms = store.refresh_now()?;
  let Ok(targets) = store
    .client
    .scan_targets(&range.start, &range.end, route_now_ms)
  else {
    return Ok(None);
  };
  let [target] = targets.as_slice() else {
    return Ok(None);
  };
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  let Some((engine, guard)) =
    admit_unregistered_local(store, dispatch, *target, LATEST, mgr_now_ms)?
  else {
    return Ok(None);
  };
  let shard = ShardId(engine.shard_id());
  let limit = range.limit.min(MAX_TXN_SCAN_LIMIT);
  let mut pending: Option<(Vec<KvPair>, bool)> = None;
  for _ in 0..READ_ATTEMPT_MAX {
    check_deadline_live(dispatch, deadline)?;
    let Some(seq) =
      snapshot_seq_wait(&engine, LATEST, ReadSpan::Range(&range.start, &range.end)).await
    else {
      return Ok(None);
    };
    let window = ScanWindow {
      start: &range.start,
      end: &range.end,
      read_ts: LATEST,
      reverse: range.reverse,
      limit,
      projection: ScanProjection::Full,
    };
    let (raw_pairs, shard_has_more, lock) = scan_shard_mvcc_window(&engine, window)
      .await
      .map_err(|err| map_rpc_to_kv_err(map_kv_to_rpc_err(err), engine.epoch()))?;
    if lock.is_some() {
      return Ok(None);
    }
    let Some(after_seq) =
      snapshot_seq_wait(&engine, LATEST, ReadSpan::Range(&range.start, &range.end)).await
    else {
      return Ok(None);
    };
    if let Err(err_opt) =
      validate_guard_for_mode(dispatch, shard, &guard, ValidationMode::Unregistered)
    {
      return match err_opt {
        Some(err) => Err(err),
        None => {
          store.client.invalidate_shard_route(shard);
          Ok(None)
        }
      };
    }
    let mut pairs = Vec::with_capacity(raw_pairs.len());
    let mut used_bytes = SCAN_HEADER_OVERHEAD_BYTES;
    let mut byte_truncated = false;
    for (key, val) in raw_pairs {
      let row_bytes = key
        .len()
        .saturating_add(val.len())
        .saturating_add(SCAN_ITEM_OVERHEAD_BYTES);
      if !pairs.is_empty() && used_bytes.saturating_add(row_bytes) > MAX_TXN_SCAN_BYTES {
        byte_truncated = true;
        break;
      }
      used_bytes = used_bytes.saturating_add(row_bytes);
      pairs.push(KvPair { key, val });
    }
    let has_more = shard_has_more || byte_truncated;
    match finish_attempt(&mut pending, (pairs, has_more), seq == after_seq) {
      Some(Ok(res)) => {
        store.client.record_local_hit();
        return Ok(Some(res));
      }
      Some(Err(())) => return Ok(None),
      None => {}
    }
  }
  Ok(None)
}

/// Same-core direct bypass for single-shard unpinned latest `scan`.
pub(super) async fn direct_scan_latest(
  store: &RemoteKvStore,
  range: &KeyRange,
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<KvPair>>> {
  Ok(
    direct_scan_page_latest(store, range, deadline)
      .await?
      .map(|(pairs, _)| pairs),
  )
}

/// Same-core direct bypass for single-shard unpinned latest `scan_into`.
pub(super) async fn direct_scan_into_latest(
  store: &RemoteKvStore,
  range: &KeyRange,
  out: &mut KvBatch,
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<ScanStatus>> {
  let Some((pairs, has_more)) = direct_scan_page_latest(store, range, deadline).await? else {
    return Ok(None);
  };
  let status = push_ordered_into_batch(
    pairs
      .iter()
      .map(|pair| (pair.key.as_slice(), pair.val.as_slice())),
    range.limit,
    has_more,
    out,
  )?;
  Ok(Some(status))
}

struct LocalSlotGuard<'s> {
  slot: &'s ReaderLeaseSlot,
  snapshot: Option<ReaderLeaseSnapshot>,
}

impl<'s> LocalSlotGuard<'s> {
  fn snapshot_mut(&mut self) -> KvResult<&mut ReaderLeaseSnapshot> {
    self
      .snapshot
      .as_mut()
      .ok_or_else(|| KvErr::Internal(Box::from("historical reader lease snapshot missing")))
  }
}

impl Drop for LocalSlotGuard<'_> {
  fn drop(&mut self) {
    if let Some(snapshot) = self.snapshot.take() {
      *self.slot.snapshot_borrow_mut() = Some(snapshot);
    }
  }
}

fn prepare_local_slot<'s>(
  store: &RemoteKvStore,
  slot: &'s ReaderLeaseSlot,
  now_ms: u64,
) -> KvResult<Option<(LocalFlightGuard<'s>, LocalSlotGuard<'s>)>> {
  let Some(flight) = slot.try_enter_flight() else {
    return Ok(None);
  };
  let taken = { slot.snapshot_borrow_mut().take() };
  let Some(mut snapshot) = taken else {
    return Err(KvErr::Internal(Box::from(
      "historical reader lease snapshot missing",
    )));
  };
  if snapshot.invalidated {
    *slot.snapshot_borrow_mut() = Some(snapshot);
    return Err(KvErr::SnapshotTooOld);
  }
  if snapshot.read_ts == LATEST {
    *slot.snapshot_borrow_mut() = Some(snapshot);
    return Ok(None);
  }
  if !snapshot.active_map.is_empty()
    && (now_ms < snapshot.last_renew_ms || now_ms - snapshot.last_renew_ms >= snapshot.ttl_ms / 2)
  {
    *slot.snapshot_borrow_mut() = Some(snapshot);
    return Ok(None);
  }
  if snapshot.reader_id == 0 {
    snapshot.reader_id = store.coord.alloc_reader_id();
    snapshot.member = store.coverage_member();
    snapshot.last_renew_ms = now_ms;
  }
  Ok(Some((
    flight,
    LocalSlotGuard {
      slot,
      snapshot: Some(snapshot),
    },
  )))
}

async fn ensure_local_lease_on_core(
  store: &RemoteKvStore,
  dispatch: &NodeCoreKvDispatch,
  snapshot: &mut ReaderLeaseSnapshot,
  target: RouteTarget,
  now_ms: u64,
) -> KvResult<Option<(RouteTarget, KvReaderLease)>> {
  if let Some(&(bound, kv_lease)) = snapshot.active_map.get(&target.shard) {
    if bound.owner != target.owner
      || (target.shard_epoch.is_some() && bound.shard_epoch != target.shard_epoch)
    {
      snapshot.invalidated = true;
      return Err(bound_route_mismatch_kv_err(bound, target));
    }
    if !bound.is_local {
      return Ok(None);
    }
    let Some(lease) = dispatch.mgr.lease(target.shard) else {
      return Ok(None);
    };
    if lease.owner != dispatch.self_node {
      return Ok(None);
    }
    return Ok(Some((bound, kv_lease)));
  }

  let Some(route_epoch) = target.shard_epoch else {
    return Ok(None);
  };
  if !target.is_local {
    return Ok(None);
  }
  let Some(lease) = dispatch.mgr.lease(target.shard) else {
    return Ok(None);
  };
  if lease.owner != dispatch.self_node || lease.epoch != route_epoch {
    return Ok(None);
  }
  let Ok(engine) = dispatch.mgr.engine(target.shard, now_ms) else {
    return Ok(None);
  };
  if engine.epoch() != route_epoch {
    return Ok(None);
  }

  let _reg_guard = if snapshot.read_ts != HlcTs::ZERO {
    if store.clock.last() <= snapshot.read_ts {
      store
        .clock
        .observe(snapshot.read_ts)
        .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    }
    let guard = dispatch
      .mgr
      .admit_read(target.shard, route_epoch, snapshot.read_ts, now_ms)
      .map_err(|err| {
        let mapped = map_register_shard_err(dispatch, target.shard, route_epoch, err);
        if matches!(mapped, KvErr::SnapshotTooOld) {
          snapshot.invalidated = true;
        }
        mapped
      })?;
    match dispatch.mgr.try_reserve_read_cached(&guard) {
      Ok(true) => {
        spawn_reserve_prefetch(dispatch, target.shard, &guard);
      }
      Ok(false) => return Ok(None),
      Err(err) => {
        let mapped = map_register_shard_err(dispatch, target.shard, route_epoch, err);
        if !matches!(mapped, KvErr::StaleEpoch { .. }) {
          snapshot.invalidated = true;
        }
        return Err(mapped);
      }
    }
    Some(guard)
  } else {
    None
  };

  let shard_req = ReaderRegReq {
    shard: target.shard,
    epoch: route_epoch,
    reader_id: snapshot.reader_id,
    member: snapshot.member.into_shard(),
    read_ts: snapshot.read_ts,
    ttl_ms: snapshot.ttl_ms,
  };
  match dispatch.mgr.register_reader(&shard_req).await {
    Ok(reg) => {
      let kv_lease = KvReaderLease::from_shard(reg);
      if snapshot.active_map.is_empty() {
        snapshot.last_renew_ms = now_ms;
      }
      snapshot.active_map.insert(target.shard, (target, kv_lease));
      Ok(Some((target, kv_lease)))
    }
    Err(
      ShardErr::ShardNotHeld(_)
      | ShardErr::Draining(_)
      | ShardErr::LeaseExpired(_)
      | ShardErr::Fenced { .. },
    ) => {
      store.client.invalidate_shard_route(target.shard);
      Ok(None)
    }
    Err(err) => {
      let mapped = map_register_shard_err(dispatch, target.shard, route_epoch, err);
      if matches!(mapped, KvErr::SnapshotTooOld) {
        snapshot.invalidated = true;
      }
      Err(mapped)
    }
  }
}

fn admit_registered_on_core(
  store: &RemoteKvStore,
  dispatch: &NodeCoreKvDispatch,
  snapshot: &mut ReaderLeaseSnapshot,
  kv_lease: KvReaderLease,
  now_ms: u64,
) -> KvResult<Option<(LocalEngine, ReadGuard)>> {
  let shard = ShardId(kv_lease.shard_id);
  let engine = match dispatch.mgr.engine(shard, now_ms) {
    Ok(eng) => eng,
    Err(err) => {
      snapshot.invalidated = true;
      return Err(map_registered_shard_err(dispatch, shard, err));
    }
  };
  if kv_lease.epoch != engine.epoch().0 {
    snapshot.invalidated = true;
    return Err(map_rpc_to_kv_err(
      KvRpcErr::StaleEpoch {
        shard,
        expected: engine.epoch(),
        hint_owner: dispatch.mgr.lease(shard).map(|l| l.owner),
      },
      Epoch::new(0),
    ));
  }
  let shard_lease = kv_lease.into_shard();
  let guard = match dispatch.mgr.admit_registered_read(&shard_lease, now_ms) {
    Ok(g) => g,
    Err(err) => {
      snapshot.invalidated = true;
      return Err(map_registered_shard_err(dispatch, shard, err));
    }
  };
  if snapshot.read_ts != LATEST && snapshot.read_ts != HlcTs::ZERO {
    if store.clock.last() <= snapshot.read_ts {
      store
        .clock
        .observe(snapshot.read_ts)
        .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    }
    match dispatch.mgr.try_reserve_read_cached(&guard) {
      Ok(true) => spawn_reserve_prefetch(dispatch, shard, &guard),
      Ok(false) => return Ok(None),
      Err(err) => {
        snapshot.invalidated = true;
        return Err(map_registered_shard_err(dispatch, shard, err));
      }
    }
  }
  Ok(Some((engine, guard)))
}

/// Zero-copy same-core direct bypass for leased point reads (`get_versioned(Some(ts))` and `KvTxn::get`).
pub(super) async fn direct_leased_get_versioned(
  store: &RemoteKvStore,
  slot: &ReaderLeaseSlot,
  key: &[u8],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Option<VersionedVal>>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  let route_now_ms = store.refresh_now()?;
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  let Some((_flight, mut snap_guard)) = prepare_local_slot(store, slot, mgr_now_ms)? else {
    return Ok(None);
  };
  let Ok(target) = store.client.route_key(key, route_now_ms) else {
    return Ok(None);
  };
  let snapshot = snap_guard.snapshot_mut()?;
  let Some((_, kv_lease)) =
    ensure_local_lease_on_core(store, dispatch, snapshot, target, mgr_now_ms).await?
  else {
    return Ok(None);
  };
  let read_ts = snapshot.read_ts;
  let Some((engine, guard)) =
    admit_registered_on_core(store, dispatch, snapshot, kv_lease, mgr_now_ms)?
  else {
    return Ok(None);
  };
  match read_point_with_guard(
    dispatch,
    &engine,
    &guard,
    key,
    ReadOpts {
      read_ts,
      deadline,
      mode: ValidationMode::Registered,
    },
  )
  .await
  {
    Ok(PointReadStep::Hit(val)) => {
      store.client.record_local_hit();
      Ok(Some(val))
    }
    Ok(PointReadStep::Fallback) => Ok(None),
    Err(err) => {
      snapshot.invalidated = true;
      Err(err)
    }
  }
}

/// Zero-copy same-core direct bypass for leased transaction `batch_get`.
pub(super) async fn direct_txn_batch_get(
  txn: &RemoteKvTxn,
  key_li: &[&[u8]],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<Option<Vec<u8>>>>> {
  direct_leased_batch_get_inner(
    &txn.store,
    Some(&txn.write_map),
    &txn.reader,
    key_li,
    deadline,
  )
  .await
}

/// Zero-copy same-core direct bypass for leased one-shot `batch_get`.
pub(super) async fn direct_leased_batch_get(
  store: &RemoteKvStore,
  slot: &ReaderLeaseSlot,
  key_li: &[&[u8]],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<Option<Vec<u8>>>>> {
  direct_leased_batch_get_inner(store, None, slot, key_li, deadline).await
}

async fn direct_leased_batch_get_inner(
  store: &RemoteKvStore,
  write_map: Option<&BTreeMap<Vec<u8>, WriteItem>>,
  slot: &ReaderLeaseSlot,
  key_li: &[&[u8]],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<Option<Vec<u8>>>>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  if key_li.is_empty() {
    return Ok(Some(Vec::new()));
  }
  if key_li.len() == 1 {
    let key = key_li[0];
    if let Some(item) = write_map.and_then(|map| map.get(key)) {
      let val = match &item.op {
        WriteOp::Put(v) => Some(v.clone()),
        WriteOp::Delete => None,
      };
      return Ok(Some(vec![val]));
    }
    return Ok(
      direct_leased_get_versioned(store, slot, key, deadline)
        .await?
        .map(|opt| vec![opt.map(|v| v.val)]),
    );
  }

  enum SlotSrc {
    Staged(Option<Vec<u8>>),
    Remote(usize),
  }

  let mut slot_src = Vec::with_capacity(key_li.len());
  let mut unique_keys: Vec<&[u8]> = Vec::with_capacity(key_li.len());
  let mut unique_map =
    (key_li.len() > LINEAR_DEDUP_LIMIT).then(|| HashMap::with_capacity(key_li.len()));
  for &key in key_li {
    if let Some(item) = write_map.and_then(|map| map.get(key)) {
      let local_val = match &item.op {
        WriteOp::Put(v) => Some(v.clone()),
        WriteOp::Delete => None,
      };
      slot_src.push(SlotSrc::Staged(local_val));
      continue;
    }
    let existing = if let Some(map) = &unique_map {
      map.get(key).copied()
    } else {
      unique_keys.iter().position(|&k| k == key)
    };
    if let Some(uid) = existing {
      slot_src.push(SlotSrc::Remote(uid));
      continue;
    }
    let uid = unique_keys.len();
    if let Some(map) = &mut unique_map {
      map.insert(key, uid);
    }
    unique_keys.push(key);
    slot_src.push(SlotSrc::Remote(uid));
  }

  let mut unique_val_li: Vec<Option<Option<Vec<u8>>>> = vec![None; unique_keys.len()];
  let mut fallback_keys: Vec<(usize, &[u8])> = Vec::new();
  if !unique_keys.is_empty() {
    let route_now_ms = store.refresh_now()?;
    let mgr_now_ms = dispatch
      .mgr
      .try_current_now_ms()
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    let handled_any_local = {
      let Some((_flight, mut snap_guard)) = prepare_local_slot(store, slot, mgr_now_ms)? else {
        return Ok(None);
      };
      let mut group_map: BTreeMap<(NodeId, ShardId), (RouteTarget, Vec<(usize, &[u8])>)> =
        BTreeMap::new();
      for (uid, &key) in unique_keys.iter().enumerate() {
        let Ok(target) = store.client.route_key(key, route_now_ms) else {
          return Ok(None);
        };
        group_map
          .entry((target.owner, target.shard))
          .or_insert((target, Vec::new()))
          .1
          .push((uid, key));
      }

      let snapshot = snap_guard.snapshot_mut()?;
      let read_ts = snapshot.read_ts;
      let mut local_ran = false;
      for (_, (target, key_group)) in group_map {
        let Some((_, kv_lease)) =
          ensure_local_lease_on_core(store, dispatch, snapshot, target, mgr_now_ms).await?
        else {
          fallback_keys.extend(key_group);
          continue;
        };
        let Some((engine, guard)) =
          admit_registered_on_core(store, dispatch, snapshot, kv_lease, mgr_now_ms)?
        else {
          fallback_keys.extend(key_group);
          continue;
        };
        local_ran = true;
        let shard_keys: Vec<&[u8]> = key_group.iter().map(|&(_, k)| k).collect();
        match read_batch_with_guard(
          dispatch,
          &engine,
          &guard,
          &shard_keys,
          ReadOpts {
            read_ts,
            deadline,
            mode: ValidationMode::Registered,
          },
        )
        .await
        {
          Ok(BatchReadStep::Hit(vals)) => {
            store.client.record_local_hit();
            for ((uid, _), val) in key_group.into_iter().zip(vals) {
              unique_val_li[uid] = Some(val);
            }
          }
          Ok(BatchReadStep::Fallback) => {
            fallback_keys.extend(key_group);
          }
          Err(err) => {
            snapshot.invalidated = true;
            return Err(err);
          }
        }
      }
      local_ran
    };
    if !handled_any_local {
      return Ok(None);
    }
  }

  if !fallback_keys.is_empty() {
    let rem_refs: Vec<&[u8]> = fallback_keys.iter().map(|&(_, k)| k).collect();
    let rem_vals = slot.batch_get(&store.coord, &rem_refs, deadline).await?;
    if rem_vals.len() != fallback_keys.len() {
      return Err(KvErr::Internal(Box::from(
        "txn local bypass fallback count mismatch",
      )));
    }
    for ((uid, _), val) in fallback_keys.into_iter().zip(rem_vals) {
      unique_val_li[uid] = Some(val);
    }
  }

  let mut rem_cnt = vec![0_usize; unique_keys.len()];
  for src in &slot_src {
    if let SlotSrc::Remote(uid) = *src {
      rem_cnt[uid] = rem_cnt[uid].saturating_add(1);
    }
  }
  let missing_err = || KvErr::Internal(Box::from("txn local bypass batch_get missing slot"));
  let mut out = Vec::with_capacity(key_li.len());
  for src in slot_src {
    match src {
      SlotSrc::Staged(val) => out.push(val),
      SlotSrc::Remote(uid) => {
        let cnt = rem_cnt.get_mut(uid).ok_or_else(missing_err)?;
        if *cnt == 0 {
          return Err(missing_err());
        }
        *cnt -= 1;
        let slot = unique_val_li.get_mut(uid).ok_or_else(missing_err)?;
        let val = if *cnt == 0 { slot.take() } else { slot.clone() }.ok_or_else(missing_err)?;
        out.push(val);
      }
    }
  }
  Ok(Some(out))
}

/// Releases same-core local reader leases directly via `ShardMgr::release_reader` without RPC boxing.
pub(super) async fn release_local_reader_leases(
  store: &RemoteKvStore,
  slot: &ReaderLeaseSlot,
) -> Option<KvErr> {
  let dispatch = local_dispatch(store)?;
  let Some(_flight) = slot.try_enter_flight() else {
    return None;
  };
  let local_leases: Vec<(ShardId, KvReaderLease)> = {
    let mut snap_opt = slot.snapshot_borrow_mut();
    let Some(snapshot) = snap_opt.as_mut() else {
      return None;
    };
    if snapshot.active_map.is_empty() {
      return None;
    }
    let mut local_sids = Vec::new();
    for (&shard, &(bound, _)) in &snapshot.active_map {
      if bound.is_local
        && dispatch
          .mgr
          .lease(shard)
          .is_some_and(|l| l.owner == dispatch.self_node)
      {
        local_sids.push(shard);
      }
    }
    if local_sids.is_empty() {
      return None;
    }
    snapshot.invalidated = true;
    local_sids
      .into_iter()
      .filter_map(|sid| snapshot.active_map.remove(&sid).map(|(_, l)| (sid, l)))
      .collect()
  };

  let release_one = |(shard, kv_lease): (ShardId, KvReaderLease)| async move {
    let now_ms = dispatch
      .mgr
      .try_current_now_ms()
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    dispatch
      .mgr
      .engine(shard, now_ms)
      .map_err(|err| map_registered_shard_err(dispatch, shard, err))?;
    store.client.record_local_hit();
    dispatch
      .mgr
      .release_reader(&kv_lease.into_shard())
      .await
      .map_err(|err| map_registered_shard_err(dispatch, shard, err))
  };

  if let [single] = local_leases.as_slice() {
    return release_one(*single).await.err();
  }
  let res_li = join_all(local_leases.into_iter().map(release_one)).await;
  res_li.into_iter().find_map(Result::err)
}
