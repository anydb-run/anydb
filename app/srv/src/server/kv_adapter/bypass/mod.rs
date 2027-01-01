//! Same-core zero-copy local-primary direct-read and pre-write fence bypass (`wave2`).

mod fence;
mod leased;
mod read;
mod scan;

use core::time::Duration;
use std::rc::{Rc, Weak};

use anydb_cluster_route::RouteTarget;
use anydb_kv_lsm::LsmEngine;
use anydb_kv_rpc::map_rpc_to_kv_err;
use anydb_kv_shard::{
  KeepaliveStep, READ_RESERVE_MS, READ_RESERVE_PREFETCH_LEAD_MS, ReadGuard, ReadProtectionKind,
  ShardErr, ShardMgr,
};
use anydb_kv_txn::{MVCC_KIND_DATA, MVCC_KIND_INTENT, MVCC_TRAILER_LEN, decode_mvcc_ts_only};
use anydb_spi_kv::{KvErr, KvResult};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
pub(super) use fence::{check_local_fences, check_local_shard_fence};
use fence::{is_route_stale_shard_err, map_registered_shard_err};
use hio::PlatDriver;
use hio_exec::{sleep, try_spawn_local};
use hlc_clock::HlcTs;
pub(super) use leased::{
  direct_leased_batch_get, direct_leased_get_versioned, direct_txn_batch_get,
  release_local_reader_leases,
};
pub(super) use read::{
  direct_batch_get_latest_single_shard, direct_batch_get_unpinned, direct_get_latest,
};
pub(super) use scan::{direct_scan_into_latest, direct_scan_latest};

use super::{RemoteKvStore, local::NodeLocalKv};
use crate::server::{
  kv_remote::LATEST, node_kv_dispatch::NodeCoreKvDispatch, obj_adapter::NodeObjStore,
};

const STACK_MVCC_KEY_CAP: usize = 64;
const LINEAR_DEDUP_LIMIT: usize = 16;
const READ_ATTEMPT_MAX: usize = 2;
const SNAPSHOT_BLOCK_WAIT: Duration = Duration::from_millis(50);

pub(super) type LocalEngine = LsmEngine<NodeObjStore, PlatDriver>;

pub(super) enum MvccKeyBuf {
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

  pub(super) fn user_prefix(user_key: &[u8]) -> Self {
    Self::with_trailer(user_key, 0x00)
  }

  pub(super) fn user_end(user_key: &[u8]) -> Self {
    Self::with_trailer(user_key, 0xFF)
  }

  pub(super) fn set_mvcc_ts(&mut self, ts: HlcTs) {
    let bytes = match self {
      Self::Stack { len, buf } => &mut buf[..*len],
      Self::Heap(vec) => vec.as_mut_slice(),
    };
    let ts_off = bytes.len() - MVCC_TRAILER_LEN;
    bytes[ts_off..ts_off + 8].copy_from_slice(&(!ts.physical_ms).to_be_bytes());
    bytes[ts_off + 8..ts_off + 12].copy_from_slice(&(!ts.logical).to_be_bytes());
    bytes[ts_off + 12] = MVCC_KIND_DATA;
  }

  pub(super) fn as_slice(&self) -> &[u8] {
    match self {
      Self::Stack { len, buf } => &buf[..*len],
      Self::Heap(vec) => vec.as_slice(),
    }
  }
}

#[inline]
pub(super) fn is_intent_key_for(raw: &[u8], key: &[u8]) -> bool {
  raw.len() == key.len() + MVCC_TRAILER_LEN
    && raw.starts_with(key)
    && raw[key.len()..raw.len() - 1] == [0_u8; 12]
    && raw[raw.len() - 1] == MVCC_KIND_INTENT
}

#[inline]
pub(super) fn split_mvcc_key(raw: &[u8]) -> Option<(&[u8], HlcTs)> {
  let ts = decode_mvcc_ts_only(raw)?;
  let uk_len = raw.len().checked_sub(MVCC_TRAILER_LEN)?;
  Some((&raw[..uk_len], ts))
}

#[inline]
pub(super) fn fence_ts(read_ts: HlcTs) -> (u64, u32) {
  if read_ts == LATEST {
    (u64::MAX, u32::MAX)
  } else {
    (read_ts.physical_ms, read_ts.logical)
  }
}

pub(super) fn local_dispatch(store: &RemoteKvStore) -> Option<&NodeCoreKvDispatch> {
  match store.client.local_store() {
    NodeLocalKv::Absent => None,
    NodeLocalKv::Sharded(dispatch) => Some(dispatch),
  }
}

pub(super) fn check_deadline_live(
  store: &RemoteKvStore,
  deadline: Option<DeadlineMs>,
) -> KvResult<()> {
  let Some(dl) = deadline else {
    return Ok(());
  };
  let now = store.refresh_now()?;
  if dl.get() == 0 || now >= dl.get() {
    return Err(KvErr::LockTimeout);
  }
  Ok(())
}

pub(super) fn finish_attempt<T: PartialEq>(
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
pub(super) enum ValidationMode {
  Unregistered,
  Registered,
}

#[derive(Clone, Copy)]
pub(super) struct ReadOpts {
  pub(super) read_ts: HlcTs,
  pub(super) deadline: Option<DeadlineMs>,
  pub(super) mode: ValidationMode,
}

pub(super) struct GuardReadCtx<'a> {
  pub(super) store: &'a RemoteKvStore,
  pub(super) dispatch: &'a NodeCoreKvDispatch,
  pub(super) engine: &'a LocalEngine,
  pub(super) guard: &'a ReadGuard,
  pub(super) opts: ReadOpts,
}

pub(super) fn validate_guard_for_mode(
  ctx: &GuardReadCtx<'_>,
  shard: ShardId,
) -> Result<(), Option<KvErr>> {
  let now_ms = match ctx.dispatch.mgr.try_current_now_ms() {
    Ok(ms) => ms,
    Err(err) => return Err(Some(KvErr::Internal(err.to_string().into()))),
  };
  let Err(err) = ctx.dispatch.mgr.validate_read(ctx.guard, now_ms) else {
    return Ok(());
  };
  if is_route_stale_shard_err(&err) {
    ctx.store.client.invalidate_shard_route(shard);
  }
  match ctx.opts.mode {
    ValidationMode::Registered => Err(Some(map_registered_shard_err(ctx.dispatch, shard, err))),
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

pub(super) fn spawn_reserve_prefetch(
  dispatch: &NodeCoreKvDispatch,
  shard: ShardId,
  guard: &ReadGuard,
) {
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

pub(super) fn admit_unregistered_local(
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
    store.client.invalidate_shard_route(target.shard);
    return Ok(None);
  };
  if lease.owner != dispatch.self_node || lease.epoch != route_epoch {
    store.client.invalidate_shard_route(target.shard);
    return Ok(None);
  }
  let engine = match dispatch.mgr.engine(target.shard, mgr_now_ms) {
    Ok(eng) => eng,
    Err(err) => {
      if is_route_stale_shard_err(&err) {
        store.client.invalidate_shard_route(target.shard);
      }
      return Ok(None);
    }
  };
  if engine.epoch() != route_epoch {
    store.client.invalidate_shard_route(target.shard);
    return Ok(None);
  }
  if read_ts != LATEST && read_ts != HlcTs::ZERO {
    dispatch
      .local_store
      .observe_read_ts(read_ts)
      .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;
  }
  let guard = match dispatch
    .mgr
    .admit_read(target.shard, route_epoch, read_ts, mgr_now_ms)
  {
    Ok(g) => g,
    Err(ShardErr::SnapshotTooOld { .. }) => return Err(KvErr::SnapshotTooOld),
    Err(err) => {
      if is_route_stale_shard_err(&err) {
        store.client.invalidate_shard_route(target.shard);
      }
      return Ok(None);
    }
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
    Err(err) => {
      if is_route_stale_shard_err(&err) {
        store.client.invalidate_shard_route(target.shard);
      }
      Ok(None)
    }
  }
}
