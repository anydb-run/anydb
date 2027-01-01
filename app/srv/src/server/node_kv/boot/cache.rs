//! Per-core hybrid cache dataset identity resolution, open, and shutdown drain (`IF185` + `SY1_33`).

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
  time::Duration,
};
use std::{path::Path, rc::Rc};

use anydb_base::random_fill;
use anydb_cache_hybrid::{HybridAdmit, HybridCache, TinyLfuAdmit};
use anydb_net::Shutdown;
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use crc32c_simd::{seal_tagged_frame, verify_tagged_frame};
use hio::{PlatDriver, current_driver};
use hio_cache::{DatasetIdentity, HybridCfg, RecoverMode, RegionCfg};
use hio_chan::{MAsyncRx, mpmc};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, cold_pin, select, sleep, try_spawn_local_in};
use hio_sync::Notify;

use super::super::{
  super::{
    bootstrap::ListenerHandle, local_stack::open_hybrid_cache, obj_adapter::NodeObjStore,
    sched::BACKGROUND_GROUP,
  },
  cache_budget::{
    CacheBudgetPlan, CacheSubBudget, CoreCacheCtrlCmd, MIN_PER_CORE_DRAM_BYTE, MIN_REGION_BYTE,
    check_region_cnt, spawn_core_cache_ctrl_loop_inner,
  },
};
use crate::error::{Error, Result};

const DATASET_GEN_KEY: &str = "sys/kv/dataset_gen";
const DATASET_GEN_MAGIC: [u8; 4] = *b"ADSG";
const DATASET_GEN_VER: u16 = 1;
// Header (8) + history id (16) + generation (8) + CRC32C trailer (4).
const DATASET_GEN_LEN: usize = 36;
const DATASET_GEN_MAX_ATTEMPTS: usize = 8;
const DATASET_GEN_RETRY_INIT: Duration = Duration::from_millis(2);
const DATASET_GEN_RETRY_MAX: Duration = Duration::from_millis(50);

pub(super) struct HybridCacheOpenCfg<'a> {
  pub(super) base_dir: &'a Path,
  pub(super) core_idx: usize,
  pub(super) plan: CacheBudgetPlan,
  pub(super) sub: CacheSubBudget,
}

fn encode_dataset_gen(history_id: [u8; 16], generation: u64) -> [u8; DATASET_GEN_LEN] {
  let mut out = [0_u8; DATASET_GEN_LEN];
  out[0..4].copy_from_slice(&DATASET_GEN_MAGIC);
  out[4..6].copy_from_slice(&DATASET_GEN_VER.to_le_bytes());
  out[8..24].copy_from_slice(&history_id);
  out[24..32].copy_from_slice(&generation.to_le_bytes());
  let sealed = seal_tagged_frame(&mut out);
  debug_assert!(sealed);
  out
}

fn decode_dataset_gen(raw: &[u8]) -> Result<([u8; 16], u64)> {
  let corrupt = |why: &str| Error::Server(format!("corrupt {DATASET_GEN_KEY}: {why}"));
  if raw.len() != DATASET_GEN_LEN {
    return Err(corrupt(&format!("invalid byte length {}", raw.len())));
  }
  if raw[0..4] != DATASET_GEN_MAGIC {
    return Err(corrupt("invalid magic"));
  }
  let (ver, flag) = (
    u16::from_le_bytes([raw[4], raw[5]]),
    u16::from_le_bytes([raw[6], raw[7]]),
  );
  if ver != DATASET_GEN_VER || flag != 0 {
    return Err(corrupt(&format!(
      "unsupported version {ver} flag {flag:#x}"
    )));
  }
  let Some(body) = verify_tagged_frame(raw) else {
    return Err(corrupt("checksum tag mismatch"));
  };
  let gen_raw = body[24..32].try_into().map_err(|_| corrupt("bad gen"))?;
  let (mut history_id, generation) = ([0_u8; 16], u64::from_le_bytes(gen_raw));
  history_id.copy_from_slice(&body[8..24]);
  if history_id == [0; 16] || generation == 0 {
    return Err(corrupt("zero history_id or generation"));
  }
  Ok((history_id, generation))
}

fn fresh_history_id() -> Result<[u8; 16]> {
  let mut out = [0_u8; 16];
  while out == [0; 16] {
    random_fill(&mut out)
      .map_err(|err| Error::Server(format!("failed to generate dataset history id: {err}")))?;
  }
  Ok(out)
}

async fn resolve_cluster_id(obj_store: &NodeObjStore) -> Result<[u8; 16]> {
  let id = match obj_store {
    #[cfg(feature = "role-obj")]
    NodeObjStore::Local(local, _) => local.cluster_identity(),
    #[cfg(feature = "role-obj")]
    NodeObjStore::Pool(pool, _) => pool.cluster_identity(),
    NodeObjStore::Remote(client) => client
      .query_cluster_identity()
      .await
      .map_err(|err| Error::Server(format!("remote cluster_identity failed: {err}")))?,
    #[cfg(feature = "quic-mtls")]
    NodeObjStore::RemotePeer(client) => client
      .query_cluster_identity()
      .await
      .map_err(|err| Error::Server(format!("remote cluster_identity failed: {err}")))?,
  };
  id.filter(|v| *v != [0; 16]).ok_or_else(|| {
    Error::Server(String::from(
      "object store reported missing or zero cluster_identity",
    ))
  })
}

async fn resolve_or_init_dataset_gen(obj_store: &NodeObjStore) -> Result<([u8; 16], u64)> {
  let key = ObjKey::parse(DATASET_GEN_KEY)
    .map_err(|err| Error::Server(format!("invalid dataset generation key: {err}")))?;
  let mut backoff =
    ExpBackoff::from_duration(DATASET_GEN_RETRY_INIT, DATASET_GEN_RETRY_MAX).state();
  for attempt in 0..DATASET_GEN_MAX_ATTEMPTS {
    let can_retry = attempt + 1 < DATASET_GEN_MAX_ATTEMPTS;
    match obj_store.get(&key).await {
      Ok(obj) => return decode_dataset_gen(&obj.data),
      Err(ObjErr::NotFound) => {
        let history_id = fresh_history_id()?;
        let payload = encode_dataset_gen(history_id, 1);
        match obj_store.put(&key, &payload, PutCond::if_absent()).await {
          Ok(_) => return Ok((history_id, 1)),
          Err(ref err) if err.is_transient_conflict() => match obj_store.get(&key).await {
            Ok(obj) => return decode_dataset_gen(&obj.data),
            Err(ref e)
              if can_retry && (matches!(e, ObjErr::NotFound) || e.is_transient_conflict()) => {}
            Err(e) => {
              return Err(Error::Server(format!(
                "failed to resolve {DATASET_GEN_KEY}: {e}"
              )));
            }
          },
          Err(err) => {
            return Err(Error::Server(format!(
              "failed to persist {DATASET_GEN_KEY}: {err}"
            )));
          }
        }
      }
      Err(ref err) if can_retry && err.is_transient_conflict() => {}
      Err(err) => {
        return Err(Error::Server(format!(
          "failed to resolve {DATASET_GEN_KEY}: {err}"
        )));
      }
    }
    if can_retry {
      sleep(backoff.next_equal_jitter()).await;
    }
  }
  Err(Error::Server(format!(
    "failed to resolve {DATASET_GEN_KEY} after concurrent retries"
  )))
}

type BoxOpenCacheFut<'a> = Pin<
  Box<dyn Future<Output = Result<(HybridCache<PlatDriver, HybridAdmit>, ListenerHandle)>> + 'a>,
>;

/// Opens a core's [`RegionCache`] + [`HybridCache`] and spawns its control handle.
pub(super) fn open_core_hybrid_cache<'a>(
  open: HybridCacheOpenCfg<'a>,
  obj_store: NodeObjStore,
  ctrl_rx: MAsyncRx<mpmc::Ring<CoreCacheCtrlCmd>>,
  stop: &'a Shutdown,
) -> BoxOpenCacheFut<'a> {
  Box::pin(async move {
    let sub = open.sub;
    if let Err(msg) = sub.validate_for_plan(&open.plan) {
      return Err(Error::Invalid(msg));
    }
    if open.plan.dram_cap < MIN_PER_CORE_DRAM_BYTE as usize
      || check_region_cnt(open.plan.region_cnt).is_err()
      || open.plan.region_byte < MIN_REGION_BYTE
      || sub.block_cache_byte == 0
    {
      return Err(Error::Invalid("invalid hybrid cache capacity".into()));
    }
    let admit = TinyLfuAdmit::new(sub.expected_block_cnt);
    let block_cache_byte = sub
      .block_cache_byte
      .saturating_sub(admit.memory_bytes().saturating_sub(sub.admit_byte));
    if block_cache_byte == 0 {
      return Err(Error::Invalid("admission exceeds cache DRAM budget".into()));
    }
    if open.core_idx == 0 {
      log::info!(
        "KV cache sub-budget: {sub:?} block_cache_byte={block_cache_byte} extra_resident_byte={} daily_write_byte={}",
        sub.extra_resident_byte(),
        sub.daily_write_byte()
      );
    }
    if stop.hit() {
      return Err(Error::Stopped);
    }
    let Either::Right(id_res) = select(stop.wait(), async {
      let (cid, (hid, gen_num)) = (
        resolve_cluster_id(&obj_store).await?,
        resolve_or_init_dataset_gen(&obj_store).await?,
      );
      DatasetIdentity::new(cid, hid, gen_num)
        .ok_or_else(|| Error::Server("resolved invalid zero dataset cache identity".into()))
    })
    .await
    else {
      return Err(Error::Stopped);
    };
    let region_cfg = RegionCfg::new(
      open.base_dir.join(format!("cache-core-{}", open.core_idx)),
      open.plan.region_cnt,
      open.plan.region_byte,
    )
    .with_dataset_id(id_res?)
    // Explicitly pin Safe recovery so corrupt cache regions truncate/quarantine instead of blocking boot.
    .with_recover_mode(RecoverMode::Safe)
    .with_direct(true)
    .with_write_buf_byte(sub.write_buf_byte)
    .with_fixed_buf_pool(sub.fixed_buf_slot_cnt, sub.fixed_buf_block_byte)
    .with_recover_window_byte(sub.recover_window_byte);
    let cache_cfg = HybridCfg::new(block_cache_byte)
      .with_write_queue_bounds(sub.write_queue_item_cnt, sub.write_queue_byte)
      .with_write_throttle(sub.write_rate_bps, sub.write_burst_byte);
    let Either::Right(cache_res) = select(
      stop.wait(),
      open_hybrid_cache(
        current_driver(),
        region_cfg,
        cache_cfg,
        HybridAdmit::from(admit),
      ),
    )
    .await
    else {
      return Err(Error::Stopped);
    };
    let cache =
      cache_res.map_err(|err| Error::Server(format!("hybrid cache open failed: {err}")))?;
    let ctrl_handle = match spawn_core_cache_ctrl_loop_inner(
      cache.clone(),
      ctrl_rx,
      Some(block_cache_byte),
      stop,
    ) {
      Ok(handle) => handle,
      Err(err) => {
        let _ = cache.close().await;
        return Err(err);
      }
    };
    Ok((cache, ctrl_handle))
  })
}

pub(super) struct CacheDrainHandles {
  pub(super) cache: HybridCache<PlatDriver, HybridAdmit>,
  pub(super) stop: Shutdown,
  pub(super) ctrl_h: ListenerHandle,
  pub(super) mailbox_h: Option<ListenerHandle>,
  pub(super) lease_h: ListenerHandle,
  pub(super) compact_h: Option<ListenerHandle>,
  pub(super) safepoint_h: Rc<DeferredHandle>,
  pub(super) rpc_h: Option<ListenerHandle>,
}

/// Deferred task handle installed after the KV routing client exists.
pub(super) struct DeferredHandle {
  slot: RefCell<Option<ListenerHandle>>,
  wake: Notify,
  pending: bool,
}

impl DeferredHandle {
  /// Creates an empty slot awaiting one task installation.
  #[cfg(feature = "role-kv")]
  pub(super) fn new() -> Rc<Self> {
    Rc::new(Self {
      slot: RefCell::new(None),
      wake: Notify::new(),
      pending: true,
    })
  }

  /// Creates a slot for a path that will never spawn the deferred task.
  pub(super) fn ready() -> Rc<Self> {
    Rc::new(Self {
      slot: RefCell::new(None),
      wake: Notify::new(),
      pending: false,
    })
  }

  /// Installs the spawned task and wakes any drain waiter.
  #[cfg(feature = "role-kv")]
  pub(super) fn install(&self, handle: ListenerHandle) {
    *self.slot.borrow_mut() = Some(handle);
    self.wake.notify_one();
  }

  /// Waits until the task is installed or shutdown is already latched.
  async fn take(&self, stop: &Shutdown) -> Option<ListenerHandle> {
    if !self.pending {
      return None;
    }
    loop {
      if let Some(handle) = self.slot.borrow_mut().take() {
        return Some(handle);
      }
      if stop.hit() {
        return None;
      }
      match select(stop.wait(), self.wake.notified()).await {
        Either::Left(()) => return None,
        Either::Right(()) => {}
      }
    }
  }
}

/// Flushes and closes [`RegionCache`] only after RPC, mailbox, lease, compaction, and ctrl loops exit.
///
/// Concurrently monitors every required service task without aborting graceful
/// shutdown drains: the first failure or unexpected pre-shutdown exit triggers
/// `stop` immediately so sibling tasks drain before the sole cache close runs,
/// and propagates the first error.
pub(super) fn spawn_cache_shutdown_drain(drain: CacheDrainHandles) -> Result<ListenerHandle> {
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let CacheDrainHandles {
        cache,
        stop,
        ctrl_h,
        mailbox_h,
        lease_h,
        compact_h,
        safepoint_h,
        rpc_h,
      } = drain;
      let mut task_li: Vec<(&'static str, ListenerHandle)> = [
        rpc_h.map(|h| ("kv_rpc", h)),
        mailbox_h.map(|h| ("kv_mailbox", h)),
        Some(("kv_lease", lease_h)),
        compact_h.map(|h| ("kv_compact", h)),
        Some(("kv_cache_ctrl", ctrl_h)),
      ]
      .into_iter()
      .flatten()
      .collect();
      let mut safepoint_fut = Box::pin(safepoint_h.take(&stop));
      let mut safepoint_done = false;
      let mut first_err: Option<Error> = None;
      poll_fn(|cx| {
        if !safepoint_done && let Poll::Ready(handle) = safepoint_fut.as_mut().poll(cx) {
          safepoint_done = true;
          if let Some(handle) = handle {
            task_li.push(("kv_safepoint", handle));
          }
        }
        let mut idx = 0;
        while idx < task_li.len() {
          match Pin::new(&mut task_li[idx].1).poll(cx) {
            Poll::Ready(outcome) => {
              let (label, _) = task_li.swap_remove(idx);
              let task_err = match outcome {
                Ok(Ok(())) if stop.hit() => None,
                Ok(Ok(())) => Some(Error::Server(format!(
                  "required KV service task `{label}` exited unexpectedly before shutdown"
                ))),
                Ok(Err(err)) => Some(err),
                Err(err) => Some(Error::Server(format!(
                  "required KV service task `{label}` failed: {err}"
                ))),
              };
              if let Some(err) = task_err {
                first_err.get_or_insert(err);
                stop.trigger();
              }
            }
            Poll::Pending => idx += 1,
          }
        }
        if task_li.is_empty() && safepoint_done {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;

      let close_res = cache.close().await;
      if let Some(err) = first_err {
        if let Err(close_err) = close_res {
          log::warn!("hybrid cache shutdown close failed after service error: {close_err}");
        }
        return Err(err);
      }
      if let Err(close_err) = close_res {
        return Err(Error::Server(format!(
          "hybrid cache shutdown close failed: {close_err}"
        )));
      }
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn cache shutdown drain: {err}")))
}
