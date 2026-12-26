//! Per-core KV cache memory/disk budget planning and live control (`IF185` + `SY1_33`).

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
use core::ffi::{c_char, c_int};
use core::{result::Result as CoreResult, time::Duration};
#[cfg(not(target_os = "linux"))]
use std::env;
#[cfg(target_os = "linux")]
use std::fs;
use std::path::Path;
#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
use std::{ffi::CString, os::unix::ffi::OsStrExt};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, TinyLfuAdmission, open_region_cache};
use anydb_net::Shutdown;
use anydb_spi_obj::ObjStore;
use hio::{Either, PlatDriver, current_driver, select, try_spawn_local_in};
use hio_cache::{AdmissionPicker, CacheStats, HybridCfg, RegionCfg};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_exec::timeout;
use serde::{Deserialize, Serialize};

use super::super::{
  admin_uds::register_local_cache_ctrl, bootstrap::ListenerHandle, obj_adapter::NodeObjStore,
  sched::BACKGROUND_GROUP,
};
use crate::error::{Error, Result};

/// Default fixed-size region file count per KV worker core (`SY1_33`).
pub const DEFAULT_CACHE_REGION_CNT: usize = 4;

const MIN_CACHE_REGION_CNT: usize = 2;
const MAX_CACHE_REGION_CNT: usize = 1024;
const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;
const ZONE_ALIGN_BYTE: u64 = 64 * 1024;
const MIN_PER_CORE_DRAM_BYTE: u64 = 4 * MIB;
const MIN_PER_CORE_DISK_BYTE: u64 = 4 * MIB;
const MAX_PER_CORE_DRAM_BYTE: u64 = 2 * GIB;
const MAX_PER_CORE_DISK_BYTE: u64 = 512 * MIB;
const MIN_REGION_BYTE: u64 = 2 * ZONE_ALIGN_BYTE;
const DEFAULT_CACHE_WRITE_BPS: u64 = 128 * 1024 * 1024;
const DEFAULT_CACHE_WRITE_BURST_BYTE: u64 = 16 * 1024 * 1024;
const TYPICAL_SST_BLOCK_BYTE: u64 = 8 * 1024;
const MIN_EXPECTED_BLOCKS: u64 = 256;
const CACHE_CTRL_TIMEOUT: Duration = Duration::from_secs(2);

/// Per-core KV cache budget computed once during startup planning (`IF185` + `SY1_33`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheBudgetPlan {
  /// Per-core `S3Fifo` DRAM limit in bytes.
  pub dram_cap: usize,
  /// Fixed-size disk region file count per core.
  pub region_cnt: usize,
  /// Aligned byte capacity per disk region file (`region_byte * region_cnt == disk_total_cap`).
  pub region_byte: u64,
}

impl CacheBudgetPlan {
  /// Total per-core NVMe cache disk capacity (`region_byte * region_cnt`).
  #[must_use]
  pub const fn disk_total_cap(&self) -> u64 {
    self.region_byte.saturating_mul(self.region_cnt as u64)
  }
}

#[cfg(target_os = "linux")]
pub(super) fn probe_host_mem_bytes() -> Option<u64> {
  let raw = fs::read_to_string("/proc/meminfo").ok()?;
  let (mut avail_kb, mut total_kb) = (None, None);
  for line in raw.lines() {
    if let Some(rest) = line.strip_prefix("MemAvailable:") {
      avail_kb = rest.split_whitespace().next()?.parse::<u64>().ok();
      break;
    }
    if total_kb.is_none()
      && let Some(rest) = line.strip_prefix("MemTotal:")
    {
      total_kb = rest.split_whitespace().next()?.parse::<u64>().ok();
    }
  }
  avail_kb.or(total_kb).map(|kb| kb.saturating_mul(1024))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn probe_host_mem_bytes() -> Option<u64> {
  env::var("ANYDB_HOST_MEM_BYTES")
    .ok()
    .and_then(|raw| raw.trim().parse::<u64>().ok())
    .or(Some(1024 * 1024 * 1024))
}

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
#[repr(C)]
struct Statvfs64 {
  f_bsize: u64,
  f_frsize: u64,
  f_blocks: u64,
  f_bfree: u64,
  f_bavail: u64,
  _rest: [u64; 11],
}

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
unsafe extern "C" {
  fn statvfs(path: *const c_char, buf: *mut Statvfs64) -> c_int;
}

/// Probes unprivileged available filesystem bytes for `dir` or its nearest existing ancestor.
#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
#[must_use]
pub fn probe_dir_avail_bytes(dir: &Path) -> Option<u64> {
  let target = match dir
    .ancestors()
    .find(|cand| !cand.as_os_str().is_empty() && cand.exists())
  {
    Some(existing) => existing,
    None => Path::new("/"),
  };
  let c_path = CString::new(target.as_os_str().as_bytes()).ok()?;
  let mut stat = Statvfs64 {
    f_bsize: 0,
    f_frsize: 0,
    f_blocks: 0,
    f_bfree: 0,
    f_bavail: 0,
    _rest: [0; 11],
  };
  // SAFETY: `c_path` is a NUL-terminated path and `stat` is a valid zero-initialized
  // output buffer at least as large as 64-bit Linux `struct statvfs`.
  let rc = unsafe { statvfs(c_path.as_ptr(), &raw mut stat) };
  if rc != 0 {
    return None;
  }
  let blk_sz = if stat.f_frsize > 0 {
    stat.f_frsize
  } else {
    stat.f_bsize
  };
  Some(blk_sz.saturating_mul(stat.f_bavail))
}

/// Probes unprivileged available filesystem bytes for `dir` on non-64-bit-Linux targets.
#[cfg(not(all(target_os = "linux", target_pointer_width = "64")))]
#[must_use]
pub fn probe_dir_avail_bytes(_dir: &Path) -> Option<u64> {
  None
}

/// Computes bounded per-core cache DRAM and region budget using [`DEFAULT_CACHE_REGION_CNT`] (`IF185` + `SY1_33`).
pub fn plan_cache_budget(
  total_cores: usize,
  avail_bytes: Option<u64>,
) -> CoreResult<CacheBudgetPlan, String> {
  plan_cache_budget_with_regions(total_cores, avail_bytes, DEFAULT_CACHE_REGION_CNT, None)
}

/// Computes bounded per-core cache DRAM and per-region disk budget for explicit `region_cnt` (`SY1_33`).
pub fn plan_cache_budget_with_regions(
  total_cores: usize,
  avail_mem_bytes: Option<u64>,
  region_cnt: usize,
  dir_avail_bytes: Option<u64>,
) -> CoreResult<CacheBudgetPlan, String> {
  if !(MIN_CACHE_REGION_CNT..=MAX_CACHE_REGION_CNT).contains(&region_cnt) {
    return Err(format!(
      "KV disk cache region_cnt ({region_cnt}) must be in {MIN_CACHE_REGION_CNT}..={MAX_CACHE_REGION_CNT}"
    ));
  }
  let Some(bytes) = avail_mem_bytes else {
    return Err(String::from(
      "host available memory probe failed; refusing to expand KV cache budget silently",
    ));
  };
  let cores = u64::try_from(total_cores.max(1)).unwrap_or(u64::MAX);
  let total_budget = bytes / 4;
  let per_core = total_budget / cores;
  if per_core < MIN_PER_CORE_DRAM_BYTE {
    return Err(format!(
      "available host memory ({bytes} B) yields {per_core} B per core across {cores} cores, below minimum KV cache budget ({MIN_PER_CORE_DRAM_BYTE} B)"
    ));
  }
  let dram_u64 = per_core.min(MAX_PER_CORE_DRAM_BYTE);
  let dram_cap = usize::try_from(dram_u64)
    .map_err(|_| String::from("per-core KV cache DRAM budget overflows usize"))?;
  let disk_total_cap = dram_u64.clamp(MIN_PER_CORE_DISK_BYTE, MAX_PER_CORE_DISK_BYTE);
  let region_cnt_u64 = u64::try_from(region_cnt).unwrap_or(u64::MAX);
  let region_byte = ((disk_total_cap / region_cnt_u64) / ZONE_ALIGN_BYTE) * ZONE_ALIGN_BYTE;
  let plan = CacheBudgetPlan {
    dram_cap,
    region_cnt,
    region_byte,
  };
  match dir_avail_bytes {
    Some(avail_disk) => clamp_budget_with_avail_disk(plan, total_cores, avail_disk),
    None => Ok(plan),
  }
}

/// Clamps per-core disk cache budget against `avail_disk_bytes` across `total_cores` (`SY1_33`).
pub fn clamp_budget_with_avail_disk(
  plan: CacheBudgetPlan,
  total_cores: usize,
  avail_disk_bytes: u64,
) -> CoreResult<CacheBudgetPlan, String> {
  if !(MIN_CACHE_REGION_CNT..=MAX_CACHE_REGION_CNT).contains(&plan.region_cnt) {
    return Err(format!(
      "KV disk cache region_cnt ({}) must be in {MIN_CACHE_REGION_CNT}..={MAX_CACHE_REGION_CNT}",
      plan.region_cnt
    ));
  }
  let cores = u64::try_from(total_cores.max(1)).unwrap_or(u64::MAX);
  let region_cnt_u64 = u64::try_from(plan.region_cnt).unwrap_or(u64::MAX);
  // Reserve 75% of free filesystem space for WAL, SST, PG, and OS headroom.
  let node_disk_cap = avail_disk_bytes / 4;
  let per_core_cap = node_disk_cap / cores;
  let capped_disk = plan.disk_total_cap().min(per_core_cap);
  let region_byte = ((capped_disk / region_cnt_u64) / ZONE_ALIGN_BYTE) * ZONE_ALIGN_BYTE;
  if region_byte < MIN_REGION_BYTE {
    let min_total = MIN_REGION_BYTE.saturating_mul(region_cnt_u64);
    return Err(format!(
      "data_dir available space ({avail_disk_bytes} B) yields {per_core_cap} B per core across {cores} cores, below minimum KV disk cache budget ({min_total} B)"
    ));
  }
  Ok(CacheBudgetPlan {
    dram_cap: plan.dram_cap,
    region_cnt: plan.region_cnt,
    region_byte,
  })
}

/// Clamps per-core disk cache budget against the filesystem hosting `dir` (`SY1_33`).
pub fn clamp_budget_for_dir(
  plan: CacheBudgetPlan,
  total_cores: usize,
  dir: &Path,
) -> CoreResult<CacheBudgetPlan, String> {
  match probe_dir_avail_bytes(dir) {
    Some(avail_disk) => clamp_budget_with_avail_disk(plan, total_cores, avail_disk),
    None => Ok(plan),
  }
}

/// Per-core cache snapshot forwarded over `hio_chan` to management handlers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreCacheSnapshot {
  /// Live `HybridCache` counters and memory footprint.
  pub stats: CacheStats,
  /// Live valid bytes resident in `RegionCache`.
  pub disk_live_bytes: u64,
}

/// Aggregated hybrid cache metrics exposed through node management (`SY1_33`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeCacheStats {
  /// Number of active KV worker cores sampled.
  pub core_cnt: usize,
  /// Total lookup requests issued.
  pub req_cnt: u64,
  /// Total requested bytes across all lookups.
  pub req_bytes: u64,
  /// Total bytes served from memory, queue, or NVMe cache.
  pub hit_bytes: u64,
  /// Lookup hits observed by `BlockCache` callers.
  pub hits: u64,
  /// Lookup misses observed by `BlockCache` callers.
  pub misses: u64,
  /// Requests satisfied from `S3Fifo` memory cache.
  pub mem_hit: u64,
  /// Requests satisfied from pending async NVMe write queue.
  pub queue_hit: u64,
  /// Requests satisfied from local NVMe `RegionCache`.
  pub disk_hit: u64,
  /// Concurrent same-key misses coalesced onto an active fetch.
  pub coalesced_hit: u64,
  /// Exact byte-range fetches sent to `ObjStore`.
  pub obj_fetch: u64,
  /// Direct `put` or bypass rejections across admission/policy layers.
  pub admit_reject_cnt: u64,
  /// Requests that bypassed cache insertion (`CacheHint::LowBypass`).
  pub bypass_cnt: u64,
  /// Blocks queued onto the bounded async NVMe write queue.
  pub write_queued: u64,
  /// Queued blocks flushed to NVMe `RegionCache` batches.
  pub write_flushed: u64,
  /// Total payload bytes written to `RegionCache`.
  pub disk_write_bytes: u64,
  /// Blocks dropped because the async NVMe write queue was full.
  pub write_dropped: u64,
  /// Blocks skipped due to write bandwidth throttling.
  pub write_throttled: u64,
  /// Blocks rejected by `TinyLfuAdmission`.
  pub write_rejected: u64,
  /// Queued blocks or flushes that returned an I/O error.
  pub write_failed: u64,
  /// Entries evicted from `S3Fifo` memory cache.
  pub mem_evicted: u64,
  /// Checksum or frame corruptions detected in `RegionCache`.
  pub corrupt_cnt: u64,
  /// Current resident bytes across `S3Fifo` memory caches.
  pub mem_byte: u64,
  /// Current live bytes across `RegionCache` instances.
  pub disk_live_bytes: u64,
  /// Fraction of requests satisfied from cache (`0.0..=1.0`).
  pub hit_rate: f64,
  /// Fraction of requested bytes served from cache (`0.0..=1.0`).
  pub byte_hit_rate: f64,
  /// Ratio of NVMe cache write bytes to requested bytes.
  pub write_amplification: f64,
}

impl NodeCacheStats {
  /// Aggregates per-core snapshots into a unified node cache report.
  #[must_use]
  pub fn from_snapshots(snap_li: &[CoreCacheSnapshot]) -> Self {
    let mut agg = CacheStats::default();
    let mut disk_live_bytes = 0_u64;
    for snap in snap_li {
      let s = &snap.stats;
      agg.req_cnt = agg.req_cnt.saturating_add(s.req_cnt);
      agg.req_bytes = agg.req_bytes.saturating_add(s.req_bytes);
      agg.hit_bytes = agg.hit_bytes.saturating_add(s.hit_bytes);
      agg.mem_hit = agg.mem_hit.saturating_add(s.mem_hit);
      agg.queue_hit = agg.queue_hit.saturating_add(s.queue_hit);
      agg.disk_hit = agg.disk_hit.saturating_add(s.disk_hit);
      agg.hits = agg.hits.saturating_add(s.hits);
      agg.misses = agg.misses.saturating_add(s.misses);
      agg.admit_reject_cnt = agg.admit_reject_cnt.saturating_add(s.admit_reject_cnt);
      agg.obj_fetch = agg.obj_fetch.saturating_add(s.obj_fetch);
      agg.coalesced_hit = agg.coalesced_hit.saturating_add(s.coalesced_hit);
      agg.bypass_cnt = agg.bypass_cnt.saturating_add(s.bypass_cnt);
      agg.write_queued = agg.write_queued.saturating_add(s.write_queued);
      agg.write_flushed = agg.write_flushed.saturating_add(s.write_flushed);
      agg.disk_write_bytes = agg.disk_write_bytes.saturating_add(s.disk_write_bytes);
      agg.write_failed = agg.write_failed.saturating_add(s.write_failed);
      agg.write_dropped = agg.write_dropped.saturating_add(s.write_dropped);
      agg.write_throttled = agg.write_throttled.saturating_add(s.write_throttled);
      agg.write_rejected = agg.write_rejected.saturating_add(s.write_rejected);
      agg.mem_evicted = agg.mem_evicted.saturating_add(s.mem_evicted);
      agg.mem_byte = agg.mem_byte.saturating_add(s.mem_byte);
      agg.corrupt_cnt = agg.corrupt_cnt.saturating_add(s.corrupt_cnt);
      disk_live_bytes = disk_live_bytes.saturating_add(snap.disk_live_bytes);
    }
    Self {
      core_cnt: snap_li.len(),
      req_cnt: agg.req_cnt,
      req_bytes: agg.req_bytes,
      hit_bytes: agg.hit_bytes,
      hits: agg.hits,
      misses: agg.misses,
      mem_hit: agg.mem_hit,
      queue_hit: agg.queue_hit,
      disk_hit: agg.disk_hit,
      coalesced_hit: agg.coalesced_hit,
      obj_fetch: agg.obj_fetch,
      admit_reject_cnt: agg.admit_reject_cnt,
      bypass_cnt: agg.bypass_cnt,
      write_queued: agg.write_queued,
      write_flushed: agg.write_flushed,
      disk_write_bytes: agg.disk_write_bytes,
      write_dropped: agg.write_dropped,
      write_throttled: agg.write_throttled,
      write_rejected: agg.write_rejected,
      write_failed: agg.write_failed,
      mem_evicted: agg.mem_evicted,
      corrupt_cnt: agg.corrupt_cnt,
      mem_byte: agg.mem_byte,
      disk_live_bytes,
      hit_rate: agg.hit_rate(),
      byte_hit_rate: agg.byte_hit_rate(),
      write_amplification: agg.write_amplification(),
    }
  }
}

/// Control message sent to a worker core's `!Send` hybrid cache actor (`SY1_33`).
pub enum CoreCacheCtrlCmd {
  /// Reads a live metrics snapshot from the core's `HybridCache`.
  Stats {
    reply: MAsyncTx<mpmc::One<CoreCacheSnapshot>>,
  },
  /// Dynamically resizes the core's `S3Fifo` memory ceiling and returns updated stats.
  SetMemMaxByte {
    max_byte: usize,
    reply: MAsyncTx<mpmc::One<CoreCacheSnapshot>>,
  },
}

/// Shared cross-core control handle querying stats and resizing `HybridCache` budgets (`SY1_33`).
#[derive(Clone)]
pub struct NodeCacheCtrl {
  tx_li: Vec<MAsyncTx<mpmc::Ring<CoreCacheCtrlCmd>>>,
}

impl NodeCacheCtrl {
  pub(crate) fn new(tx_li: Vec<MAsyncTx<mpmc::Ring<CoreCacheCtrlCmd>>>) -> Self {
    Self { tx_li }
  }

  /// Collects and aggregates live cache statistics across all worker cores.
  pub async fn cache_stats(&self) -> Result<NodeCacheStats> {
    let mut snap_li = Vec::with_capacity(self.tx_li.len());
    for tx in &self.tx_li {
      let (reply, rx) = mpmc::one_async();
      timeout(
        CACHE_CTRL_TIMEOUT,
        tx.send(CoreCacheCtrlCmd::Stats { reply }),
      )
      .await
      .map_err(|err| Error::Server(format!("cache stats send timed out: {err}")))?
      .map_err(|_| Error::Server(String::from("cache stats receiver closed")))?;
      let snap = timeout(CACHE_CTRL_TIMEOUT, rx.recv())
        .await
        .map_err(|err| Error::Server(format!("cache stats recv timed out: {err}")))?
        .map_err(|_| Error::Server(String::from("cache stats reply channel closed")))?;
      snap_li.push(snap);
    }
    Ok(NodeCacheStats::from_snapshots(&snap_li))
  }

  /// Sets the per-core `S3Fifo` memory budget across all worker cores without restart.
  pub async fn set_mem_max_byte(&self, max_byte: usize) -> Result<NodeCacheStats> {
    let mut snap_li = Vec::with_capacity(self.tx_li.len());
    for tx in &self.tx_li {
      let (reply, rx) = mpmc::one_async();
      timeout(
        CACHE_CTRL_TIMEOUT,
        tx.send(CoreCacheCtrlCmd::SetMemMaxByte { max_byte, reply }),
      )
      .await
      .map_err(|err| Error::Server(format!("cache resize send timed out: {err}")))?
      .map_err(|_| Error::Server(String::from("cache resize receiver closed")))?;
      let snap = timeout(CACHE_CTRL_TIMEOUT, rx.recv())
        .await
        .map_err(|err| Error::Server(format!("cache resize recv timed out: {err}")))?
        .map_err(|_| Error::Server(String::from("cache resize reply channel closed")))?;
      snap_li.push(snap);
    }
    Ok(NodeCacheStats::from_snapshots(&snap_li))
  }
}

/// Spawns the per-core hybrid cache metrics and resize control loop (`SY1_33`).
pub fn spawn_core_cache_ctrl_loop<O: ObjStore + 'static, A: AdmissionPicker + 'static>(
  cache: HybridCache<O, PlatDriver, A>,
  rx: MAsyncRx<mpmc::Ring<CoreCacheCtrlCmd>>,
  admin_ctrl: Option<NodeCacheCtrl>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let stop_wait = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _admin_guard = admin_ctrl.map(register_local_cache_ctrl);
    loop {
      match select(stop_wait.wait(), rx.recv()).await {
        Either::Left(()) | Either::Right(Err(_)) => break,
        Either::Right(Ok(cmd)) => match cmd {
          CoreCacheCtrlCmd::Stats { reply } => {
            let snap = CoreCacheSnapshot {
              stats: cache.stats(),
              disk_live_bytes: cache.disk().live_bytes(),
            };
            let _ = reply.try_send(snap);
          }
          CoreCacheCtrlCmd::SetMemMaxByte { max_byte, reply } => {
            cache.set_mem_max_byte(max_byte);
            let snap = CoreCacheSnapshot {
              stats: cache.stats(),
              disk_live_bytes: cache.disk().live_bytes(),
            };
            let _ = reply.try_send(snap);
          }
        },
      }
    }
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn cache control loop: {err}")))
}

pub(super) struct HybridCacheOpenCfg<'a> {
  pub(super) base_dir: &'a Path,
  pub(super) core_idx: usize,
  pub(super) plan: CacheBudgetPlan,
  pub(super) admin_ctrl: Option<NodeCacheCtrl>,
}

/// Opens a core's [`RegionCache`] + [`HybridCache`] and spawns its control handle.
pub(super) async fn open_core_hybrid_cache(
  open: HybridCacheOpenCfg<'_>,
  obj_store: NodeObjStore,
  ctrl_rx: MAsyncRx<mpmc::Ring<CoreCacheCtrlCmd>>,
  stop: &Shutdown,
) -> Result<(
  HybridCache<NodeObjStore, PlatDriver, HybridAdmit>,
  ListenerHandle,
)> {
  let HybridCacheOpenCfg {
    base_dir,
    core_idx,
    plan,
    admin_ctrl,
  } = open;
  let mut region_cfg = RegionCfg::new(
    base_dir.join(format!("cache-core-{core_idx}")),
    plan.region_cnt,
    plan.region_byte,
  );
  region_cfg.direct = true;
  region_cfg.fixed_buf_slots = 64;
  let region = open_region_cache(current_driver(), region_cfg)
    .await
    .map_err(|err| Error::Server(format!("region cache open failed: {err}")))?;
  let expected_blocks =
    usize::try_from((plan.disk_total_cap() / TYPICAL_SST_BLOCK_BYTE).max(MIN_EXPECTED_BLOCKS))
      .unwrap_or(usize::MAX);
  let cache = HybridCache::try_with_cfg(
    HybridCfg::new(plan.dram_cap)
      .with_write_throttle(DEFAULT_CACHE_WRITE_BPS, DEFAULT_CACHE_WRITE_BURST_BYTE),
    region,
    obj_store,
    HybridAdmit::from(TinyLfuAdmission::new(expected_blocks)),
  )
  .map_err(|err| Error::Server(format!("hybrid cache init failed: {err}")))?;
  let ctrl_handle = spawn_core_cache_ctrl_loop(cache.clone(), ctrl_rx, admin_ctrl, stop)?;
  Ok((cache, ctrl_handle))
}

pub(super) struct CacheDrainHandles {
  pub(super) cache: HybridCache<NodeObjStore, PlatDriver, HybridAdmit>,
  pub(super) ctrl_h: ListenerHandle,
  pub(super) mailbox_h: Option<ListenerHandle>,
  pub(super) lease_h: ListenerHandle,
  pub(super) compact_h: Option<ListenerHandle>,
  pub(super) rpc_h: Option<ListenerHandle>,
}

/// Flushes and closes [`RegionCache`] only after RPC, mailbox, lease, compaction, and ctrl loops exit.
pub(super) fn spawn_cache_shutdown_drain(drain: CacheDrainHandles) -> Result<ListenerHandle> {
  let CacheDrainHandles {
    cache,
    ctrl_h,
    mailbox_h,
    lease_h,
    compact_h,
    rpc_h,
  } = drain;
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    if let Some(h) = rpc_h {
      let _ = h.await;
    }
    if let Some(h) = mailbox_h {
      let _ = h.await;
    }
    let _ = lease_h.await;
    if let Some(h) = compact_h {
      let _ = h.await;
    }
    let _ = ctrl_h.await;
    if let Err(err) = cache.close().await {
      log::warn!("hybrid cache shutdown close failed: {err}");
    }
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn cache shutdown drain: {err}")))
}
