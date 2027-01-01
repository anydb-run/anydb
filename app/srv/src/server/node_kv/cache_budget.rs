//! Per-core KV cache memory/disk budget planning and live control (`IF185` + `SY1_33`).

use core::{result::Result as CoreResult, time::Duration};
use std::{
  env, fs,
  io::{Error as IoError, ErrorKind},
  path::Path,
};
#[cfg(unix)]
use std::{ffi::CString, mem::MaybeUninit, os::unix::ffi::OsStrExt};

use anydb_cache_hybrid::HybridCache;
use anydb_net::Shutdown;
use hio::PlatDriver;
use hio_cache::{AdmissionPicker, CacheStats};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_exec::{Either, cold_pin, select, timeout, try_spawn_local_in};
use serde::{Deserialize, Serialize};

use super::super::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP};
use crate::error::{Error, Result};

/// Default fixed-size region file count per KV worker core (`SY1_33`).
pub const DEFAULT_CACHE_REGION_CNT: usize = 4;
const MIN_CACHE_REGION_CNT: usize = 2;
const MAX_CACHE_REGION_CNT: usize = 1024;
const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;
const ZONE_ALIGN_BYTE: u64 = 64 * 1024;
pub(super) const MIN_PER_CORE_DRAM_BYTE: u64 = 4 * MIB;
const MIN_PER_CORE_DISK_BYTE: u64 = 4 * MIB;
const MAX_PER_CORE_DRAM_BYTE: u64 = 2 * GIB;
const MAX_PER_CORE_DISK_BYTE: u64 = 512 * MIB;
pub(super) const MIN_REGION_BYTE: u64 = 2 * ZONE_ALIGN_BYTE;
const DEFAULT_CACHE_WRITE_BPS: u64 = 128 * 1024 * 1024;
const DEFAULT_CACHE_WRITE_BURST_BYTE: u64 = 16 * 1024 * 1024;
const TYPICAL_SST_BLOCK_BYTE: u64 = 8 * 1024;
const MIN_EXPECTED_BLOCKS: u64 = 256;
const CACHE_CTRL_TIMEOUT: Duration = Duration::from_secs(2);
const DISK_PROBE_UNAVAILABLE: &str =
  "data_dir disk capacity probe failed or unavailable; refusing unclamped KV cache plan";

/// Per-core KV cache budget computed once during startup planning (`IF185` + `SY1_33`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheBudgetPlan {
  /// Total steady-state resident payload budget per core.
  pub dram_cap: usize,
  /// Fixed-size disk region file count per core.
  pub region_cnt: usize,
  /// Aligned byte capacity per disk region file (`region_byte * region_cnt == disk_total_cap`).
  pub region_byte: u64,
}

/// Disjoint resident payload grants; recovery scratch is disclosed separately.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheSubBudget {
  pub wal_cache_byte: usize,
  pub fixed_buf_slot_cnt: usize,
  pub fixed_buf_block_byte: usize,
  pub fixed_buf_byte: usize,
  pub write_buf_byte: usize,
  pub index_byte: usize,
  pub admit_byte: usize,
  pub write_queue_byte: usize,
  pub write_queue_item_cnt: usize,
  pub block_cache_byte: usize,
  pub expected_block_cnt: usize,
  pub recover_window_byte: usize,
  pub write_rate_bps: u64,
  pub write_burst_byte: u64,
}

impl CacheSubBudget {
  /// Total steady-state payload charged against the per-core DRAM grant.
  #[must_use]
  pub fn payload_total_byte(&self) -> usize {
    let fixed = self
      .wal_cache_byte
      .saturating_add(self.fixed_buf_byte)
      .saturating_add(self.write_buf_byte);
    let meta = self
      .index_byte
      .saturating_add(self.admit_byte)
      .saturating_add(self.write_queue_byte);
    fixed
      .saturating_add(meta)
      .saturating_add(self.block_cache_byte)
  }

  /// Validates internal consistency and that the payload fits the probed per-core grant.
  pub fn validate_for_plan(&self, plan: &CacheBudgetPlan) -> CoreResult<(), String> {
    if plan.dram_cap == 0 || plan.region_cnt == 0 || plan.region_byte == 0 {
      return Err(String::from(
        "KV cache plan requires positive DRAM and region capacity",
      ));
    }
    let fixed = self
      .fixed_buf_slot_cnt
      .checked_mul(self.fixed_buf_block_byte)
      .ok_or_else(|| String::from("KV cache fixed buffer bytes overflow usize"))?;
    if fixed != self.fixed_buf_byte {
      return Err(format!(
        "KV cache fixed buffer bytes ({}) differ from slot_cnt ({}) * block_byte ({})",
        self.fixed_buf_byte, self.fixed_buf_slot_cnt, self.fixed_buf_block_byte
      ));
    }
    let queue_cap = u64::try_from(self.write_queue_byte).unwrap_or(u64::MAX);
    if self.write_burst_byte > queue_cap {
      return Err(format!(
        "KV cache write burst ({}) exceeds write queue bytes ({})",
        self.write_burst_byte, self.write_queue_byte
      ));
    }
    let total = self.payload_total_byte();
    if total > plan.dram_cap {
      return Err(format!(
        "KV cache sub-budget payload ({total} B) exceeds DRAM grant ({} B)",
        plan.dram_cap
      ));
    }
    Ok(())
  }

  /// Additional bounded recovery scratch outside the steady-state payload.
  #[must_use]
  pub const fn extra_resident_byte(&self) -> usize {
    self.recover_window_byte
  }

  /// Maximum daily writes at the configured sustained rate.
  #[must_use]
  pub const fn daily_write_byte(&self) -> u64 {
    self.write_rate_bps.saturating_mul(86_400)
  }
}

impl CacheBudgetPlan {
  /// Total per-core NVMe cache disk capacity.
  #[must_use]
  pub const fn disk_total_cap(&self) -> u64 {
    self.region_byte.saturating_mul(self.region_cnt as u64)
  }

  /// Splits a single-core grant without double-charging payload.
  #[must_use]
  pub fn sub_budget(&self) -> CacheSubBudget {
    self.sub_budget_for_cores(1)
  }

  /// Splits this core's DRAM grant and shares the node write rate across cores.
  #[must_use]
  pub fn sub_budget_for_cores(&self, total_cores: usize) -> CacheSubBudget {
    if self.dram_cap == 0 || self.region_byte == 0 || self.region_cnt == 0 {
      return CacheSubBudget::default();
    }
    let d = self.dram_cap;
    let align = ZONE_ALIGN_BYTE as usize;
    let wal_cache_byte = (d / 8).min(16 * MIB as usize);
    let mut rem = d - wal_cache_byte;
    let fixed_buf_slot_cnt = (d / 32 / align).clamp(2, 64).min(rem / align);
    let fixed_buf_byte = fixed_buf_slot_cnt * align;
    rem -= fixed_buf_byte;
    let region_payload =
      usize::try_from(self.region_byte.saturating_sub(ZONE_ALIGN_BYTE)).unwrap_or(usize::MAX);
    let write_buf_byte = align.min(rem).min(region_payload);
    rem -= write_buf_byte;
    let index_cap = rem / 8;
    let mut expected_block_cnt =
      usize::try_from((self.disk_total_cap() / TYPICAL_SST_BLOCK_BYTE).max(MIN_EXPECTED_BLOCKS))
        .unwrap_or(usize::MAX);
    let (admit_byte, index_byte) = loop {
      let admit = expected_block_cnt
        .max(1024)
        .checked_next_power_of_two()
        .map_or(usize::MAX, |cnt| cnt.saturating_mul(4));
      let index = expected_block_cnt.saturating_mul(32);
      if admit.saturating_add(index) <= index_cap {
        break (admit, index);
      }
      expected_block_cnt /= 2;
      if expected_block_cnt == 0 {
        break (0, 0);
      }
    };
    rem -= admit_byte + index_byte;
    let write_queue_cap = usize::try_from(16 * MIB).unwrap_or(usize::MAX);
    let write_queue_byte = (d / 16).min(write_queue_cap).min(rem / 4);
    rem -= write_queue_byte;
    let cores_u64 = u64::try_from(total_cores.max(1)).unwrap_or(u64::MAX);
    let write_rate_bps = (DEFAULT_CACHE_WRITE_BPS / cores_u64).max(MIB);
    let write_burst_byte = if write_queue_byte == 0 {
      0
    } else {
      let queue_cap_u64 = u64::try_from(write_queue_byte).unwrap_or(u64::MAX);
      (write_rate_bps / 8)
        .min(queue_cap_u64)
        .clamp(ZONE_ALIGN_BYTE, DEFAULT_CACHE_WRITE_BURST_BYTE)
    };
    CacheSubBudget {
      wal_cache_byte,
      fixed_buf_slot_cnt,
      fixed_buf_block_byte: align,
      fixed_buf_byte,
      write_buf_byte,
      index_byte,
      admit_byte,
      write_queue_byte,
      write_queue_item_cnt: (write_queue_byte / 8192).clamp(1, 256),
      block_cache_byte: rem,
      expected_block_cnt,
      recover_window_byte: align.min(region_payload),
      write_rate_bps,
      write_burst_byte,
    }
  }
}

/// Probes available host memory, honoring an explicit override without fallback on errors.
#[must_use]
pub fn probe_host_mem_bytes() -> Option<u64> {
  if let Some(raw) = env::var_os("ANYDB_HOST_MEM_BYTES") {
    let byte = raw.to_str()?.trim().parse::<u64>().ok()?;
    return (byte > 0).then_some(byte);
  }
  probe_os_mem_bytes().filter(|byte| *byte > 0)
}

#[cfg(target_os = "linux")]
fn probe_os_mem_bytes() -> Option<u64> {
  let raw = fs::read_to_string("/proc/meminfo").ok()?;
  let (mut avail, mut total) = (None, None);
  for line in raw.lines() {
    let parse = |rest: &str| rest.split_whitespace().next()?.parse::<u64>().ok();
    if let Some(rest) = line.strip_prefix("MemAvailable:") {
      avail = parse(rest);
    } else if let Some(rest) = line.strip_prefix("MemTotal:") {
      total = parse(rest);
    }
  }
  avail.or(total)?.checked_mul(1024)
}

#[cfg(target_os = "macos")]
fn probe_os_mem_bytes() -> Option<u64> {
  use core::{mem::size_of, ptr::null_mut};

  use libc::sysctlbyname;

  let mut bytes = 0_u64;
  let mut len = size_of::<u64>();
  // SAFETY: `c"hw.memsize"` is NUL-terminated and `bytes`/`len` describe a writable `u64` output buffer.
  let rc = unsafe {
    sysctlbyname(
      c"hw.memsize".as_ptr(),
      (&raw mut bytes).cast(),
      &raw mut len,
      null_mut(),
      0,
    )
  };
  (rc == 0 && len == size_of::<u64>() && bytes > 0).then_some(bytes)
}

#[cfg(target_os = "windows")]
fn probe_os_mem_bytes() -> Option<u64> {
  use core::mem::{size_of, zeroed};

  use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};

  // SAFETY: `MEMORYSTATUSEX` is a plain Win32 struct valid when zero-initialized.
  let mut status: MEMORYSTATUSEX = unsafe { zeroed() };
  status.dwLength = size_of::<MEMORYSTATUSEX>() as u32;
  // SAFETY: `dwLength` is initialized to the struct size and `status` is writable.
  if unsafe { GlobalMemoryStatusEx(&raw mut status) } == 0 {
    return None;
  }
  (status.ullAvailPhys > 0)
    .then_some(status.ullAvailPhys)
    .or_else(|| (status.ullTotalPhys > 0).then_some(status.ullTotalPhys))
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn probe_os_mem_bytes() -> Option<u64> {
  None
}

/// Probes the nearest existing readable/searchable directory, failing closed on all other errors.
pub fn probe_dir_avail_bytes_checked(dir: &Path) -> CoreResult<u64, String> {
  if dir.as_os_str().is_empty() {
    return Err(String::from("empty data_dir path"));
  }
  for cand in dir.ancestors() {
    let cand = match (cand.as_os_str().is_empty(), dir.is_relative()) {
      (true, true) => Path::new("."),
      _ => cand,
    };
    match fs::metadata(cand) {
      Ok(meta) => {
        if !meta.is_dir() {
          return Err(format!("data_dir {} is not a directory", cand.display()));
        }
        fs::read_dir(cand).map_err(|err| format!("data_dir {}: {err}", cand.display()))?;
        return probe_existing_dir(cand);
      }
      Err(err) if err.kind() == ErrorKind::NotFound => {}
      Err(err) => return Err(format!("data_dir {}: {err}", cand.display())),
    }
  }
  Err(format!(
    "no existing ancestor for data_dir {}",
    dir.display()
  ))
}

#[cfg(unix)]
/// Probes the nearest existing directory synchronously during startup planning.
///
/// Cache budget planning runs before the worker event loops exist, so no
/// driver is available to own `FsBulkDirDriver::fs_volume_info` here. The
/// synchronous probe keeps the explicit `access` check and calls `statvfs`
/// directly instead of duplicating a runtime loop. Once a driver is running,
/// asynchronous callers should reuse `hio_fs::volume_info` for the same
/// capacity fields.
fn probe_existing_dir(dir: &Path) -> CoreResult<u64, String> {
  let path = CString::new(dir.as_os_str().as_bytes())
    .map_err(|err| format!("data_dir {}: {err}", dir.display()))?;
  let os_err = |op: &str| format!("{op} {}: {}", dir.display(), IoError::last_os_error());
  // SAFETY: path is a valid NUL-terminated C string.
  if unsafe { libc::access(path.as_ptr(), libc::R_OK | libc::X_OK) } != 0 {
    return Err(os_err("data_dir"));
  }
  let mut stat = MaybeUninit::<libc::statvfs>::uninit();
  // SAFETY: path is NUL-terminated and stat has the platform statvfs layout.
  if unsafe { libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) } != 0 {
    return Err(os_err("statvfs"));
  }
  // SAFETY: statvfs initialized the output on success.
  let stat = unsafe { stat.assume_init() };
  let block = if stat.f_frsize == 0 {
    stat.f_bsize
  } else {
    stat.f_frsize
  };
  if block == 0 {
    return Err(format!("statvfs {}: zero block size", dir.display()));
  }
  let avail = u128::from(block).saturating_mul(u128::from(stat.f_bavail));
  Ok(avail.min(u128::from(u64::MAX)) as u64)
}

#[cfg(windows)]
fn probe_existing_dir(dir: &Path) -> CoreResult<u64, String> {
  use std::os::windows::ffi::OsStrExt;

  use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

  let wide: Vec<u16> = dir
    .as_os_str()
    .encode_wide()
    .chain(core::iter::once(0))
    .collect();
  let mut avail_byte = 0u64;
  let mut total_byte = 0u64;
  let mut free_byte = 0u64;
  // SAFETY: `wide` is NUL-terminated and all three output pointers are writable `u64`s.
  if unsafe {
    GetDiskFreeSpaceExW(
      wide.as_ptr(),
      &raw mut avail_byte,
      &raw mut total_byte,
      &raw mut free_byte,
    )
  } == 0
  {
    return Err(format!(
      "GetDiskFreeSpaceExW {}: {}",
      dir.display(),
      IoError::last_os_error()
    ));
  }
  Ok(avail_byte)
}

#[cfg(not(any(unix, windows)))]
fn probe_existing_dir(dir: &Path) -> CoreResult<u64, String> {
  Err(format!(
    "filesystem capacity probe unsupported for {}",
    dir.display()
  ))
}

/// Returns available filesystem bytes, or no capacity when the checked probe fails.
#[must_use]
pub fn probe_dir_avail_bytes(dir: &Path) -> Option<u64> {
  probe_dir_avail_bytes_checked(dir).ok()
}

/// Plans memory and disk capacity before entering worker event loops.
pub fn plan_cache_budget_for_dir(
  total_cores: usize,
  avail_mem_bytes: Option<u64>,
  region_cnt: usize,
  dir: &Path,
) -> CoreResult<CacheBudgetPlan, String> {
  let plan = plan_cache_memory_with_regions(total_cores, avail_mem_bytes, region_cnt)?;
  clamp_budget_for_dir(plan, total_cores, dir)
}

/// Computes bounded per-core cache capacity with the default region count.
pub fn plan_cache_budget(
  total_cores: usize,
  avail_bytes: Option<u64>,
) -> CoreResult<CacheBudgetPlan, String> {
  plan_cache_memory_with_regions(total_cores, avail_bytes, DEFAULT_CACHE_REGION_CNT)
}

pub(super) fn check_region_cnt(region_cnt: usize) -> CoreResult<(), String> {
  if !(MIN_CACHE_REGION_CNT..=MAX_CACHE_REGION_CNT).contains(&region_cnt) {
    return Err(format!(
      "KV disk cache region_cnt ({region_cnt}) must be in {MIN_CACHE_REGION_CNT}..={MAX_CACHE_REGION_CNT}"
    ));
  }
  Ok(())
}

/// Computes bounded per-core cache capacity using an explicit region count.
pub fn plan_cache_budget_with_regions(
  total_cores: usize,
  avail_mem_bytes: Option<u64>,
  region_cnt: usize,
  dir_avail_bytes: Option<u64>,
) -> CoreResult<CacheBudgetPlan, String> {
  let plan = plan_cache_memory_with_regions(total_cores, avail_mem_bytes, region_cnt)?;
  let avail_disk = dir_avail_bytes.ok_or_else(|| String::from(DISK_PROBE_UNAVAILABLE))?;
  clamp_budget_with_avail_disk(plan, total_cores, avail_disk)
}

fn plan_cache_memory_with_regions(
  total_cores: usize,
  avail_mem_bytes: Option<u64>,
  region_cnt: usize,
) -> CoreResult<CacheBudgetPlan, String> {
  if total_cores == 0 {
    return Err(String::from("KV cache total_cores must be positive"));
  }
  check_region_cnt(region_cnt)?;
  let bytes = avail_mem_bytes.filter(|byte| *byte > 0).ok_or_else(|| {
    String::from(
      "host available memory probe failed or zero capacity; refusing to expand KV cache budget silently",
    )
  })?;
  let cores = total_cores as u64;
  let per_core = bytes / 4 / cores;
  if per_core < MIN_PER_CORE_DRAM_BYTE {
    return Err(format!(
      "available host memory ({bytes} B) yields {per_core} B per core across {cores} cores, below minimum KV cache budget ({MIN_PER_CORE_DRAM_BYTE} B)"
    ));
  }
  let dram_u64 = per_core.min(MAX_PER_CORE_DRAM_BYTE);
  let dram_cap =
    usize::try_from(dram_u64).map_err(|_| String::from("KV cache DRAM budget overflows usize"))?;
  let region_byte = dram_u64.clamp(MIN_PER_CORE_DISK_BYTE, MAX_PER_CORE_DISK_BYTE)
    / region_cnt as u64
    / ZONE_ALIGN_BYTE
    * ZONE_ALIGN_BYTE;
  if region_byte < MIN_REGION_BYTE {
    return Err(String::from("KV cache region capacity below minimum"));
  }
  let plan = CacheBudgetPlan {
    dram_cap,
    region_cnt,
    region_byte,
  };
  Ok(plan)
}

/// Reserves filesystem headroom and clamps the node-wide disk grant across cores.
pub fn clamp_budget_with_avail_disk(
  plan: CacheBudgetPlan,
  total_cores: usize,
  avail_disk_bytes: u64,
) -> CoreResult<CacheBudgetPlan, String> {
  if total_cores == 0 || plan.dram_cap < MIN_PER_CORE_DRAM_BYTE as usize || avail_disk_bytes == 0 {
    return Err(String::from(
      "KV cache requires positive cores, disk capacity and minimum DRAM capacity",
    ));
  }
  check_region_cnt(plan.region_cnt)?;
  let cores = total_cores as u64;
  let per_core_cap = avail_disk_bytes / 4 / cores;
  let region_byte =
    plan.disk_total_cap().min(per_core_cap) / plan.region_cnt as u64 / ZONE_ALIGN_BYTE
      * ZONE_ALIGN_BYTE;
  if region_byte < MIN_REGION_BYTE {
    return Err(format!(
      "data_dir available space ({avail_disk_bytes} B) yields {per_core_cap} B per core across {cores} cores, below minimum KV disk cache budget"
    ));
  }
  Ok(CacheBudgetPlan {
    region_byte,
    ..plan
  })
}

/// Clamps disk capacity against a checked filesystem probe, never ignoring a failure.
pub fn clamp_budget_for_dir(
  plan: CacheBudgetPlan,
  total_cores: usize,
  dir: &Path,
) -> CoreResult<CacheBudgetPlan, String> {
  let avail_disk = probe_dir_avail_bytes_checked(dir)?;
  clamp_budget_with_avail_disk(plan, total_cores, avail_disk)
}

/// Per-core cache snapshot forwarded over `hio_chan` to management handlers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreCacheSnapshot {
  /// Live `HybridCache` counters and memory footprint.
  pub stats: CacheStats,
  /// Live valid bytes resident in `RegionCache`.
  pub disk_live_bytes: u64,
}

// Keep the exported counter schema, aggregation, and projection in sync.
macro_rules! node_cache_stats {
  ($($field:ident)+) => {
    /// Aggregated hybrid cache metrics exposed through node management.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct NodeCacheStats {
      pub core_cnt: usize,
      $(pub $field: u64,)+
      pub disk_live_bytes: u64,
      /// Fraction of requests satisfied from cache.
      pub hit_rate: f64,
      /// Fraction of requested bytes served from cache.
      pub byte_hit_rate: f64,
      /// Ratio of disk cache writes to requested bytes.
      pub write_amplification: f64,
    }
    impl NodeCacheStats {
      /// Aggregates per-core snapshots into a unified node cache report.
      #[must_use]
      pub fn from_snapshots(snap_li: &[CoreCacheSnapshot]) -> Self {
        let (mut agg, mut disk_live_bytes) = (CacheStats::default(), 0_u64);
        for snap in snap_li {
          $(agg.$field = agg.$field.saturating_add(snap.stats.$field);)+
          disk_live_bytes = disk_live_bytes.saturating_add(snap.disk_live_bytes);
        }
        Self {
          core_cnt: snap_li.len(),
          $($field: agg.$field,)+
          disk_live_bytes,
          hit_rate: agg.hit_rate(),
          byte_hit_rate: agg.byte_hit_rate(),
          write_amplification: agg.write_amplification(),
        }
      }
    }
  };
}

node_cache_stats! {
  req_cnt req_bytes hit_bytes hits misses mem_hit queue_hit disk_hit coalesced_hit
  obj_fetch admit_reject_cnt bypass_cnt write_queued write_flushed disk_write_bytes
  write_dropped write_throttled write_rejected write_failed mem_evicted corrupt_cnt mem_byte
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
  /// Atomically swaps the core's `S3Fifo` memory ceiling and returns `(snapshot, prev_max_byte)`.
  SwapMemMaxByte {
    max_byte: usize,
    reply: MAsyncTx<mpmc::One<(CoreCacheSnapshot, Option<usize>)>>,
  },
}

/// Shared cross-core control handle querying stats and resizing `HybridCache` budgets (`SY1_33`).
#[derive(Clone)]
pub struct NodeCacheCtrl {
  tx_li: Vec<MAsyncTx<mpmc::Ring<CoreCacheCtrlCmd>>>,
}

impl NodeCacheCtrl {
  /// Creates a cross-core cache controller, returning an error when `tx_li` is empty.
  pub fn try_new(tx_li: Vec<MAsyncTx<mpmc::Ring<CoreCacheCtrlCmd>>>) -> Result<Self> {
    if tx_li.is_empty() {
      return Err(Error::Invalid(String::from(
        "NodeCacheCtrl requires >= 1 core",
      )));
    }
    Ok(Self { tx_li })
  }

  pub(crate) fn new(tx_li: Vec<MAsyncTx<mpmc::Ring<CoreCacheCtrlCmd>>>) -> Self {
    Self { tx_li }
  }

  fn ensure_non_empty(&self) -> Result<()> {
    if self.tx_li.is_empty() {
      return Err(Error::Invalid(String::from(
        "NodeCacheCtrl requires >= 1 core",
      )));
    }
    Ok(())
  }

  async fn send_cmd<T: Send>(
    tx: &MAsyncTx<mpmc::Ring<CoreCacheCtrlCmd>>,
    make_cmd: impl FnOnce(MAsyncTx<mpmc::One<T>>) -> CoreCacheCtrlCmd,
  ) -> Result<T> {
    let (reply, rx) = mpmc::one_async();
    timeout(CACHE_CTRL_TIMEOUT, tx.send(make_cmd(reply)))
      .await
      .map_err(|err| Error::Server(format!("cache control send timed out: {err}")))?
      .map_err(|_| Error::Server(String::from("cache control receiver closed")))?;
    timeout(CACHE_CTRL_TIMEOUT, rx.recv())
      .await
      .map_err(|err| Error::Server(format!("cache control recv timed out: {err}")))?
      .map_err(|_| Error::Server(String::from("cache control reply channel closed")))
  }

  /// Collects and aggregates live cache statistics across all worker cores.
  pub async fn cache_stats(&self) -> Result<NodeCacheStats> {
    self.ensure_non_empty()?;
    let mut snap_li = Vec::with_capacity(self.tx_li.len());
    for tx in &self.tx_li {
      snap_li.push(Self::send_cmd(tx, |reply| CoreCacheCtrlCmd::Stats { reply }).await?);
    }
    Ok(NodeCacheStats::from_snapshots(&snap_li))
  }

  /// Sets each core's block-cache ceiling atomically, rolling back mutated cores on failure.
  pub async fn set_mem_max_byte(&self, max_byte: usize) -> Result<NodeCacheStats> {
    self.ensure_non_empty()?;
    // Preflight core liveness before mutating any core's S3Fifo budget.
    let _ = self.cache_stats().await?;
    let mut snap_li = Vec::with_capacity(self.tx_li.len());
    let mut prev_li = Vec::with_capacity(self.tx_li.len());
    for tx in &self.tx_li {
      match Self::send_cmd(tx, |reply| CoreCacheCtrlCmd::SwapMemMaxByte {
        max_byte,
        reply,
      })
      .await
      {
        Ok((snap, prev)) => {
          prev_li.push(prev);
          snap_li.push(snap);
        }
        Err(err) => {
          for (idx, prev_max) in prev_li.into_iter().enumerate().rev() {
            if let Some(prev_max) = prev_max
              && let Err(rb_err) =
                Self::send_cmd(&self.tx_li[idx], |reply| CoreCacheCtrlCmd::SwapMemMaxByte {
                  max_byte: prev_max,
                  reply,
                })
                .await
            {
              log::warn!("cache quota rollback failed on core {idx}: {rb_err}");
            }
          }
          return Err(err);
        }
      }
    }
    Ok(NodeCacheStats::from_snapshots(&snap_li))
  }
}

/// Spawns the per-core hybrid cache metrics and resize control loop (`SY1_33`).
pub fn spawn_core_cache_ctrl_loop<A: AdmissionPicker + 'static>(
  cache: HybridCache<PlatDriver, A>,
  rx: MAsyncRx<mpmc::Ring<CoreCacheCtrlCmd>>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  spawn_core_cache_ctrl_loop_inner(cache, rx, None, stop)
}

pub(super) fn spawn_core_cache_ctrl_loop_inner<A: AdmissionPicker + 'static>(
  cache: HybridCache<PlatDriver, A>,
  rx: MAsyncRx<mpmc::Ring<CoreCacheCtrlCmd>>,
  initial_max_byte: Option<usize>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let stop_wait = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let mut cur_max_byte = initial_max_byte;
      while let Either::Right(Ok(cmd)) = select(stop_wait.wait(), rx.recv()).await {
        let snap = || CoreCacheSnapshot {
          stats: cache.stats(),
          disk_live_bytes: cache.disk().live_bytes(),
        };
        match cmd {
          CoreCacheCtrlCmd::Stats { reply } => drop(reply.try_send(snap())),
          CoreCacheCtrlCmd::SetMemMaxByte { max_byte, reply } => {
            cur_max_byte = Some(max_byte);
            cache.set_mem_max_byte(max_byte);
            let _ = reply.try_send(snap());
          }
          CoreCacheCtrlCmd::SwapMemMaxByte { max_byte, reply } => {
            let prev = cur_max_byte.replace(max_byte);
            cache.set_mem_max_byte(max_byte);
            let _ = reply.try_send((snap(), prev));
          }
        }
      }
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn cache control loop: {err}")))
}
