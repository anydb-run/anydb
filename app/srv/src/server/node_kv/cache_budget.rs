//! Per-core KV cache memory budget planning (`IF185`).

use core::result::Result as CoreResult;
#[cfg(target_os = "linux")]
use std::fs;

/// Per-core KV cache budget computed once during startup planning (`IF185`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheBudgetPlan {
  pub dram_cap: usize,
  pub zone_bytes: u64,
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
  std::env::var("ANYDB_HOST_MEM_BYTES")
    .ok()
    .and_then(|raw| raw.trim().parse::<u64>().ok())
    .or(Some(1024 * 1024 * 1024))
}

/// Computes bounded per-core cache DRAM and region budget from one host memory sample (`IF185`).
pub fn plan_cache_budget(
  total_cores: usize,
  avail_bytes: Option<u64>,
) -> CoreResult<CacheBudgetPlan, String> {
  const MIB: u64 = 1024 * 1024;
  const GIB: u64 = 1024 * MIB;
  const ZONE_ALIGN_BYTE: u64 = 64 * 1024;
  const MIN_PER_CORE_DRAM_BYTE: u64 = 4 * MIB;
  const MIN_PER_CORE_ZONE_BYTE: u64 = 4 * MIB;
  const MAX_PER_CORE_DRAM_BYTE: u64 = 2 * GIB;
  const MAX_PER_CORE_ZONE_BYTE: u64 = 512 * MIB;

  let Some(bytes) = avail_bytes else {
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
  // Align down to 64 KiB (covers x86_64 4 KiB and aarch64 4K/16K/64K pages); bounds are 64 KiB-aligned.
  let zone_bytes = (dram_u64.clamp(MIN_PER_CORE_ZONE_BYTE, MAX_PER_CORE_ZONE_BYTE)
    / ZONE_ALIGN_BYTE)
    * ZONE_ALIGN_BYTE;
  Ok(CacheBudgetPlan {
    dram_cap,
    zone_bytes,
  })
}
