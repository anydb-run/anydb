//! Cross-platform available memory probing and adaptive cache budget controller.

use crate::SizeLru;

/// Available memory probe returning free bytes visible to the current process.
pub trait MemProbe {
  /// Returns estimated available memory in bytes, or `None` when unavailable.
  fn available_bytes(&self) -> Option<u64>;
}

/// System memory probe supporting Linux (cgroup v2 + `/proc/meminfo`) and macOS (`host_statistics64`).
#[cfg(feature = "sys-probe")]
#[derive(Debug, Clone, Copy, Default)]
pub struct SysMemProbe;

#[cfg(feature = "sys-probe")]
impl MemProbe for SysMemProbe {
  fn available_bytes(&self) -> Option<u64> {
    sys_available_bytes()
  }
}

#[cfg(all(feature = "sys-probe", target_os = "linux"))]
fn sys_available_bytes() -> Option<u64> {
  let proc_avail = read_proc_mem_available();
  let cgroup_avail = read_cgroup_v2_available();
  match (proc_avail, cgroup_avail) {
    (Some(p), Some(c)) => Some(p.min(c)),
    (Some(p), None) => Some(p),
    (None, Some(c)) => Some(c),
    (None, None) => None,
  }
}

#[cfg(all(feature = "sys-probe", target_os = "linux"))]
fn read_proc_mem_available() -> Option<u64> {
  use std::fs;

  let text = fs::read_to_string("/proc/meminfo").ok()?;
  for line in text.lines() {
    if let Some(rest) = line.strip_prefix("MemAvailable:") {
      let kib: u64 = rest.split_whitespace().next()?.parse().ok()?;
      return kib.checked_mul(1024);
    }
  }
  None
}

#[cfg(all(feature = "sys-probe", target_os = "linux"))]
fn read_cgroup_v2_available() -> Option<u64> {
  use std::fs;

  let max_raw = fs::read_to_string("/sys/fs/cgroup/memory.max").ok()?;
  let max_trimmed = max_raw.trim();
  if max_trimmed == "max" {
    return None;
  }
  let max_bytes: u64 = max_trimmed.parse().ok()?;
  let cur_raw = fs::read_to_string("/sys/fs/cgroup/memory.current").ok()?;
  let cur_bytes: u64 = cur_raw.trim().parse().ok()?;
  Some(max_bytes.saturating_sub(cur_bytes))
}

#[cfg(all(feature = "sys-probe", target_os = "macos"))]
fn sys_available_bytes() -> Option<u64> {
  use std::mem;

  use libc::{
    _SC_PAGESIZE, HOST_VM_INFO64, HOST_VM_INFO64_COUNT, KERN_SUCCESS, host_info64_t,
    host_statistics64, mach_msg_type_number_t, mach_port_t, sysconf, vm_statistics64,
  };

  unsafe extern "C" {
    fn mach_host_self() -> mach_port_t;
  }

  let page_size = unsafe { sysconf(_SC_PAGESIZE) };
  if page_size <= 0 {
    return None;
  }
  let mut info: vm_statistics64 = unsafe { mem::zeroed() };
  let mut count: mach_msg_type_number_t = HOST_VM_INFO64_COUNT;
  let host = unsafe { mach_host_self() };
  let rc = unsafe {
    host_statistics64(
      host,
      HOST_VM_INFO64,
      (&raw mut info) as host_info64_t,
      &raw mut count,
    )
  };
  if rc != KERN_SUCCESS {
    return None;
  }
  let avail_page = u64::from(info.free_count).saturating_add(u64::from(info.inactive_count));
  avail_page.checked_mul(page_size as u64)
}

#[cfg(all(
  feature = "sys-probe",
  not(any(target_os = "linux", target_os = "macos"))
))]
fn sys_available_bytes() -> Option<u64> {
  None
}

/// Configuration governing [`AdaptiveBudget`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AdaptiveCfg {
  /// Fraction of available memory reserved for the cache pool `(0.0, 1.0]`.
  pub ratio: f64,
  /// Lower hard bound per cache shard in bytes.
  pub min_bytes: usize,
  /// Upper hard bound per cache shard in bytes.
  pub max_bytes: usize,
  /// Number of worker shards dividing the total cache budget.
  pub shard_cnt: usize,
  /// Minimum relative change (percent) required before updating `current`.
  pub hysteresis_pct: u8,
}

impl Default for AdaptiveCfg {
  fn default() -> Self {
    Self {
      ratio: 0.25,
      min_bytes: 4 * 1024 * 1024,
      max_bytes: 512 * 1024 * 1024,
      shard_cnt: 1,
      hysteresis_pct: 10,
    }
  }
}

/// Hysteresis-guarded budget controller driving [`SizeLru::set_max`].
#[derive(Debug, Clone)]
pub struct AdaptiveBudget<P> {
  probe: P,
  cfg: AdaptiveCfg,
  current: usize,
}

#[cfg(feature = "sys-probe")]
impl AdaptiveBudget<SysMemProbe> {
  /// Creates a controller reading host/container memory via [`SysMemProbe`].
  pub fn system(cfg: AdaptiveCfg) -> Self {
    Self::new(SysMemProbe, cfg)
  }
}

impl<P: MemProbe> AdaptiveBudget<P> {
  /// Creates a controller over `probe`, starting at `cfg.min_bytes`.
  pub fn new(probe: P, cfg: AdaptiveCfg) -> Self {
    let min_b = cfg.min_bytes.max(1);
    let max_b = cfg.max_bytes.max(min_b);
    let ratio = if cfg.ratio.is_finite() {
      cfg.ratio.clamp(0.0, 1.0)
    } else {
      0.0
    };
    let cfg = AdaptiveCfg {
      ratio,
      min_bytes: min_b,
      max_bytes: max_b,
      shard_cnt: cfg.shard_cnt.max(1),
      hysteresis_pct: cfg.hysteresis_pct,
    };
    Self {
      probe,
      cfg,
      current: min_b,
    }
  }

  /// Returns the currently active per-shard byte budget.
  #[inline]
  pub const fn current(&self) -> usize {
    self.current
  }

  /// Samples available memory and returns a new target budget when outside the deadband.
  pub fn sample(&mut self) -> Option<usize> {
    let avail = self.probe.available_bytes()?;
    let total_budget = ((avail as f64) * self.cfg.ratio) as u128;
    let per_shard = total_budget / (self.cfg.shard_cnt as u128);
    let clamped = per_shard.min(usize::MAX as u128) as usize;
    let target = clamped.clamp(self.cfg.min_bytes, self.cfg.max_bytes);
    if target == self.current {
      return None;
    }
    let delta = target.abs_diff(self.current) as u128;
    let threshold = (self.current as u128) * u128::from(self.cfg.hysteresis_pct);
    // Always react immediately when hitting min/max clamps or crossing hysteresis threshold.
    let hit_bound = target == self.cfg.min_bytes || target == self.cfg.max_bytes;
    if hit_bound || delta * 100 >= threshold {
      self.current = target;
      return Some(target);
    }
    None
  }

  /// Samples available memory and applies the updated budget directly to `cache`.
  pub fn adjust<K, V, C: SizeLru<K, V>>(&mut self, cache: &mut C) -> Option<usize> {
    let next = self.sample()?;
    cache.set_max(next);
    Some(next)
  }
}
