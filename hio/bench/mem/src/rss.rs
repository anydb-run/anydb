//! Cross-platform process RSS and open-file limit helpers.

#[cfg(target_os = "linux")]
use std::fs;
#[cfg(target_os = "macos")]
use std::process::{Command, id};

#[cfg(unix)]
use libc::{RLIM_INFINITY, RLIMIT_NOFILE, getrlimit, rlimit, setrlimit};
#[cfg(target_os = "windows")]
use windows_sys::Win32::System::{
  ProcessStatus::{GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS},
  Threading::GetCurrentProcess,
};

#[cfg(any(target_os = "linux", target_os = "macos"))]
const KB: u64 = 1024;

/// Raises `RLIMIT_NOFILE` to `want * 2 + 1024` (clamped by hard limit) on Unix.
#[cfg(unix)]
pub fn raise_nofile(conn_cnt: usize) {
  let mut lim = rlimit {
    rlim_cur: 0,
    rlim_max: 0,
  };
  // SAFETY: `lim` points to valid initialized `rlimit` storage.
  if unsafe { getrlimit(RLIMIT_NOFILE, &raw mut lim) } != 0 {
    return;
  }
  #[cfg(target_os = "macos")]
  let cap = {
    let _ = conn_cnt;
    if lim.rlim_max == RLIM_INFINITY {
      10_240
    } else {
      lim.rlim_max.min(10_240)
    }
  };
  #[cfg(not(target_os = "macos"))]
  let cap = {
    let target = (conn_cnt as u64).saturating_mul(2).saturating_add(1024);
    if lim.rlim_max == RLIM_INFINITY {
      target
    } else {
      lim.rlim_max.min(target)
    }
  };
  if lim.rlim_cur < cap {
    lim.rlim_cur = cap;
    // SAFETY: `lim` holds validated soft <= hard limits for `RLIMIT_NOFILE`.
    unsafe {
      let _ = setrlimit(RLIMIT_NOFILE, &raw const lim);
    }
  }
}

/// No-op on non-Unix targets where sockets are not constrained by `RLIMIT_NOFILE`.
#[cfg(not(unix))]
pub fn raise_nofile(_conn_cnt: usize) {}

#[cfg(target_os = "linux")]
use hio::buf::page_byte;

/// Current process resident set size in bytes when available.
#[cfg(target_os = "linux")]
pub fn rss_byte() -> Option<u64> {
  if let Ok(text) = fs::read_to_string("/proc/self/smaps_rollup") {
    for line in text.lines() {
      if let Some(rest) = line.strip_prefix("Rss:") {
        let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
        return Some(kb * KB);
      }
    }
  }
  if let Ok(text) = fs::read_to_string("/proc/self/statm") {
    let page_cnt = text.split_whitespace().nth(1)?.parse::<u64>().ok()?;
    return Some(page_cnt * page_byte() as u64);
  }
  for line in fs::read_to_string("/proc/self/status").ok()?.lines() {
    if let Some(rest) = line.strip_prefix("VmRSS:") {
      let kb = rest
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse::<u64>()
        .ok()?;
      return Some(kb * KB);
    }
  }
  None
}

/// Returns the current process resident set size in bytes via `ps` on macOS.
#[cfg(target_os = "macos")]
#[expect(
  clippy::disallowed_methods,
  reason = "macOS provides no procfs so the audit asks ps for RSS"
)]
pub fn rss_byte() -> Option<u64> {
  let pid = id().to_string();
  let out = Command::new("ps")
    .args(["-o", "rss=", "-p", pid.as_str()])
    .output()
    .ok()?;
  let kb = String::from_utf8_lossy(&out.stdout)
    .trim()
    .parse::<u64>()
    .ok()?;
  Some(kb * KB)
}

/// Returns the current process working set size in bytes on Windows.
#[cfg(target_os = "windows")]
pub fn rss_byte() -> Option<u64> {
  use core::mem::size_of;
  let mut counter = PROCESS_MEMORY_COUNTERS {
    cb: size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
    PageFaultCount: 0,
    PeakWorkingSetSize: 0,
    WorkingSetSize: 0,
    QuotaPeakPagedPoolUsage: 0,
    QuotaPagedPoolUsage: 0,
    QuotaPeakNonPagedPoolUsage: 0,
    QuotaNonPagedPoolUsage: 0,
    PagefileUsage: 0,
    PeakPagefileUsage: 0,
  };
  // SAFETY: `GetCurrentProcess()` returns a valid pseudo-handle and `counter.cb` is exact.
  let ok = unsafe {
    GetProcessMemoryInfo(
      GetCurrentProcess(),
      &raw mut counter,
      size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
    )
  };
  if ok == 0 {
    None
  } else {
    Some(counter.WorkingSetSize as u64)
  }
}
