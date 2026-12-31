//! Platform probes, driver construction and affinity helpers behind the runtime.
//!
//! The platform-specific implementations live here behind one portable name, so
//! the builder and the runtime never branch on the host target themselves.

#[cfg(target_os = "linux")]
use std::sync::OnceLock;
use std::{env, io, rc::Rc};

use hio_exec::WorkerInit;
#[cfg(target_os = "linux")]
use hio_linux::tune::{
  bind_local_numa_node, cgroup_cpu_quota as linux_cgroup_cpu_quota, confine_eff_cpu, eff_cpu_li,
  low_power as linux_low_power, probe_eff_cpu_li,
};
#[cfg(target_os = "linux")]
use hio_linux::{LinuxBackend, LinuxDriver};
#[cfg(target_os = "linux")]
use hio_linux_sys::topo::pin_current_with_mem;
#[cfg(target_os = "macos")]
use hio_mac::{MacDriver, background_worker_init, probe_low_power, probe_page_byte};
#[cfg(target_os = "windows")]
use hio_trait::Platform;
use hio_trait::{Cap, CpuInfo, DriverCfg, HardwareProfile, PollMode, Topology};
#[cfg(target_os = "windows")]
use hio_win::{WinDriver, WinPlatform, low_power as win_low_power};

use super::{PlatDriver, PlatTopo, PlatWake, orch::no_cpu_err};

/// Event loop a [`super::Runtime`] drives.
///
/// The variant names are portable: a variant naming another platform's loop is
/// rejected by [`super::RuntimeBuilder`] with
/// [`io::ErrorKind::Unsupported`], while [`super::Runtime::backend`] reports the
/// concrete loop that was actually built. On Linux, forcing [`Backend::IoUring`]
/// on a kernel without `io_uring` returns that kernel's own error unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Backend {
  /// Probe the platform's preferred loop and fall back to its readiness loop
  /// when the completion loop is unavailable (Linux `io_uring` today).
  #[default]
  Auto,
  /// Linux `io_uring` completion loop.
  IoUring,
  /// Linux `epoll` readiness loop.
  Epoll,
  /// macOS `kqueue` loop.
  Kqueue,
  /// Windows I/O completion port loop.
  Iocp,
}

/// Builds the [`io::ErrorKind::Unsupported`] error for a backend the host cannot run.
fn unsupported_backend(backend: Backend) -> io::Error {
  io::Error::new(
    io::ErrorKind::Unsupported,
    format!("hio backend {backend:?} is not supported on this platform"),
  )
}

/// Reads a boolean switch such as `HIO_NO_AUTO_POLL`.
///
/// `0`, `false`, `off` and `no` (in any ASCII case) turn the switch off;
/// every other non-empty value turns it on, so both `1` and `true` work.
pub(super) fn env_flag(name: &str) -> bool {
  const OFF_LI: [&str; 4] = ["0", "false", "off", "no"];
  env::var_os(name).is_some_and(|value| {
    let value = value.to_string_lossy();
    !value.is_empty() && !OFF_LI.iter().any(|off| value.eq_ignore_ascii_case(off))
  })
}

/// Reads `HIO_NO_NUMA_LOCAL` once per build so every consumer shares one parse.
pub(crate) fn no_numa_local_env() -> bool {
  env_flag("HIO_NO_NUMA_LOCAL")
}

/// Low-power state the platform itself reports.
#[cfg(target_os = "linux")]
pub(super) fn platform_low_power() -> bool {
  linux_low_power()
}

/// Low-power state the platform itself reports.
///
/// macOS has no stable sysctl for Low Power Mode; `probe_low_power` reads the
/// launcher-stated `HIO_LOW_POWER` switch, which the caller can also set
/// directly.
#[cfg(target_os = "macos")]
pub(super) fn platform_low_power() -> bool {
  probe_low_power()
}

/// Low-power state the platform itself reports.
#[cfg(target_os = "windows")]
pub(super) fn platform_low_power() -> bool {
  win_low_power()
}

/// Low-power state combining the launcher switch with the platform probe.
///
/// macOS `probe_low_power` already reads `HIO_LOW_POWER`, so the switch is
/// parsed once there; the other hosts OR the switch with their own probe.
pub(super) fn low_power() -> bool {
  #[cfg(any(target_os = "linux", target_os = "windows"))]
  if env_flag("HIO_LOW_POWER") {
    return true;
  }
  platform_low_power()
}

/// Whether a cgroup CPU quota caps this process below its allowed CPUs.
#[cfg(target_os = "linux")]
pub(super) fn platform_cgroup_cpu_quota() -> bool {
  linux_cgroup_cpu_quota()
}

/// Whether a cgroup CPU quota caps this process below its allowed CPUs.
///
/// Only Linux exposes cgroup CPU quotas, so every other host answers `false`.
#[cfg(not(target_os = "linux"))]
pub(super) fn platform_cgroup_cpu_quota() -> bool {
  false
}

/// Base page size as a `u32` profile field.
///
/// Darwin's authoritative answer is the `hw.pagesize` sysctl, which differs
/// from the cached `sysconf` value in a sandbox that overrides it; every other
/// backend reads the shared `hio_buf` probe.
#[cfg(target_os = "macos")]
pub(super) fn page_byte_u32() -> u32 {
  probe_page_byte()
}

/// Base page size as a `u32` profile field.
#[cfg(not(target_os = "macos"))]
pub(super) fn page_byte_u32() -> u32 {
  hio_buf::page_byte() as u32
}

/// Prefers the local NUMA node for the allocations the driver makes next.
///
/// A verified hard pin already applied the memory policy of the CPU it bound
/// through `LinuxTopo::pin_current`, so only an unpinned build sets a policy
/// here. The topology already carries the node of every allowed CPU, and the
/// first one is where an unpinned thread normally runs, so the choice reads the
/// probe's own snapshot instead of walking sysfs again. The policy is only a
/// hint and a rejected syscall leaves the default in place.
#[cfg(target_os = "linux")]
pub(super) fn apply_numa_local(topo: &PlatTopo, pinned_cpu: Option<u16>) {
  if pinned_cpu.is_some() {
    return;
  }
  if let Some(cpu) = topo.allowed_cpu_li().first() {
    let _ = bind_local_numa_node(cpu.numa.0);
  }
}

/// Prefers the local NUMA node for the allocations the driver makes next.
///
/// macOS exposes no per-thread memory policy, so the request stays a no-op.
#[cfg(target_os = "macos")]
pub(super) fn apply_numa_local(_topo: &PlatTopo, _pinned_cpu: Option<u16>) {}

/// Prefers the local node for the allocations the driver makes next.
///
/// Windows has no public per-thread memory policy, so `set_preferred_node`
/// states the same intent as a scheduling hint through
/// `SetThreadIdealProcessorEx`: the pinned CPU when one was resolved, otherwise
/// the first allowed CPU.
#[cfg(target_os = "windows")]
pub(super) fn apply_numa_local(topo: &PlatTopo, pinned_cpu: Option<u16>) {
  use hio_win::set_preferred_node;

  let allowed_li = topo.allowed_cpu_li();
  let cpu = match pinned_cpu {
    Some(id) => allowed_li.iter().find(|cpu| cpu.id == id).copied(),
    None => allowed_li.first().copied(),
  };
  if let Some(cpu) = cpu {
    let _ = set_preferred_node(&cpu);
  }
}

/// Efficiency cores classified once per process, before any runtime pins its thread.
///
/// A blocking worker is spawned by the runtime that first needs it and inherits
/// that thread's affinity mask, so classifying inside the worker would cache
/// whatever a P-core-pinned runtime saw. [`super::RuntimeBuilder::build`] fills
/// this list from its topology snapshot while the thread still runs on the full
/// allowed mask, and a worker created without any build falls back to probing
/// its own mask once. A process that confines its thread before any build keeps
/// whatever that narrower mask exposes, which is the best a process-wide probe
/// can see.
#[cfg(target_os = "linux")]
static EFF_CPU_LI: OnceLock<Vec<CpuInfo>> = OnceLock::new();

/// Classifies the process-wide efficiency-core list before the caller pins.
///
/// Called from [`super::RuntimeBuilder::build`] ahead of `pin_with`, so the
/// build's topology snapshot covers every CPU this process may use. The
/// classification only refines that snapshot's core classes and never repeats
/// its probe. The list is built once: later builds, including the pinned
/// runtimes of `run_each`, reuse it.
#[cfg(target_os = "linux")]
pub(super) fn init_eff_cpu_li(topo: &PlatTopo) {
  EFF_CPU_LI.get_or_init(|| eff_cpu_li(topo.allowed_cpu_li()));
}

/// Confines a blocking worker to the machine's efficiency cores.
///
/// Keeping off-core work off the performance cores matters most on a P-core
/// pinned runtime, whose worker would otherwise inherit that single core. The
/// mask spans every efficiency core, so a burst spreads instead of serialising,
/// and the explicit affinity call reaches cores outside the inherited mask; the
/// cgroup cpuset stays the hard limit, and every listed core came from the
/// pre-pin probe, which already honoured it. A machine without an efficiency
/// core, or a failed probe, leaves the worker on its inherited affinity.
#[cfg(target_os = "linux")]
fn linux_blocking_worker_init() {
  let eff_li = EFF_CPU_LI.get_or_init(probe_eff_cpu_li);
  let _ = confine_eff_cpu(eff_li);
}

/// Worker hook that applies the platform's background policy to a blocking thread.
#[cfg(target_os = "linux")]
pub(super) fn platform_worker_init() -> Option<WorkerInit> {
  Some(linux_blocking_worker_init)
}

/// Worker hook that applies the platform's background policy to a blocking thread.
#[cfg(target_os = "macos")]
pub(super) fn platform_worker_init() -> Option<WorkerInit> {
  Some(background_worker_init)
}

/// Worker hook that applies the platform's background policy to a blocking thread.
#[cfg(target_os = "windows")]
pub(super) fn platform_worker_init() -> Option<WorkerInit> {
  Some(WinDriver::init_blocking_thread)
}

/// Rewrites a requested wait policy into the one the backend can honour.
///
/// A user-space `BusyPoll` needs no capability. `SqPoll`, `IoPoll` and NAPI are
/// kernel features a backend advertises through [`hio_trait::Cap`], so a request
/// the backend did not promise falls back to `Interrupt` before the executor
/// reads the budget. The network poll budget is left exactly as the driver
/// reported it: a completion loop clears it when the kernel rejects its NAPI
/// registration, a readiness loop applies it to its sockets as `SO_BUSY_POLL`
/// without any NAPI capability, and a loop that never polls its sockets reports
/// zero.
pub(super) fn sync_poll_with_cap(mut profile: HardwareProfile, cap: Cap) -> HardwareProfile {
  if profile.napi && !cap.napi {
    profile.napi = false;
  }
  match profile.poll_mode {
    PollMode::SqPoll { .. } if !cap.sqpoll => profile.poll_mode = PollMode::Interrupt,
    PollMode::IoPoll if !cap.iopoll => profile.poll_mode = PollMode::Interrupt,
    _ => {}
  }
  profile
}

/// Concrete event loop this host can run for a [`Backend`] request.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy)]
pub(super) enum PlatBackend {
  /// Probe the preferred loop at construction.
  Auto,
  /// `io_uring` completion loop.
  IoUring,
  /// `epoll` readiness loop.
  Epoll,
}

/// Concrete event loop this host can run for a [`Backend`] request.
#[cfg(target_os = "macos")]
#[derive(Debug, Clone, Copy)]
pub(super) struct PlatBackend;

/// Concrete event loop this host can run for a [`Backend`] request.
#[cfg(target_os = "windows")]
#[derive(Debug, Clone, Copy)]
pub(super) struct PlatBackend;

/// Validates a backend request and names the loop this host will build.
#[cfg(target_os = "linux")]
pub(super) fn resolve_backend(backend: Backend) -> io::Result<PlatBackend> {
  match backend {
    Backend::Auto => Ok(PlatBackend::Auto),
    Backend::IoUring => Ok(PlatBackend::IoUring),
    Backend::Epoll => Ok(PlatBackend::Epoll),
    Backend::Kqueue | Backend::Iocp => Err(unsupported_backend(backend)),
  }
}

/// Validates a backend request and names the loop this host will build.
#[cfg(target_os = "macos")]
pub(super) fn resolve_backend(backend: Backend) -> io::Result<PlatBackend> {
  match backend {
    Backend::Auto | Backend::Kqueue => Ok(PlatBackend),
    Backend::IoUring | Backend::Epoll | Backend::Iocp => Err(unsupported_backend(backend)),
  }
}

/// Validates a backend request and names the loop this host will build.
#[cfg(target_os = "windows")]
pub(super) fn resolve_backend(backend: Backend) -> io::Result<PlatBackend> {
  match backend {
    Backend::Auto | Backend::Iocp => Ok(PlatBackend),
    Backend::IoUring | Backend::Epoll | Backend::Kqueue => Err(unsupported_backend(backend)),
  }
}

/// Builds the platform driver selected by an already validated `backend`.
#[cfg(target_os = "linux")]
pub(super) fn build_driver(
  cfg: &DriverCfg,
  backend: PlatBackend,
  _tick_ns: u64,
) -> io::Result<(Rc<PlatDriver>, PlatWake)> {
  let linux_backend = match backend {
    PlatBackend::Auto => LinuxBackend::Auto,
    PlatBackend::IoUring => LinuxBackend::IoUring,
    PlatBackend::Epoll => LinuxBackend::Epoll,
  };
  Ok(LinuxDriver::with_backend(cfg, linux_backend)?)
}

/// Builds the platform driver selected by an already validated `backend`.
///
/// The tick goes into the loop at construction: `kevent64` cannot fire a timer
/// before the wheel that owns it advances, so every bounded wait rounds up to
/// that floor.
#[cfg(target_os = "macos")]
pub(super) fn build_driver(
  cfg: &DriverCfg,
  _backend: PlatBackend,
  tick_ns: u64,
) -> io::Result<(Rc<PlatDriver>, PlatWake)> {
  Ok(MacDriver::new_with_tick(cfg, tick_ns)?)
}

/// Builds the platform driver selected by an already validated `backend`.
#[cfg(target_os = "windows")]
pub(super) fn build_driver(
  cfg: &DriverCfg,
  _backend: PlatBackend,
  _tick_ns: u64,
) -> io::Result<(Rc<PlatDriver>, PlatWake)> {
  Ok(WinPlatform::new_driver(cfg)?)
}

/// Selects the target logical CPU for a pin request against `topo`.
fn select_pin<T: Topology>(
  topo: &T,
  pin_cpu: Option<u16>,
  pin_li: Option<&[u16]>,
  numa_local: bool,
) -> Option<CpuInfo> {
  let allowed_li = topo.allowed_cpu_li();
  let local_numa = numa_local
    .then(|| allowed_li.first().map(|info| info.numa))
    .flatten();
  if let Some(cpu_id) = pin_cpu {
    allowed_li.iter().find(|info| info.id == cpu_id).copied()
  } else if let Some(id_li) = pin_li {
    // Prefer the first listed CPU on the local node, then fall back to any
    // listed CPU so a request never silently leaves the thread unpinned.
    let pick = |local_only: bool| {
      id_li.iter().find_map(|&id| {
        allowed_li
          .iter()
          .find(|info| {
            info.id == id && (!local_only || local_numa.is_none_or(|numa| info.numa == numa))
          })
          .copied()
      })
    };
    pick(local_numa.is_some()).or_else(|| pick(false))
  } else {
    None
  }
}

/// Resolves and verifies a pin against `topo`.
#[cfg(feature = "mock")]
pub(super) fn pin_with<T: Topology>(
  topo: &T,
  pin_cpu: Option<u16>,
  pin_li: Option<&[u16]>,
  numa_local: bool,
) -> io::Result<Option<u16>> {
  if pin_cpu.is_none() && pin_li.is_none() {
    return Ok(None);
  }
  let candidate = select_pin(topo, pin_cpu, pin_li, numa_local).ok_or_else(no_cpu_err)?;
  T::pin_current(&candidate).map_err(io::Error::from)?;
  if !T::pin_verify(candidate.id) {
    return Err(io::Error::new(
      io::ErrorKind::Unsupported,
      format!("CPU {} pin verification failed", candidate.id),
    ));
  }
  Ok(Some(candidate.id))
}

/// Resolves and verifies a platform pin against `topo`, binding the NUMA memory
/// policy only when `bind_mem` is enabled.
#[cfg(target_os = "linux")]
pub(super) fn pin_plat_with_mem(
  topo: &PlatTopo,
  pin_cpu: Option<u16>,
  pin_li: Option<&[u16]>,
  numa_local: bool,
  bind_mem: bool,
) -> io::Result<Option<u16>> {
  if pin_cpu.is_none() && pin_li.is_none() {
    return Ok(None);
  }
  let candidate = select_pin(topo, pin_cpu, pin_li, numa_local).ok_or_else(no_cpu_err)?;
  pin_current_with_mem(&candidate, bind_mem).map_err(io::Error::from)?;
  if !PlatTopo::pin_verify(candidate.id) {
    return Err(io::Error::new(
      io::ErrorKind::Unsupported,
      format!("CPU {} pin verification failed", candidate.id),
    ));
  }
  Ok(Some(candidate.id))
}

/// Resolves and verifies a platform pin against `topo`.
#[cfg(not(target_os = "linux"))]
pub(super) fn pin_plat_with_mem(
  topo: &PlatTopo,
  pin_cpu: Option<u16>,
  pin_li: Option<&[u16]>,
  numa_local: bool,
  _bind_mem: bool,
) -> io::Result<Option<u16>> {
  if pin_cpu.is_none() && pin_li.is_none() {
    return Ok(None);
  }
  let candidate = select_pin(topo, pin_cpu, pin_li, numa_local).ok_or_else(no_cpu_err)?;
  PlatTopo::pin_current(&candidate).map_err(io::Error::from)?;
  if !PlatTopo::pin_verify(candidate.id) {
    return Err(io::Error::new(
      io::ErrorKind::Unsupported,
      format!("CPU {} pin verification failed", candidate.id),
    ));
  }
  Ok(Some(candidate.id))
}
