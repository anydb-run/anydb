//! Lightweight single-core runtime over the deterministic mock driver.
//!
//! The runtime depends only on the scheduler kernel and the mock backend, so a
//! unit test can drive a future without compiling an operating-system driver.

use std::{
  future::Future,
  io,
  num::{NonZeroU32, NonZeroU64},
  rc::Rc,
};

use hio_exec::{BlockingHandle, CoreState, Executor, JoinHandle, NS_PER_TICK_NZ, SchedGroup};
use hio_trait::{Cap, CpuInfo, DriverCfg, IoDriver, Platform, Topology};

use crate::{MockDriver, MockPlatform, MockTopo};

/// Default timer-wheel tick used when the builder sets none.
const DEFAULT_TICK_NS: NonZeroU64 = NS_PER_TICK_NZ;

/// Panic message of a placement that names no allowed CPU.
const TXT_NO_CPU: &str = "no eligible CPUs for the requested core placement";

/// Single-core runtime over the deterministic in-memory backend.
///
/// It creates no operating-system event loop: the mock driver owns the virtual
/// clock, CPU pinning goes through [`MockTopo`], and every scheduler operation
/// is delegated to the shared executor.
pub struct MockRuntime {
  exec: Executor<MockDriver, Rc<MockDriver>>,
  pinned_cpu: Option<u16>,
}

impl MockRuntime {
  /// Capabilities the deterministic mock driver promises at compile time.
  pub const CAP: Cap = <MockDriver as IoDriver>::CAP;

  /// Creates a mock runtime with default configuration and no CPU pinning.
  #[inline]
  pub fn new() -> io::Result<Self> {
    MockRuntimeBuilder::new().build()
  }

  /// Underlying mock driver owned by this runtime.
  #[inline]
  pub fn driver(&self) -> &Rc<MockDriver> {
    self.exec.driver()
  }

  /// Effective capabilities of the driver this runtime built.
  #[inline]
  pub fn cap(&self) -> Cap {
    self.driver().cap()
  }

  /// Cross-thread handle that wakes this runtime's event loop.
  #[inline]
  pub fn local_wake(&self) -> <MockDriver as IoDriver>::Wake {
    self.exec.local_wake()
  }

  /// Three-state sleep-edge gate owned by this runtime's executor.
  #[inline]
  pub fn core_state(&self) -> &CoreState {
    self.exec.core_state()
  }

  /// Logical CPU verified as pinned to this runtime thread, if pinning ran.
  #[inline]
  pub fn pinned_cpu(&self) -> Option<u16> {
    self.pinned_cpu
  }

  /// Spawns a `!Send` task onto this runtime.
  #[inline]
  pub fn spawn<F: Future + 'static>(&self, fut: F) -> JoinHandle<F::Output> {
    self.exec.spawn(fut)
  }

  /// Spawns a `!Send` task into `group` on this runtime.
  #[inline]
  pub fn spawn_in<F: Future + 'static>(&self, group: SchedGroup, fut: F) -> JoinHandle<F::Output> {
    self.exec.spawn_in(group, fut)
  }

  /// Sets the fair scheduling share of `group` on this runtime.
  #[inline]
  pub fn set_group_share(&self, group: SchedGroup, share: NonZeroU32) {
    self.exec.set_group_share(group, share);
  }

  /// Returns the fair scheduling share of `group` on this runtime.
  #[inline]
  pub fn group_share(&self, group: SchedGroup) -> u32 {
    self.exec.group_share(group)
  }

  /// Offloads a blocking closure onto this runtime's lazy worker pool.
  #[inline]
  pub fn spawn_blocking<F, R>(&self, f: F) -> BlockingHandle<R>
  where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
  {
    self.exec.spawn_blocking(f)
  }

  /// Drives `fut` to completion on the simulated clock.
  #[inline]
  pub fn block_on<F: Future>(&self, fut: F) -> F::Output {
    self.exec.block_on(fut)
  }
}

/// Builder for a single-core [`MockRuntime`] with simulated CPU affinity.
#[derive(Debug, Clone)]
pub struct MockRuntimeBuilder {
  cfg: DriverCfg,
  pin_cpu: Option<u16>,
  pin_li: Option<Vec<u16>>,
  numa_local: Option<bool>,
  tick_ns: Option<NonZeroU64>,
}

impl MockRuntimeBuilder {
  /// Creates a builder with default driver geometry and no CPU pinning.
  #[inline]
  pub fn new() -> Self {
    Self {
      cfg: DriverCfg::new(),
      pin_cpu: None,
      pin_li: None,
      numa_local: None,
      tick_ns: None,
    }
  }

  /// Requests pinning the runtime thread to logical CPU `cpu`.
  #[inline]
  pub fn pin_cpu(mut self, cpu: u16) -> Self {
    self.pin_cpu = Some(cpu);
    self
  }

  /// Requests pinning to the first eligible logical CPU in `li`.
  #[inline]
  pub fn pin_li(mut self, li: Vec<u16>) -> Self {
    self.pin_li = Some(li);
    self
  }

  /// Prefers a CPU on the NUMA node of the first allowed CPU.
  #[inline]
  pub fn numa_local(mut self, enabled: bool) -> Self {
    self.numa_local = Some(enabled);
    self
  }

  /// Configures the timer-wheel tick resolution in nanoseconds.
  #[inline]
  pub fn tick_ns(mut self, tick_ns: NonZeroU64) -> Self {
    self.tick_ns = Some(tick_ns);
    self
  }

  /// Pins the calling thread in the mock topology and builds the runtime.
  pub fn build(self) -> io::Result<MockRuntime> {
    let topo = MockTopo::probe()?;
    self.build_with_topo(&topo)
  }

  /// Builds over an already probed topology.
  pub fn build_with_topo<T: Topology>(self, topo: &T) -> io::Result<MockRuntime> {
    let pinned_cpu = self.resolve_pin(topo)?;
    let (driver, _wake) = <MockPlatform as Platform>::new_driver(&self.cfg)?;
    let tick_ns = self.tick_ns.unwrap_or(DEFAULT_TICK_NS);
    let clock = Rc::clone(&driver);
    Ok(MockRuntime {
      exec: Executor::with_clock_and_tick_ns(driver, clock, tick_ns),
      pinned_cpu,
    })
  }

  /// Resolves and verifies the requested pin against `topo`.
  fn resolve_pin<T: Topology>(&self, topo: &T) -> io::Result<Option<u16>> {
    if self.pin_cpu.is_none() && self.pin_li.is_none() {
      return Ok(None);
    }
    let candidate = select_pin(
      topo,
      self.pin_cpu,
      self.pin_li.as_deref(),
      self.numa_local.unwrap_or(false),
    )
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, TXT_NO_CPU))?;
    T::pin_current(&candidate).map_err(io::Error::from)?;
    if !T::pin_verify(candidate.id) {
      return Err(io::Error::new(
        io::ErrorKind::Unsupported,
        format!("CPU {} pin verification failed", candidate.id),
      ));
    }
    Ok(Some(candidate.id))
  }
}

impl Default for MockRuntimeBuilder {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Selects the CPU a builder request names, preferring the local NUMA node.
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
    return allowed_li.iter().find(|info| info.id == cpu_id).copied();
  }
  let id_li = pin_li?;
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
}
