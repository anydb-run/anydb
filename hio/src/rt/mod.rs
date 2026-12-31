//! Single-core runtime, explicit core pinning and symmetric multi-core orchestration.
//!
//! The application-facing types are re-exported at the crate root, the primary
//! facade spelling; this module is the explicit `hio::rt::` path. Scheduling
//! tuning knobs live in the hidden [`tuning`] submodule.

mod builder;
mod driver;
mod expand;
mod io_ctx;
mod orch;
mod runtime;

use core::any::Any;
use std::{cell::RefCell, rc::Rc};

#[cfg(feature = "mock")]
pub use builder::MockRuntimeBuilder;
pub use builder::RuntimeBuilder;
pub use driver::Backend;
#[cfg(feature = "mesh")]
pub(crate) use driver::no_numa_local_env;
#[cfg(feature = "mock")]
pub use expand::__macro_mock_driver;
#[doc(hidden)]
pub use expand::{
  __MacroCoreSpec, __macro_core_all, __macro_core_cnt, __macro_core_perf, __macro_mock_block_on,
  __macro_mock_cfg, __macro_run_each, __macro_run_master,
};
#[cfg(feature = "dns")]
use hio_dns::ResolverCache;
#[cfg(target_os = "linux")]
use hio_linux::{LinuxDriver, LinuxPlatform, LinuxWake};
#[cfg(target_os = "macos")]
use hio_mac::{MacDriver, MacPlatform, MacTopo, MacWake};
#[cfg(feature = "net")]
use hio_net::NetCoreCache;
#[cfg(target_os = "windows")]
use hio_win::{WinDriver, WinPlatform, WinTopo, WinWake};
pub use io_ctx::{CoreIoCtx, CoreIoCtxCfg};
#[cfg(feature = "mesh")]
pub(crate) use orch::no_cpu_err;
pub use orch::{CoreCtx, run_each, run_each_resolved, run_each_unpinned_with, run_each_with};
#[cfg(feature = "mock")]
pub use orch::{run_each_mock, run_each_mock_with_topo};
#[cfg(feature = "mock")]
pub use runtime::MockRuntime;
pub use runtime::{CoreRuntime, Runtime};

/// Scheduling weights, preemption and core-state tuning.
///
/// These knobs describe the executor's weighted-fair queue rather than the
/// runtime surface an application needs. The cooperative yield pair
/// (`need_preempt` and `maybe_yield`) is re-exported at the crate root for
/// application loops; the remaining state, weight and slice settings are
/// reachable here for diagnostics and tests.
#[doc(hidden)]
pub mod tuning {
  pub use crate::rt_tuning::*;
}

#[cfg(feature = "dns")]
use crate::dns::Resolver;
#[cfg(feature = "net")]
use crate::net::{NetBufPoolCfg, NetCore};

#[cfg(target_os = "linux")]
/// Static platform selection on Linux.
pub type PlatPlatform = LinuxPlatform;
#[cfg(target_os = "linux")]
/// Static driver type on Linux.
pub type PlatDriver = LinuxDriver;
#[cfg(target_os = "linux")]
/// Static topology probe on Linux.
pub type PlatTopo = <LinuxPlatform as hio_trait::Platform>::Topo;
#[cfg(target_os = "linux")]
/// Static remote wake handle on Linux.
pub type PlatWake = LinuxWake;

#[cfg(target_os = "macos")]
/// Static platform selection on macOS.
pub type PlatPlatform = MacPlatform;
#[cfg(target_os = "macos")]
/// Static driver type on macOS.
pub type PlatDriver = MacDriver;
#[cfg(target_os = "macos")]
/// Static topology probe on macOS.
pub type PlatTopo = MacTopo;
#[cfg(target_os = "macos")]
/// Static remote wake handle on macOS.
pub type PlatWake = MacWake;

#[cfg(target_os = "windows")]
/// Static platform selection on Windows.
pub type PlatPlatform = WinPlatform;
#[cfg(target_os = "windows")]
/// Static driver type on Windows.
pub type PlatDriver = WinDriver;
#[cfg(target_os = "windows")]
/// Static topology probe on Windows.
pub type PlatTopo = WinTopo;
#[cfg(target_os = "windows")]
/// Static remote wake handle on Windows.
pub type PlatWake = WinWake;

thread_local! {
  /// Active driver handle installed for free I/O calls on this core thread.
  static CURRENT_DRIVER: RefCell<Option<Rc<PlatDriver>>> = const { RefCell::new(None) };
  /// Active unified per-core I/O resource context on this core thread.
  static CURRENT_IO_CTX: RefCell<Option<CoreIoCtx>> = const { RefCell::new(None) };
}

/// Installs `io_ctx` for the duration of a [`Runtime::block_on`] call.
pub(crate) struct IoCtxGuard {
  prev: Option<CoreIoCtx>,
}

impl IoCtxGuard {
  #[inline]
  pub(crate) fn enter(ctx: CoreIoCtx) -> Self {
    let prev = CURRENT_IO_CTX.with(|slot| slot.borrow_mut().replace(ctx));
    Self { prev }
  }
}

impl Drop for IoCtxGuard {
  #[inline]
  fn drop(&mut self) {
    let prev = self.prev.take();
    CURRENT_IO_CTX.with(|slot| {
      *slot.borrow_mut() = prev;
    });
  }
}

/// Installs the type-erased executor driver for nested runs.
pub(crate) struct ExecDriverGuard {
  prev_exec: Option<Rc<dyn Any>>,
}

impl ExecDriverGuard {
  #[inline]
  pub(crate) fn enter(driver: Rc<dyn Any>) -> Self {
    let prev_exec = hio_exec::swap_current_driver(Some(driver));
    Self { prev_exec }
  }
}

impl Drop for ExecDriverGuard {
  #[inline]
  fn drop(&mut self) {
    let _ = hio_exec::swap_current_driver(self.prev_exec.take());
  }
}

/// Installs the active file-system driver for nested runs.
#[cfg(feature = "fs")]
pub(crate) struct FsDriverGuard {
  prev_active: Option<Rc<dyn hio_fs::ActiveDriver>>,
}

#[cfg(feature = "fs")]
impl FsDriverGuard {
  #[inline]
  pub(crate) fn enter<D: hio_fs::FsDriver + 'static>(driver: &Rc<D>) -> Self {
    let prev_active =
      hio_fs::swap_active_driver(Some(hio_fs::bind_active_driver(Rc::clone(driver))));
    Self { prev_active }
  }
}

#[cfg(feature = "fs")]
impl Drop for FsDriverGuard {
  #[inline]
  fn drop(&mut self) {
    let _ = hio_fs::swap_active_driver(self.prev_active.take());
  }
}

/// Installs the active driver and keeps the shared thread-local caches
/// consistent with it while `Runtime::block_on` runs.
///
/// Invariant: after `enter`, the network-core and resolver caches in `hio_net`
/// and `hio_dns` are either empty or owned by the active driver. `enter` evicts
/// or swaps out the cache of a different driver and `drop` restores a
/// swapped-out one, so the accessors never validate ownership themselves.
pub(crate) struct DriverGuard {
  prev: Option<Rc<PlatDriver>>,
  _exec: ExecDriverGuard,
  #[cfg(feature = "fs")]
  _fs_driver: FsDriverGuard,
  #[cfg(feature = "net")]
  net_swap: Option<hio_net::NetCoreCache>,
  #[cfg(feature = "dns")]
  resolver_swap: Option<hio_dns::ResolverCache>,
  /// Driver whose cache this guard owns and must release on drop.
  ///
  /// Only the scoped constructor sets it, and only a shard thread calls that
  /// constructor, so the field is gated on both features to keep other slice
  /// builds free of dead state.
  #[cfg(all(feature = "net", feature = "mesh"))]
  release: Option<Rc<PlatDriver>>,
}

impl DriverGuard {
  pub(crate) fn enter(
    driver: Rc<PlatDriver>,
    #[cfg(feature = "net")] pool_cfg: Option<NetBufPoolCfg>,
  ) -> Self {
    let prev = CURRENT_DRIVER.with(|slot| slot.borrow_mut().replace(driver.clone()));
    let exec = ExecDriverGuard::enter(Rc::clone(&driver) as Rc<dyn Any>);
    #[cfg(feature = "fs")]
    let fs_driver = FsDriverGuard::enter(&driver);
    // A top-level run keeps a cache that already belongs to this driver, so a
    // sequence of `block_on` calls on one runtime never rebuilds its pools or
    // answer cache. A cache left by another runtime is evicted here; a nested
    // run entering a different driver swaps the cache out and restores it on
    // drop.
    #[cfg(feature = "net")]
    let net_swap = match &prev {
      Some(prev) if !Rc::ptr_eq(prev, &driver) => Some(hio_net::swap_active_net_core_cache(
        NetCoreCache::with_pool_cfg(pool_cfg),
      )),
      Some(_) => None,
      None => {
        hio_net::ensure_active_net_core_cache::<PlatDriver>(pool_cfg);
        None
      }
    };
    #[cfg(feature = "dns")]
    let resolver_swap = match &prev {
      Some(prev) if !Rc::ptr_eq(prev, &driver) => {
        Some(hio_dns::swap_active_resolver_cache(ResolverCache::new()))
      }
      Some(_) => None,
      None => {
        hio_dns::ensure_active_resolver_cache::<PlatDriver>();
        None
      }
    };
    Self {
      prev,
      _exec: exec,
      #[cfg(feature = "fs")]
      _fs_driver: fs_driver,
      #[cfg(feature = "net")]
      net_swap,
      #[cfg(feature = "dns")]
      resolver_swap,
      #[cfg(all(feature = "net", feature = "mesh"))]
      release: None,
    }
  }

  /// Installs `driver` and releases its thread-local cache when the guard drops.
  ///
  /// A top-level shard has no owning `Runtime` to release the cache later, so
  /// it must not survive the guard into a TLS destructor. `enter` deliberately
  /// keeps the cache for `Runtime::block_on` reuse; this scoped form trades that
  /// reuse for an eager release.
  #[cfg(feature = "mesh")]
  pub(crate) fn enter_scoped(driver: Rc<PlatDriver>) -> Self {
    #[cfg(feature = "net")]
    let mut guard = Self::enter(Rc::clone(&driver), None);
    #[cfg(feature = "net")]
    {
      guard.release = Some(driver);
      guard
    }
    #[cfg(not(feature = "net"))]
    Self::enter(driver)
  }
}

impl Drop for DriverGuard {
  fn drop(&mut self) {
    let prev = self.prev.take();
    CURRENT_DRIVER.with(|slot| {
      *slot.borrow_mut() = prev;
    });
    #[cfg(feature = "net")]
    if let Some(cache) = self.net_swap.take() {
      let _ = hio_net::swap_active_net_core_cache(cache);
    }
    #[cfg(feature = "dns")]
    if let Some(cache) = self.resolver_swap.take() {
      let _ = hio_dns::swap_active_resolver_cache(cache);
    }
    #[cfg(all(feature = "net", feature = "mesh"))]
    if let Some(driver) = self.release.take() {
      release_driver_cache(&driver);
    }
  }
}

/// Drops the thread-local network-core and resolver caches bound to `driver`.
///
/// The caches outlive a `block_on` call so sequential runs reuse them, but they
/// must not outlive their driver: the last driver reference would then be
/// dropped from a thread-local destructor, after the executor is gone. A cache
/// built from another driver is left untouched.
#[cfg(feature = "net")]
pub(super) fn release_driver_cache(driver: &Rc<PlatDriver>) {
  hio_net::release_active_net_core(driver);
  #[cfg(feature = "dns")]
  hio_dns::release_active_resolver(driver);
  CURRENT_IO_CTX.with(|slot| {
    let mut guard = slot.borrow_mut();
    if guard
      .as_ref()
      .is_some_and(|ctx| Rc::ptr_eq(ctx.driver(), driver))
    {
      *guard = None;
    }
  });
}

/// Returns the active driver handle if called inside a [`Runtime`] on this thread.
#[inline]
pub fn try_current_driver() -> Option<Rc<PlatDriver>> {
  CURRENT_DRIVER.with(|slot| slot.borrow().as_ref().map(Rc::clone))
}

/// Returns the active driver handle of the current thread's [`Runtime`].
///
/// Panics if called outside [`Runtime::block_on`] or a spawned task on the runtime thread.
#[inline]
pub fn current_driver() -> Rc<PlatDriver> {
  try_current_driver().expect("hio::current_driver called outside a hio::Runtime")
}

/// Returns the unified [`CoreIoCtx`] of the active runtime on this thread.
///
/// When running under a scoped driver without an owning [`Runtime`], builds and
/// caches a single context bound to that driver.
#[inline]
pub fn try_current_io_ctx() -> Option<CoreIoCtx> {
  let driver = try_current_driver()?;
  CURRENT_IO_CTX.with(|slot| {
    let mut guard = slot.borrow_mut();
    if let Some(ctx) = guard.as_ref()
      && Rc::ptr_eq(ctx.driver(), &driver)
    {
      return Some(ctx.clone());
    }
    let fresh = CoreIoCtx::new(driver, &CoreIoCtxCfg::default());
    *guard = Some(fresh.clone());
    Some(fresh)
  })
}

/// Returns the unified [`CoreIoCtx`] of the active runtime on this thread.
///
/// Panics if called outside [`Runtime::block_on`] or a spawned task on the runtime thread.
#[inline]
pub fn current_io_ctx() -> CoreIoCtx {
  try_current_io_ctx().expect("hio::current_io_ctx called outside a hio::Runtime")
}

/// Returns the network context of the active runtime on this thread.
///
/// The context is built lazily on the first call for a driver and reused by
/// later runs of the same runtime, so every socket opened through it reuses the
/// same buffer pool. `None` means no runtime is active on this thread.
#[cfg(feature = "net")]
#[inline]
pub fn try_current_net_core() -> Option<NetCore> {
  hio_net::try_current_net_core::<PlatDriver>()
}

/// Returns the network context of the active runtime on this thread.
///
/// Panics if called outside [`Runtime::block_on`] or a spawned task on the runtime thread.
#[cfg(feature = "net")]
#[inline]
pub fn current_net_core() -> NetCore {
  try_current_net_core().expect("hio::net::current_net_core called outside a hio::Runtime")
}

/// Returns the DNS resolver of the active runtime on this thread.
///
/// The resolver is built lazily on the first call for a driver, with the host's
/// system configuration loaded once, and reused by later runs of the same
/// runtime. `None` means no runtime is active on this thread.
#[cfg(feature = "dns")]
#[inline]
pub fn try_current_resolver() -> Option<Resolver> {
  hio_dns::try_current_resolver::<PlatDriver>()
}

/// Returns the DNS resolver of the active runtime on this thread.
///
/// Panics if called outside [`Runtime::block_on`] or a spawned task on the
/// runtime thread.
#[cfg(feature = "dns")]
#[inline]
pub fn current_resolver() -> Resolver {
  try_current_resolver().expect("hio::dns::current_resolver called outside a hio::Runtime")
}

#[cfg(all(test, feature = "net", not(miri)))]
#[path = "../../tests/unit/driver_guard.rs"]
mod tests;
